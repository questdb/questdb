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

//! The SSE2 tier, the x86-64 baseline: every x86-64 CPU runs it, so it
//! needs no `#[target_feature]` entry point.
//!
//! SSE2 has no 64-bit compare, so [`Sse2::fold_range`] compares in general
//! purpose registers (two conditional moves per key), and 64-bit equality
//! combines two 32-bit compares. Every `unsafe` block below calls SSE2
//! intrinsics; its loads and stores go through pointers to arrays at least
//! as large as the access, as each block states.

use super::{
    copy_tail, dst8, shuffle_each, KeyRange, RowMask, Simd, Words, CHUNK, COMPRESS8, COUNT8,
    TUPLE_PADDING,
};
use crate::kernel::hash::{WORD_M0, WORD_M1, WORD_M2, WORD_M3, WORD_S0, WORD_S1};
use std::arch::x86_64::*;
use std::simd::u8x16;

#[derive(Clone, Copy)]
pub struct Sse2;

/// All-ones in the 64-bit lanes where `a` and `b` are equal.
#[inline(always)]
fn eq64(a: __m128i, b: __m128i) -> __m128i {
    // SAFETY: register-only SSE2 arithmetic.
    unsafe {
        let halves = _mm_cmpeq_epi32(a, b);
        _mm_and_si128(halves, _mm_shuffle_epi32::<0xB1>(halves))
    }
}

impl Simd for Sse2 {
    const U64_WINDOW: usize = 32;
    const U32_WINDOW: usize = 16;

    #[inline(always)]
    fn hash_words(self, words: &Words, hashes: &mut [u64; CHUNK], len: usize) {
        let (sources, _) = words.0.as_chunks::<2>();
        let (targets, _) = hashes.as_chunks_mut::<2>();
        // SAFETY: `src` and `dst` hold 2 words each.
        unsafe {
            let s0 = _mm_set1_epi64x(WORD_S0 as i64);
            let s1 = _mm_set1_epi64x(WORD_S1 as i64);
            let m0 = _mm_set1_epi64x(WORD_M0 as i64);
            let m1 = _mm_set1_epi64x(WORD_M1 as i64);
            let m2 = _mm_set1_epi64x(WORD_M2 as i64);
            let m3 = _mm_set1_epi64x(WORD_M3 as i64);
            for (src, dst) in sources.iter().zip(targets).take(len.div_ceil(2)) {
                let k = _mm_loadu_si128(src.as_ptr() as *const __m128i);
                // `_mm_mul_epu32` multiplies the low halves of the 64-bit
                // lanes, so the seeds need no masking.
                let a = _mm_mul_epu32(_mm_xor_si128(k, s0), m0);
                let b = _mm_mul_epu32(_mm_xor_si128(_mm_srli_epi64::<32>(k), s1), m1);
                let x = _mm_xor_si128(a, _mm_shuffle_epi32::<0xB1>(b));
                let x = _mm_xor_si128(x, _mm_srli_epi64::<32>(x));
                let c = _mm_mul_epu32(x, m2);
                let d = _mm_mul_epu32(_mm_srli_epi64::<32>(x), m3);
                let y = _mm_xor_si128(c, _mm_shuffle_epi32::<0xB1>(d));
                let h = _mm_xor_si128(y, _mm_slli_epi64::<32>(y));
                _mm_storeu_si128(dst.as_mut_ptr() as *mut __m128i, h);
            }
        }
    }

    #[inline(always)]
    fn fold_range(self, words: &Words, len: usize, sentinel: i64, range: &mut KeyRange) {
        let (mut min, mut max, mut has_sentinel) = (range.min, range.max, range.has_sentinel);
        for &word in words.0.iter().take(len) {
            let key = word as i64;
            let is_sentinel = key == sentinel;
            has_sentinel |= is_sentinel;
            min = min.min(if is_sentinel { i64::MAX } else { key });
            max = max.max(if is_sentinel { i64::MIN } else { key });
        }
        *range = KeyRange { min, max, has_sentinel };
    }

    #[inline(always)]
    fn first_u64(self, window: &[u8; TUPLE_PADDING], key: u64) -> usize {
        // SAFETY: `window` holds 32 bytes.
        let hits = unsafe {
            let p = window.as_ptr() as *const __m128i;
            let keys = _mm_set1_epi64x(key as i64);
            let low = _mm_movemask_pd(_mm_castsi128_pd(eq64(_mm_loadu_si128(p), keys)));
            let high = _mm_movemask_pd(_mm_castsi128_pd(eq64(_mm_loadu_si128(p.add(1)), keys)));
            low | high << 2
        };
        (hits | 1 << 4).trailing_zeros() as usize
    }

    #[inline(always)]
    fn first_u32(self, window: &[u8; TUPLE_PADDING], key: u32) -> usize {
        // SAFETY: `window` holds 16 bytes and more.
        let hits = unsafe {
            let v = _mm_loadu_si128(window.as_ptr() as *const __m128i);
            _mm_movemask_ps(_mm_castsi128_ps(_mm_cmpeq_epi32(
                v,
                _mm_set1_epi32(key as i32),
            )))
        };
        (hits | 1 << 4).trailing_zeros() as usize
    }

    /// SSE2 has no such instruction.
    #[inline(always)]
    fn shuffle(self, table: u8x16, indexes: u8x16) -> u8x16 {
        shuffle_each(table, indexes)
    }

    #[inline(always)]
    fn compress(self, mask: &RowMask, base: usize, out: &mut [i32], mut written: usize) -> usize {
        for (w, &bits) in mask.iter().enumerate() {
            if bits == 0 {
                continue;
            }
            for (b, byte) in bits.to_le_bytes().into_iter().enumerate() {
                let first = (base + w * 64 + b * 8) as i32;
                let count = COUNT8[byte as usize] as usize;
                // SAFETY: the table row holds 8 bytes; `dst` and `buffer`
                // hold 8 indexes.
                unsafe {
                    let zero = _mm_setzero_si128();
                    let offsets = _mm_unpacklo_epi8(
                        _mm_loadl_epi64(COMPRESS8[byte as usize].as_ptr() as *const __m128i),
                        zero,
                    );
                    let first = _mm_set1_epi32(first);
                    let low = _mm_add_epi32(_mm_unpacklo_epi16(offsets, zero), first);
                    let high = _mm_add_epi32(_mm_unpackhi_epi16(offsets, zero), first);
                    match dst8(out, written) {
                        Some(dst) => {
                            _mm_storeu_si128(dst.as_mut_ptr() as *mut __m128i, low);
                            _mm_storeu_si128(dst.as_mut_ptr().add(4) as *mut __m128i, high);
                        }
                        None => {
                            let mut buffer = [0i32; 8];
                            _mm_storeu_si128(buffer.as_mut_ptr() as *mut __m128i, low);
                            _mm_storeu_si128(buffer.as_mut_ptr().add(4) as *mut __m128i, high);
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
