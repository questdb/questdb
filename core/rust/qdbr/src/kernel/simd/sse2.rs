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

use super::{shuffle_each, KeyRange, Simd, Words, CHUNK, COMPRESS8};
use crate::kernel::hash::{WORD_M0, WORD_M1, WORD_M2, WORD_M3, WORD_S0, WORD_S1};
use std::arch::x86_64::*;
use std::simd::{i16x32, i16x8, i32x16, i32x4, u8x16};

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
    const REGISTER_BYTES: usize = 16 * 16;
    const HAS_FMA: bool = false;
    const COMPARES_WORDS: bool = false;
    const HAS_I64_ORDER: bool = false;
    const HAS_I32_ORDER: bool = true;
    const HAS_F64_ORDER: bool = true;
    const HAS_SHUFFLE: bool = false;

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
    fn number_of_u64(self, line: &[u32; 16], word: u64) -> u32 {
        // SAFETY: `line` holds 64 bytes.
        let equal = unsafe {
            let p = line.as_ptr() as *const __m128i;
            let wanted = _mm_set1_epi64x(word as i64);
            let equal = |at: usize| {
                let equal = eq64(_mm_loadu_si128(p.add(at)), wanted);
                _mm_movemask_pd(_mm_castsi128_pd(equal)) as u32
            };
            equal(0) | equal(1) << 2 | equal(2) << 4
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
            let p = line.as_ptr() as *const __m128i;
            let wanted = _mm_set1_epi32(word as i32);
            let low = _mm_cmpeq_epi32(_mm_loadu_si128(p), wanted);
            let high = _mm_cmpeq_epi32(_mm_loadu_si128(p.add(1)), wanted);
            _mm_movemask_epi8(_mm_packs_epi16(
                _mm_packs_epi32(low, high),
                _mm_setzero_si128(),
            ))
        };
        let at = 8 + (equal as u32 | 1 << 7).trailing_zeros() as usize;
        // SAFETY: a line has 16 numbers and words of 4 bytes, and `at` is at most 15.
        unsafe { *line.get_unchecked(at) }
    }

    #[inline(always)]
    fn number_of_pair(self, line: &[u32; 16], pair: [u64; 2]) -> u32 {
        // SAFETY: `line` holds 64 bytes and `pair` 16.
        let equal = unsafe {
            let p = line.as_ptr() as *const __m128i;
            let wanted = _mm_loadu_si128(pair.as_ptr() as *const __m128i);
            let equal = |at: usize| _mm_cmpeq_epi32(_mm_loadu_si128(p.add(at)), wanted);
            // a bit for each 4 bytes, the last 4 of them for the numbers
            _mm_movemask_epi8(_mm_packs_epi16(
                _mm_packs_epi32(equal(0), equal(1)),
                _mm_packs_epi32(equal(2), _mm_setzero_si128()),
            ))
        } as usize;
        let halves = equal & equal >> 1;
        let found = halves & halves >> 2 & 0x111 | 1 << 12;
        // 4 bits of a pair for the 4 bytes of a number
        let offset = found.trailing_zeros() as usize;
        // SAFETY: the offset is 0, 4, 8 or 12, and 4 numbers follow the pairs.
        unsafe { *line.as_ptr().add(12).byte_add(offset) }
    }

    /// SSE2 has no such instruction.
    #[inline(always)]
    fn shuffle(self, table: u8x16, indexes: u8x16) -> u8x16 {
        shuffle_each(table, indexes)
    }

    #[inline(always)]
    fn add_pairs(self, sums: i32x16, values: i16x32) -> i32x16 {
        let mut pairs = [0; 16];
        let (targets, _) = pairs.as_chunks_mut::<4>();
        let (sources, _) = values.as_array().as_chunks::<8>();
        for (target, source) in targets.iter_mut().zip(sources) {
            // SAFETY: register-only arithmetic.
            let added =
                unsafe { _mm_madd_epi16(i16x8::from_array(*source).into(), _mm_set1_epi16(1)) };
            *target = i32x4::from(added).to_array();
        }
        sums + i32x16::from_array(pairs)
    }

    #[inline(always)]
    unsafe fn write_rows(self, rows: u64, first: u32, out: *mut u32) -> usize {
        let mut written = 0;
        // SAFETY: the table row holds 8 bytes, and `out` has room for 8 rows from each count
        // on, which grows by 8 at most.
        unsafe {
            let zero = _mm_setzero_si128();
            let mut first = _mm_set1_epi32(first as i32);
            for byte in rows.to_le_bytes() {
                let offsets = _mm_unpacklo_epi8(
                    _mm_loadl_epi64(COMPRESS8[byte as usize].as_ptr() as *const __m128i),
                    zero,
                );
                let low = _mm_add_epi32(_mm_unpacklo_epi16(offsets, zero), first);
                let high = _mm_add_epi32(_mm_unpackhi_epi16(offsets, zero), first);
                _mm_storeu_si128(out.add(written) as *mut __m128i, low);
                _mm_storeu_si128(out.add(written + 4) as *mut __m128i, high);
                written += COUNT8[byte as usize] as usize;
                first = _mm_add_epi32(first, _mm_set1_epi32(8));
            }
        }
        written
    }

    /// SSE2 has no shuffle whose places are values.
    #[inline(always)]
    unsafe fn write_kept(self, rows: &[u32; 8], kept: u8, out: *mut u32) -> usize {
        let mut written = 0;
        for (lane, &row) in rows.iter().enumerate() {
            // SAFETY: `out` has room for 8 rows, one for each.
            unsafe { out.add(written).write(row) };
            written += (kept >> lane & 1) as usize;
        }
        written
    }

    #[inline(always)]
    fn max_u32(self, values: &[u32]) -> u32 {
        // SAFETY: SSE2 is mandatory on x86-64; loads stay within `values`.
        unsafe {
            let bias = _mm_set1_epi32(i32::MIN);
            let mut acc = bias;
            let mut ptr = values.as_ptr();
            let mut rem = values.len();
            while rem >= 4 {
                let v = _mm_xor_si128(_mm_loadu_si128(ptr as *const __m128i), bias);
                let gt = _mm_cmpgt_epi32(v, acc);
                acc = _mm_or_si128(_mm_and_si128(gt, v), _mm_andnot_si128(gt, acc));
                ptr = ptr.add(4);
                rem -= 4;
            }
            let unbiased = _mm_xor_si128(acc, bias);
            let mut buf = [0u32; 4];
            _mm_storeu_si128(buf.as_mut_ptr() as *mut __m128i, unbiased);
            let mut max = buf[0].max(buf[1]).max(buf[2]).max(buf[3]);
            for i in 0..rem {
                max = max.max(*ptr.add(i));
            }
            max
        }
    }

    #[inline(always)]
    unsafe fn stream_line_64(self, dst: *mut u8, src: *const u8) {
        debug_assert!((dst as usize).is_multiple_of(64));
        // SAFETY: SSE2 is baseline on x86-64; `dst` is 64-byte aligned (all four 16-byte chunks
        // are 16-byte aligned) with 64 writable bytes and `src` holds 64 readable bytes disjoint
        // from `dst`.
        unsafe {
            let v0 = _mm_loadu_si128(src as *const __m128i);
            let v1 = _mm_loadu_si128(src.add(16) as *const __m128i);
            let v2 = _mm_loadu_si128(src.add(32) as *const __m128i);
            let v3 = _mm_loadu_si128(src.add(48) as *const __m128i);
            _mm_stream_si128(dst as *mut __m128i, v0);
            _mm_stream_si128(dst.add(16) as *mut __m128i, v1);
            _mm_stream_si128(dst.add(32) as *mut __m128i, v2);
            _mm_stream_si128(dst.add(48) as *mut __m128i, v3);
        }
    }

    #[inline(always)]
    fn stream_fence(self) {
        // SAFETY: `_mm_sfence` is baseline SSE on x86-64.
        unsafe { _mm_sfence() };
    }
}

/// Set bits of each byte value: SSE2 has no instruction that counts them.
static COUNT8: [u8; 256] = {
    let mut table = [0; 256];
    let mut byte = 0;
    while byte < 256 {
        table[byte] = (byte as u8).count_ones() as u8;
        byte += 1;
    }
    table
};
