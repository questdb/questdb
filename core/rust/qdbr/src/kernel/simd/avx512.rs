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
//! and `vpcompressd` for [`Simd::compress`]. [`run`] is the
//! `#[target_feature]` entry point that [`super::dispatch`] calls once it
//! holds a [`super::Tier`] of AVX-512.
//!
//! Every `unsafe` block below calls AVX-512 intrinsics, which an [`Avx512`]
//! token proves the CPU runs (only [`run`] makes one); its loads and stores
//! go through pointers to arrays at least as large as the access, as each
//! block states.

use super::{KeyRange, RowMask, Simd, SimdTask, Words, CHUNK, TUPLE_PADDING};
use crate::kernel::hash::{WORD_M0, WORD_M1, WORD_M2, WORD_M3, WORD_S0, WORD_S1};
use std::arch::x86_64::*;
use std::simd::u8x16;

#[derive(Clone, Copy)]
pub struct Avx512(());

/// Runs `task` with AVX-512 code.
///
/// # Safety
///
/// The CPU supports AVX-512 F, BW, VL and DQ, and POPCNT.
#[target_feature(enable = "avx512f,avx512bw,avx512vl,avx512dq,popcnt")]
pub unsafe fn run<T: SimdTask>(task: T) -> T::Output {
    task.run(Avx512(()))
}

/// Row offsets 0..16 of a 16-row group.
static IOTA: [i32; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];

/// The mask of lanes `0..count`, `count` at most 16.
#[inline(always)]
fn first_lanes(count: usize) -> u16 {
    ((1u32 << count) - 1) as u16
}

impl Simd for Avx512 {
    // 256-bit windows, as on AVX2: slots hold one to three tuples, so a
    // 512-bit window would compare little more and would touch a second
    // cache line for every slot not at a line's start.
    const U64_WINDOW: usize = 32;
    const U32_WINDOW: usize = 32;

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
    fn first_u64(self, window: &[u8; TUPLE_PADDING], key: u64) -> usize {
        // SAFETY: `window` holds 32 bytes.
        let hits = unsafe {
            let v = _mm256_loadu_si256(window.as_ptr() as *const __m256i);
            _mm256_cmpeq_epi64_mask(v, _mm256_set1_epi64x(key as i64))
        };
        (hits as u32 | 1 << 4).trailing_zeros() as usize
    }

    #[inline(always)]
    fn first_u32(self, window: &[u8; TUPLE_PADDING], key: u32) -> usize {
        // SAFETY: `window` holds 32 bytes.
        let hits = unsafe {
            let v = _mm256_loadu_si256(window.as_ptr() as *const __m256i);
            _mm256_cmpeq_epi32_mask(v, _mm256_set1_epi32(key as i32))
        };
        (hits as u32 | 1 << 8).trailing_zeros() as usize
    }

    #[inline(always)]
    fn shuffle(self, table: u8x16, indexes: u8x16) -> u8x16 {
        // SAFETY: register-only arithmetic.
        unsafe { _mm_shuffle_epi8(table.into(), indexes.into()) }.into()
    }

    #[inline(always)]
    fn compress(self, mask: &RowMask, base: usize, out: &mut [i32], mut written: usize) -> usize {
        // SAFETY: `IOTA` holds 16 lanes.
        let iota = unsafe { _mm512_loadu_si512(IOTA.as_ptr() as *const __m512i) };
        for (w, &bits) in mask.iter().enumerate() {
            if bits == 0 {
                continue;
            }
            for q in 0..4 {
                let group = (bits >> (16 * q)) as u16;
                let first = (base + w * 64 + q * 16) as i32;
                let count = group.count_ones() as usize;
                // SAFETY: a full store goes to 16 entries of `out`, a masked
                // one writes `count` lanes to `count` entries.
                unsafe {
                    let rows = _mm512_maskz_compress_epi32(
                        group,
                        _mm512_add_epi32(iota, _mm512_set1_epi32(first)),
                    );
                    match out.get_mut(written..written + 16) {
                        Some(dst) => _mm512_storeu_si512(dst.as_mut_ptr() as *mut __m512i, rows),
                        None => {
                            if let Some(dst) = out.get_mut(written..written + count) {
                                _mm512_mask_storeu_epi32(
                                    dst.as_mut_ptr(),
                                    first_lanes(count),
                                    rows,
                                );
                            }
                        }
                    }
                }
                written += count;
            }
        }
        written
    }
}
