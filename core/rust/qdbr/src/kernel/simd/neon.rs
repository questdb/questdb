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

//! The NEON tier (AArch64). NEON is part of the architecture, so this tier
//! always runs on AArch64 and needs no `#[target_feature]` entry point.
//!
//! Every `unsafe` block below calls NEON intrinsics, which every AArch64 CPU
//! executes; its loads and stores go through pointers to arrays at least as
//! large as the access, as each block states.

use super::{
    copy_tail, dst8, KeyRange, RowMask, Simd, Words, CHUNK, COMPRESS8, COUNT8, TUPLE_PADDING,
};
use crate::kernel::hash::{WORD_M0, WORD_M1, WORD_M2, WORD_M3, WORD_S0, WORD_S1};
use std::arch::aarch64::*;
use std::simd::u8x16;

#[derive(Clone, Copy)]
pub struct Neon;

/// Lane numbers, compared with a count of valid lanes or selected by the
/// equal lanes.
static LANES_U64: [u64; 4] = [0, 1, 2, 3];
static LANES_U32: [u32; 4] = [0, 1, 2, 3];

/// The first lane of `equal` (all ones or zeros per lane) that is all ones,
/// or 4 when none is. NEON has no movemask: one minimum over the lane
/// numbers of the equal lanes finds the first.
#[inline(always)]
fn first_lane(equal: uint32x4_t) -> u32 {
    // SAFETY: `LANES_U32` holds 4 lanes; the rest is register-only
    // arithmetic.
    unsafe {
        vminvq_u32(vbslq_u32(
            equal,
            vld1q_u32(LANES_U32.as_ptr()),
            vdupq_n_u32(4),
        ))
    }
}

/// The 32x32->64 products of `v`'s lanes 0, 1 and of lanes 2, 3 with `m`.
#[inline(always)]
fn mul_halves(v: uint32x4_t, m: u32) -> (uint64x2_t, uint64x2_t) {
    // SAFETY: register-only NEON arithmetic.
    unsafe { (vmull_n_u32(vget_low_u32(v), m), vmull_high_n_u32(v, m)) }
}

/// Each 64-bit lane rotated by 32 bits.
#[inline(always)]
fn swap_halves(v: uint64x2_t) -> uint64x2_t {
    // SAFETY: register-only NEON arithmetic.
    unsafe { vreinterpretq_u64_u32(vrev64q_u32(vreinterpretq_u32_u64(v))) }
}

impl Simd for Neon {
    const U64_WINDOW: usize = 32;
    const U32_WINDOW: usize = 16;

    #[inline(always)]
    fn hash_words(self, words: &Words, hashes: &mut [u64; CHUNK], len: usize) {
        let (sources, _) = words.0.as_chunks::<4>();
        let (targets, _) = hashes.as_chunks_mut::<4>();
        for (src, dst) in sources.iter().zip(targets).take(len.div_ceil(4)) {
            // SAFETY: `src` and `dst` hold 4 words each.
            unsafe {
                // The low halves of the 4 words in `k.0`, the high halves in
                // `k.1`: one multiply instruction then covers 2 words.
                let k = vld2q_u32(src.as_ptr() as *const u32);
                let lo = veorq_u32(k.0, vdupq_n_u32(WORD_S0));
                let hi = veorq_u32(k.1, vdupq_n_u32(WORD_S1));
                let (a01, a23) = mul_halves(lo, WORD_M0);
                let (b01, b23) = mul_halves(hi, WORD_M1);
                let x01 = vreinterpretq_u32_u64(veorq_u64(a01, swap_halves(b01)));
                let x23 = vreinterpretq_u32_u64(veorq_u64(a23, swap_halves(b23)));
                // Split the products into halves again; `x ^= x >> 32` only
                // changes the low halves.
                let x_hi = vuzp2q_u32(x01, x23);
                let x_lo = veorq_u32(vuzp1q_u32(x01, x23), x_hi);
                let (c01, c23) = mul_halves(x_lo, WORD_M2);
                let (d01, d23) = mul_halves(x_hi, WORD_M3);
                let y01 = veorq_u64(c01, swap_halves(d01));
                let y23 = veorq_u64(c23, swap_halves(d23));
                vst1q_u64(dst.as_mut_ptr(), veorq_u64(y01, vshlq_n_u64::<32>(y01)));
                vst1q_u64(
                    dst.as_mut_ptr().add(2),
                    veorq_u64(y23, vshlq_n_u64::<32>(y23)),
                );
            }
        }
    }

    #[inline(always)]
    fn fold_range(self, words: &Words, len: usize, sentinel: i64, range: &mut KeyRange) {
        let (pairs, _) = words.0.as_chunks::<2>();
        // SAFETY: each `pair` holds 2 words.
        unsafe {
            let sentinels = vdupq_n_s64(sentinel);
            let mut min = vdupq_n_s64(range.min);
            let mut max = vdupq_n_s64(range.max);
            let mut seen = vdupq_n_u64(0);
            for pair in pairs.iter().take(len.div_ceil(2)) {
                let v = vld1q_s64(pair.as_ptr() as *const i64);
                let is_sentinel = vceqq_s64(v, sentinels);
                seen = vorrq_u64(seen, is_sentinel);
                let for_min = vbslq_s64(is_sentinel, vdupq_n_s64(i64::MAX), v);
                let for_max = vbslq_s64(is_sentinel, vdupq_n_s64(i64::MIN), v);
                min = vbslq_s64(vcltq_s64(for_min, min), for_min, min);
                max = vbslq_s64(vcgtq_s64(for_max, max), for_max, max);
            }
            range.min = vgetq_lane_s64::<0>(min).min(vgetq_lane_s64::<1>(min));
            range.max = vgetq_lane_s64::<0>(max).max(vgetq_lane_s64::<1>(max));
            range.has_sentinel |= vmaxvq_u32(vreinterpretq_u32_u64(seen)) != 0;
        }
    }

    #[inline(always)]
    fn contains_u64(self, tuples: &[u8], begin: usize, end: usize, key: u64) -> bool {
        let mut at = begin;
        while at < end {
            // 4 tuples per step; the padding keeps the load inside `tuples`.
            let Some(quad) = tuples
                .get(at * 8..)
                .and_then(|rest| rest.first_chunk::<32>())
            else {
                return false;
            };
            let valid = (end - at).min(4) as u64;
            // SAFETY: `quad` holds 32 bytes, `LANES_U64` 4 words.
            let is_hit = unsafe {
                let p = quad.as_ptr() as *const u64;
                let keys = vdupq_n_u64(key);
                let limit = vdupq_n_u64(valid);
                let lanes = LANES_U64.as_ptr();
                let low = vandq_u64(
                    vceqq_u64(vld1q_u64(p), keys),
                    vcltq_u64(vld1q_u64(lanes), limit),
                );
                let high = vandq_u64(
                    vceqq_u64(vld1q_u64(p.add(2)), keys),
                    vcltq_u64(vld1q_u64(lanes.add(2)), limit),
                );
                vmaxvq_u32(vreinterpretq_u32_u64(vorrq_u64(low, high))) != 0
            };
            if is_hit {
                return true;
            }
            at += 4;
        }
        false
    }

    #[inline(always)]
    fn contains_u32(self, tuples: &[u8], begin: usize, end: usize, key: u32) -> bool {
        let mut at = begin;
        while at < end {
            let Some(quad) = tuples
                .get(at * 4..)
                .and_then(|rest| rest.first_chunk::<16>())
            else {
                return false;
            };
            let valid = (end - at).min(4) as u32;
            // SAFETY: `quad` holds 16 bytes, `LANES_U32` 4 lanes.
            let is_hit = unsafe {
                let equal = vceqq_u32(vld1q_u32(quad.as_ptr() as *const u32), vdupq_n_u32(key));
                let in_slot = vcltq_u32(vld1q_u32(LANES_U32.as_ptr()), vdupq_n_u32(valid));
                vmaxvq_u32(vandq_u32(equal, in_slot)) != 0
            };
            if is_hit {
                return true;
            }
            at += 4;
        }
        false
    }

    #[inline(always)]
    fn first_u64(self, window: &[u8; TUPLE_PADDING], key: u64) -> usize {
        // SAFETY: `window` holds 32 bytes.
        let first = unsafe {
            let p = window.as_ptr() as *const u64;
            let keys = vdupq_n_u64(key);
            let low = vreinterpretq_u32_u64(vceqq_u64(vld1q_u64(p), keys));
            let high = vreinterpretq_u32_u64(vceqq_u64(vld1q_u64(p.add(2)), keys));
            first_lane(vuzp1q_u32(low, high))
        };
        first as usize
    }

    #[inline(always)]
    fn first_u32(self, window: &[u8; TUPLE_PADDING], key: u32) -> usize {
        // SAFETY: `window` holds 16 bytes and more.
        let first = unsafe {
            first_lane(vceqq_u32(
                vld1q_u32(window.as_ptr() as *const u32),
                vdupq_n_u32(key),
            ))
        };
        first as usize
    }

    #[inline(always)]
    fn shuffle(self, table: u8x16, indexes: u8x16) -> u8x16 {
        // SAFETY: register-only NEON arithmetic.
        unsafe { vqtbl1q_u8(table.into(), indexes.into()) }.into()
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
                    let offsets = vmovl_u8(vld1_u8(COMPRESS8[byte as usize].as_ptr()));
                    let first = vdupq_n_s32(first);
                    let low = vaddq_s32(
                        vreinterpretq_s32_u32(vmovl_u16(vget_low_u16(offsets))),
                        first,
                    );
                    let high = vaddq_s32(vreinterpretq_s32_u32(vmovl_high_u16(offsets)), first);
                    match dst8(out, written) {
                        Some(dst) => {
                            vst1q_s32(dst.as_mut_ptr(), low);
                            vst1q_s32(dst.as_mut_ptr().add(4), high);
                        }
                        None => {
                            let mut buffer = [0i32; 8];
                            vst1q_s32(buffer.as_mut_ptr(), low);
                            vst1q_s32(buffer.as_mut_ptr().add(4), high);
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
