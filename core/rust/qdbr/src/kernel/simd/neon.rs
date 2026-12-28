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

use super::{build_expand, is_non_decreasing_i64_scalar, KeyRange, Simd, Words, CHUNK, COMPRESS8};
use crate::kernel::hash::{WORD_M0, WORD_M1, WORD_M2, WORD_M3, WORD_S0, WORD_S1};
use std::arch::aarch64::*;
use std::hint::select_unpredictable;
use std::mem::transmute;
use std::simd::num::{SimdFloat, SimdInt};
use std::simd::{
    f32x16, f64x8, i16x32, i16x8, i32x16, i32x4, i64x8, mask32x16, mask64x8, u8x16, u8x64, Mask,
};

#[derive(Clone, Copy)]
pub struct Neon;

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

/// The word hashes of 4 words.
#[inline(always)]
fn hash_four(src: &[u64; 4], dst: &mut [u64; 4]) {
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

/// See [`crate::kernel::hash::hash_lanes`].
#[inline(always)]
pub fn hash_lanes(words: &[u64; 8]) -> [u64; 8] {
    let mut hashes = [0; 8];
    for (words, hashes) in words.as_chunks().0.iter().zip(hashes.as_chunks_mut().0) {
        hash_four(words, hashes);
    }
    hashes
}

impl Simd for Neon {
    const REGISTER_BYTES: usize = 32 * 16;
    const HAS_FMA: bool = true;
    const COMPARES_WORDS: bool = true;
    const HAS_I64_ORDER: bool = true;
    const HAS_SHUFFLE: bool = true;
    const COUNTS_FINITE: bool = true;
    const HAS_LONG_CONVERSIONS: bool = true;

    #[inline(always)]
    fn hash_words(self, words: &Words, hashes: &mut [u64; CHUNK], len: usize) {
        let (sources, _) = words.0.as_chunks::<4>();
        let (targets, _) = hashes.as_chunks_mut::<4>();
        for (src, dst) in sources.iter().zip(targets).take(len.div_ceil(4)) {
            hash_four(src, dst);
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
    fn number_of_u64(self, line: &[u32; 16], word: u64) -> u32 {
        // Not the position of the word, but the largest number whose word is equal: one
        // step less than to find the position and load its number.
        // SAFETY: `line` is 4-byte aligned with 16 u32s (64 bytes); loads through `vld1q_u32`
        // require only 4-byte alignment and end at byte 56.
        unsafe {
            let words = line.as_ptr();
            let numbers = vld1q_u32(words.add(10));
            let wanted = vdupq_n_u64(word);
            let load_u64 = |at: usize| vreinterpretq_u64_u32(vld1q_u32(words.add(at)));
            let low = vreinterpretq_u32_u64(vceqq_u64(load_u64(0), wanted));
            let high = vreinterpretq_u32_u64(vceqq_u64(load_u64(4), wanted));
            let number = vmaxvq_u32(vandq_u32(vuzp1q_u32(low, high), numbers));
            let is_fifth = words.add(8).cast::<u64>().read_unaligned() == word;
            number.max(select_unpredictable(is_fifth, line[14], 0))
        }
    }

    #[inline(always)]
    fn number_of_u32(self, line: &[u32; 16], word: u32) -> u32 {
        // SAFETY: the loads end at byte 64 of `line`.
        unsafe {
            let words = line.as_ptr();
            let wanted = vdupq_n_u32(word);
            let equal = |at: usize| {
                let equal = vceqq_u32(vld1q_u32(words.add(at)), wanted);
                vandq_u32(equal, vld1q_u32(words.add(at + 8)))
            };
            vmaxvq_u32(vmaxq_u32(equal(0), equal(4)))
        }
    }

    #[inline(always)]
    fn number_of_pair(self, line: &[u32; 16], pair: [u64; 2]) -> u32 {
        // SAFETY: `line` is 4-byte aligned with 16 u32s (64 bytes), `pair` is 8-byte aligned;
        // loads through `vld1q_u32` require only 4-byte alignment and end at byte 64.
        unsafe {
            let words = line.as_ptr();
            let wanted = vld1q_u64(pair.as_ptr());
            let equal = |at: usize| {
                let loaded = vreinterpretq_u64_u32(vld1q_u32(words.add(at)));
                vreinterpretq_u32_u64(vceqq_u64(loaded, wanted))
            };
            let low = vuzp1q_u32(equal(0), equal(4));
            let high = vuzp1q_u32(equal(8), vdupq_n_u32(0));
            let numbers = vld1q_u32(words.add(12));
            vmaxvq_u32(vandq_u32(vpminq_u32(low, high), numbers))
        }
    }

    #[inline(always)]
    fn shuffle(self, table: u8x16, indexes: u8x16) -> u8x16 {
        // SAFETY: register-only NEON arithmetic.
        unsafe { vqtbl1q_u8(table.into(), indexes.into()) }.into()
    }

    #[inline(always)]
    unsafe fn expand_u64(
        self,
        values: *const u64,
        mask: u8,
        null: [u64; 2],
        out: *mut u64,
    ) -> *const u64 {
        let mut values = values;
        for half in 0..2 {
            let mask = (mask >> (4 * half) & 15) as usize;
            // SAFETY: 4 words of the 8 at `out`, and 4 at `values`, behind at most the 4 that the
            // first half took.
            unsafe {
                let words = vld1q_u8_x2(values as *const u8);
                let null = vld1q_u8(null.as_ptr() as *const u8);
                let words = uint8x16x3_t(words.0, words.1, null);
                let bytes = vld1q_u8_x2(EXPAND4_U64[mask].as_ptr());
                let out = out.add(4 * half) as *mut u8;
                vst1q_u8(out, vqtbl3q_u8(words, bytes.0));
                vst1q_u8(out.add(16), vqtbl3q_u8(words, bytes.1));
                values = values.add(COUNT4[mask] as usize);
            }
        }
        values
    }

    #[inline(always)]
    unsafe fn expand_u32(
        self,
        values: *const u32,
        mask: u8,
        null: u32,
        out: *mut u32,
    ) -> *const u32 {
        let mut values = values;
        for half in 0..2 {
            let mask = (mask >> (4 * half) & 15) as usize;
            // SAFETY: as for `expand_u64`.
            unsafe {
                let null = vreinterpretq_u8_u32(vdupq_n_u32(null));
                let words = uint8x16x2_t(vld1q_u8(values as *const u8), null);
                let bytes = vld1q_u8(EXPAND4_U32[mask].as_ptr());
                vst1q_u8(out.add(4 * half) as *mut u8, vqtbl2q_u8(words, bytes));
                values = values.add(COUNT4[mask] as usize);
            }
        }
        values
    }

    #[inline(always)]
    fn shuffle_lanes(self, tables: u8x64, indexes: u8x64) -> u8x64 {
        // SAFETY: 64 bytes are four registers of any bits, and the rest is register-only NEON
        // arithmetic.
        unsafe {
            let tables: [uint8x16_t; 4] = transmute(tables);
            let indexes: [uint8x16_t; 4] = transmute(indexes);
            transmute([
                vqtbl1q_u8(tables[0], indexes[0]),
                vqtbl1q_u8(tables[1], indexes[1]),
                vqtbl1q_u8(tables[2], indexes[2]),
                vqtbl1q_u8(tables[3], indexes[3]),
            ])
        }
    }

    #[inline(always)]
    fn add_pairs(self, sums: i32x16, values: i16x32) -> i32x16 {
        let mut sums = sums.to_array();
        let (targets, _) = sums.as_chunks_mut::<4>();
        let (sources, _) = values.as_array().as_chunks::<8>();
        for (target, source) in targets.iter_mut().zip(sources) {
            // SAFETY: register-only NEON arithmetic.
            let added = unsafe {
                vpadalq_s16(
                    i32x4::from_array(*target).into(),
                    i16x8::from_array(*source).into(),
                )
            };
            *target = i32x4::from(added).to_array();
        }
        i32x16::from_array(sums)
    }

    #[inline(always)]
    fn is_finite_f32(self, values: f32x16) -> mask32x16 {
        // SAFETY: register-only NEON arithmetic; `FACGT(+inf, x)` holds iff `|x| < +inf`
        // (false for +/-inf and all NaNs) and yields 0 or all-ones per 32-bit lane.
        unsafe {
            let v: [float32x4_t; 4] = transmute(values);
            let inf = vdupq_n_f32(f32::INFINITY);
            let m: [int32x4_t; 4] = [
                vreinterpretq_s32_u32(vcagtq_f32(inf, v[0])),
                vreinterpretq_s32_u32(vcagtq_f32(inf, v[1])),
                vreinterpretq_s32_u32(vcagtq_f32(inf, v[2])),
                vreinterpretq_s32_u32(vcagtq_f32(inf, v[3])),
            ];
            Mask::from_simd_unchecked(transmute::<[int32x4_t; 4], i32x16>(m))
        }
    }

    #[inline(always)]
    fn is_finite_f64(self, values: f64x8) -> mask64x8 {
        // SAFETY: register-only NEON arithmetic; `FACGT(+inf, x)` holds iff `|x| < +inf`
        // (false for +/-inf and all NaNs) and yields 0 or all-ones per 64-bit lane.
        unsafe {
            let v: [float64x2_t; 4] = transmute(values);
            let inf = vdupq_n_f64(f64::INFINITY);
            let m: [int64x2_t; 4] = [
                vreinterpretq_s64_u64(vcagtq_f64(inf, v[0])),
                vreinterpretq_s64_u64(vcagtq_f64(inf, v[1])),
                vreinterpretq_s64_u64(vcagtq_f64(inf, v[2])),
                vreinterpretq_s64_u64(vcagtq_f64(inf, v[3])),
            ];
            Mask::from_simd_unchecked(transmute::<[int64x2_t; 4], i64x8>(m))
        }
    }

    #[inline(always)]
    fn is_nonfinite_f32(self, values: f32x16) -> mask32x16 {
        !self.is_finite_f32(values)
    }

    #[inline(always)]
    fn is_nonfinite_f64(self, values: f64x8) -> mask64x8 {
        !self.is_finite_f64(values)
    }

    #[inline(always)]
    fn i64_to_f64(self, values: i64x8) -> f64x8 {
        values.cast()
    }

    #[inline(always)]
    fn f64_to_i64_sat(self, values: f64x8) -> i64x8 {
        values.cast()
    }

    #[inline(always)]
    fn non_null_mask_f32_64(self, values: &[f32; 64]) -> u64 {
        // SAFETY: `values` holds 64 `f32`s (256 bytes) and NEON intrinsics are always available.
        unsafe {
            let ptr = values.as_ptr();
            let inf = vdupq_n_f32(f32::INFINITY);
            let weights = vld1q_u8(BIT_WEIGHTS.as_ptr());
            let pack16 = |base: usize| -> uint8x16_t {
                let a = vcagtq_f32(inf, vld1q_f32(ptr.add(base)));
                let b = vcagtq_f32(inf, vld1q_f32(ptr.add(base + 4)));
                let c = vcagtq_f32(inf, vld1q_f32(ptr.add(base + 8)));
                let d = vcagtq_f32(inf, vld1q_f32(ptr.add(base + 12)));
                let lo = vuzp1q_u16(vreinterpretq_u16_u32(a), vreinterpretq_u16_u32(b));
                let hi = vuzp1q_u16(vreinterpretq_u16_u32(c), vreinterpretq_u16_u32(d));
                vandq_u8(
                    weights,
                    vuzp1q_u8(vreinterpretq_u8_u16(lo), vreinterpretq_u8_u16(hi)),
                )
            };
            let p01 = vpaddq_u8(pack16(0), pack16(16));
            let p23 = vpaddq_u8(pack16(32), pack16(48));
            let q = vpaddq_u8(p01, p23);
            let r = vpaddq_u8(q, q);
            vgetq_lane_u64::<0>(vreinterpretq_u64_u8(r))
        }
    }

    #[inline(always)]
    fn non_null_mask_f64_64(self, values: &[f64; 64]) -> u64 {
        // SAFETY: `values` holds 64 `f64`s (512 bytes) and NEON intrinsics are always available.
        unsafe {
            let ptr = values.as_ptr();
            let inf = vdupq_n_f64(f64::INFINITY);
            let weights = vld1q_u8(BIT_WEIGHTS.as_ptr());
            let pack16 = |base: usize| -> uint8x16_t {
                let is_finite = |off: usize| -> uint32x4_t {
                    let a = vcagtq_f64(inf, vld1q_f64(ptr.add(base + off)));
                    let b = vcagtq_f64(inf, vld1q_f64(ptr.add(base + off + 2)));
                    vuzp1q_u32(vreinterpretq_u32_u64(a), vreinterpretq_u32_u64(b))
                };
                let lo = vuzp1q_u16(
                    vreinterpretq_u16_u32(is_finite(0)),
                    vreinterpretq_u16_u32(is_finite(4)),
                );
                let hi = vuzp1q_u16(
                    vreinterpretq_u16_u32(is_finite(8)),
                    vreinterpretq_u16_u32(is_finite(12)),
                );
                vandq_u8(
                    weights,
                    vuzp1q_u8(vreinterpretq_u8_u16(lo), vreinterpretq_u8_u16(hi)),
                )
            };
            let p01 = vpaddq_u8(pack16(0), pack16(16));
            let p23 = vpaddq_u8(pack16(32), pack16(48));
            let q = vpaddq_u8(p01, p23);
            let r = vpaddq_u8(q, q);
            vgetq_lane_u64::<0>(vreinterpretq_u64_u8(r))
        }
    }

    #[inline(always)]
    fn ne_mask_u64_64(self, values: &[u64; 64], null: u64) -> u64 {
        // SAFETY: `values` holds 64 `u64`s (512 bytes) and NEON intrinsics are always available.
        unsafe {
            let ptr = values.as_ptr();
            let null = vdupq_n_u64(null);
            let weights = vld1q_u8(BIT_WEIGHTS.as_ptr());
            let pack16 = |base: usize| -> uint8x16_t {
                let is_null = |off: usize| -> uint32x4_t {
                    let a = vceqq_u64(vld1q_u64(ptr.add(base + off)), null);
                    let b = vceqq_u64(vld1q_u64(ptr.add(base + off + 2)), null);
                    vuzp1q_u32(vreinterpretq_u32_u64(a), vreinterpretq_u32_u64(b))
                };
                let lo = vuzp1q_u16(
                    vreinterpretq_u16_u32(is_null(0)),
                    vreinterpretq_u16_u32(is_null(4)),
                );
                let hi = vuzp1q_u16(
                    vreinterpretq_u16_u32(is_null(8)),
                    vreinterpretq_u16_u32(is_null(12)),
                );
                vbicq_u8(
                    weights,
                    vuzp1q_u8(vreinterpretq_u8_u16(lo), vreinterpretq_u8_u16(hi)),
                )
            };
            let p01 = vpaddq_u8(pack16(0), pack16(16));
            let p23 = vpaddq_u8(pack16(32), pack16(48));
            let q = vpaddq_u8(p01, p23);
            let r = vpaddq_u8(q, q);
            vgetq_lane_u64::<0>(vreinterpretq_u64_u8(r))
        }
    }

    #[inline(always)]
    fn ne_mask_u32_64(self, values: &[u32; 64], null: u32) -> u64 {
        // SAFETY: `values` holds 64 `u32`s (256 bytes) and NEON intrinsics are always available.
        unsafe {
            let ptr = values.as_ptr();
            let null = vdupq_n_u32(null);
            let weights = vld1q_u8(BIT_WEIGHTS.as_ptr());
            let pack16 = |base: usize| -> uint8x16_t {
                let a = vceqq_u32(vld1q_u32(ptr.add(base)), null);
                let b = vceqq_u32(vld1q_u32(ptr.add(base + 4)), null);
                let c = vceqq_u32(vld1q_u32(ptr.add(base + 8)), null);
                let d = vceqq_u32(vld1q_u32(ptr.add(base + 12)), null);
                let lo = vuzp1q_u16(vreinterpretq_u16_u32(a), vreinterpretq_u16_u32(b));
                let hi = vuzp1q_u16(vreinterpretq_u16_u32(c), vreinterpretq_u16_u32(d));
                vbicq_u8(
                    weights,
                    vuzp1q_u8(vreinterpretq_u8_u16(lo), vreinterpretq_u8_u16(hi)),
                )
            };
            let p01 = vpaddq_u8(pack16(0), pack16(16));
            let p23 = vpaddq_u8(pack16(32), pack16(48));
            let q = vpaddq_u8(p01, p23);
            let r = vpaddq_u8(q, q);
            vgetq_lane_u64::<0>(vreinterpretq_u64_u8(r))
        }
    }

    #[inline(always)]
    fn ne_mask_u16_64(self, values: &[u16; 64], null: u16) -> u64 {
        // SAFETY: `values` holds 64 `u16`s (128 bytes) and NEON intrinsics are always available.
        unsafe {
            let ptr = values.as_ptr();
            let null = vdupq_n_u16(null);
            let weights = vld1q_u8(BIT_WEIGHTS.as_ptr());
            let pack16 = |base: usize| -> uint8x16_t {
                let a = vceqq_u16(vld1q_u16(ptr.add(base)), null);
                let b = vceqq_u16(vld1q_u16(ptr.add(base + 8)), null);
                vbicq_u8(
                    weights,
                    vuzp1q_u8(vreinterpretq_u8_u16(a), vreinterpretq_u8_u16(b)),
                )
            };
            let p01 = vpaddq_u8(pack16(0), pack16(16));
            let p23 = vpaddq_u8(pack16(32), pack16(48));
            let q = vpaddq_u8(p01, p23);
            let r = vpaddq_u8(q, q);
            vgetq_lane_u64::<0>(vreinterpretq_u64_u8(r))
        }
    }

    #[inline(always)]
    fn ne_mask_u8_64(self, values: &[u8; 64], null: u8) -> u64 {
        // SAFETY: `values` holds 64 `u8`s (64 bytes) and NEON intrinsics are always available.
        unsafe {
            let ptr = values.as_ptr();
            let null = vdupq_n_u8(null);
            let weights = vld1q_u8(BIT_WEIGHTS.as_ptr());
            let pack16 = |base: usize| -> uint8x16_t {
                vbicq_u8(weights, vceqq_u8(vld1q_u8(ptr.add(base)), null))
            };
            let p01 = vpaddq_u8(pack16(0), pack16(16));
            let p23 = vpaddq_u8(pack16(32), pack16(48));
            let q = vpaddq_u8(p01, p23);
            let r = vpaddq_u8(q, q);
            vgetq_lane_u64::<0>(vreinterpretq_u64_u8(r))
        }
    }

    #[inline(always)]
    unsafe fn write_rows(self, rows: u64, first: u32, out: *mut u32) -> usize {
        let mut written = 0;
        // SAFETY: the table row holds 8 bytes, and `out` has room for 8 rows from each count
        // on, which grows by 8 at most.
        unsafe {
            let mut counts = vget_lane_u64::<0>(vreinterpret_u64_u8(vcnt_u8(vcreate_u8(rows))));
            let mut first = vdupq_n_u32(first);
            for byte in rows.to_le_bytes() {
                let offsets = vmovl_u8(vld1_u8(COMPRESS8[byte as usize].as_ptr()));
                let low = vaddw_u16(first, vget_low_u16(offsets));
                let high = vaddw_high_u16(first, offsets);
                vst1q_u32(out.add(written), low);
                vst1q_u32(out.add(written + 4), high);
                written += counts as u8 as usize;
                counts >>= 8;
                first = vaddq_u32(first, vdupq_n_u32(8));
            }
        }
        written
    }

    #[inline(always)]
    unsafe fn write_kept(self, rows: &[u32; 8], kept: u8, out: *mut u32) -> usize {
        let (low, high) = (kept as usize & 15, kept as usize >> 4);
        let count = low.count_ones() as usize;
        // SAFETY: the table row holds 16 bytes, and `out` has room for 4 rows from each count
        // on, the second at most 4.
        unsafe {
            let half = |at: usize, kept: usize| {
                vreinterpretq_u32_u8(vqtbl1q_u8(
                    vreinterpretq_u8_u32(vld1q_u32(rows.as_ptr().add(at))),
                    vld1q_u8(COMPRESS4[kept].as_ptr()),
                ))
            };
            vst1q_u32(out, half(0, low));
            vst1q_u32(out.add(count), half(4, high));
        }
        count + high.count_ones() as usize
    }

    #[inline(always)]
    fn max_u32(self, values: &[u32]) -> u32 {
        // SAFETY: NEON is mandatory on AArch64; loads stay within `values`.
        unsafe {
            let mut ptr = values.as_ptr();
            let mut rem = values.len();
            let mut m0 = vdupq_n_u32(0);
            let mut m1 = vdupq_n_u32(0);
            let mut m2 = vdupq_n_u32(0);
            let mut m3 = vdupq_n_u32(0);
            while rem >= 16 {
                m0 = vmaxq_u32(m0, vld1q_u32(ptr));
                m1 = vmaxq_u32(m1, vld1q_u32(ptr.add(4)));
                m2 = vmaxq_u32(m2, vld1q_u32(ptr.add(8)));
                m3 = vmaxq_u32(m3, vld1q_u32(ptr.add(12)));
                ptr = ptr.add(16);
                rem -= 16;
            }
            let mut m = vmaxq_u32(vmaxq_u32(m0, m1), vmaxq_u32(m2, m3));
            while rem >= 4 {
                m = vmaxq_u32(m, vld1q_u32(ptr));
                ptr = ptr.add(4);
                rem -= 4;
            }
            let mut max = vmaxvq_u32(m);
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
        // SAFETY: 8 chunks of 8 bytes; before chunk `i`, `written <= i * 8 <= 56`, so storing
        // 8 bytes at `dst + written` stays within `dst[..64]` and never clobbers unread `src`
        // when `dst <= src`.
        unsafe {
            let mut counts = vget_lane_u64::<0>(vreinterpret_u64_u8(vcnt_u8(vcreate_u8(mask))));
            for (i, byte) in mask.to_le_bytes().into_iter().enumerate() {
                let v = vld1_u8(src.add(i * 8));
                let idx = vld1_u8(COMPRESS8[byte as usize].as_ptr());
                vst1_u8(dst.add(written), vtbl1_u8(v, idx));
                written += counts as u8 as usize;
                counts >>= 8;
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
            let mut counts = vget_lane_u64::<0>(vreinterpret_u64_u8(vcnt_u8(vcreate_u8(mask))));
            let ones = vdup_n_u8(1);
            for (i, byte) in mask.to_le_bytes().into_iter().enumerate() {
                let v = vld1q_u8(src.add(i * 8) as *const u8);
                let p = vld1_u8(COMPRESS8[byte as usize].as_ptr());
                let p2 = vadd_u8(p, p);
                let p2_1 = vadd_u8(p2, ones);
                let idx = vcombine_u8(vzip1_u8(p2, p2_1), vzip2_u8(p2, p2_1));
                vst1q_u8(dst.add(written) as *mut u8, vqtbl1q_u8(v, idx));
                written += counts as u8 as usize;
                counts >>= 8;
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
        // SAFETY: 16 chunks of 4 `u32`s (16 bytes); before chunk `i`, `written <= i * 4 <= 60`.
        unsafe {
            let mut m = mask;
            for i in 0..16 {
                let nibble = (m & 15) as usize;
                m >>= 4;
                let v = vld1q_u8(src.add(i * 4) as *const u8);
                let idx = vld1q_u8(COMPRESS4[nibble].as_ptr());
                vst1q_u8(dst.add(written) as *mut u8, vqtbl1q_u8(v, idx));
                written += COUNT4[nibble] as usize;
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
                let v = vld1q_u8_x2(src.add(i * 4) as *const u8);
                let idx = vld1q_u8_x2(COMPRESS4_U64[nibble].as_ptr());
                let out_ptr = dst.add(written) as *mut u8;
                vst1q_u8(out_ptr, vqtbl2q_u8(v, idx.0));
                vst1q_u8(out_ptr.add(16), vqtbl2q_u8(v, idx.1));
                written += COUNT4[nibble] as usize;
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
        // SAFETY: NEON is mandatory on AArch64; loads stay within `values`.
        unsafe {
            let sent_v = vdupq_n_s64(sentinel);
            if *has_seen_sentinel {
                let mut i = 0;
                while i + 4 <= values.len() {
                    let v0 = vld1q_s64(values.as_ptr().add(i));
                    let v1 = vld1q_s64(values.as_ptr().add(i + 2));
                    let all_sent = vandq_u64(vceqq_s64(v0, sent_v), vceqq_s64(v1, sent_v));
                    if vminvq_u32(vreinterpretq_u32_u64(all_sent)) != u32::MAX {
                        return false;
                    }
                    i += 4;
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
            let mut i = 1usize;
            if *has_seen_sentinel {
                return self.is_non_decreasing_i64(&values[1..], sentinel, prev, has_seen_sentinel);
            }
            let mut last = prev.unwrap_or(i64::MIN);
            let mut last_v = vdupq_n_s64(last);
            while i + 4 <= values.len() {
                let v0 = vld1q_s64(values.as_ptr().add(i));
                let v1 = vld1q_s64(values.as_ptr().add(i + 2));
                let has_sent = vorrq_u64(vceqq_s64(v0, sent_v), vceqq_s64(v1, sent_v));
                if vmaxvq_u32(vreinterpretq_u32_u64(has_sent)) != 0 {
                    *prev = Some(last);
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
                        return self.is_non_decreasing_i64(
                            &values[i..],
                            sentinel,
                            prev,
                            has_seen_sentinel,
                        );
                    }
                    last = prev.unwrap_or(i64::MIN);
                    last_v = vdupq_n_s64(last);
                    continue;
                }
                let p0 = vextq_s64::<1>(last_v, v0);
                let p1 = vextq_s64::<1>(v0, v1);
                let fell = vorrq_u64(vcgtq_s64(p0, v0), vcgtq_s64(p1, v1));
                if vmaxvq_u32(vreinterpretq_u32_u64(fell)) != 0 {
                    return false;
                }
                last_v = v1;
                last = vgetq_lane_s64::<1>(v1);
                i += 4;
            }
            *prev = Some(last);
            is_non_decreasing_i64_scalar(&values[i..], sentinel, prev, has_seen_sentinel)
        }
    }
}

/// Bit weights for packing 16 lane masks into 2 bytes via `vpaddq_u8`.
static BIT_WEIGHTS: [u8; 16] = [1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128];

/// The bytes of the lanes of 4 bytes whose bits each mask of 4 has, in order, then zeros.
static COMPRESS4: [[u8; 16]; 16] = {
    let mut table = [[0; 16]; 16];
    let mut at = 0;
    while at < 16 * 16 {
        let (mask, byte) = (at / 16, at % 16);
        let (lane, found) = (COMPRESS8[mask][byte / 4], mask.count_ones() as usize);
        if byte / 4 < found {
            table[mask][byte] = lane * 4 + byte as u8 % 4;
        }
        at += 1;
    }
    table
};

/// For each mask of 4 lanes, `BYTES` bytes in all, the byte that each byte takes of the next 4 values
/// and the register of nulls behind them, see [`build_expand`].
const fn expand_bytes<const BYTES: usize>() -> [[u8; BYTES]; 16] {
    let lanes = build_expand::<4, 16>();
    let size = BYTES / 4;
    let mut table = [[0; BYTES]; 16];
    let mut at = 0;
    while at < 16 * BYTES {
        let (mask, byte) = (at / BYTES, at % BYTES);
        let lane = byte / size;
        let place = lanes[mask][lane] as usize;
        let place = if place < 4 {
            place
        } else {
            4 + lane % (16 / size)
        };
        table[mask][byte] = (place * size + byte % size) as u8;
        at += 1;
    }
    table
}

static EXPAND4_U64: [[u8; 32]; 16] = expand_bytes();
static EXPAND4_U32: [[u8; 16]; 16] = expand_bytes();

/// The bytes of the lanes of 8 bytes whose bits each mask of 4 has, in order, then zeros.
static COMPRESS4_U64: [[u8; 32]; 16] = {
    let mut table = [[0; 32]; 16];
    let mut at = 0;
    while at < 16 * 32 {
        let (mask, byte) = (at / 32, at % 32);
        let (lane, found) = (COMPRESS8[mask][byte / 8], mask.count_ones() as usize);
        if byte / 8 < found {
            table[mask][byte] = lane * 8 + byte as u8 % 8;
        }
        at += 1;
    }
    table
};

/// The set bits of each mask of 4: one load, where the instructions that count bits work on vectors.
static COUNT4: [u8; 16] = [0, 1, 1, 2, 1, 2, 2, 3, 1, 2, 2, 3, 2, 3, 3, 4];
