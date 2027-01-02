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
    f32x16, f64x8, i16x32, i16x8, i32x16, i32x4, i64x8, mask32x16, mask64x8, u16x32, u32x16, u64x8,
    u8x16, u8x32, u8x64, Mask,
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
    const HAS_I32_ORDER: bool = true;
    const HAS_F64_ORDER: bool = true;
    const HAS_SHUFFLE: bool = true;
    const COUNTS_FINITE: bool = true;
    const REG_BITSET_MAX_BITS: usize = 1024;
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
    fn shuffle_256(self, tables: u8x32, indexes: u8x32) -> u8x32 {
        // SAFETY: 32 bytes are two registers of any bits; register-only NEON arithmetic.
        unsafe {
            let tables: [uint8x16_t; 2] = transmute(tables);
            let indexes: [uint8x16_t; 2] = transmute(indexes);
            transmute([
                vqtbl1q_u8(tables[0], indexes[0]),
                vqtbl1q_u8(tables[1], indexes[1]),
            ])
        }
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

    #[cfg(feature = "batch-engine")]
    #[inline(always)]
    fn i64_to_f64(self, values: i64x8) -> f64x8 {
        values.cast()
    }

    #[cfg(feature = "batch-engine")]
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
    fn reg_bitset_u64_64(
        self,
        table: &[u64; 16],
        word_count: usize,
        d: &[u64x8; 8],
        valid_mask: u64,
    ) -> u64 {
        // SAFETY: `table` holds 128 bytes (>= 64 bytes) and NEON intrinsics are always available.
        unsafe {
            let tp = table.as_ptr().cast::<u8>();
            let bit_lut = vld1q_u8(BIT_LUT_8.as_ptr());
            let mask7 = vdupq_n_u8(7);
            let weights = vld1q_u8(BIT_WEIGHTS.as_ptr());
            let idx_pair = |base: usize| -> (uint8x16_t, uint8x16_t) {
                let a: [uint64x2_t; 4] = transmute(d[base]);
                let b: [uint64x2_t; 4] = transmute(d[base + 1]);
                let w0 = vuzp1q_u32(vreinterpretq_u32_u64(a[0]), vreinterpretq_u32_u64(a[1]));
                let w1 = vuzp1q_u32(vreinterpretq_u32_u64(a[2]), vreinterpretq_u32_u64(a[3]));
                let w2 = vuzp1q_u32(vreinterpretq_u32_u64(b[0]), vreinterpretq_u32_u64(b[1]));
                let w3 = vuzp1q_u32(vreinterpretq_u32_u64(b[2]), vreinterpretq_u32_u64(b[3]));
                let h0 = vuzp1q_u16(vreinterpretq_u16_u32(w0), vreinterpretq_u16_u32(w1));
                let h1 = vuzp1q_u16(vreinterpretq_u16_u32(w2), vreinterpretq_u16_u32(w3));
                let byte_idx = vuzp1q_u8(
                    vreinterpretq_u8_u16(vshrq_n_u16::<3>(h0)),
                    vreinterpretq_u8_u16(vshrq_n_u16::<3>(h1)),
                );
                let low_bytes = vuzp1q_u8(vreinterpretq_u8_u16(h0), vreinterpretq_u8_u16(h1));
                (byte_idx, vandq_u8(low_bytes, mask7))
            };
            let (b0, k0) = idx_pair(0);
            let (b1, k1) = idx_pair(2);
            let (b2, k2) = idx_pair(4);
            let (b3, k3) = idx_pair(6);
            neon_lookup_bitset_64(
                tp,
                word_count,
                [b0, b1, b2, b3],
                [k0, k1, k2, k3],
                bit_lut,
                weights,
            ) & valid_mask
        }
    }

    #[inline(always)]
    fn reg_bitset_u32_64(
        self,
        table: &[u64; 16],
        word_count: usize,
        d: &[u32x16; 4],
        valid_mask: u64,
    ) -> u64 {
        // SAFETY: `table` holds 128 bytes (up to 1024 bits) and NEON intrinsics are always available.
        unsafe {
            let tp = table.as_ptr().cast::<u8>();
            let bit_lut = vld1q_u8(BIT_LUT_8.as_ptr());
            let mask7 = vdupq_n_u8(7);
            let weights = vld1q_u8(BIT_WEIGHTS.as_ptr());
            let idx_pair = |v: u32x16| -> (uint8x16_t, uint8x16_t) {
                let w: [uint32x4_t; 4] = transmute(v);
                let h0 = vuzp1q_u16(vreinterpretq_u16_u32(w[0]), vreinterpretq_u16_u32(w[1]));
                let h1 = vuzp1q_u16(vreinterpretq_u16_u32(w[2]), vreinterpretq_u16_u32(w[3]));
                let byte_idx = vuzp1q_u8(
                    vreinterpretq_u8_u16(vshrq_n_u16::<3>(h0)),
                    vreinterpretq_u8_u16(vshrq_n_u16::<3>(h1)),
                );
                let low_bytes = vuzp1q_u8(vreinterpretq_u8_u16(h0), vreinterpretq_u8_u16(h1));
                (byte_idx, vandq_u8(low_bytes, mask7))
            };
            let (b0, k0) = idx_pair(d[0]);
            let (b1, k1) = idx_pair(d[1]);
            let (b2, k2) = idx_pair(d[2]);
            let (b3, k3) = idx_pair(d[3]);
            neon_lookup_bitset_64(
                tp,
                word_count,
                [b0, b1, b2, b3],
                [k0, k1, k2, k3],
                bit_lut,
                weights,
            ) & valid_mask
        }
    }

    #[inline(always)]
    fn reg_bitset_u16_64(
        self,
        table: &[u64; 16],
        word_count: usize,
        d: &[u16x32; 2],
        valid_mask: u64,
    ) -> u64 {
        // SAFETY: `table` holds 128 bytes (up to 1024 bits) and NEON intrinsics are always available.
        unsafe {
            let tp = table.as_ptr().cast::<u8>();
            let bit_lut = vld1q_u8(BIT_LUT_8.as_ptr());
            let mask7 = vdupq_n_u8(7);
            let weights = vld1q_u8(BIT_WEIGHTS.as_ptr());
            let idx_pair = |h0: uint16x8_t, h1: uint16x8_t| -> (uint8x16_t, uint8x16_t) {
                let byte_idx = vuzp1q_u8(
                    vreinterpretq_u8_u16(vshrq_n_u16::<3>(h0)),
                    vreinterpretq_u8_u16(vshrq_n_u16::<3>(h1)),
                );
                let low_bytes = vuzp1q_u8(vreinterpretq_u8_u16(h0), vreinterpretq_u8_u16(h1));
                (byte_idx, vandq_u8(low_bytes, mask7))
            };
            let lo: [uint16x8_t; 4] = transmute(d[0]);
            let hi: [uint16x8_t; 4] = transmute(d[1]);
            let (b0, k0) = idx_pair(lo[0], lo[1]);
            let (b1, k1) = idx_pair(lo[2], lo[3]);
            let (b2, k2) = idx_pair(hi[0], hi[1]);
            let (b3, k3) = idx_pair(hi[2], hi[3]);
            neon_lookup_bitset_64(
                tp,
                word_count,
                [b0, b1, b2, b3],
                [k0, k1, k2, k3],
                bit_lut,
                weights,
            ) & valid_mask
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
        // SAFETY: `table` holds 128 bytes (>= 32 bytes) and NEON intrinsics are always available.
        unsafe {
            let tp = table.as_ptr().cast::<u8>();
            let tbl2 = uint8x16x2_t(vld1q_u8(tp), vld1q_u8(tp.add(16)));
            let bit_lut = vld1q_u8(BIT_LUT_8.as_ptr());
            let mask7 = vdupq_n_u8(7);
            let weights = vld1q_u8(BIT_WEIGHTS.as_ptr());
            let v: [uint8x16_t; 4] = transmute(d);
            let test16 = |x: uint8x16_t| -> uint8x16_t {
                let bytes = vqtbl2q_u8(tbl2, vshrq_n_u8::<3>(x));
                let bits = vqtbl1q_u8(bit_lut, vandq_u8(x, mask7));
                vandq_u8(vtstq_u8(bytes, bits), weights)
            };
            pack_neon_64(test16(v[0]), test16(v[1]), test16(v[2]), test16(v[3])) & valid_mask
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
        let chunks = count / 4;
        let mut p = src_base;
        let [mut d0, mut d1, mut d2, mut d3] = dst;
        for _ in 0..chunks {
            // SAFETY: 4 rows have 32 readable bytes each (unaligned byte loads require 1-byte
            // alignment only) and `d0..d3` have 4 writable `u64`s.
            unsafe {
                let r0_lo = neon_load_u64x2_unaligned(p);
                let r0_hi = neon_load_u64x2_unaligned(p.add(16));
                p = p.add(stride);
                let r1_lo = neon_load_u64x2_unaligned(p);
                let r1_hi = neon_load_u64x2_unaligned(p.add(16));
                p = p.add(stride);
                let r2_lo = neon_load_u64x2_unaligned(p);
                let r2_hi = neon_load_u64x2_unaligned(p.add(16));
                p = p.add(stride);
                let r3_lo = neon_load_u64x2_unaligned(p);
                let r3_hi = neon_load_u64x2_unaligned(p.add(16));
                p = p.add(stride);

                let c0_lo = vtrn1q_u64(r0_lo, r1_lo);
                let c1_lo = vtrn2q_u64(r0_lo, r1_lo);
                let c0_hi = vtrn1q_u64(r2_lo, r3_lo);
                let c1_hi = vtrn2q_u64(r2_lo, r3_lo);
                let c2_lo = vtrn1q_u64(r0_hi, r1_hi);
                let c3_lo = vtrn2q_u64(r0_hi, r1_hi);
                let c2_hi = vtrn1q_u64(r2_hi, r3_hi);
                let c3_hi = vtrn2q_u64(r2_hi, r3_hi);

                neon_store_u64x2_unaligned(d0.cast::<u8>(), c0_lo);
                neon_store_u64x2_unaligned(d0.add(2).cast::<u8>(), c0_hi);
                neon_store_u64x2_unaligned(d1.cast::<u8>(), c1_lo);
                neon_store_u64x2_unaligned(d1.add(2).cast::<u8>(), c1_hi);
                neon_store_u64x2_unaligned(d2.cast::<u8>(), c2_lo);
                neon_store_u64x2_unaligned(d2.add(2).cast::<u8>(), c2_hi);
                neon_store_u64x2_unaligned(d3.cast::<u8>(), c3_lo);
                neon_store_u64x2_unaligned(d3.add(2).cast::<u8>(), c3_hi);

                d0 = d0.add(4);
                d1 = d1.add(4);
                d2 = d2.add(4);
                d3 = d3.add(4);
            }
        }
        for _ in 0..(count & 3) {
            // SAFETY: forwarded to the caller.
            unsafe {
                let row = p as *const u64;
                d0.write(row.read_unaligned());
                d1.write(row.add(1).read_unaligned());
                d2.write(row.add(2).read_unaligned());
                d3.write(row.add(3).read_unaligned());
                p = p.add(stride);
                d0 = d0.add(1);
                d1 = d1.add(1);
                d2 = d2.add(1);
                d3 = d3.add(1);
            }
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
        let chunks = count / 4;
        let mut p = dst_base;
        let [mut s0, mut s1, mut s2_ptr, mut s3_ptr] = src;
        for _ in 0..chunks {
            // SAFETY: `s0..s3` have 4 readable `u64`s and 4 rows have 32 writable bytes each
            // (byte-aligned stores require 1-byte alignment only).
            unsafe {
                let c0_lo = neon_load_u64x2_unaligned(s0.cast::<u8>());
                let c0_hi = neon_load_u64x2_unaligned(s0.add(2).cast::<u8>());
                let c1_lo = neon_load_u64x2_unaligned(s1.cast::<u8>());
                let c1_hi = neon_load_u64x2_unaligned(s1.add(2).cast::<u8>());
                let c2_lo = neon_load_u64x2_unaligned(s2_ptr.cast::<u8>());
                let c2_hi = neon_load_u64x2_unaligned(s2_ptr.add(2).cast::<u8>());
                let c3_lo = neon_load_u64x2_unaligned(s3_ptr.cast::<u8>());
                let c3_hi = neon_load_u64x2_unaligned(s3_ptr.add(2).cast::<u8>());

                let r0_lo = vtrn1q_u64(c0_lo, c1_lo);
                let r1_lo = vtrn2q_u64(c0_lo, c1_lo);
                let r2_lo = vtrn1q_u64(c0_hi, c1_hi);
                let r3_lo = vtrn2q_u64(c0_hi, c1_hi);
                let r0_hi = vtrn1q_u64(c2_lo, c3_lo);
                let r1_hi = vtrn2q_u64(c2_lo, c3_lo);
                let r2_hi = vtrn1q_u64(c2_hi, c3_hi);
                let r3_hi = vtrn2q_u64(c2_hi, c3_hi);

                neon_store_u64x2_unaligned(p, r0_lo);
                neon_store_u64x2_unaligned(p.add(16), r0_hi);
                p = p.add(stride);
                neon_store_u64x2_unaligned(p, r1_lo);
                neon_store_u64x2_unaligned(p.add(16), r1_hi);
                p = p.add(stride);
                neon_store_u64x2_unaligned(p, r2_lo);
                neon_store_u64x2_unaligned(p.add(16), r2_hi);
                p = p.add(stride);
                neon_store_u64x2_unaligned(p, r3_lo);
                neon_store_u64x2_unaligned(p.add(16), r3_hi);
                p = p.add(stride);

                s0 = s0.add(4);
                s1 = s1.add(4);
                s2_ptr = s2_ptr.add(4);
                s3_ptr = s3_ptr.add(4);
            }
        }
        for _ in 0..(count & 3) {
            // SAFETY: forwarded to the caller.
            unsafe {
                let row = p as *mut u64;
                row.write_unaligned(s0.read());
                row.add(1).write_unaligned(s1.read());
                row.add(2).write_unaligned(s2_ptr.read());
                row.add(3).write_unaligned(s3_ptr.read());
                p = p.add(stride);
                s0 = s0.add(1);
                s1 = s1.add(1);
                s2_ptr = s2_ptr.add(1);
                s3_ptr = s3_ptr.add(1);
            }
        }
    }

    #[inline(always)]
    unsafe fn gather_4x8_rows(self, rows: &[u64], offset: usize, dst: [*mut u64; 4]) {
        // SAFETY: forwarded to the caller, in both arms.
        unsafe {
            if offset == 0 {
                neon_gather_4x8_rows::<false>(rows, 0, dst);
            } else {
                neon_gather_4x8_rows::<true>(rows, offset, dst);
            }
        }
    }

    #[inline(always)]
    unsafe fn scatter_4x8_rows(self, src: [*const u64; 4], rows: &[u64], offset: usize) {
        // SAFETY: forwarded to the caller, in both arms.
        unsafe {
            if offset == 0 {
                neon_scatter_4x8_rows::<false>(src, rows, 0);
            } else {
                neon_scatter_4x8_rows::<true>(src, rows, offset);
            }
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
            let mut i = 0usize;
            if !*has_seen_sentinel {
                if !is_non_decreasing_i64_scalar(&values[..1], sentinel, prev, has_seen_sentinel) {
                    return false;
                }
                i = 1;
                if !*has_seen_sentinel {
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
                                break;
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
                    if !*has_seen_sentinel {
                        *prev = Some(last);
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
                let v0 = vld1q_s64(values.as_ptr().add(i));
                let v1 = vld1q_s64(values.as_ptr().add(i + 2));
                let all_sent = vandq_u64(vceqq_s64(v0, sent_v), vceqq_s64(v1, sent_v));
                if vminvq_u32(vreinterpretq_u32_u64(all_sent)) != u32::MAX {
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
        // SAFETY: NEON and `stnp` are baseline on AArch64; `src` holds 64 readable bytes and
        // `dst` is 64-byte aligned with 64 writable bytes disjoint from `src`.
        unsafe {
            let v0 = vld1q_u8(src);
            let v1 = vld1q_u8(src.add(16));
            let v2 = vld1q_u8(src.add(32));
            let v3 = vld1q_u8(src.add(48));
            std::arch::asm!(
                "stnp {v0:q}, {v1:q}, [{dst}]",
                "stnp {v2:q}, {v3:q}, [{dst}, #32]",
                v0 = in(vreg) v0,
                v1 = in(vreg) v1,
                v2 = in(vreg) v2,
                v3 = in(vreg) v3,
                dst = in(reg) dst,
                options(nostack, preserves_flags),
            );
        }
    }

    #[inline(always)]
    fn stream_fence(self) {
        // SAFETY: `dmb ish` is baseline on AArch64 and provides full inner-shareable load/store
        // ordering after non-temporal `stnp` writes.
        unsafe {
            std::arch::asm!("dmb ish", options(nostack, preserves_flags));
        }
    }
}

/// Looks up 64 bitset probes from `(byte_idx, bit_idx)` pairs against a 128-byte register-resident
/// table (`<= 1024` bits) using `vqtbl1q_u8` (`<= 128b`), `vqtbl2q_u8` (`<= 256b`), `vqtbl4q_u8`
/// (`<= 512b`), or dual `vqtbl4q_u8` + `vorrq_u8` (`<= 1024b`), with zero memory loads per row.
///
/// # Safety
/// `tp` points to 128 readable bytes.
#[inline(always)]
unsafe fn neon_lookup_bitset_64(
    tp: *const u8,
    word_count: usize,
    b: [uint8x16_t; 4],
    k: [uint8x16_t; 4],
    bit_lut: uint8x16_t,
    weights: uint8x16_t,
) -> u64 {
    // SAFETY: `tp` holds 128 bytes and NEON is baseline on aarch64.
    unsafe {
        if word_count <= 2 {
            let tbl1 = vld1q_u8(tp);
            let p0 = vandq_u8(
                vtstq_u8(vqtbl1q_u8(tbl1, b[0]), vqtbl1q_u8(bit_lut, k[0])),
                weights,
            );
            let p1 = vandq_u8(
                vtstq_u8(vqtbl1q_u8(tbl1, b[1]), vqtbl1q_u8(bit_lut, k[1])),
                weights,
            );
            let p2 = vandq_u8(
                vtstq_u8(vqtbl1q_u8(tbl1, b[2]), vqtbl1q_u8(bit_lut, k[2])),
                weights,
            );
            let p3 = vandq_u8(
                vtstq_u8(vqtbl1q_u8(tbl1, b[3]), vqtbl1q_u8(bit_lut, k[3])),
                weights,
            );
            pack_neon_64(p0, p1, p2, p3)
        } else if word_count <= 4 {
            let tbl2 = uint8x16x2_t(vld1q_u8(tp), vld1q_u8(tp.add(16)));
            let p0 = vandq_u8(
                vtstq_u8(vqtbl2q_u8(tbl2, b[0]), vqtbl1q_u8(bit_lut, k[0])),
                weights,
            );
            let p1 = vandq_u8(
                vtstq_u8(vqtbl2q_u8(tbl2, b[1]), vqtbl1q_u8(bit_lut, k[1])),
                weights,
            );
            let p2 = vandq_u8(
                vtstq_u8(vqtbl2q_u8(tbl2, b[2]), vqtbl1q_u8(bit_lut, k[2])),
                weights,
            );
            let p3 = vandq_u8(
                vtstq_u8(vqtbl2q_u8(tbl2, b[3]), vqtbl1q_u8(bit_lut, k[3])),
                weights,
            );
            pack_neon_64(p0, p1, p2, p3)
        } else if word_count <= 8 {
            let tbl4 = uint8x16x4_t(
                vld1q_u8(tp),
                vld1q_u8(tp.add(16)),
                vld1q_u8(tp.add(32)),
                vld1q_u8(tp.add(48)),
            );
            let p0 = vandq_u8(
                vtstq_u8(vqtbl4q_u8(tbl4, b[0]), vqtbl1q_u8(bit_lut, k[0])),
                weights,
            );
            let p1 = vandq_u8(
                vtstq_u8(vqtbl4q_u8(tbl4, b[1]), vqtbl1q_u8(bit_lut, k[1])),
                weights,
            );
            let p2 = vandq_u8(
                vtstq_u8(vqtbl4q_u8(tbl4, b[2]), vqtbl1q_u8(bit_lut, k[2])),
                weights,
            );
            let p3 = vandq_u8(
                vtstq_u8(vqtbl4q_u8(tbl4, b[3]), vqtbl1q_u8(bit_lut, k[3])),
                weights,
            );
            pack_neon_64(p0, p1, p2, p3)
        } else {
            // Up to 1,024 bits (128 bytes): `vqtbl4q_u8` zeroes out-of-range lanes (`>= 64`),
            // so `tbl_lo(b) | tbl_hi(b - 64)` selects the exact byte in 0..128 branch-free.
            let tbl_lo = uint8x16x4_t(
                vld1q_u8(tp),
                vld1q_u8(tp.add(16)),
                vld1q_u8(tp.add(32)),
                vld1q_u8(tp.add(48)),
            );
            let tbl_hi = uint8x16x4_t(
                vld1q_u8(tp.add(64)),
                vld1q_u8(tp.add(80)),
                vld1q_u8(tp.add(96)),
                vld1q_u8(tp.add(112)),
            );
            let v64 = vdupq_n_u8(64);
            let byte0 = vorrq_u8(
                vqtbl4q_u8(tbl_lo, b[0]),
                vqtbl4q_u8(tbl_hi, vsubq_u8(b[0], v64)),
            );
            let byte1 = vorrq_u8(
                vqtbl4q_u8(tbl_lo, b[1]),
                vqtbl4q_u8(tbl_hi, vsubq_u8(b[1], v64)),
            );
            let byte2 = vorrq_u8(
                vqtbl4q_u8(tbl_lo, b[2]),
                vqtbl4q_u8(tbl_hi, vsubq_u8(b[2], v64)),
            );
            let byte3 = vorrq_u8(
                vqtbl4q_u8(tbl_lo, b[3]),
                vqtbl4q_u8(tbl_hi, vsubq_u8(b[3], v64)),
            );
            let p0 = vandq_u8(vtstq_u8(byte0, vqtbl1q_u8(bit_lut, k[0])), weights);
            let p1 = vandq_u8(vtstq_u8(byte1, vqtbl1q_u8(bit_lut, k[1])), weights);
            let p2 = vandq_u8(vtstq_u8(byte2, vqtbl1q_u8(bit_lut, k[2])), weights);
            let p3 = vandq_u8(vtstq_u8(byte3, vqtbl1q_u8(bit_lut, k[3])), weights);
            pack_neon_64(p0, p1, p2, p3)
        }
    }
}

/// Packs four 16-lane weighted NEON byte masks (weights from [`BIT_WEIGHTS`]) into one `u64`.
#[inline(always)]
unsafe fn pack_neon_64(p0: uint8x16_t, p1: uint8x16_t, p2: uint8x16_t, p3: uint8x16_t) -> u64 {
    // SAFETY: register-only NEON pairwise additions.
    unsafe {
        let p01 = vpaddq_u8(p0, p1);
        let p23 = vpaddq_u8(p2, p3);
        let q = vpaddq_u8(p01, p23);
        let r = vpaddq_u8(q, q);
        vgetq_lane_u64::<0>(vreinterpretq_u64_u8(r))
    }
}

/// Loads 16 bytes with 1-byte alignment into a NEON `uint64x2_t` register.
///
/// # Safety
/// `ptr` must point to 16 readable bytes.
#[inline(always)]
unsafe fn neon_load_u64x2_unaligned(ptr: *const u8) -> uint64x2_t {
    // SAFETY: `vld1q_u8` requires only 1-byte alignment; caller guarantees 16 readable bytes.
    unsafe { vreinterpretq_u64_u8(vld1q_u8(ptr)) }
}

/// Stores a NEON `uint64x2_t` register as 16 bytes with 1-byte alignment.
///
/// # Safety
/// `ptr` must point to 16 writable bytes.
#[inline(always)]
unsafe fn neon_store_u64x2_unaligned(ptr: *mut u8, val: uint64x2_t) {
    // SAFETY: `vst1q_u8` requires only 1-byte alignment; caller guarantees 16 writable bytes.
    unsafe { vst1q_u8(ptr, vreinterpretq_u8_u64(val)) }
}

/// NEON 4x4 8-byte matrix gather directly from row pointers `rows` (with compile-time `offset == 0`
/// specialization to eliminate 4 pointer additions per 4 rows when fields start at offset 0).
///
/// # Safety
/// Every address in `rows` has 32 readable bytes at `offset`, and each `dst[c]` has `rows.len()`
/// writable `u64` slots disjoint from `rows`.
#[inline(always)]
unsafe fn neon_gather_4x8_rows<const HAS_OFFSET: bool>(
    rows: &[u64],
    offset: usize,
    dst: [*mut u64; 4],
) {
    let count = rows.len();
    let chunks = count / 4;
    let mut rp = rows.as_ptr();
    let [mut d0, mut d1, mut d2, mut d3] = dst;
    for _ in 0..chunks {
        // SAFETY: `chunks * 4 <= count` guarantees 4 readable row addresses (32 bytes each,
        // loaded via 1-byte-aligned byte vectors) and 4 writable `u64`s per column.
        unsafe {
            let mut a0 = rp.read() as usize;
            let mut a1 = rp.add(1).read() as usize;
            let mut a2 = rp.add(2).read() as usize;
            let mut a3 = rp.add(3).read() as usize;
            rp = rp.add(4);
            if HAS_OFFSET {
                a0 += offset;
                a1 += offset;
                a2 += offset;
                a3 += offset;
            }
            let p0 = a0 as *const u8;
            let p1 = a1 as *const u8;
            let p2 = a2 as *const u8;
            let p3 = a3 as *const u8;

            let r0_lo = neon_load_u64x2_unaligned(p0);
            let r0_hi = neon_load_u64x2_unaligned(p0.add(16));
            let r1_lo = neon_load_u64x2_unaligned(p1);
            let r1_hi = neon_load_u64x2_unaligned(p1.add(16));
            let r2_lo = neon_load_u64x2_unaligned(p2);
            let r2_hi = neon_load_u64x2_unaligned(p2.add(16));
            let r3_lo = neon_load_u64x2_unaligned(p3);
            let r3_hi = neon_load_u64x2_unaligned(p3.add(16));

            let c0_lo = vtrn1q_u64(r0_lo, r1_lo);
            let c1_lo = vtrn2q_u64(r0_lo, r1_lo);
            let c0_hi = vtrn1q_u64(r2_lo, r3_lo);
            let c1_hi = vtrn2q_u64(r2_lo, r3_lo);
            let c2_lo = vtrn1q_u64(r0_hi, r1_hi);
            let c3_lo = vtrn2q_u64(r0_hi, r1_hi);
            let c2_hi = vtrn1q_u64(r2_hi, r3_hi);
            let c3_hi = vtrn2q_u64(r2_hi, r3_hi);

            neon_store_u64x2_unaligned(d0.cast::<u8>(), c0_lo);
            neon_store_u64x2_unaligned(d0.add(2).cast::<u8>(), c0_hi);
            neon_store_u64x2_unaligned(d1.cast::<u8>(), c1_lo);
            neon_store_u64x2_unaligned(d1.add(2).cast::<u8>(), c1_hi);
            neon_store_u64x2_unaligned(d2.cast::<u8>(), c2_lo);
            neon_store_u64x2_unaligned(d2.add(2).cast::<u8>(), c2_hi);
            neon_store_u64x2_unaligned(d3.cast::<u8>(), c3_lo);
            neon_store_u64x2_unaligned(d3.add(2).cast::<u8>(), c3_hi);

            d0 = d0.add(4);
            d1 = d1.add(4);
            d2 = d2.add(4);
            d3 = d3.add(4);
        }
    }
    for _ in 0..(count & 3) {
        // SAFETY: forwarded to the caller.
        unsafe {
            let mut a = rp.read() as usize;
            rp = rp.add(1);
            if HAS_OFFSET {
                a += offset;
            }
            let row = a as *const u64;
            d0.write(row.read_unaligned());
            d1.write(row.add(1).read_unaligned());
            d2.write(row.add(2).read_unaligned());
            d3.write(row.add(3).read_unaligned());
            d0 = d0.add(1);
            d1 = d1.add(1);
            d2 = d2.add(1);
            d3 = d3.add(1);
        }
    }
}

/// NEON 4x4 8-byte matrix scatter directly to row pointers `rows` (with compile-time `offset == 0`
/// specialization).
///
/// # Safety
/// Each `src[c]` has `rows.len()` readable `u64`s, and every address in `rows` has 32 writable
/// bytes at `offset` disjoint from `src` and `rows`.
#[inline(always)]
unsafe fn neon_scatter_4x8_rows<const HAS_OFFSET: bool>(
    src: [*const u64; 4],
    rows: &[u64],
    offset: usize,
) {
    let count = rows.len();
    let chunks = count / 4;
    let mut rp = rows.as_ptr();
    let [mut s0, mut s1, mut s2, mut s3] = src;
    for _ in 0..chunks {
        // SAFETY: `chunks * 4 <= count` guarantees 4 readable `u64`s per column and 4 writable
        // rows (stored via 1-byte-aligned byte vectors).
        unsafe {
            let c0_lo = neon_load_u64x2_unaligned(s0.cast::<u8>());
            let c0_hi = neon_load_u64x2_unaligned(s0.add(2).cast::<u8>());
            let c1_lo = neon_load_u64x2_unaligned(s1.cast::<u8>());
            let c1_hi = neon_load_u64x2_unaligned(s1.add(2).cast::<u8>());
            let c2_lo = neon_load_u64x2_unaligned(s2.cast::<u8>());
            let c2_hi = neon_load_u64x2_unaligned(s2.add(2).cast::<u8>());
            let c3_lo = neon_load_u64x2_unaligned(s3.cast::<u8>());
            let c3_hi = neon_load_u64x2_unaligned(s3.add(2).cast::<u8>());

            let r0_lo = vtrn1q_u64(c0_lo, c1_lo);
            let r1_lo = vtrn2q_u64(c0_lo, c1_lo);
            let r2_lo = vtrn1q_u64(c0_hi, c1_hi);
            let r3_lo = vtrn2q_u64(c0_hi, c1_hi);
            let r0_hi = vtrn1q_u64(c2_lo, c3_lo);
            let r1_hi = vtrn2q_u64(c2_lo, c3_lo);
            let r2_hi = vtrn1q_u64(c2_hi, c3_hi);
            let r3_hi = vtrn2q_u64(c2_hi, c3_hi);

            let mut a0 = rp.read() as usize;
            let mut a1 = rp.add(1).read() as usize;
            let mut a2 = rp.add(2).read() as usize;
            let mut a3 = rp.add(3).read() as usize;
            rp = rp.add(4);
            if HAS_OFFSET {
                a0 += offset;
                a1 += offset;
                a2 += offset;
                a3 += offset;
            }
            let p0 = a0 as *mut u8;
            let p1 = a1 as *mut u8;
            let p2 = a2 as *mut u8;
            let p3 = a3 as *mut u8;

            neon_store_u64x2_unaligned(p0, r0_lo);
            neon_store_u64x2_unaligned(p0.add(16), r0_hi);
            neon_store_u64x2_unaligned(p1, r1_lo);
            neon_store_u64x2_unaligned(p1.add(16), r1_hi);
            neon_store_u64x2_unaligned(p2, r2_lo);
            neon_store_u64x2_unaligned(p2.add(16), r2_hi);
            neon_store_u64x2_unaligned(p3, r3_lo);
            neon_store_u64x2_unaligned(p3.add(16), r3_hi);

            s0 = s0.add(4);
            s1 = s1.add(4);
            s2 = s2.add(4);
            s3 = s3.add(4);
        }
    }
    for _ in 0..(count & 3) {
        // SAFETY: forwarded to the caller.
        unsafe {
            let mut a = rp.read() as usize;
            rp = rp.add(1);
            if HAS_OFFSET {
                a += offset;
            }
            let row = a as *mut u64;
            row.write_unaligned(s0.read());
            row.add(1).write_unaligned(s1.read());
            row.add(2).write_unaligned(s2.read());
            row.add(3).write_unaligned(s3.read());
            s0 = s0.add(1);
            s1 = s1.add(1);
            s2 = s2.add(1);
            s3 = s3.add(1);
        }
    }
}

/// Lookup table mapping bit index `0..=7` to single-bit mask `1 << i` for NEON `vqtbl1q_u8`.
static BIT_LUT_8: [u8; 16] = [1, 2, 4, 8, 16, 32, 64, 128, 0, 0, 0, 0, 0, 0, 0, 0];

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
