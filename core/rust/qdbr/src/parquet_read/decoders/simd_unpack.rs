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

//! Shared SIMD bit-unpacker for Parquet `RLE_DICTIONARY` and `DELTA_BINARY_PACKED`.
//!
//! Dispatches through [`crate::kernel::simd`] so narrow (`1..=7` bits -> `[u8; 64]`),
//! byte-aligned (`8` bits), halfword-aligned (`16` bits), and wide (`9..=25` bits ->
//! `[u32; 32]`) streams execute in vector registers on NEON, AVX2, and AVX-512 with
//! optional in-register `reduce_max` bounds checking and zero-UB tail masking.
//! Widths `26..=32` and tiers without byte shuffle (SSE2, Scalar) unpack through
//! [`crate::parquet_read::decoders::unpack::unpack32`] plus SIMD `reduce_max`.

use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::parquet::error::{fmt_err, ParquetError, ParquetResult};
use crate::parquet_read::column_sink::Values;
use crate::parquet_read::decoders::unpack::unpack32;
use crate::parquet_read::page::ValuePosition;
use parquet2::encoding::hybrid_rle::{Decoder, HybridEncoded};
use parquet2::encoding::uleb128;
use std::simd::cmp::SimdOrd;
use std::simd::num::SimdUint;
use std::simd::{simd_swizzle, u16x16, u16x32, u32x16, u8x32, u8x64, ToBytes};

/// Number of indices unpacked per step for narrow bit widths (`1..=8`).
pub(crate) const NARROW_STEP: usize = 64;
/// Number of indices unpacked per step for wide bit widths (`9..=32`).
pub(crate) const WIDE_STEP: usize = 32;

/// Tail scratch buffer size for narrow widths (`1..=7`): `6 * 7 + 16 = 58 <= 64`.
const NARROW_TAIL_BYTES: usize = 64;
/// Tail scratch buffer size for 32-element narrow unpack (`1..=7`): `2 * 7 + 16 = 30 <= 32`.
const NARROW32_TAIL_BYTES: usize = 32;
/// Tail scratch buffer size for wide shuffled widths (`9..=25`): `2 * 25 + 37 + 16 = 103 <= 104`.
const WIDE_TAIL_BYTES: usize = 104;
/// Tail scratch buffer size for scalar-unpacked widths (`26..=32`): `4 * 32 = 128`.
const SCALAR_TAIL_BYTES: usize = 128;

/// Byte-shuffle abstraction enabling [`NarrowPlan`] and [`WidePlan`] to run both
/// through [`crate::kernel::simd::dispatch`] and inside dedicated `#[target_feature]`
/// loops (such as `DELTA_BINARY_PACKED` prefix sums).
pub(crate) trait LaneShuffle: Copy {
    const HAS_SHUFFLE: bool;
    fn shuffle_32(self, tables: u8x32, indexes: u8x32) -> u8x32;
    fn shuffle_64(self, tables: u8x64, indexes: u8x64) -> u8x64;
}

impl<S: Simd> LaneShuffle for S {
    const HAS_SHUFFLE: bool = S::HAS_SHUFFLE;

    #[inline(always)]
    fn shuffle_32(self, tables: u8x32, indexes: u8x32) -> u8x32 {
        // `shuffle_lanes` executes a single 256-bit `vpshufb ymm` on AVX2 (with the dead
        // upper half eliminated), a single `vpshufb zmm` on AVX-512, and two `tbl` on NEON.
        self.shuffle_lanes(tables.resize::<64>(0), indexes.resize::<64>(0))
            .resize::<32>(0)
    }

    #[inline(always)]
    fn shuffle_64(self, tables: u8x64, indexes: u8x64) -> u8x64 {
        self.shuffle_lanes(tables, indexes)
    }
}

/// Precomputed SIMD unpacking plan for narrow bit widths `1..=7`.
///
/// Unpacks 64 indices per step into `u8x64` (4 lanes of 16 indices). Each lane's
/// 16 indices lie within at most 16 bytes; two byte shuffles separate even and
/// odd indices into `u16` lanes, per-lane `u16` multiplications align bit positions,
/// and a uniform right shift / mask merges both into `u8x64`.
#[derive(Copy, Clone)]
pub(crate) struct NarrowPlan {
    width: usize,
    /// Packed bytes consumed by one 64-index step (`8 * width`).
    pub(crate) step_bytes: usize,
    /// Minimum readable bytes required for a direct 4x16 load (`6 * width + 16`).
    pub(crate) min_load_bytes: usize,
    /// Minimum readable bytes required for a direct 2x16 (32-index) load (`2 * width + 16`).
    pub(crate) min_load_bytes_32: usize,
    /// Byte offsets for the 4 lanes of 16 indices: `[0, 2w, 4w, 6w]`.
    starts: [usize; 4],
    even_bytes: u8x64,
    even_factors: u16x32,
    odd_bytes: u8x64,
    odd_factors: u16x32,
    /// Uniform right shift (`16 - width`) placing even indices in the low byte of each `u16`.
    shift: u16,
    /// Mask isolating odd indices in the high byte of each `u16`.
    odd_mask: u16,
}

static NARROW_PLANS: [NarrowPlan; 7] = [
    NarrowPlan::new(1),
    NarrowPlan::new(2),
    NarrowPlan::new(3),
    NarrowPlan::new(4),
    NarrowPlan::new(5),
    NarrowPlan::new(6),
    NarrowPlan::new(7),
];

impl NarrowPlan {
    /// Returns the precomputed plan for narrow bit width `width` (`1..=7`) in O(1).
    #[inline(always)]
    pub(crate) fn for_width(width: usize) -> &'static Self {
        debug_assert!((1..=7).contains(&width));
        &NARROW_PLANS[width - 1]
    }

    pub(crate) const fn new(width: usize) -> Self {
        assert!(width >= 1 && width <= 7);
        let mut even_b = [0u8; 64];
        let mut odd_b = [0u8; 64];
        let mut at = 0usize;
        while at < 64 {
            let word = at / 2;
            let even_bit = (word % 8 * 2) * width;
            let e_idx = even_bit / 8 + at % 2;
            even_b[at] = if e_idx < 15 { e_idx as u8 } else { 15 };
            let odd_bit = (word % 8 * 2 + 1) * width;
            let o_idx = odd_bit / 8 + at % 2;
            odd_b[at] = if o_idx < 15 { o_idx as u8 } else { 15 };
            at += 1;
        }
        let mut even_f = [0u16; 32];
        let mut odd_f = [0u16; 32];
        let mut word = 0usize;
        while word < 32 {
            let even_bit = (word % 8 * 2) * width;
            even_f[word] = 1u16 << (16 - width - even_bit % 8);
            let odd_bit = (word % 8 * 2 + 1) * width;
            odd_f[word] = 1u16 << (8 - odd_bit % 8);
            word += 1;
        }
        let mask_u16 = ((1u16 << width) - 1) << 8;

        Self {
            width,
            step_bytes: 8 * width,
            min_load_bytes: 6 * width + 16,
            min_load_bytes_32: 2 * width + 16,
            starts: [0, 2 * width, 4 * width, 6 * width],
            even_bytes: u8x64::from_array(even_b),
            even_factors: u16x32::from_array(even_f),
            odd_bytes: u8x64::from_array(odd_b),
            odd_factors: u16x32::from_array(odd_f),
            shift: (16 - width) as u16,
            odd_mask: mask_u16,
        }
    }

    /// Unpacks 64 indices from `ptr` into `u8x64`.
    ///
    /// # Safety
    /// `ptr` must be readable for at least `self.min_load_bytes` bytes (and at least
    /// `self.step_bytes` bytes when `!S::HAS_SHUFFLE`).
    #[inline(always)]
    pub(crate) unsafe fn unpack_64_raw<S: LaneShuffle>(&self, simd: S, ptr: *const u8) -> u8x64 {
        if S::HAS_SHUFFLE {
            // SAFETY: caller guarantees `ptr` is readable for `min_load_bytes`.
            let packed = unsafe { load_4x16(ptr, self.starts) };
            let even = u16x32::from_le_bytes(simd.shuffle_64(packed, self.even_bytes));
            let odd = u16x32::from_le_bytes(simd.shuffle_64(packed, self.odd_bytes));
            let even = (even * self.even_factors) >> u16x32::splat(self.shift);
            let odd = (odd * self.odd_factors) & u16x32::splat(self.odd_mask);
            (even | odd).to_le_bytes()
        } else {
            // SAFETY: caller guarantees `ptr` is readable for `step_bytes = 8 * width`.
            let half = 4 * self.width;
            let src0 = unsafe { std::slice::from_raw_parts(ptr, half) };
            let src1 = unsafe { std::slice::from_raw_parts(ptr.add(half), half) };
            let mut tmp0 = [0u32; 32];
            let mut tmp1 = [0u32; 32];
            unpack32(src0, tmp0.as_mut_ptr(), self.width);
            unpack32(src1, tmp1.as_mut_ptr(), self.width);
            let mut out = [0u8; 64];
            for i in 0..32 {
                out[i] = tmp0[i] as u8;
                out[32 + i] = tmp1[i] as u8;
            }
            u8x64::from_array(out)
        }
    }

    /// Unpacks 32 narrow indices (`1..=7` bits) into `u8x32` (used by `DELTA_BINARY_PACKED`).
    ///
    /// # Safety
    /// `ptr` must be readable for at least `self.min_load_bytes_32` bytes (and `4 * width` bytes).
    #[inline(always)]
    pub(crate) unsafe fn unpack_32_raw<S: LaneShuffle>(&self, simd: S, ptr: *const u8) -> u8x32 {
        if S::HAS_SHUFFLE {
            const LO_32: [usize; 32] = [
                0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
                23, 24, 25, 26, 27, 28, 29, 30, 31,
            ];
            const LO_16: [usize; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
            // SAFETY: caller guarantees `ptr` is readable for `2 * width + 16`.
            let packed = unsafe { load_2x16(ptr, self.starts[1]) };
            let even_bytes_32 = simd_swizzle!(self.even_bytes, LO_32);
            let odd_bytes_32 = simd_swizzle!(self.odd_bytes, LO_32);
            let even_factors_16 = simd_swizzle!(self.even_factors, LO_16);
            let odd_factors_16 = simd_swizzle!(self.odd_factors, LO_16);
            let even = u16x16::from_le_bytes(simd.shuffle_32(packed, even_bytes_32));
            let odd = u16x16::from_le_bytes(simd.shuffle_32(packed, odd_bytes_32));
            let even = (even * even_factors_16) >> u16x16::splat(self.shift);
            let odd = (odd * odd_factors_16) & u16x16::splat(self.odd_mask);
            (even | odd).to_le_bytes()
        } else {
            // SAFETY: caller guarantees `ptr` is readable for `4 * width`.
            let src = unsafe { std::slice::from_raw_parts(ptr, 4 * self.width) };
            let mut tmp = [0u32; 32];
            unpack32(src, tmp.as_mut_ptr(), self.width);
            let mut out = [0u8; 32];
            for i in 0..32 {
                out[i] = tmp[i] as u8;
            }
            u8x32::from_array(out)
        }
    }

    /// Unpacks 32 narrow indices safely from `packed` (handling short buffers via a zeroed stack
    /// tail without reading past `packed.len()`).
    #[inline(always)]
    pub(crate) fn unpack_32_safe<S: LaneShuffle>(&self, simd: S, packed: &[u8]) -> u8x32 {
        if packed.len() >= self.min_load_bytes_32 {
            // SAFETY: `packed.len() >= min_load_bytes_32 >= 4 * width`.
            unsafe { self.unpack_32_raw(simd, packed.as_ptr()) }
        } else {
            let tail = copy_masked_tail::<NARROW32_TAIL_BYTES>(packed, 32, self.width);
            // SAFETY: `NARROW32_TAIL_BYTES == 32 >= min_load_bytes_32` for `width <= 7`.
            unsafe { self.unpack_32_raw(simd, tail.as_ptr()) }
        }
    }

    /// Unpacks `rem` (`<= 64`) indices with tail bit masking so trailing garbage bits unpack to 0.
    #[inline(always)]
    pub(crate) fn unpack_tail<S: LaneShuffle>(&self, simd: S, packed: &[u8], rem: usize) -> u8x64 {
        debug_assert!(rem <= NARROW_STEP);
        let tail = copy_masked_tail::<NARROW_TAIL_BYTES>(packed, rem, self.width);
        // SAFETY: `NARROW_TAIL_BYTES == 64 >= min_load_bytes` and `>= step_bytes` for `width <= 7`.
        unsafe { self.unpack_64_raw(simd, tail.as_ptr()) }
    }
}

/// Precomputed SIMD unpacking plan for wide bit widths `9..=25`.
///
/// Unpacks 32 indices per step into two `u32x16` vectors. Each 16-index half uses
/// 4 lanes of 4 indices; each lane starts at bit offset 0 or 4, so every value up
/// to 25 bits fits inside 4 bytes (`7 + 25 = 32`).
#[derive(Copy, Clone)]
pub(crate) struct WidePlan {
    width: usize,
    /// Packed bytes for 16 indices (`2 * width`).
    half_bytes: usize,
    /// Packed bytes consumed by one 32-index step (`4 * width`).
    pub(crate) step_bytes: usize,
    /// Minimum readable bytes required for a direct 32-index unpack (`2 * width + (3 * width)/2 + 16`).
    pub(crate) min_load_bytes: usize,
    /// Byte offsets for the 4 lanes of a 16-index half: `[0, 4w/8, 8w/8, 12w/8]`.
    starts: [usize; 4],
    bytes: u8x64,
    shifts: u32x16,
    mask: u32,
}

static WIDE_PLANS: [WidePlan; 17] = [
    WidePlan::new(9),
    WidePlan::new(10),
    WidePlan::new(11),
    WidePlan::new(12),
    WidePlan::new(13),
    WidePlan::new(14),
    WidePlan::new(15),
    WidePlan::new(16),
    WidePlan::new(17),
    WidePlan::new(18),
    WidePlan::new(19),
    WidePlan::new(20),
    WidePlan::new(21),
    WidePlan::new(22),
    WidePlan::new(23),
    WidePlan::new(24),
    WidePlan::new(25),
];

impl WidePlan {
    /// Returns the precomputed plan for wide bit width `width` (`9..=25`) in O(1).
    #[inline(always)]
    pub(crate) fn for_width(width: usize) -> &'static Self {
        debug_assert!((9..=25).contains(&width));
        &WIDE_PLANS[width - 9]
    }

    pub(crate) const fn new(width: usize) -> Self {
        assert!(width >= 9 && width <= 25);
        let starts = [0, 4 * width / 8, 8 * width / 8, 12 * width / 8];
        let mut bytes_arr = [0u8; 64];
        let mut at = 0usize;
        while at < 64 {
            let elem = at / 4;
            let bit = (elem / 4 * 4 * width) % 8 + (elem % 4) * width;
            let idx = bit / 8 + at % 4;
            bytes_arr[at] = if idx < 15 { idx as u8 } else { 15 };
            at += 1;
        }
        let mut shifts_arr = [0u32; 16];
        let mut elem = 0usize;
        while elem < 16 {
            let bit = (elem / 4 * 4 * width) % 8 + (elem % 4) * width;
            shifts_arr[elem] = (bit % 8) as u32;
            elem += 1;
        }
        let mask = ((1u64 << width) - 1) as u32;
        let half_bytes = 2 * width;
        Self {
            width,
            half_bytes,
            step_bytes: 4 * width,
            min_load_bytes: half_bytes + starts[3] + 16,
            starts,
            bytes: u8x64::from_array(bytes_arr),
            shifts: u32x16::from_array(shifts_arr),
            mask,
        }
    }

    /// Unpacks 32 indices from `ptr` into `(lo, hi)`.
    ///
    /// # Safety
    /// `ptr` must be readable for at least `self.min_load_bytes` bytes (and `self.step_bytes`).
    #[inline(always)]
    pub(crate) unsafe fn unpack_32_raw<S: LaneShuffle>(
        &self,
        simd: S,
        ptr: *const u8,
    ) -> (u32x16, u32x16) {
        if S::HAS_SHUFFLE {
            let mask = u32x16::splat(self.mask);
            // SAFETY: caller guarantees `ptr` is readable for `half_bytes + starts[3] + 16`.
            let p0 = unsafe { load_4x16(ptr, self.starts) };
            let w0 = simd.shuffle_64(p0, self.bytes);
            let lo = (u32x16::from_le_bytes(w0) >> self.shifts) & mask;

            let p1 = unsafe { load_4x16(ptr.add(self.half_bytes), self.starts) };
            let w1 = simd.shuffle_64(p1, self.bytes);
            let hi = (u32x16::from_le_bytes(w1) >> self.shifts) & mask;

            (lo, hi)
        } else {
            // SAFETY: caller guarantees `ptr` is readable for `step_bytes = 4 * width`.
            let src = unsafe { std::slice::from_raw_parts(ptr, self.step_bytes) };
            let mut out = [0u32; WIDE_STEP];
            unpack32(src, out.as_mut_ptr(), self.width);
            (
                u32x16::from_slice(&out[..16]),
                u32x16::from_slice(&out[16..]),
            )
        }
    }

    /// Unpacks `rem` (`<= 32`) indices with tail bit masking so trailing garbage bits unpack to 0.
    #[inline(always)]
    pub(crate) fn unpack_tail<S: LaneShuffle>(
        &self,
        simd: S,
        packed: &[u8],
        rem: usize,
    ) -> (u32x16, u32x16) {
        debug_assert!(rem <= WIDE_STEP);
        let tail = copy_masked_tail::<WIDE_TAIL_BYTES>(packed, rem, self.width);
        // SAFETY: `WIDE_TAIL_BYTES == 104 >= min_load_bytes` and `>= step_bytes` for `width <= 25`.
        unsafe { self.unpack_32_raw(simd, tail.as_ptr()) }
    }

    /// Unpacks 32 indices safely from `packed` (handling short buffers without reading OOB).
    #[inline(always)]
    pub(crate) fn unpack_32_safe<S: LaneShuffle>(
        &self,
        simd: S,
        packed: &[u8],
    ) -> (u32x16, u32x16) {
        if packed.len() >= self.min_load_bytes {
            // SAFETY: `packed.len() >= min_load_bytes >= step_bytes`.
            unsafe { self.unpack_32_raw(simd, packed.as_ptr()) }
        } else {
            self.unpack_tail(simd, packed, WIDE_STEP)
        }
    }
}

/// Unified unpacking plan covering all valid Parquet dictionary index bit widths `0..=32`.
#[derive(Copy, Clone)]
pub(crate) enum BitUnpackPlan {
    /// Bit width 0: all indices are 0.
    Zero,
    /// Bit widths `1..=7`: 64 indices per step -> `[u8; 64]`.
    Narrow(&'static NarrowPlan),
    /// Bit width 8: direct byte slice, 64 indices per step.
    Byte8,
    /// Bit widths `9..=15` and `17..=25`: 32 indices per step -> `[u32; 32]`.
    Wide(&'static WidePlan),
    /// Bit width 16: direct little-endian `u16` slice, 32 indices per step.
    U16,
    /// Bit width 32: direct little-endian `u32` slice, 32 indices per step.
    U32,
    /// Bit widths `26..=31`: scalar `unpack32` + SIMD `reduce_max`, 32 indices per step.
    ScalarWide(usize),
}

/// Narrowed plan for single-pack 32-element wide unpacking (`9..=15`, `17..=32`).
#[derive(Copy, Clone)]
pub(crate) enum WidePackPlan {
    Wide(&'static WidePlan),
    U32,
    ScalarWide(usize),
}

impl BitUnpackPlan {
    pub(crate) fn try_new(num_bits: usize) -> ParquetResult<Self> {
        match num_bits {
            0 => Ok(Self::Zero),
            1..=7 => Ok(Self::Narrow(NarrowPlan::for_width(num_bits))),
            8 => Ok(Self::Byte8),
            16 => Ok(Self::U16),
            9..=25 => Ok(Self::Wide(WidePlan::for_width(num_bits))),
            26..=31 => Ok(Self::ScalarWide(num_bits)),
            32 => Ok(Self::U32),
            _ => Err(fmt_err!(
                Layout,
                "bitpacked bit width {} exceeds 32-bit target width",
                num_bits
            )),
        }
    }

    #[inline(always)]
    const fn into_wide_pack(self) -> WidePackPlan {
        match self {
            Self::Wide(p) => WidePackPlan::Wide(p),
            Self::U32 => WidePackPlan::U32,
            Self::ScalarWide(w) => WidePackPlan::ScalarWide(w),
            _ => unreachable!(),
        }
    }

    #[cfg(test)]
    #[inline(always)]
    pub(crate) const fn num_bits(&self) -> usize {
        match self {
            Self::Zero => 0,
            Self::Narrow(p) => p.width,
            Self::Byte8 => 8,
            Self::Wide(p) => p.width,
            Self::U16 => 16,
            Self::U32 => 32,
            Self::ScalarWide(w) => *w,
        }
    }
}

/// Receives unpacked dictionary index packs inside a single [`dispatch`] call.
///
/// Every method must be marked `#[inline(always)]` so it compiles inside the active
/// SIMD tier's `#[target_feature]` function with zero call overhead.
pub(crate) trait PackConsumer {
    /// Consumes a full 64-element pack of narrow (`1..=8` bit) indices.
    fn consume_u8_full<const CHECK_BOUNDS: bool>(
        &mut self,
        indices: &[u8; NARROW_STEP],
        max_idx: u32,
    ) -> ParquetResult<()>;

    /// Consumes a pack of `len` (`1..=64`, up to `NARROW_STEP`) narrow indices in `indices[..len]`.
    fn consume_u8_tail<const CHECK_BOUNDS: bool>(
        &mut self,
        indices: &[u8; NARROW_STEP],
        len: usize,
        max_idx: u32,
    ) -> ParquetResult<()>;

    /// Fast path for `num_bits == 8` when bounds are guaranteed (`dict_len >= 256`):
    /// gathers directly from the source byte slice with zero copying or `reduce_max`.
    fn consume_bytes_unchecked(&mut self, bytes: &[u8]);

    /// Consumes a full 32-element pack of 16-bit indices.
    fn consume_u16_full<const CHECK_BOUNDS: bool>(
        &mut self,
        indices: &[u16; WIDE_STEP],
        max_idx: u32,
    ) -> ParquetResult<()>;

    /// Consumes a pack of `len` (`1..=32`, up to `WIDE_STEP`) 16-bit indices in `indices[..len]`.
    fn consume_u16_tail<const CHECK_BOUNDS: bool>(
        &mut self,
        indices: &[u16; WIDE_STEP],
        len: usize,
        max_idx: u32,
    ) -> ParquetResult<()>;

    /// Consumes a full 32-element pack of wide (`9..=32` bit) indices.
    fn consume_u32_full<const CHECK_BOUNDS: bool>(
        &mut self,
        indices: &[u32; WIDE_STEP],
        max_idx: u32,
    ) -> ParquetResult<()>;

    /// Consumes a pack of `len` (`1..=32`, up to `WIDE_STEP`) wide indices in `indices[..len]`.
    fn consume_u32_tail<const CHECK_BOUNDS: bool>(
        &mut self,
        indices: &[u32; WIDE_STEP],
        len: usize,
        max_idx: u32,
    ) -> ParquetResult<()>;
}

/// Streams `count` bit-packed indices from `packed` into `consumer` in a single
/// [`dispatch`] call, computing in-register SIMD `reduce_max` when `CHECK_BOUNDS` is true.
pub(crate) fn decode_bitpacked_stream<const CHECK_BOUNDS: bool, C: PackConsumer>(
    tier: Tier,
    plan: BitUnpackPlan,
    packed: &[u8],
    count: usize,
    consumer: &mut C,
) -> ParquetResult<()> {
    if count == 0 {
        return Ok(());
    }
    dispatch(
        tier,
        StreamTask::<CHECK_BOUNDS, C> { plan, packed, count, consumer },
    )
}

struct StreamTask<'a, 'b, const CHECK_BOUNDS: bool, C: PackConsumer> {
    plan: BitUnpackPlan,
    packed: &'a [u8],
    count: usize,
    consumer: &'b mut C,
}

impl<const CHECK_BOUNDS: bool, C: PackConsumer> SimdTask for StreamTask<'_, '_, CHECK_BOUNDS, C> {
    type Output = ParquetResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> ParquetResult<()> {
        let Self { plan, packed, count, consumer } = self;
        match plan {
            BitUnpackPlan::Zero => {
                let zeros = [0u8; NARROW_STEP];
                let mut rem = count;
                while rem > 0 {
                    let n = rem.min(NARROW_STEP);
                    consumer.consume_u8_tail::<CHECK_BOUNDS>(&zeros, n, 0)?;
                    rem -= n;
                }
                Ok(())
            }
            BitUnpackPlan::Narrow(p) => {
                let p = *p;
                let mut ptr = packed.as_ptr();
                let mut packed_rem = packed.len();
                let mut rem = count;

                while rem >= NARROW_STEP && packed_rem >= p.min_load_bytes {
                    // SAFETY: `packed_rem >= p.min_load_bytes >= p.step_bytes`.
                    let v = unsafe { p.unpack_64_raw(simd, ptr) };
                    let max_idx = if CHECK_BOUNDS {
                        v.reduce_max() as u32
                    } else {
                        0
                    };
                    let arr = v.to_array();
                    consumer.consume_u8_full::<CHECK_BOUNDS>(&arr, max_idx)?;
                    // SAFETY: `p.step_bytes <= p.min_load_bytes <= packed_rem`.
                    unsafe {
                        ptr = ptr.add(p.step_bytes);
                    }
                    packed_rem -= p.step_bytes;
                    rem -= NARROW_STEP;
                }

                while rem > 0 {
                    let n = rem.min(NARROW_STEP);
                    // SAFETY: `ptr` points to the remaining `packed_rem` bytes of `packed`.
                    let rest = unsafe { std::slice::from_raw_parts(ptr, packed_rem) };
                    let v = p.unpack_tail(simd, rest, n);
                    let max_idx = if CHECK_BOUNDS {
                        v.reduce_max() as u32
                    } else {
                        0
                    };
                    let arr = v.to_array();
                    consumer.consume_u8_tail::<CHECK_BOUNDS>(&arr, n, max_idx)?;
                    if n == NARROW_STEP {
                        let adv = p.step_bytes.min(packed_rem);
                        // SAFETY: `adv <= packed_rem`.
                        unsafe {
                            ptr = ptr.add(adv);
                        }
                        packed_rem -= adv;
                    }
                    rem -= n;
                }
                Ok(())
            }
            BitUnpackPlan::Byte8 => {
                let n_avail = count.min(packed.len());
                if !CHECK_BOUNDS {
                    consumer.consume_bytes_unchecked(&packed[..n_avail]);
                    if count > n_avail {
                        let zeros = [0u8; NARROW_STEP];
                        let mut rem = count - n_avail;
                        while rem > 0 {
                            let n = rem.min(NARROW_STEP);
                            consumer.consume_u8_tail::<false>(&zeros, n, 0)?;
                            rem -= n;
                        }
                    }
                    return Ok(());
                }
                let (chunks, _) = packed[..n_avail].as_chunks::<NARROW_STEP>();
                for chunk in chunks {
                    let max_idx = u8x64::from_array(*chunk).reduce_max() as u32;
                    consumer.consume_u8_full::<true>(chunk, max_idx)?;
                }
                let mut offset = chunks.len() * NARROW_STEP;
                let mut rem = count - offset;
                while rem > 0 {
                    let n = rem.min(NARROW_STEP);
                    let mut tail = [0u8; NARROW_STEP];
                    let avail = packed.len().saturating_sub(offset);
                    let copy = n.min(avail);
                    tail[..copy].copy_from_slice(&packed[offset..offset + copy]);
                    let max_idx = u8x64::from_array(tail).reduce_max() as u32;
                    consumer.consume_u8_tail::<true>(&tail, n, max_idx)?;
                    offset += copy;
                    rem -= n;
                }
                Ok(())
            }
            BitUnpackPlan::U16 => {
                const STEP_BYTES: usize = WIDE_STEP * 2;
                let direct_bytes = count.saturating_mul(2).min(packed.len());
                let (chunks, _) = packed[..direct_bytes].as_chunks::<STEP_BYTES>();
                for bytes in chunks {
                    let v = u16x32::from_le_bytes(u8x64::from_array(*bytes));
                    let max_idx = if CHECK_BOUNDS {
                        v.reduce_max() as u32
                    } else {
                        0
                    };
                    let arr = v.to_array();
                    consumer.consume_u16_full::<CHECK_BOUNDS>(&arr, max_idx)?;
                }
                let mut offset = chunks.len() * STEP_BYTES;
                let mut rem = count - chunks.len() * WIDE_STEP;
                while rem > 0 {
                    let n = rem.min(WIDE_STEP);
                    let mut tail = [0u8; STEP_BYTES];
                    let avail = packed.len().saturating_sub(offset);
                    let copy = (n * 2).min(avail);
                    tail[..copy].copy_from_slice(&packed[offset..offset + copy]);
                    let v = u16x32::from_le_bytes(u8x64::from_array(tail));
                    let max_idx = if CHECK_BOUNDS {
                        v.reduce_max() as u32
                    } else {
                        0
                    };
                    let arr = v.to_array();
                    consumer.consume_u16_tail::<CHECK_BOUNDS>(&arr, n, max_idx)?;
                    offset += copy;
                    rem -= n;
                }
                Ok(())
            }
            BitUnpackPlan::Wide(p) => {
                let p = *p;
                let mut buf = [0u32; WIDE_STEP];
                let mut ptr = packed.as_ptr();
                let mut packed_rem = packed.len();
                let mut rem = count;

                while rem >= WIDE_STEP && packed_rem >= p.min_load_bytes {
                    // SAFETY: `packed_rem >= p.min_load_bytes >= p.step_bytes`.
                    let (lo, hi) = unsafe { p.unpack_32_raw(simd, ptr) };
                    let max_idx = if CHECK_BOUNDS {
                        lo.simd_max(hi).reduce_max()
                    } else {
                        0
                    };
                    buf[..16].copy_from_slice(lo.as_array());
                    buf[16..].copy_from_slice(hi.as_array());
                    consumer.consume_u32_full::<CHECK_BOUNDS>(&buf, max_idx)?;
                    // SAFETY: `p.step_bytes <= p.min_load_bytes <= packed_rem`.
                    unsafe {
                        ptr = ptr.add(p.step_bytes);
                    }
                    packed_rem -= p.step_bytes;
                    rem -= WIDE_STEP;
                }

                while rem > 0 {
                    let n = rem.min(WIDE_STEP);
                    // SAFETY: `ptr` points to the remaining `packed_rem` bytes of `packed`.
                    let rest = unsafe { std::slice::from_raw_parts(ptr, packed_rem) };
                    let (lo, hi) = p.unpack_tail(simd, rest, n);
                    let max_idx = if CHECK_BOUNDS {
                        lo.simd_max(hi).reduce_max()
                    } else {
                        0
                    };
                    buf[..16].copy_from_slice(lo.as_array());
                    buf[16..].copy_from_slice(hi.as_array());
                    consumer.consume_u32_tail::<CHECK_BOUNDS>(&buf, n, max_idx)?;
                    if n == WIDE_STEP {
                        let adv = p.step_bytes.min(packed_rem);
                        // SAFETY: `adv <= packed_rem`.
                        unsafe {
                            ptr = ptr.add(adv);
                        }
                        packed_rem -= adv;
                    }
                    rem -= n;
                }
                Ok(())
            }
            BitUnpackPlan::U32 => {
                const STEP_BYTES: usize = WIDE_STEP * 4;
                let direct_bytes = count.saturating_mul(4).min(packed.len());
                let (chunks, _) = packed[..direct_bytes].as_chunks::<STEP_BYTES>();
                let mut buf = [0u32; WIDE_STEP];
                for bytes in chunks {
                    let (lo_bytes, hi_bytes) = bytes.split_at(64);
                    let lo = u32x16::from_le_bytes(u8x64::from_slice(lo_bytes));
                    let hi = u32x16::from_le_bytes(u8x64::from_slice(hi_bytes));
                    let max_idx = if CHECK_BOUNDS {
                        lo.simd_max(hi).reduce_max()
                    } else {
                        0
                    };
                    buf[..16].copy_from_slice(lo.as_array());
                    buf[16..].copy_from_slice(hi.as_array());
                    consumer.consume_u32_full::<CHECK_BOUNDS>(&buf, max_idx)?;
                }
                let mut offset = chunks.len() * STEP_BYTES;
                let mut rem = count - chunks.len() * WIDE_STEP;
                while rem > 0 {
                    let n = rem.min(WIDE_STEP);
                    let mut tail = [0u8; STEP_BYTES];
                    let avail = packed.len().saturating_sub(offset);
                    let copy = (n * 4).min(avail);
                    tail[..copy].copy_from_slice(&packed[offset..offset + copy]);
                    let (lo_bytes, hi_bytes) = tail.split_at(64);
                    let lo = u32x16::from_le_bytes(u8x64::from_slice(lo_bytes));
                    let hi = u32x16::from_le_bytes(u8x64::from_slice(hi_bytes));
                    let max_idx = if CHECK_BOUNDS {
                        lo.simd_max(hi).reduce_max()
                    } else {
                        0
                    };
                    buf[..16].copy_from_slice(lo.as_array());
                    buf[16..].copy_from_slice(hi.as_array());
                    consumer.consume_u32_tail::<CHECK_BOUNDS>(&buf, n, max_idx)?;
                    offset += copy;
                    rem -= n;
                }
                Ok(())
            }
            BitUnpackPlan::ScalarWide(width) => {
                let mut buf = [0u32; WIDE_STEP];
                let step_bytes = 4 * width;
                let mut offset = 0usize;
                let mut rem = count;

                while rem >= WIDE_STEP && offset + step_bytes <= packed.len() {
                    unpack32(
                        &packed[offset..offset + step_bytes],
                        buf.as_mut_ptr(),
                        width,
                    );
                    let max_idx = if CHECK_BOUNDS {
                        u32x16::from_slice(&buf[..16])
                            .simd_max(u32x16::from_slice(&buf[16..]))
                            .reduce_max()
                    } else {
                        0
                    };
                    consumer.consume_u32_full::<CHECK_BOUNDS>(&buf, max_idx)?;
                    offset += step_bytes;
                    rem -= WIDE_STEP;
                }

                while rem > 0 {
                    let n = rem.min(WIDE_STEP);
                    let rest = packed.get(offset..).unwrap_or_default();
                    let tail = copy_masked_tail::<SCALAR_TAIL_BYTES>(rest, n, width);
                    unpack32(&tail[..step_bytes], buf.as_mut_ptr(), width);
                    let max_idx = if CHECK_BOUNDS {
                        u32x16::from_slice(&buf[..16])
                            .simd_max(u32x16::from_slice(&buf[16..]))
                            .reduce_max()
                    } else {
                        0
                    };
                    consumer.consume_u32_tail::<CHECK_BOUNDS>(&buf, n, max_idx)?;
                    if n == WIDE_STEP {
                        offset = (offset + step_bytes).min(packed.len());
                    }
                    rem -= n;
                }
                Ok(())
            }
        }
    }
}

/// Unpacks a single pack of up to 64 narrow (`1..=7` bit) indices into `out`.
/// Indices beyond `rem` are zeroed. Returns `max(out[..rem])` when `need_max` is true.
#[inline]
pub(crate) fn unpack_narrow_pack(
    tier: Tier,
    plan: &'static NarrowPlan,
    packed: &[u8],
    rem: usize,
    out: &mut [u8; NARROW_STEP],
    need_max: bool,
) -> u32 {
    dispatch(
        tier,
        UnpackNarrowPackTask { plan, packed, rem, out, need_max },
    )
}

struct UnpackNarrowPackTask<'a, 'b> {
    plan: &'static NarrowPlan,
    packed: &'a [u8],
    rem: usize,
    out: &'b mut [u8; NARROW_STEP],
    need_max: bool,
}

impl SimdTask for UnpackNarrowPackTask<'_, '_> {
    type Output = u32;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> u32 {
        let v = if self.rem >= NARROW_STEP && self.packed.len() >= self.plan.min_load_bytes {
            // SAFETY: `packed.len() >= min_load_bytes >= step_bytes`.
            unsafe { self.plan.unpack_64_raw(simd, self.packed.as_ptr()) }
        } else {
            self.plan
                .unpack_tail(simd, self.packed, self.rem.min(NARROW_STEP))
        };
        *self.out = v.to_array();
        if self.need_max {
            v.reduce_max() as u32
        } else {
            0
        }
    }
}

/// Unpacks a single pack of up to 32 wide (`9..=15`, `17..=32` bit) indices into `out`.
/// Indices beyond `rem` are zeroed. Returns `max(out[..rem])` when `need_max` is true.
#[inline]
pub(crate) fn unpack_wide_pack(
    tier: Tier,
    plan: WidePackPlan,
    packed: &[u8],
    rem: usize,
    out: &mut [u32; WIDE_STEP],
    need_max: bool,
) -> u32 {
    dispatch(
        tier,
        UnpackWidePackTask { plan, packed, rem, out, need_max },
    )
}

struct UnpackWidePackTask<'a, 'b> {
    plan: WidePackPlan,
    packed: &'a [u8],
    rem: usize,
    out: &'b mut [u32; WIDE_STEP],
    need_max: bool,
}

impl SimdTask for UnpackWidePackTask<'_, '_> {
    type Output = u32;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> u32 {
        let n = self.rem.min(WIDE_STEP);
        match self.plan {
            WidePackPlan::Wide(p) => {
                let (lo, hi) = if n == WIDE_STEP && self.packed.len() >= p.min_load_bytes {
                    // SAFETY: `packed.len() >= min_load_bytes >= step_bytes`.
                    unsafe { p.unpack_32_raw(simd, self.packed.as_ptr()) }
                } else {
                    p.unpack_tail(simd, self.packed, n)
                };
                self.out[..16].copy_from_slice(lo.as_array());
                self.out[16..].copy_from_slice(hi.as_array());
                if self.need_max {
                    lo.simd_max(hi).reduce_max()
                } else {
                    0
                }
            }
            WidePackPlan::U32 => {
                const STEP_BYTES: usize = WIDE_STEP * 4;
                let (lo, hi) = if n == WIDE_STEP && self.packed.len() >= STEP_BYTES {
                    (
                        u32x16::from_le_bytes(u8x64::from_slice(&self.packed[..64])),
                        u32x16::from_le_bytes(u8x64::from_slice(&self.packed[64..STEP_BYTES])),
                    )
                } else {
                    let mut tail = [0u8; STEP_BYTES];
                    let copy = (n * 4).min(self.packed.len());
                    tail[..copy].copy_from_slice(&self.packed[..copy]);
                    (
                        u32x16::from_le_bytes(u8x64::from_slice(&tail[..64])),
                        u32x16::from_le_bytes(u8x64::from_slice(&tail[64..])),
                    )
                };
                self.out[..16].copy_from_slice(lo.as_array());
                self.out[16..].copy_from_slice(hi.as_array());
                if self.need_max {
                    lo.simd_max(hi).reduce_max()
                } else {
                    0
                }
            }
            WidePackPlan::ScalarWide(width) => {
                let step_bytes = 4 * width;
                if n == WIDE_STEP && self.packed.len() >= step_bytes {
                    unpack32(&self.packed[..step_bytes], self.out.as_mut_ptr(), width);
                } else {
                    let tail = copy_masked_tail::<SCALAR_TAIL_BYTES>(self.packed, n, width);
                    unpack32(&tail[..step_bytes], self.out.as_mut_ptr(), width);
                }
                if self.need_max {
                    u32x16::from_slice(&self.out[..16])
                        .simd_max(u32x16::from_slice(&self.out[16..]))
                        .reduce_max()
                } else {
                    0
                }
            }
        }
    }
}

/// Loads two 16-byte lanes from `ptr` at offsets `0` and `off1`.
///
/// # Safety
/// `ptr..ptr.add(16)` and `ptr.add(off1)..ptr.add(off1 + 16)` must be readable.
#[inline(always)]
unsafe fn load_2x16(ptr: *const u8, off1: usize) -> u8x32 {
    let mut lanes = [0u8; 32];
    let dst = lanes.as_mut_ptr();
    // SAFETY: caller guarantees each 16-byte range is readable; `lanes` is 32 bytes.
    unsafe {
        std::ptr::copy_nonoverlapping(ptr, dst, 16);
        std::ptr::copy_nonoverlapping(ptr.add(off1), dst.add(16), 16);
    }
    u8x32::from_array(lanes)
}

/// Loads four 16-byte lanes from `ptr` at offsets `starts[0..4]`.
///
/// # Safety
/// For each `s` in `starts`, `ptr.add(s)..ptr.add(s + 16)` must be readable.
#[inline(always)]
unsafe fn load_4x16(ptr: *const u8, starts: [usize; 4]) -> u8x64 {
    let mut lanes = [0u8; 64];
    let dst = lanes.as_mut_ptr();
    // SAFETY: caller guarantees each 16-byte range is readable; `lanes` is 64 bytes.
    unsafe {
        std::ptr::copy_nonoverlapping(ptr.add(starts[0]), dst, 16);
        std::ptr::copy_nonoverlapping(ptr.add(starts[1]), dst.add(16), 16);
        std::ptr::copy_nonoverlapping(ptr.add(starts[2]), dst.add(32), 16);
        std::ptr::copy_nonoverlapping(ptr.add(starts[3]), dst.add(48), 16);
    }
    u8x64::from_array(lanes)
}

/// Copies `ceil(rem * width / 8)` bytes from `packed` into a zeroed `N`-byte buffer
/// and clears any trailing bits past bit `rem * width` so garbage padding never leaks.
#[inline(always)]
pub(crate) fn copy_masked_tail<const N: usize>(packed: &[u8], rem: usize, width: usize) -> [u8; N] {
    let mut tail = [0u8; N];
    let valid_bits = rem * width;
    let copy_bytes = valid_bits.div_ceil(8).min(packed.len()).min(N);
    // SAFETY: `copy_bytes <= packed.len()` and `copy_bytes <= N`.
    unsafe {
        std::ptr::copy_nonoverlapping(packed.as_ptr(), tail.as_mut_ptr(), copy_bytes);
    }
    let whole_bytes = valid_bits / 8;
    let rem_bits = valid_bits % 8;
    if rem_bits != 0 && whole_bytes < copy_bytes {
        tail[whole_bytes] &= (1u8 << rem_bits) - 1;
    }
    tail
}

/// Computes the exact number of `num_bits`-wide values available in `byte_len` bytes
/// without risking `byte_len * 8` overflow.
#[inline(always)]
pub(crate) const fn bitpacked_value_count(byte_len: usize, num_bits: usize) -> usize {
    (byte_len / num_bits) * 8 + ((byte_len % num_bits) * 8) / num_bits
}

/// Cold error path locating the first offending index in a narrow pack.
#[cold]
#[inline(never)]
pub(crate) fn report_oob_u8(indices: &[u8], dict_len: u32) -> ParquetError {
    for &idx in indices {
        if (idx as u32) >= dict_len {
            return fmt_err!(Layout, "index {} is out of dict bounds {}", idx, dict_len);
        }
    }
    unreachable!("report_oob_u8 called without an out-of-bounds index")
}

/// Cold error path locating the first offending index in a 16-bit pack.
#[cold]
#[inline(never)]
pub(crate) fn report_oob_u16(indices: &[u16], dict_len: u32) -> ParquetError {
    for &idx in indices {
        if (idx as u32) >= dict_len {
            return fmt_err!(Layout, "index {} is out of dict bounds {}", idx, dict_len);
        }
    }
    unreachable!("report_oob_u16 called without an out-of-bounds index")
}

/// Cold error path locating the first offending index in a wide pack.
#[cold]
#[inline(never)]
pub(crate) fn report_oob_u32(indices: &[u32], dict_len: u32) -> ParquetError {
    for &idx in indices {
        if idx >= dict_len {
            return fmt_err!(Layout, "index {} is out of dict bounds {}", idx, dict_len);
        }
    }
    unreachable!("report_oob_u32 called without an out-of-bounds index")
}

/// Extends [`PackConsumer`] with RLE repeated runs and buffered slice consumption
/// for [`SimdRleStream`].
pub(crate) trait RleBatchConsumer: PackConsumer {
    /// Emits `count` copies of dictionary entry `value`, validating `value < dict_len` once.
    fn consume_rle(&mut self, value: u32, count: usize) -> ParquetResult<()>;

    /// Consumes a short (`1..64`) buffered slice of narrow indices from staging storage.
    fn consume_u8_slice(&mut self, indices: &[u8], check_bounds: bool) -> ParquetResult<()>;

    /// Consumes a short (`1..32`) buffered slice of wide indices from staging storage.
    fn consume_u32_slice(&mut self, indices: &[u32], check_bounds: bool) -> ParquetResult<()>;
}

/// The memory of the first words of a buffer as that of narrow values.
#[inline(always)]
fn narrow(buf: &mut [u32; WIDE_STEP]) -> &mut [u8; NARROW_STEP] {
    const { assert!(NARROW_STEP <= size_of::<[u32; WIDE_STEP]>()) };
    // SAFETY: the bytes lie within the words, and any bytes make words.
    unsafe { &mut *buf.as_mut_ptr().cast() }
}

/// How many values of a pack of [`NARROW_STEP`] have to be wanted for all of them to be unpacked at less
/// cost than each one of those alone.
const DENSE_PACK: usize = 10;

/// Value `place` of a bit-packed run.
#[inline(always)]
fn value_at(data: &[u8], num_bits: usize, place: usize) -> u32 {
    let bit = place * num_bits;
    let bytes = &data[bit / 8..];
    let word = match bytes.first_chunk::<8>() {
        Some(word) => u64::from_le_bytes(*word),
        None => {
            let mut word = [0; 8];
            word[..bytes.len()].copy_from_slice(bytes);
            u64::from_le_bytes(word)
        }
    };
    (word >> (bit % 8) & ((1 << num_bits) - 1)) as u32
}

/// Writes the values of a pack that the first of `numbers` name to `taken`, and returns how many they
/// are. The first value of the pack has the number `start`.
#[inline(always)]
fn take_numbers<V: Copy + Into<u32>>(
    unpacked: &[V; NARROW_STEP],
    numbers: &[i64],
    start: i64,
    taken: &mut [u32],
) -> usize {
    let mut count = 0;
    for (value, &number) in taken.iter_mut().zip(numbers) {
        let place = (number - start) as usize;
        if place >= NARROW_STEP {
            break;
        }
        *value = unpacked[place].into();
        count += 1;
    }
    count
}

/// Active hybrid-RLE run state for [`SimdRleStream`].
enum SimdRleRun<'a> {
    Rle {
        value: u32,
        remaining: usize,
    },
    Byte8 {
        data: &'a [u8],
        pos: usize,
    },
    U16 {
        data: &'a [u8],
        pos: usize,
        len: usize,
    },
    Narrow {
        data: &'a [u8],
        /// Packed values remaining in `data`, without the unpacked ones.
        raw_remaining: usize,
        buf_pos: usize,
        buf_len: usize,
    },
    Wide {
        data: &'a [u8],
        /// Packed values remaining in `data`, without the unpacked ones.
        raw_remaining: usize,
        buf_pos: usize,
        buf_len: usize,
    },
}

/// Streaming hybrid-RLE index decoder backed by [`BitUnpackPlan`] and [`Tier`].
///
/// Streams whole bit-packed runs inside a single [`dispatch`] call with hoisted
/// dictionary bounds checking, while retaining a small staging pack only for
/// single-element `push()`, mid-run partial slices, and non-8-aligned `skip()`.
pub(crate) struct SimdRleStream<'a> {
    decoder: Option<Decoder<'a>>,
    payload_len: usize,
    run: SimdRleRun<'a>,
    /// Where the header of `run` is, and the values that it had at first.
    run_start: ValuePosition,
    run_values: usize,
    /// The packed values of `run`, all of them, unless it repeats one.
    run_data: &'a [u8],
    /// The unpacked values `buf_pos..buf_len` of a bit-packed `run`: words, or bytes, see [`narrow`].
    /// One buffer for both, as each page zeroes it, and moves it with the decoder that holds it.
    buf: [u32; WIDE_STEP],
    plan: Option<BitUnpackPlan>,
    num_bits: usize,
    tier: Tier,
    is_bounds_guaranteed: bool,
}

impl<'a> SimdRleStream<'a> {
    /// Creates a stream from the payload AFTER the initial bit-width byte.
    ///
    /// For `num_bits == 0`, emits `zero_repeat` copies of index `0`. For `num_bits > 32`,
    /// construction succeeds (matching all-null page tolerance) and the first run pull
    /// returns a clean `Layout` error containing `"exceeds"`.
    pub(crate) fn new(
        payload: &'a [u8],
        num_bits: usize,
        zero_repeat: usize,
        dict_len: u32,
    ) -> Self {
        Self::new_with_tier(payload, num_bits, zero_repeat, dict_len, Tier::detect())
    }

    pub(crate) fn new_with_tier(
        payload: &'a [u8],
        num_bits: usize,
        zero_repeat: usize,
        dict_len: u32,
        tier: Tier,
    ) -> Self {
        let is_bounds_guaranteed = num_bits < 32 && (1usize << num_bits) <= dict_len as usize;
        if num_bits == 0 {
            Self {
                decoder: None,
                payload_len: payload.len(),
                run: SimdRleRun::Rle { value: 0, remaining: zero_repeat },
                run_start: ValuePosition::default(),
                run_values: zero_repeat,
                run_data: &[],
                buf: [0; WIDE_STEP],
                plan: Some(BitUnpackPlan::Zero),
                num_bits: 0,
                tier,
                is_bounds_guaranteed,
            }
        } else {
            Self {
                decoder: Some(Decoder::new(payload, num_bits)),
                payload_len: payload.len(),
                run: SimdRleRun::Rle { value: 0, remaining: 0 },
                run_start: ValuePosition::default(),
                run_values: 0,
                run_data: &[],
                buf: [0; WIDE_STEP],
                plan: BitUnpackPlan::try_new(num_bits).ok(),
                num_bits,
                tier,
                is_bounds_guaranteed,
            }
        }
    }

    /// Returns the SIMD tier configured for this stream.
    #[inline(always)]
    pub(crate) fn tier(&self) -> Tier {
        self.tier
    }

    /// Where the run of the last value read starts, behind the values of the runs before it.
    pub(crate) fn position(&self) -> ValuePosition {
        self.run_start
    }

    /// Moves a stream that has read nothing to `at`, where a stream of the same payload stood.
    pub(crate) fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        if at.offset > 0 {
            let payload = self.decoder.as_ref().map(Decoder::rest).unwrap_or_default();
            let rest = payload.get(at.offset..).ok_or_else(|| {
                fmt_err!(
                    Layout,
                    "position {} is outside the {} bytes of the indexes",
                    at.offset,
                    payload.len()
                )
            })?;
            self.decoder = Some(Decoder::new(rest, self.num_bits));
            self.run_start = at;
        }
        Ok(())
    }

    /// Passes over the runs that end within the next `count` values by their headers alone, once
    /// the current one is read, and returns how many of the values are left.
    fn pass_runs(&mut self, mut count: usize) -> usize {
        // an index too wide for a plan is an error, which the next run gives
        let (Some(decoder), Some(_)) = (self.decoder.as_mut(), self.plan) else {
            return count;
        };
        let mut rest = decoder.rest();
        let mut values = self.run_start.values + self.run_values;
        while let Ok((header, header_bytes)) = uleb128::decode(rest) {
            let units = (header >> 1) as usize;
            let (run_values, run_bytes) = if header & 1 == 1 {
                (units.saturating_mul(8), units.saturating_mul(self.num_bits))
            } else {
                (units, self.num_bits.div_ceil(8))
            };
            // a run that the payload does not hold whole is for `decode_next_run` to read
            let end = run_bytes.saturating_add(header_bytes);
            if run_values > count || end > rest.len() {
                break;
            }
            rest = &rest[end..];
            count -= run_values;
            values += run_values;
        }
        *decoder = Decoder::new(rest, self.num_bits);
        self.run = SimdRleRun::Rle { value: 0, remaining: 0 };
        self.run_start.values = values;
        self.run_start.offset = self.payload_len - rest.len();
        self.run_values = 0;
        count
    }

    fn decode_next_run(&mut self) -> ParquetResult<()> {
        let Some(ref mut decoder) = self.decoder else {
            return Err(fmt_err!(Layout, "Unexpected end of rle iterator"));
        };
        let Some(plan) = self.plan else {
            return Err(fmt_err!(
                Layout,
                "bitpacked bit width {} exceeds 32-bit target width",
                self.num_bits
            ));
        };
        self.run_start.values += self.run_values;
        self.run_start.offset = self.payload_len - decoder.rest().len();
        self.run_values = 0;
        let Some(run) = decoder.next() else {
            return Err(fmt_err!(Layout, "Unexpected end of rle iterator"));
        };
        match run? {
            HybridEncoded::Bitpacked(values) => {
                self.run_values = bitpacked_value_count(values.len(), self.num_bits);
                self.run_data = values;
                self.run = match plan {
                    BitUnpackPlan::Byte8 => SimdRleRun::Byte8 { data: values, pos: 0 },
                    BitUnpackPlan::U16 => {
                        SimdRleRun::U16 { data: values, pos: 0, len: values.len() / 2 }
                    }
                    BitUnpackPlan::Narrow(_) => SimdRleRun::Narrow {
                        data: values,
                        raw_remaining: bitpacked_value_count(values.len(), self.num_bits),
                        buf_pos: 0,
                        buf_len: 0,
                    },
                    BitUnpackPlan::Wide(_) | BitUnpackPlan::U32 | BitUnpackPlan::ScalarWide(_) => {
                        SimdRleRun::Wide {
                            data: values,
                            raw_remaining: bitpacked_value_count(values.len(), self.num_bits),
                            buf_pos: 0,
                            buf_len: 0,
                        }
                    }
                    BitUnpackPlan::Zero => unreachable!("num_bits == 0 uses Rle run"),
                };
            }
            HybridEncoded::Rle(pack, repeat) => {
                let mut bytes = [0u8; 4];
                for (dst, &src) in bytes.iter_mut().zip(pack.iter()) {
                    *dst = src;
                }
                let value = u32::from_le_bytes(bytes);
                self.run_values = repeat;
                self.run = SimdRleRun::Rle { value, remaining: repeat };
            }
        }
        Ok(())
    }

    /// Returns the next dictionary index without validating it against `dict_len`.
    #[inline]
    pub(crate) fn next_index(&mut self) -> ParquetResult<u32> {
        loop {
            match &mut self.run {
                SimdRleRun::Rle { value, remaining } => {
                    if *remaining > 0 {
                        *remaining -= 1;
                        return Ok(*value);
                    }
                }
                SimdRleRun::Byte8 { data, pos } => {
                    if *pos < data.len() {
                        // SAFETY: `*pos < data.len()`.
                        let v = unsafe { *data.get_unchecked(*pos) } as u32;
                        *pos += 1;
                        return Ok(v);
                    }
                }
                SimdRleRun::U16 { data, pos, len } => {
                    if *pos < *len {
                        let o = *pos * 2;
                        // SAFETY: `o + 2 <= *len * 2 <= data.len()`.
                        let v = unsafe {
                            u16::from_le_bytes([*data.get_unchecked(o), *data.get_unchecked(o + 1)])
                        } as u32;
                        *pos += 1;
                        return Ok(v);
                    }
                }
                SimdRleRun::Narrow { data, raw_remaining, buf_pos, buf_len } => {
                    let buf = narrow(&mut self.buf);
                    if *buf_pos < *buf_len {
                        let v = buf[*buf_pos] as u32;
                        *buf_pos += 1;
                        return Ok(v);
                    }
                    if *raw_remaining > 0 {
                        let Some(BitUnpackPlan::Narrow(p)) = self.plan else {
                            unreachable!("Narrow run requires NarrowPlan");
                        };
                        let n = (*raw_remaining).min(NARROW_STEP);
                        unpack_narrow_pack(self.tier, p, data, n, buf, false);
                        if n == NARROW_STEP {
                            let adv = p.step_bytes.min(data.len());
                            *data = &data[adv..];
                        } else {
                            *data = &[];
                        }
                        *raw_remaining -= n;
                        *buf_len = n;
                        *buf_pos = 1;
                        return Ok(buf[0] as u32);
                    }
                }
                SimdRleRun::Wide { data, raw_remaining, buf_pos, buf_len } => {
                    let buf = &mut self.buf;
                    if *buf_pos < *buf_len {
                        let v = buf[*buf_pos];
                        *buf_pos += 1;
                        return Ok(v);
                    }
                    if *raw_remaining > 0 {
                        let Some(plan) = self.plan else {
                            unreachable!("Wide run requires BitUnpackPlan");
                        };
                        let n = (*raw_remaining).min(WIDE_STEP);
                        unpack_wide_pack(self.tier, plan.into_wide_pack(), data, n, buf, false);
                        if n == WIDE_STEP {
                            let adv = (4 * self.num_bits).min(data.len());
                            *data = &data[adv..];
                        } else {
                            *data = &[];
                        }
                        *raw_remaining -= n;
                        *buf_len = n;
                        *buf_pos = 1;
                        return Ok(buf[0]);
                    }
                }
            }
            self.decode_next_run()?;
        }
    }

    /// Passes `values` to `consumer`.
    pub(crate) fn consume<C: RleBatchConsumer>(
        &mut self,
        values: Values<'_>,
        consumer: &mut C,
    ) -> ParquetResult<()> {
        let (mut numbers, mut next) = match values {
            Values::Next(count) => return self.consume_slice(count, consumer),
            Values::Numbers { numbers, next } => (numbers, next),
        };
        while let (Some(&first), Some(&last)) = (numbers.first(), numbers.last()) {
            self.skip((first - next) as usize)?;
            next = first;
            if last - first == numbers.len() as i64 - 1 {
                return self.consume_slice(numbers.len(), consumer);
            }
            let left = self.run_left();
            if left == 0 {
                self.decode_next_run()?;
                continue;
            }
            // the numbers of the run
            let end = next.saturating_add_unsigned(left as u64);
            let count = match last < end {
                true => numbers.len(),
                false => numbers.partition_point(|&number| number < end),
            };
            let (inside, others) = numbers.split_at(count);
            if let SimdRleRun::Rle { value, .. } = self.run {
                consumer.consume_rle(value, count)?;
            } else {
                let start = next - (self.run_values - left) as i64;
                self.consume_packed(inside, start, consumer)?;
            }
            let behind = inside[count - 1] + 1;
            self.skip((behind - next) as usize)?;
            next = behind;
            numbers = others;
        }
        Ok(())
    }

    /// The values left in the current run.
    fn run_left(&self) -> usize {
        match &self.run {
            SimdRleRun::Rle { remaining, .. } => *remaining,
            SimdRleRun::Byte8 { data, pos } => data.len() - pos,
            SimdRleRun::U16 { pos, len, .. } => len - pos,
            SimdRleRun::Narrow { raw_remaining, buf_pos, buf_len, .. }
            | SimdRleRun::Wide { raw_remaining, buf_pos, buf_len, .. } => {
                raw_remaining + buf_len - buf_pos
            }
        }
    }

    /// Passes the values with the `numbers`, all of the current, bit-packed run, to `consumer`.
    /// The first value of the run has the number `start`.
    fn consume_packed<C: RleBatchConsumer>(
        &self,
        numbers: &[i64],
        start: i64,
        consumer: &mut C,
    ) -> ParquetResult<()> {
        let check_bounds = !self.is_bounds_guaranteed;
        let data = self.run_data;
        if let Some(BitUnpackPlan::Byte8) = self.plan {
            for numbers in numbers.chunks(NARROW_STEP) {
                let mut indexes = [0; NARROW_STEP];
                for (index, number) in indexes.iter_mut().zip(numbers) {
                    *index = data[(number - start) as usize];
                }
                consumer.consume_u8_slice(&indexes[..numbers.len()], check_bounds)?;
            }
            return Ok(());
        }
        let mut numbers = numbers;
        let mut indexes = [0u32; 2 * NARROW_STEP];
        while !numbers.is_empty() {
            let mut count = 0;
            // each turn takes the numbers of a pack at most
            while count <= NARROW_STEP {
                let Some(&number) = numbers.first() else {
                    break;
                };
                let place = (number - start) as usize;
                let pack = place - place % NARROW_STEP;
                let pack_start = start + pack as i64;
                let is_dense = numbers
                    .get(DENSE_PACK - 1)
                    .is_some_and(|&number| number < pack_start + NARROW_STEP as i64);
                if !is_dense {
                    indexes[count] = value_at(data, self.num_bits, place);
                    count += 1;
                    numbers = &numbers[1..];
                    continue;
                }
                let packed = &data[pack / 8 * self.num_bits..];
                let len = (self.run_values - pack).min(NARROW_STEP);
                let taken = &mut indexes[count..];
                let taken = if let Some(BitUnpackPlan::Narrow(plan)) = self.plan {
                    let mut unpacked = [0; NARROW_STEP];
                    unpack_narrow_pack(self.tier, plan, packed, len, &mut unpacked, false);
                    take_numbers(&unpacked, numbers, pack_start, taken)
                } else {
                    let mut unpacked = [0; NARROW_STEP];
                    self.unpack_wide(packed, len, &mut unpacked);
                    take_numbers(&unpacked, numbers, pack_start, taken)
                };
                count += taken;
                numbers = &numbers[taken..];
            }
            consumer.consume_u32_slice(&indexes[..count], check_bounds)?;
        }
        Ok(())
    }

    /// Unpacks `len` values wider than a byte.
    fn unpack_wide(&self, packed: &[u8], len: usize, unpacked: &mut [u32; NARROW_STEP]) {
        let plan = match self.plan {
            Some(BitUnpackPlan::U16) => {
                let (values, _) = packed.as_chunks::<2>();
                for (value, bytes) in unpacked.iter_mut().zip(&values[..len]) {
                    *value = u16::from_le_bytes(*bytes) as u32;
                }
                return;
            }
            Some(plan) => plan.into_wide_pack(),
            None => unreachable!("a run is decoded by a plan"),
        };
        let step_bytes = WIDE_STEP / 8 * self.num_bits;
        for (at, unpacked) in unpacked
            .as_chunks_mut::<WIDE_STEP>()
            .0
            .iter_mut()
            .enumerate()
        {
            let done = at * WIDE_STEP;
            if done < len {
                let packed = &packed[at * step_bytes..];
                unpack_wide_pack(self.tier, plan, packed, len - done, unpacked, false);
            }
        }
    }

    /// Consumes `count` indices in bulk, dispatching SIMD bit-unpacking and hoisted
    /// bounds checking once per bit-packed run.
    #[inline]
    fn consume_slice<C: RleBatchConsumer>(
        &mut self,
        mut count: usize,
        consumer: &mut C,
    ) -> ParquetResult<()> {
        let check_bounds = !self.is_bounds_guaranteed;
        while count > 0 {
            match &mut self.run {
                SimdRleRun::Rle { value, remaining } => {
                    let n = count.min(*remaining);
                    if n > 0 {
                        consumer.consume_rle(*value, n)?;
                        *remaining -= n;
                        count -= n;
                        continue;
                    }
                }
                SimdRleRun::Byte8 { data, pos } => {
                    let avail = data.len() - *pos;
                    let n = count.min(avail);
                    if n > 0 {
                        let slice = &data[*pos..*pos + n];
                        if check_bounds {
                            decode_bitpacked_stream::<true, _>(
                                self.tier,
                                BitUnpackPlan::Byte8,
                                slice,
                                n,
                                consumer,
                            )?;
                        } else {
                            decode_bitpacked_stream::<false, _>(
                                self.tier,
                                BitUnpackPlan::Byte8,
                                slice,
                                n,
                                consumer,
                            )?;
                        }
                        *pos += n;
                        count -= n;
                        continue;
                    }
                }
                SimdRleRun::U16 { data, pos, len } => {
                    let avail = *len - *pos;
                    let n = count.min(avail);
                    if n > 0 {
                        let slice = &data[*pos * 2..(*pos + n) * 2];
                        if check_bounds {
                            decode_bitpacked_stream::<true, _>(
                                self.tier,
                                BitUnpackPlan::U16,
                                slice,
                                n,
                                consumer,
                            )?;
                        } else {
                            decode_bitpacked_stream::<false, _>(
                                self.tier,
                                BitUnpackPlan::U16,
                                slice,
                                n,
                                consumer,
                            )?;
                        }
                        *pos += n;
                        count -= n;
                        continue;
                    }
                }
                SimdRleRun::Narrow { data, raw_remaining, buf_pos, buf_len } => {
                    let buf = narrow(&mut self.buf);
                    let avail_buf = *buf_len - *buf_pos;
                    if avail_buf > 0 {
                        let n = count.min(avail_buf);
                        consumer.consume_u8_slice(&buf[*buf_pos..*buf_pos + n], check_bounds)?;
                        *buf_pos += n;
                        count -= n;
                        if count == 0 {
                            return Ok(());
                        }
                    }
                    let avail = *raw_remaining;
                    if avail > 0 {
                        let Some(plan @ BitUnpackPlan::Narrow(p)) = self.plan else {
                            unreachable!("Narrow run requires NarrowPlan");
                        };
                        let take = count.min(avail);
                        let direct = if take == avail {
                            take
                        } else {
                            (take / NARROW_STEP) * NARROW_STEP
                        };
                        if direct > 0 {
                            if check_bounds {
                                decode_bitpacked_stream::<true, _>(
                                    self.tier, plan, data, direct, consumer,
                                )?;
                            } else {
                                decode_bitpacked_stream::<false, _>(
                                    self.tier, plan, data, direct, consumer,
                                )?;
                            }
                            if direct == avail {
                                *data = &[];
                                *raw_remaining = 0;
                            } else {
                                let adv = (direct / NARROW_STEP) * p.step_bytes;
                                *data = &data[adv.min(data.len())..];
                                *raw_remaining -= direct;
                            }
                            count -= direct;
                        }
                        if count > 0 && *raw_remaining > 0 {
                            // `0 < count < NARROW_STEP` and `count < *raw_remaining`:
                            // unpack one staging pack without checking unrequested tail slots.
                            let pack_n = (*raw_remaining).min(NARROW_STEP);
                            unpack_narrow_pack(self.tier, p, data, pack_n, buf, false);
                            if pack_n == NARROW_STEP {
                                *data = &data[p.step_bytes.min(data.len())..];
                            } else {
                                *data = &[];
                            }
                            *raw_remaining -= pack_n;
                            consumer.consume_u8_slice(&buf[..count], check_bounds)?;
                            *buf_pos = count;
                            *buf_len = pack_n;
                            return Ok(());
                        }
                        if count == 0 {
                            return Ok(());
                        }
                    }
                }
                SimdRleRun::Wide { data, raw_remaining, buf_pos, buf_len } => {
                    let buf = &mut self.buf;
                    let avail_buf = *buf_len - *buf_pos;
                    if avail_buf > 0 {
                        let n = count.min(avail_buf);
                        consumer.consume_u32_slice(&buf[*buf_pos..*buf_pos + n], check_bounds)?;
                        *buf_pos += n;
                        count -= n;
                        if count == 0 {
                            return Ok(());
                        }
                    }
                    let avail = *raw_remaining;
                    if avail > 0 {
                        let Some(plan) = self.plan else {
                            unreachable!("Wide run requires BitUnpackPlan");
                        };
                        let step_bytes = 4 * self.num_bits;
                        let take = count.min(avail);
                        let direct = if take == avail {
                            take
                        } else {
                            (take / WIDE_STEP) * WIDE_STEP
                        };
                        if direct > 0 {
                            if check_bounds {
                                decode_bitpacked_stream::<true, _>(
                                    self.tier, plan, data, direct, consumer,
                                )?;
                            } else {
                                decode_bitpacked_stream::<false, _>(
                                    self.tier, plan, data, direct, consumer,
                                )?;
                            }
                            if direct == avail {
                                *data = &[];
                                *raw_remaining = 0;
                            } else {
                                let adv = (direct / WIDE_STEP) * step_bytes;
                                *data = &data[adv.min(data.len())..];
                                *raw_remaining -= direct;
                            }
                            count -= direct;
                        }
                        if count > 0 && *raw_remaining > 0 {
                            let pack_n = (*raw_remaining).min(WIDE_STEP);
                            unpack_wide_pack(
                                self.tier,
                                plan.into_wide_pack(),
                                data,
                                pack_n,
                                buf,
                                false,
                            );
                            if pack_n == WIDE_STEP {
                                *data = &data[step_bytes.min(data.len())..];
                            } else {
                                *data = &[];
                            }
                            *raw_remaining -= pack_n;
                            consumer.consume_u32_slice(&buf[..count], check_bounds)?;
                            *buf_pos = count;
                            *buf_len = pack_n;
                            return Ok(());
                        }
                        if count == 0 {
                            return Ok(());
                        }
                    }
                }
            }
            self.decode_next_run()?;
        }
        Ok(())
    }

    /// Skips `count` indices in O(1) across 8-value bit-packed groups and RLE runs.
    pub(crate) fn skip(&mut self, mut count: usize) -> ParquetResult<()> {
        while count > 0 {
            match &mut self.run {
                SimdRleRun::Rle { remaining, .. } => {
                    let s = count.min(*remaining);
                    *remaining -= s;
                    count -= s;
                    if count == 0 {
                        return Ok(());
                    }
                }
                SimdRleRun::Byte8 { data, pos } => {
                    let s = count.min(data.len() - *pos);
                    *pos += s;
                    count -= s;
                    if count == 0 {
                        return Ok(());
                    }
                }
                SimdRleRun::U16 { pos, len, .. } => {
                    let s = count.min(*len - *pos);
                    *pos += s;
                    count -= s;
                    if count == 0 {
                        return Ok(());
                    }
                }
                SimdRleRun::Narrow { data, raw_remaining, buf_pos, buf_len } => {
                    let buf = narrow(&mut self.buf);
                    let s = count.min(*buf_len - *buf_pos);
                    *buf_pos += s;
                    count -= s;
                    if count == 0 {
                        return Ok(());
                    }
                    if *raw_remaining > 0 {
                        if count >= *raw_remaining {
                            count -= *raw_remaining;
                            *raw_remaining = 0;
                            *data = &[];
                            *buf_pos = 0;
                            *buf_len = 0;
                            if count == 0 {
                                return Ok(());
                            }
                        } else {
                            let groups = count / 8;
                            let skip_vals = groups * 8;
                            let skip_bytes = groups * self.num_bits;
                            *data = &data[skip_bytes..];
                            *raw_remaining -= skip_vals;
                            count -= skip_vals;
                            if count > 0 {
                                let Some(BitUnpackPlan::Narrow(p)) = self.plan else {
                                    unreachable!("Narrow run requires NarrowPlan");
                                };
                                let pack_n = (*raw_remaining).min(NARROW_STEP);
                                unpack_narrow_pack(self.tier, p, data, pack_n, buf, false);
                                if pack_n == NARROW_STEP {
                                    *data = &data[p.step_bytes.min(data.len())..];
                                } else {
                                    *data = &[];
                                }
                                *raw_remaining -= pack_n;
                                *buf_pos = count;
                                *buf_len = pack_n;
                                return Ok(());
                            }
                            return Ok(());
                        }
                    }
                }
                SimdRleRun::Wide { data, raw_remaining, buf_pos, buf_len } => {
                    let buf = &mut self.buf;
                    let s = count.min(*buf_len - *buf_pos);
                    *buf_pos += s;
                    count -= s;
                    if count == 0 {
                        return Ok(());
                    }
                    if *raw_remaining > 0 {
                        if count >= *raw_remaining {
                            count -= *raw_remaining;
                            *raw_remaining = 0;
                            *data = &[];
                            *buf_pos = 0;
                            *buf_len = 0;
                            if count == 0 {
                                return Ok(());
                            }
                        } else {
                            let groups = count / 8;
                            let skip_vals = groups * 8;
                            let skip_bytes = groups * self.num_bits;
                            *data = &data[skip_bytes..];
                            *raw_remaining -= skip_vals;
                            count -= skip_vals;
                            if count > 0 {
                                let Some(plan) = self.plan else {
                                    unreachable!("Wide run requires BitUnpackPlan");
                                };
                                let pack_n = (*raw_remaining).min(WIDE_STEP);
                                unpack_wide_pack(
                                    self.tier,
                                    plan.into_wide_pack(),
                                    data,
                                    pack_n,
                                    buf,
                                    false,
                                );
                                if pack_n == WIDE_STEP {
                                    let adv = (4 * self.num_bits).min(data.len());
                                    *data = &data[adv..];
                                } else {
                                    *data = &[];
                                }
                                *raw_remaining -= pack_n;
                                *buf_pos = count;
                                *buf_len = pack_n;
                                return Ok(());
                            }
                            return Ok(());
                        }
                    }
                }
            }
            count = self.pass_runs(count);
            if count > 0 {
                self.decode_next_run()?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::simd::Isa;

    fn all_supported_tiers() -> Vec<Tier> {
        Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
            .collect()
    }

    /// Reference bit-packer (LSB-first, Parquet wire format) with optional all-ones
    /// trailing garbage bits after `values.len() * width`.
    fn pack_values(
        values: &[u32],
        width: usize,
        poison_tail_bits: bool,
        extra_bytes: usize,
    ) -> Vec<u8> {
        let total_bits = values.len() * width;
        let byte_len = total_bits.div_ceil(8) + extra_bytes;
        let mut out = vec![0u8; byte_len];
        for (i, &val) in values.iter().enumerate() {
            for b in 0..width {
                if (val >> b) & 1 != 0 {
                    let bit = i * width + b;
                    out[bit / 8] |= 1u8 << (bit % 8);
                }
            }
        }
        if poison_tail_bits {
            for bit in total_bits..byte_len * 8 {
                out[bit / 8] |= 1u8 << (bit % 8);
            }
        }
        out
    }

    struct CollectConsumer {
        values: Vec<u32>,
        observed_max: u32,
        dict_len: u32,
    }

    impl PackConsumer for CollectConsumer {
        #[inline(always)]
        fn consume_u8_full<const CHECK_BOUNDS: bool>(
            &mut self,
            indices: &[u8; NARROW_STEP],
            max_idx: u32,
        ) -> ParquetResult<()> {
            if CHECK_BOUNDS {
                self.observed_max = self.observed_max.max(max_idx);
                if max_idx >= self.dict_len {
                    return Err(report_oob_u8(indices, self.dict_len));
                }
            }
            self.values.extend(indices.iter().map(|&v| v as u32));
            Ok(())
        }

        #[inline(always)]
        fn consume_u8_tail<const CHECK_BOUNDS: bool>(
            &mut self,
            indices: &[u8; NARROW_STEP],
            len: usize,
            max_idx: u32,
        ) -> ParquetResult<()> {
            if CHECK_BOUNDS {
                self.observed_max = self.observed_max.max(max_idx);
                if max_idx >= self.dict_len {
                    return Err(report_oob_u8(&indices[..len], self.dict_len));
                }
            }
            self.values.extend(indices[..len].iter().map(|&v| v as u32));
            Ok(())
        }

        #[inline(always)]
        fn consume_bytes_unchecked(&mut self, bytes: &[u8]) {
            self.values.extend(bytes.iter().map(|&v| v as u32));
        }

        #[inline(always)]
        fn consume_u16_full<const CHECK_BOUNDS: bool>(
            &mut self,
            indices: &[u16; WIDE_STEP],
            max_idx: u32,
        ) -> ParquetResult<()> {
            if CHECK_BOUNDS {
                self.observed_max = self.observed_max.max(max_idx);
                if max_idx >= self.dict_len {
                    return Err(report_oob_u16(indices, self.dict_len));
                }
            }
            self.values.extend(indices.iter().map(|&v| v as u32));
            Ok(())
        }

        #[inline(always)]
        fn consume_u16_tail<const CHECK_BOUNDS: bool>(
            &mut self,
            indices: &[u16; WIDE_STEP],
            len: usize,
            max_idx: u32,
        ) -> ParquetResult<()> {
            if CHECK_BOUNDS {
                self.observed_max = self.observed_max.max(max_idx);
                if max_idx >= self.dict_len {
                    return Err(report_oob_u16(&indices[..len], self.dict_len));
                }
            }
            self.values.extend(indices[..len].iter().map(|&v| v as u32));
            Ok(())
        }

        #[inline(always)]
        fn consume_u32_full<const CHECK_BOUNDS: bool>(
            &mut self,
            indices: &[u32; WIDE_STEP],
            max_idx: u32,
        ) -> ParquetResult<()> {
            if CHECK_BOUNDS {
                self.observed_max = self.observed_max.max(max_idx);
                if max_idx >= self.dict_len {
                    return Err(report_oob_u32(indices, self.dict_len));
                }
            }
            self.values.extend_from_slice(indices);
            Ok(())
        }

        #[inline(always)]
        fn consume_u32_tail<const CHECK_BOUNDS: bool>(
            &mut self,
            indices: &[u32; WIDE_STEP],
            len: usize,
            max_idx: u32,
        ) -> ParquetResult<()> {
            if CHECK_BOUNDS {
                self.observed_max = self.observed_max.max(max_idx);
                if max_idx >= self.dict_len {
                    return Err(report_oob_u32(&indices[..len], self.dict_len));
                }
            }
            self.values.extend_from_slice(&indices[..len]);
            Ok(())
        }
    }

    #[test]
    fn unpack_all_widths_counts_and_tiers_matches_reference() {
        let counts = [0, 1, 7, 8, 15, 16, 31, 32, 33, 63, 64, 65, 504, 1024];
        let tiers = all_supported_tiers();
        assert!(!tiers.is_empty());

        for width in 0..=32usize {
            let plan = BitUnpackPlan::try_new(width).unwrap();
            assert_eq!(plan.num_bits(), width);
            let mask: u32 = if width == 0 {
                0
            } else if width == 32 {
                u32::MAX
            } else {
                (1u32 << width) - 1
            };

            for &count in &counts {
                let mut state = 0x9E37_79B9_7F4A_7C15u64 ^ ((width as u64) << 16) ^ count as u64;
                let expected: Vec<u32> = (0..count)
                    .map(|i| {
                        state = state
                            .wrapping_mul(6_364_136_223_846_793_005)
                            .wrapping_add(1_442_695_040_888_963_407);
                        match i {
                            0 => 0,
                            1 => mask,
                            2 => mask >> 1,
                            _ => ((state >> 32) as u32) & mask,
                        }
                    })
                    .collect();
                let expected_max = expected.iter().copied().max().unwrap_or(0);

                for extra in [0usize, 1, 130] {
                    let packed = pack_values(&expected, width, true, extra);
                    for &tier in &tiers {
                        let mut c_checked = CollectConsumer {
                            values: Vec::with_capacity(count),
                            observed_max: 0,
                            dict_len: u32::MAX,
                        };
                        // If mask == u32::MAX, checked mode would reject u32::MAX >= u32::MAX;
                        // test unchecked always, and checked whenever expected_max < u32::MAX.
                        if expected_max < u32::MAX {
                            decode_bitpacked_stream::<true, _>(
                                tier,
                                plan,
                                &packed,
                                count,
                                &mut c_checked,
                            )
                            .unwrap();
                            assert_eq!(
                                c_checked.values, expected,
                                "checked mismatch tier={tier:?} width={width} count={count} extra={extra}"
                            );
                            assert_eq!(
                                c_checked.observed_max, expected_max,
                                "max mismatch tier={tier:?} width={width} count={count} extra={extra}"
                            );
                        }

                        let mut c_unchecked = CollectConsumer {
                            values: Vec::with_capacity(count),
                            observed_max: 0,
                            dict_len: 0,
                        };
                        decode_bitpacked_stream::<false, _>(
                            tier,
                            plan,
                            &packed,
                            count,
                            &mut c_unchecked,
                        )
                        .unwrap();
                        assert_eq!(
                            c_unchecked.values, expected,
                            "unchecked mismatch tier={tier:?} width={width} count={count} extra={extra}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn tail_poison_bits_never_trigger_false_oob() {
        let tiers = all_supported_tiers();
        for width in 1..=32usize {
            let plan = BitUnpackPlan::try_new(width).unwrap();
            for &count in &[1, 3, 5, 7, 8, 15, 16, 31, 32, 33, 63, 64, 65, 127] {
                let expected = vec![1u32; count];
                // Fill every single bit after `count * width` (and extra trailing bytes) with 1s!
                for extra in [0usize, 1, 7, 64, 150] {
                    let packed = pack_values(&expected, width, true, extra);
                    for &tier in &tiers {
                        let mut c = CollectConsumer {
                            values: Vec::with_capacity(count),
                            observed_max: 0,
                            dict_len: 2, // only indices 0 and 1 are valid!
                        };
                        decode_bitpacked_stream::<true, _>(tier, plan, &packed, count, &mut c)
                            .unwrap_or_else(|e| {
                                panic!(
                                    "false OOB from tail poison: tier={tier:?} width={width} \
                                     count={count} extra={extra}: {e}"
                                )
                            });
                        assert_eq!(c.values, expected);
                        assert_eq!(c.observed_max, 1);
                    }
                }
            }
        }
    }

    #[test]
    fn oob_reports_exact_first_offending_index_at_all_positions() {
        let tiers = all_supported_tiers();
        for width in [2usize, 4, 7, 8, 9, 13, 16, 25, 26, 32] {
            let plan = BitUnpackPlan::try_new(width).unwrap();
            let dict_len = 3u32;
            let oob_val = 3u32;
            let count = 70usize;
            for &bad_pos in &[0usize, 1, 31, 32, 63, 64, count - 1] {
                let mut values = vec![1u32; count];
                values[bad_pos] = oob_val;
                if bad_pos + 1 < count {
                    // Place a higher OOB index later to prove we report the FIRST offending index.
                    values[bad_pos + 1] = ((1u64 << width) - 1) as u32;
                }
                let packed = pack_values(&values, width, false, 0);
                for &tier in &tiers {
                    let mut c = CollectConsumer { values: Vec::new(), observed_max: 0, dict_len };
                    let err =
                        decode_bitpacked_stream::<true, _>(tier, plan, &packed, count, &mut c)
                            .unwrap_err();
                    assert_eq!(
                        err.to_string(),
                        format!("index {oob_val} is out of dict bounds {dict_len}"),
                        "tier={tier:?} width={width} bad_pos={bad_pos}"
                    );
                }
            }
        }
    }

    #[test]
    fn rejects_bitwidth_above_32() {
        for w in [33, 40, 64, 255] {
            let err = BitUnpackPlan::try_new(w).err().unwrap();
            assert!(
                err.to_string().contains("exceeds"),
                "unexpected error for width={w}: {err}"
            );
        }
    }

    #[test]
    fn single_pack_helpers_match_reference_across_tiers() {
        let tiers = all_supported_tiers();
        for width in 1..=7 {
            let plan = NarrowPlan::for_width(width);
            let mask = (1u32 << width) - 1;
            for rem in [1, 7, 8, 31, 32, 63, 64] {
                let expected: Vec<u32> = (0..rem).map(|i| (i as u32 * 5 + 1) & mask).collect();
                let packed = pack_values(&expected, width, true, 0);
                let exp_max = expected.iter().copied().max().unwrap_or(0);
                for &tier in &tiers {
                    let mut out = [0xAAu8; NARROW_STEP];
                    let got_max = unpack_narrow_pack(tier, plan, &packed, rem, &mut out, true);
                    assert_eq!(got_max, exp_max);
                    for i in 0..rem {
                        assert_eq!(out[i] as u32, expected[i]);
                    }
                    for &z in &out[rem..] {
                        assert_eq!(z, 0, "tail lane must be zeroed");
                    }
                }
            }
        }
        for width in (9..=15).chain(17..=32) {
            let plan = BitUnpackPlan::try_new(width).unwrap().into_wide_pack();
            let mask: u32 = if width == 32 {
                u32::MAX
            } else {
                (1u32 << width) - 1
            };
            for rem in [1, 7, 8, 15, 16, 31, 32] {
                let expected: Vec<u32> = (0..rem)
                    .map(|i| (i as u32).wrapping_mul(2654435761) & mask)
                    .collect();
                let packed = pack_values(&expected, width, true, 0);
                let exp_max = expected.iter().copied().max().unwrap_or(0);
                for &tier in &tiers {
                    let mut out = [0xDEAD_BEEFu32; WIDE_STEP];
                    let got_max = unpack_wide_pack(tier, plan, &packed, rem, &mut out, true);
                    assert_eq!(got_max, exp_max);
                    assert_eq!(&out[..rem], expected.as_slice());
                    for &z in &out[rem..] {
                        assert_eq!(z, 0, "tail lane must be zeroed");
                    }
                }
            }
        }
    }

    #[test]
    fn truncated_and_empty_packed_never_reads_oob_or_panics() {
        let tiers = all_supported_tiers();
        let widths = [1usize, 4, 7, 8, 9, 13, 16, 25, 26, 32];
        let counts = [1usize, 17, 32, 64, 130];
        let trunc_lens = [0usize, 1, 3, 7, 15, 31, 63];

        for &width in &widths {
            let plan = BitUnpackPlan::try_new(width).unwrap();
            for &count in &counts {
                let full_bytes = (count * width).div_ceil(8);
                let src: Vec<u8> = (0..full_bytes)
                    .map(|i| ((i.wrapping_mul(73) + 17) & 0xFF) as u8)
                    .collect();

                for &tlen in &trunc_lens {
                    if tlen >= full_bytes {
                        continue;
                    }
                    let truncated = &src[..tlen];
                    // Independent bit-level reference over zero-padded truncated bytes.
                    let mut expected = Vec::with_capacity(count);
                    for i in 0..count {
                        let mut v = 0u32;
                        for b in 0..width {
                            let bit = i * width + b;
                            let byte_idx = bit / 8;
                            if byte_idx < truncated.len()
                                && ((truncated[byte_idx] >> (bit % 8)) & 1) != 0
                            {
                                v |= 1u32 << b;
                            }
                        }
                        expected.push(v);
                    }
                    let exp_max = expected.iter().copied().max().unwrap_or(0);

                    for &tier in &tiers {
                        let mut c_unchecked = CollectConsumer {
                            values: Vec::with_capacity(count),
                            observed_max: 0,
                            dict_len: 0,
                        };
                        decode_bitpacked_stream::<false, _>(
                            tier,
                            plan,
                            truncated,
                            count,
                            &mut c_unchecked,
                        )
                        .unwrap();
                        assert_eq!(
                            c_unchecked.values, expected,
                            "unchecked trunc mismatch tier={tier:?} width={width} count={count} tlen={tlen}"
                        );

                        if exp_max < u32::MAX {
                            let mut c_checked = CollectConsumer {
                                values: Vec::with_capacity(count),
                                observed_max: 0,
                                dict_len: u32::MAX,
                            };
                            decode_bitpacked_stream::<true, _>(
                                tier,
                                plan,
                                truncated,
                                count,
                                &mut c_checked,
                            )
                            .unwrap();
                            assert_eq!(
                                c_checked.values, expected,
                                "checked trunc mismatch tier={tier:?} width={width} count={count} tlen={tlen}"
                            );
                            assert_eq!(
                                c_checked.observed_max, exp_max,
                                "checked trunc max mismatch tier={tier:?} width={width} count={count} tlen={tlen}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn narrow_unpack_32_matches_reference_across_tiers_and_slack() {
        struct Unpack32Task<'a> {
            plan: &'static NarrowPlan,
            packed: &'a [u8],
        }
        impl SimdTask for Unpack32Task<'_> {
            type Output = [u8; 32];

            #[inline(always)]
            fn run<S: Simd>(self, simd: S) -> [u8; 32] {
                self.plan.unpack_32_safe(simd, self.packed).to_array()
            }
        }

        let tiers = all_supported_tiers();
        for width in 1..=7usize {
            let plan = NarrowPlan::for_width(width);
            let mask = (1u32 << width) - 1;
            let mut state = 0xD1B5_4A32_D192_ED03u64 ^ (width as u64);
            let expected: Vec<u32> = (0..32)
                .map(|i| {
                    state = state
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1_442_695_040_888_963_407);
                    match i {
                        0 => 0,
                        1 => mask,
                        15 => mask,
                        16 => mask >> 1,
                        31 => mask,
                        _ => ((state >> 32) as u32) & mask,
                    }
                })
                .collect();
            for extra in [0usize, 1, 7, 16, 32] {
                let packed = pack_values(&expected, width, true, extra);
                for &tier in &tiers {
                    let got = dispatch(tier, Unpack32Task { plan, packed: &packed });
                    let got_u32: Vec<u32> = got.iter().map(|&v| v as u32).collect();
                    assert_eq!(
                        got_u32, expected,
                        "unpack_32_safe mismatch tier={tier:?} width={width} extra={extra}"
                    );
                }
            }
        }
    }

    #[test]
    fn unpack_all_widths_and_all_tail_lengths_0_to_64() {
        let tiers = all_supported_tiers();
        for width in 0..=32usize {
            let plan = BitUnpackPlan::try_new(width).unwrap();
            let mask: u32 = if width == 0 {
                0
            } else if width == 32 {
                u32::MAX
            } else {
                (1u32 << width) - 1
            };
            for count in 0..=64usize {
                let expected: Vec<u32> = (0..count)
                    .map(|i| ((i as u32).wrapping_mul(2_654_435_761) ^ 0xA5A5_5A5A) & mask)
                    .collect();
                let packed = pack_values(&expected, width, true, 0);
                for &tier in &tiers {
                    let mut c = CollectConsumer {
                        values: Vec::with_capacity(count),
                        observed_max: 0,
                        dict_len: 0,
                    };
                    decode_bitpacked_stream::<false, _>(tier, plan, &packed, count, &mut c)
                        .unwrap();
                    assert_eq!(
                        c.values, expected,
                        "tail mismatch tier={tier:?} width={width} count={count}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_skip_does_not_pass_a_run_that_the_payload_cuts() -> ParquetResult<()> {
        fn skipped(payload: &[u8], count: usize) -> ParquetResult<SimdRleStream<'_>> {
            let mut stream = SimdRleStream::new(payload, 5, 0, 32);
            stream.skip(count)?;
            Ok(stream)
        }
        let is_end = |error: Option<ParquetError>| {
            error.is_some_and(|e| e.to_string().contains("Unexpected end of rle iterator"))
        };
        let values: Vec<u32> = (0..24).collect();
        // 3 values repeated, then a packed run of 24
        let mut payload = vec![3 << 1, 7, 3 << 1 | 1];
        payload.extend(pack_values(&values, 5, false, 0));
        for (count, expected) in [(0, 7), (2, 7), (3, 0), (26, 23)] {
            assert_eq!(expected, skipped(&payload, count)?.next_index()?, "{count}");
        }
        assert!(is_end(skipped(&payload, 27)?.next_index().err()));
        assert!(is_end(skipped(&payload, 28).err()));
        // the run says 24 values and has 16
        payload.truncate(payload.len() - 5);
        assert_eq!(15, skipped(&payload, 18)?.next_index()?);
        assert!(is_end(skipped(&payload, 19)?.next_index().err()));
        for count in [20, 26, 27, 1_000] {
            assert!(is_end(skipped(&payload, count).err()), "{count}");
        }
        // a repeated value that is not there
        assert!(is_end(skipped(&[3 << 1, 7, 9 << 1], 12).err()));
        Ok(())
    }

    #[test]
    fn a_stream_does_not_resume_outside_its_payload() {
        let mut stream = SimdRleStream::new(&[3 << 1, 7], 5, 0, 32);
        let error = stream
            .resume(ValuePosition { values: 9, offset: 3, ..Default::default() })
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("position 3 is outside the 2 bytes"),
            "{error}"
        );
    }

    #[test]
    fn direct_u32_plan_and_shuffle_32_match_reference_across_tiers() {
        struct Shuffle32Task {
            tables: u8x32,
            indexes: u8x32,
        }
        impl SimdTask for Shuffle32Task {
            type Output = [u8; 32];
            #[inline(always)]
            fn run<S: Simd>(self, simd: S) -> [u8; 32] {
                simd.shuffle_32(self.tables, self.indexes).to_array()
            }
        }

        let tables: [u8; 32] = std::array::from_fn(|i| (i as u8).wrapping_mul(7).wrapping_add(3));
        let indexes: [u8; 32] = std::array::from_fn(|i| {
            if i % 7 == 0 {
                0x80
            } else {
                ((i * 5 + 3) % 16) as u8
            }
        });
        let expected_shuf: [u8; 32] = std::array::from_fn(|i| {
            let idx = indexes[i];
            if idx & 0x80 != 0 {
                0
            } else {
                let lane = (i / 16) * 16;
                tables[lane + (idx as usize & 0x0F)]
            }
        });

        let vals: Vec<u32> = (0..75u32)
            .map(|i| i.wrapping_mul(0x0102_0305).wrapping_add(17))
            .collect();
        let packed = pack_values(&vals, 32, false, 0);
        let plan = BitUnpackPlan::try_new(32).unwrap();
        assert!(matches!(plan, BitUnpackPlan::U32));
        let max_val = *vals.iter().max().unwrap();

        for tier in all_supported_tiers() {
            let shuf = dispatch(
                tier,
                Shuffle32Task {
                    tables: u8x32::from_array(tables),
                    indexes: u8x32::from_array(indexes),
                },
            );
            assert_eq!(shuf, expected_shuf, "shuffle_32 mismatch tier={tier:?}");

            let mut c = CollectConsumer {
                values: Vec::new(),
                observed_max: 0,
                dict_len: max_val + 1,
            };
            decode_bitpacked_stream::<true, _>(tier, plan, &packed, vals.len(), &mut c).unwrap();
            assert_eq!(c.values, vals, "U32 stream mismatch tier={tier:?}");
            assert_eq!(c.observed_max, max_val, "U32 max mismatch tier={tier:?}");

            let mut pack_out = [0u32; WIDE_STEP];
            let pack_max = unpack_wide_pack(
                tier,
                plan.into_wide_pack(),
                &packed,
                19,
                &mut pack_out,
                true,
            );
            assert_eq!(&pack_out[..19], &vals[..19]);
            assert_eq!(pack_max, *vals[..19].iter().max().unwrap());
        }
    }
}
