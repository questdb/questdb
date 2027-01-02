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

//! SIMD tiers of the compute kernels.
//!
//! The per-row stages of the kernels (hashing a chunk of keys, comparing a
//! key with those of a cache line, turning a row mask into row indexes) run on
//! vector registers. QuestDB ships for AArch64 and x86-64 only and builds
//! without `target-cpu`, so the tiers are:
//!
//! - **AArch64: `Isa::Neon`.** NEON is part of the architecture.
//! - **x86-64: `Isa::Sse2`, `Isa::Avx2`, `Isa::Avx512`.** SSE2 is the
//!   baseline of x86-64; the higher tiers run where the CPU has them.
//!
//! [`Isa::detect`] picks the best tier once, when a kernel object is created,
//! and the object keeps it: every lane and every probe of one join runs
//! the same code. There is no portable scalar tier. A scalar implementation
//! exists in tests only, as the oracle that every tier must match bit for
//! bit.
//!
//! # How a tier runs
//!
//! Each tier implements [`Simd`] on a zero-sized token. A kernel entry point
//! implements [`SimdTask`], generic over the token, and [`dispatch`] runs it
//! with the token of a [`Tier`], a tier the CPU was checked to support. For
//! AVX2 and AVX-512, `dispatch` enters a `#[target_feature]` function first:
//! the task's body and every `#[inline(always)]` function it calls compile
//! inside it, so their intrinsics inline into straight-line vector code. A
//! closure is a function of its own without the tier's features, and nothing
//! guarantees that it inlines, so no closure calls into [`Simd`]: the vector
//! stages are loops.
//!
//! # Row masks
//!
//! The stages exchange 64 rows as the bits of a word rather than as index lists: filters
//! then cost a bit operation per row, and only the last stage turns the words into row
//! indexes, see [`RowList`].

#[cfg(target_arch = "x86_64")]
mod avx2;
#[cfg(target_arch = "x86_64")]
mod avx512;
mod bytes;
#[cfg(target_arch = "aarch64")]
mod neon;
mod row_list;
#[cfg(test)]
mod scalar;
#[cfg(target_arch = "x86_64")]
mod sse2;
#[cfg(test)]
mod tests;

#[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
compile_error!("the compute kernels support x86-64 and AArch64 only");

// The kernels read the low `W` bytes of a sign-extended word as a `W`-byte
// little-endian key.
#[cfg(target_endian = "big")]
compile_error!("the compute kernels support little-endian targets only");

pub use bytes::{has_any, Bytes};
#[cfg(target_arch = "aarch64")]
pub use neon::hash_lanes;
pub use row_list::{first_rows, RowList, WORD};

/// The 64 bits of `words` from bit `at` on. Those past the last word are 0.
#[inline(always)]
pub fn word_at(words: &[u64], at: usize) -> u64 {
    let (word, shift) = (at / 64, at % 64);
    let low = words.get(word).copied().unwrap_or(0) >> shift;
    if shift == 0 {
        low
    } else {
        low | words.get(word + 1).copied().unwrap_or(0) << (64 - shift)
    }
}

use crate::kernel::error::{KernelError, KernelResult};
use std::hint::select_unpredictable;
use std::ops::Sub;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::SimdFloat;
use std::simd::{
    f32x16, f64x8, i16x32, i32x16, i64x8, mask32x16, mask64x8, u16x32, u32x16, u64x8, u8x16, u8x32,
    u8x64, Mask, MaskElement, Select, Simd as StdSimd,
};
#[cfg(target_arch = "x86_64")]
use std::sync::OnceLock;

/// Rows per stage of the staged kernels. Big enough to keep many cache
/// misses in flight, small enough that the stage arrays stay in L1 and on
/// the stack.
pub const CHUNK: usize = 256;

/// A chunk of word keys: keys of 1, 2, 4 or 8 bytes, read as little-endian
/// signed integers and sign-extended to 64 bits.
///
/// A chunk of `len` rows repeats its last key up to the next multiple of
/// [`WORD_LANES`] (see [`Words::pad`]), so a primitive may process whole
/// vectors and still see only keys of the chunk.
#[derive(Clone)]
#[repr(C, align(64))]
pub struct Words(pub [u64; CHUNK]);

/// The most 64-bit lanes a tier processes at once (AVX-512).
pub const WORD_LANES: usize = 8;

impl Words {
    pub fn new() -> Self {
        Self([0; CHUNK])
    }

    /// Repeats key `len - 1` up to the next multiple of [`WORD_LANES`].
    #[inline(always)]
    pub fn pad(&mut self, len: usize) {
        if let Some(&last) = len.checked_sub(1).and_then(|i| self.0.get(i)) {
            let end = len.next_multiple_of(WORD_LANES).min(CHUNK);
            if let Some(tail) = self.0.get_mut(len..end) {
                tail.fill(last);
            }
        }
    }

    /// The words as bytes: word `i` is bytes `8 * i .. 8 * i + 8`, little
    /// endian.
    #[inline(always)]
    pub fn as_bytes(&self) -> &[u8; CHUNK * 8] {
        // SAFETY: `[u64; CHUNK]` and `[u8; CHUNK * 8]` have the same size,
        // every byte pattern is a valid `u8`, and `u8` needs no alignment.
        unsafe { &*(self.0.as_ptr() as *const [u8; CHUNK * 8]) }
    }
}

impl Default for Words {
    fn default() -> Self {
        Self::new()
    }
}

/// The range of a lane's integer keys: the smallest and largest key other
/// than the sentinel, and whether the sentinel (the type's smallest value,
/// QuestDB's NULL for INT and LONG) occurred. Empty while `min > max`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyRange {
    pub min: i64,
    pub max: i64,
    pub has_sentinel: bool,
}

impl KeyRange {
    pub const EMPTY: Self = Self { min: i64::MAX, max: i64::MIN, has_sentinel: false };

    pub fn is_empty(&self) -> bool {
        self.min > self.max
    }

    /// How far the ends of a range that is not empty lie apart.
    #[inline(always)]
    pub fn distance(&self) -> u64 {
        self.max.wrapping_sub(self.min) as u64
    }

    pub fn merge(self, other: Self) -> Self {
        Self {
            min: self.min.min(other.min),
            max: self.max.max(other.max),
            has_sentinel: self.has_sentinel || other.has_sentinel,
        }
    }
}

/// The vector primitives of one tier. Every method is `#[inline(always)]`
/// in every implementation, so that it compiles with the target features of
/// the [`dispatch`] function it inlines into.
pub trait Simd: Bytes {
    /// The bytes that all vector registers hold together.
    const REGISTER_BYTES: usize;

    /// Whether the tier multiplies and adds in one instruction.
    const HAS_FMA: bool;

    /// Whether the tier compares lanes of 64 bits in one instruction. What takes its place on
    /// SSE2 needs more instructions than the general registers do.
    const COMPARES_WORDS: bool;

    /// Whether the tier has an instruction that orders vectors of 64-bit integers,
    /// which SSE2 lacks.
    const HAS_I64_ORDER: bool;

    /// Whether the tier has an instruction that orders vectors of 32-bit integers.
    const HAS_I32_ORDER: bool;

    /// Whether the tier has an instruction that orders vectors of IEEE-754 floating-point values.
    const HAS_F64_ORDER: bool;

    /// Whether the tier has an instruction for [`Simd::shuffle`], which SSE2 lacks.
    const HAS_SHUFFLE: bool;

    /// Whether counting finite float lanes directly is cheaper than counting non-finite ones.
    const COUNTS_FINITE: bool = false;

    /// Whether the tier converts 64-bit integer vectors to and from `f64` in one instruction
    /// (AArch64 NEON `scvtf`/`fcvtzs`, x86-64 AVX-512DQ `vcvtqq2pd`/`vcvttpd2qq`).
    const HAS_LONG_CONVERSIONS: bool = cfg!(target_arch = "aarch64");

    /// Maximum bit positions a register-resident small bitset probe supports on this tier
    /// (`1024` on AVX-512 and NEON, `256` on AVX2, `0` on SSE2/Scalar).
    const REG_BITSET_MAX_BITS: usize = 0;

    /// Whether this tier benefits from wide (256/512-bit) 4x8-byte transposed gather (AVX2 and
    /// AVX-512). 128-bit NEON achieves higher gather bandwidth writing one column stream at a time
    /// while still benefiting from 4x8-byte transposed scatter.
    const HAS_WIDE_GATHER_4X8: bool = false;

    /// Sets `hashes[i]` to the word hash ([`crate::kernel::hash`]) of
    /// `words[i]` for every `i < len`. The lanes after `len`, up to the next
    /// multiple of [`WORD_LANES`], may be hashed too.
    fn hash_words(self, words: &Words, hashes: &mut [u64; CHUNK], len: usize);

    /// Folds the first `len` keys of `words`, padded as [`Words`] says, into
    /// `range`. `sentinel` counts in `has_sentinel` only, never in the min or
    /// max.
    fn fold_range(self, words: &Words, len: usize, sentinel: i64, range: &mut KeyRange);

    /// The number beside `word` in `line`, one cache line of a
    /// [`crate::kernel::key_map`]: 5 words and 6 numbers, the last of them 0. Returns 0
    /// when no word equals, and the number of any that does when several do.
    fn number_of_u64(self, line: &[u32; 16], word: u64) -> u32;

    /// [`Self::number_of_u64`] for a line of 4-byte words: 7 of them, 4 unused bytes and
    /// 8 numbers.
    fn number_of_u32(self, line: &[u32; 16], word: u32) -> u32;

    /// [`Self::number_of_u64`] for a line of 16-byte keys: 3 of them and 4 numbers.
    fn number_of_pair(self, line: &[u32; 16], pair: [u64; 2]) -> u32;

    /// The bytes of `table` that the lanes of `indexes` name: each lane below 16
    /// names one, and a lane of 128 or more becomes 0.
    fn shuffle(self, table: u8x16, indexes: u8x16) -> u8x16;

    /// [`Simd::shuffle`] in each of the 2 lanes of 16 bytes.
    #[inline(always)]
    fn shuffle_256(self, tables: u8x32, indexes: u8x32) -> u8x32 {
        let t = tables.to_array();
        let idx = indexes.to_array();
        let lo = self.shuffle(u8x16::from_slice(&t[..16]), u8x16::from_slice(&idx[..16]));
        let hi = self.shuffle(u8x16::from_slice(&t[16..]), u8x16::from_slice(&idx[16..]));
        let mut out = [0u8; 32];
        out[..16].copy_from_slice(lo.as_array());
        out[16..].copy_from_slice(hi.as_array());
        u8x32::from_array(out)
    }

    /// [`Simd::shuffle`] in each of the 4 lanes of 16 bytes.
    #[inline(always)]
    fn shuffle_lanes(self, tables: u8x64, indexes: u8x64) -> u8x64 {
        let mut shuffled = [0; 64];
        let (tables, indexes) = (tables.to_array(), indexes.to_array());
        let lanes = shuffled.as_chunks_mut::<16>().0.iter_mut();
        let sources = tables.as_chunks().0.iter().zip(indexes.as_chunks().0);
        for (lane, (table, indexes)) in lanes.zip(sources) {
            let bytes = self.shuffle(u8x16::from_array(*table), u8x16::from_array(*indexes));
            *lane = bytes.to_array();
        }
        u8x64::from_array(shuffled)
    }

    /// Writes 8 words to `out`: that of each set bit of `mask` is the next of `values`, and the
    /// others are those of `null`, which repeats. Returns the values behind those taken.
    ///
    /// `values` may be the last of the rows that `out` goes over: no value then lies before its row,
    /// and none is overwritten before it is read.
    ///
    /// # Safety
    /// 8 words at `values` are readable and 8 at `out` writable.
    #[inline(always)]
    unsafe fn expand_u64(
        self,
        values: *const u64,
        mask: u8,
        null: [u64; 2],
        out: *mut u64,
    ) -> *const u64 {
        // SAFETY: forwarded to the caller.
        unsafe { expand_each(values, mask, null, out) }
    }

    /// [`Simd::expand_u64`] for words of 4 bytes.
    ///
    /// # Safety
    /// As for [`Simd::expand_u64`].
    #[inline(always)]
    unsafe fn expand_u32(
        self,
        values: *const u32,
        mask: u8,
        null: u32,
        out: *mut u32,
    ) -> *const u32 {
        // SAFETY: forwarded to the caller.
        unsafe { expand_each(values, mask, [null], out) }
    }

    /// Adds the sum of each two neighbours of `values` to a lane of `sums`.
    fn add_pairs(self, sums: i32x16, values: i16x32) -> i32x16;

    /// The lanes that are infinite or NaN: 0 times such a value is NaN. A tier that tells it
    /// for less overrides it.
    #[inline(always)]
    fn is_nonfinite_f32(self, values: f32x16) -> mask32x16 {
        let zeros = values * f32x16::splat(0.0);
        zeros.simd_ne(zeros)
    }

    /// [`Self::is_nonfinite_f32`] for DOUBLE values.
    #[inline(always)]
    fn is_nonfinite_f64(self, values: f64x8) -> mask64x8 {
        let zeros = values * f64x8::splat(0.0);
        zeros.simd_ne(zeros)
    }

    /// The lanes that are finite (neither infinite nor NaN).
    #[inline(always)]
    fn is_finite_f32(self, values: f32x16) -> mask32x16 {
        !self.is_nonfinite_f32(values)
    }

    /// [`Self::is_finite_f32`] for DOUBLE values.
    #[inline(always)]
    fn is_finite_f64(self, values: f64x8) -> mask64x8 {
        !self.is_nonfinite_f64(values)
    }

    /// Java's `(double) long` of each lane, using native vector instructions where available.
    #[cfg(feature = "batch-engine")]
    #[inline(always)]
    fn i64_to_f64(self, values: i64x8) -> f64x8 {
        crate::kernel::expr::ops::cast::l2d(values)
    }

    /// Java's `(long) double` of each non-NaN lane, saturating outside `[i64::MIN, i64::MAX]`.
    ///
    /// NaN lanes produce an unspecified (always valid, UB-free) integer: `i64::MIN` on AVX-512,
    /// `0` on AArch64 NEON and Scalar, and `cast::d2l` bits on SSE2/AVX2. Callers must mask NaN
    /// lanes separately.
    #[cfg(feature = "batch-engine")]
    #[inline(always)]
    fn f64_to_i64_sat(self, values: f64x8) -> i64x8 {
        if cfg!(target_arch = "aarch64") {
            return values.cast();
        }
        let (min, max) = (f64x8::splat(i64::MIN as f64), f64x8::splat(i64::MAX as f64));
        let clamped = values.simd_clamp(min, max);
        // 2^63 wraps to the smallest long; adding -1 restores i64::MAX
        crate::kernel::expr::ops::cast::d2l(clamped) + clamped.simd_eq(max).to_simd()
    }

    /// Adds 1 to each lane of `counts` where `mask` holds.
    #[inline(always)]
    fn add_mask<M: MaskElement, const N: usize>(
        self,
        counts: StdSimd<M, N>,
        mask: Mask<M, N>,
    ) -> StdSimd<M, N>
    where
        StdSimd<M, N>: Sub<Output = StdSimd<M, N>>,
    {
        counts - mask.to_simd()
    }

    /// Adds `values` to `acc` only in lanes where `mask` holds, preserving `acc` (including
    /// `-0.0`) in all other lanes.
    #[inline(always)]
    fn mask_add_f64(self, acc: f64x8, mask: mask64x8, values: f64x8) -> f64x8 {
        acc + mask.select(values, f64x8::splat(-0.0))
    }

    /// [`Self::mask_add_f64`] for FLOAT values.
    #[inline(always)]
    fn mask_add_f32(self, acc: f32x16, mask: mask32x16, values: f32x16) -> f32x16 {
        acc + mask.select(values, f32x16::splat(-0.0))
    }

    /// Bitmask of finite (non-NULL) FLOAT values among `values[0..64]`.
    #[inline(always)]
    fn non_null_mask_f32_64(self, values: &[f32; 64]) -> u64 {
        let mut mask = 0u64;
        for (i, chunk) in values.as_chunks::<16>().0.iter().enumerate() {
            let finite = self.is_finite_f32(f32x16::from_array(*chunk)).to_bitmask();
            mask |= finite << (i * 16);
        }
        mask
    }

    /// Bitmask of finite (non-NULL) DOUBLE values among `values[0..64]`.
    #[inline(always)]
    fn non_null_mask_f64_64(self, values: &[f64; 64]) -> u64 {
        let mut mask = 0u64;
        for (i, chunk) in values.as_chunks::<8>().0.iter().enumerate() {
            let finite = self.is_finite_f64(f64x8::from_array(*chunk)).to_bitmask();
            mask |= finite << (i * 8);
        }
        mask
    }

    /// Bitmask of lanes in `values[0..64]` that do not equal `null`.
    #[inline(always)]
    fn ne_mask_u64_64(self, values: &[u64; 64], null: u64) -> u64 {
        let null = u64x8::splat(null);
        let mut mask = 0u64;
        for (i, chunk) in values.as_chunks::<8>().0.iter().enumerate() {
            let present = u64x8::from_array(*chunk).simd_ne(null).to_bitmask();
            mask |= present << (i * 8);
        }
        mask
    }

    /// [`Self::ne_mask_u64_64`] for 32-bit lanes.
    #[inline(always)]
    fn ne_mask_u32_64(self, values: &[u32; 64], null: u32) -> u64 {
        let null = u32x16::splat(null);
        let mut mask = 0u64;
        for (i, chunk) in values.as_chunks::<16>().0.iter().enumerate() {
            let present = u32x16::from_array(*chunk).simd_ne(null).to_bitmask();
            mask |= present << (i * 16);
        }
        mask
    }

    /// [`Self::ne_mask_u64_64`] for 16-bit lanes.
    #[inline(always)]
    fn ne_mask_u16_64(self, values: &[u16; 64], null: u16) -> u64 {
        let null = u16x32::splat(null);
        let mut mask = 0u64;
        for (i, chunk) in values.as_chunks::<32>().0.iter().enumerate() {
            let present = u16x32::from_array(*chunk).simd_ne(null).to_bitmask();
            mask |= present << (i * 32);
        }
        mask
    }

    /// [`Self::ne_mask_u64_64`] for 8-bit lanes.
    #[inline(always)]
    fn ne_mask_u8_64(self, values: &[u8; 64], null: u8) -> u64 {
        u8x64::from_array(*values)
            .simd_ne(u8x64::splat(null))
            .to_bitmask()
    }

    /// Bitmask of non-NULL (`!= i64::MIN`) LONG / TIMESTAMP / DATE / DECIMAL64 values among
    /// `values[0..64]`.
    #[inline(always)]
    fn non_null_mask_i64_64(self, values: &[i64; 64]) -> u64 {
        // SAFETY: `[i64; 64]` and `[u64; 64]` share size, alignment, and valid bit patterns.
        let raw = unsafe { &*(values.as_ptr() as *const [u64; 64]) };
        self.ne_mask_u64_64(raw, i64::MIN as u64)
    }

    /// Bitmask of non-NULL (`!= i32::MIN`) INT / SYMBOL / DECIMAL32 values among `values[0..64]`.
    #[inline(always)]
    fn non_null_mask_i32_64(self, values: &[i32; 64]) -> u64 {
        // SAFETY: `[i32; 64]` and `[u32; 64]` share size, alignment, and valid bit patterns.
        let raw = unsafe { &*(values.as_ptr() as *const [u32; 64]) };
        self.ne_mask_u32_64(raw, i32::MIN as u32)
    }

    /// A BOOLEAN per lane: 1 where `mask` is set, else 0.
    #[inline(always)]
    fn booleans<M: MaskElement>(self, mask: Mask<M, 32>) -> u8x32 {
        booleans(mask)
    }

    /// Tests 64 bit offsets in `d` against the small bitset in `table[..word_count]` (zero-padded
    /// to 16 words) and returns a 64-bit hit mask masked by `valid_mask`.
    ///
    /// Active lanes (where `valid_mask` has bit `i` set) must satisfy `offset < word_count * 64`
    /// and `word_count * 64 <= Self::REG_BITSET_MAX_BITS`. Inactive lanes may hold arbitrary bits.
    #[inline(always)]
    fn reg_bitset_u64_64(
        self,
        table: &[u64; 16],
        _word_count: usize,
        d: &[u64x8; 8],
        valid_mask: u64,
    ) -> u64 {
        let mut hits = 0u64;
        let mut rem = valid_mask;
        while rem != 0 {
            let lane = rem.trailing_zeros() as usize;
            rem &= rem - 1;
            let off = d[lane >> 3].as_array()[lane & 7] as usize;
            hits |= ((table[off >> 6] >> (off & 63)) & 1) << lane;
        }
        hits
    }

    /// [`Self::reg_bitset_u64_64`] for 32-bit bit offsets.
    #[inline(always)]
    fn reg_bitset_u32_64(
        self,
        table: &[u64; 16],
        _word_count: usize,
        d: &[u32x16; 4],
        valid_mask: u64,
    ) -> u64 {
        let mut hits = 0u64;
        let mut rem = valid_mask;
        while rem != 0 {
            let lane = rem.trailing_zeros() as usize;
            rem &= rem - 1;
            let off = d[lane >> 4].as_array()[lane & 15] as usize;
            hits |= ((table[off >> 6] >> (off & 63)) & 1) << lane;
        }
        hits
    }

    /// [`Self::reg_bitset_u64_64`] for 16-bit bit offsets.
    #[inline(always)]
    fn reg_bitset_u16_64(
        self,
        table: &[u64; 16],
        _word_count: usize,
        d: &[u16x32; 2],
        valid_mask: u64,
    ) -> u64 {
        let mut hits = 0u64;
        let mut rem = valid_mask;
        while rem != 0 {
            let lane = rem.trailing_zeros() as usize;
            rem &= rem - 1;
            let off = d[lane >> 5].as_array()[lane & 31] as usize;
            hits |= ((table[off >> 6] >> (off & 63)) & 1) << lane;
        }
        hits
    }

    /// [`Self::reg_bitset_u64_64`] for 8-bit bit offsets (`<= 256` bits).
    #[inline(always)]
    fn reg_bitset_u8_64(
        self,
        table: &[u64; 16],
        _word_count: usize,
        d: u8x64,
        valid_mask: u64,
    ) -> u64 {
        let arr = d.as_array();
        let mut hits = 0u64;
        let mut rem = valid_mask;
        while rem != 0 {
            let lane = rem.trailing_zeros() as usize;
            rem &= rem - 1;
            let off = arr[lane] as usize;
            hits |= ((table[off >> 6] >> (off & 63)) & 1) << lane;
        }
        hits
    }

    /// Gathers `count` rows of 4 adjacent 8-byte fields (`32` bytes per row at `stride` bytes
    /// apart starting at `src_base`) into four dense `u64` column buffers `dst[0..4]` using a
    /// SIMD 4x4 8-byte matrix transpose where supported.
    ///
    /// # Safety
    /// Every row `i in 0..count` has 32 readable bytes at `src_base.add(i * stride)`, and each
    /// `dst[c]` has `count` writable `u64` slots non-overlapping with `src_base`.
    #[inline(always)]
    unsafe fn gather_4x8_stride(
        self,
        src_base: *const u8,
        stride: usize,
        dst: [*mut u64; 4],
        count: usize,
    ) {
        let mut p = src_base;
        for i in 0..count {
            // SAFETY: forwarded to the caller.
            unsafe {
                let row = p as *const u64;
                dst[0].add(i).write(row.read_unaligned());
                dst[1].add(i).write(row.add(1).read_unaligned());
                dst[2].add(i).write(row.add(2).read_unaligned());
                dst[3].add(i).write(row.add(3).read_unaligned());
                p = p.add(stride);
            }
        }
    }

    /// Scatters `count` rows from four dense `u64` column buffers `src[0..4]` into 4 adjacent
    /// 8-byte fields (`32` bytes per row at `stride` bytes apart starting at `dst_base`) using a
    /// SIMD 4x4 8-byte matrix transpose where supported.
    ///
    /// # Safety
    /// Each `src[c]` has `count` readable `u64` elements, and every row `i in 0..count` has 32
    /// writable bytes at `dst_base.add(i * stride)` non-overlapping with `src`.
    #[inline(always)]
    unsafe fn scatter_4x8_stride(
        self,
        src: [*const u64; 4],
        dst_base: *mut u8,
        stride: usize,
        count: usize,
    ) {
        let mut p = dst_base;
        for i in 0..count {
            // SAFETY: forwarded to the caller.
            unsafe {
                let row = p as *mut u64;
                row.write_unaligned(src[0].add(i).read());
                row.add(1).write_unaligned(src[1].add(i).read());
                row.add(2).write_unaligned(src[2].add(i).read());
                row.add(3).write_unaligned(src[3].add(i).read());
                p = p.add(stride);
            }
        }
    }

    /// Gathers 4 adjacent 8-byte fields (`32` bytes at `row + offset` for each `row` in `rows`)
    /// into four dense `u64` column buffers `dst[0..4]` using a SIMD 4x4 8-byte matrix transpose
    /// where supported. Works for both contiguous and scattered row addresses without a stride
    /// scan.
    ///
    /// # Safety
    /// Every address in `rows` has 32 readable bytes at `offset`, and each `dst[c]` has
    /// `rows.len()` writable `u64` slots non-overlapping with `rows`.
    #[inline(always)]
    unsafe fn gather_4x8_rows(self, rows: &[u64], offset: usize, dst: [*mut u64; 4]) {
        for (i, &r) in rows.iter().enumerate() {
            // SAFETY: forwarded to the caller.
            unsafe {
                let row = (r as usize + offset) as *const u64;
                dst[0].add(i).write(row.read_unaligned());
                dst[1].add(i).write(row.add(1).read_unaligned());
                dst[2].add(i).write(row.add(2).read_unaligned());
                dst[3].add(i).write(row.add(3).read_unaligned());
            }
        }
    }

    /// Scatters four dense `u64` column buffers `src[0..4]` into 4 adjacent 8-byte fields (`32`
    /// bytes at `row + offset` for each `row` in `rows`) using a SIMD 4x4 8-byte matrix transpose
    /// where supported. Works for both contiguous and scattered row addresses without a stride
    /// scan.
    ///
    /// # Safety
    /// Each `src[c]` has `rows.len()` readable `u64` elements, and every address in `rows` has 32
    /// writable bytes at `offset` non-overlapping with `src` and `rows`.
    #[inline(always)]
    unsafe fn scatter_4x8_rows(self, src: [*const u64; 4], rows: &[u64], offset: usize) {
        for (i, &r) in rows.iter().enumerate() {
            // SAFETY: forwarded to the caller.
            unsafe {
                let row = (r as usize + offset) as *mut u64;
                row.write_unaligned(src[0].add(i).read());
                row.add(1).write_unaligned(src[1].add(i).read());
                row.add(2).write_unaligned(src[2].add(i).read());
                row.add(3).write_unaligned(src[3].add(i).read());
            }
        }
    }

    /// Writes `first` plus the number of each set bit of `rows` to `out`, in ascending order,
    /// and returns how many there are.
    ///
    /// # Safety
    /// `out` has room for 64 rows. Those behind the ones that count may change.
    unsafe fn write_rows(self, rows: u64, first: u32, out: *mut u32) -> usize;

    /// Writes those of `rows` whose bits are set in `kept` to `out`, in their order, and
    /// returns how many there are.
    ///
    /// # Safety
    /// `out` has room for 8 rows. Those behind the ones that count may change.
    unsafe fn write_kept(self, rows: &[u32; 8], kept: u8, out: *mut u32) -> usize;

    /// Returns the largest value in `values`, or `0` when empty.
    #[inline(always)]
    fn max_u32(self, values: &[u32]) -> u32 {
        values.iter().copied().fold(0, u32::max)
    }

    /// Compresses the 64 `u8` elements at `src` whose bits are set in `mask` into `dst`,
    /// preserving order, and returns `mask.count_ones() as usize`.
    ///
    /// # Safety
    /// `src` holds at least 64 readable elements and `dst` has room for at least 64 writable
    /// elements (elements beyond the returned count may be overwritten as scratch). `src` and
    /// `dst` must either be disjoint or satisfy `dst <= src`.
    #[inline(always)]
    unsafe fn compress_u8_64(self, src: *const u8, mask: u64, dst: *mut u8) -> usize {
        // SAFETY: forwarded to the caller.
        unsafe { compress_each_64(src, mask, dst) }
    }

    /// [`Self::compress_u8_64`] for 16-bit elements.
    ///
    /// # Safety
    /// As for [`Self::compress_u8_64`].
    #[inline(always)]
    unsafe fn compress_u16_64(self, src: *const u16, mask: u64, dst: *mut u16) -> usize {
        // SAFETY: forwarded to the caller.
        unsafe { compress_each_64(src, mask, dst) }
    }

    /// [`Self::compress_u8_64`] for 32-bit elements.
    ///
    /// # Safety
    /// As for [`Self::compress_u8_64`].
    #[inline(always)]
    unsafe fn compress_u32_64(self, src: *const u32, mask: u64, dst: *mut u32) -> usize {
        // SAFETY: forwarded to the caller.
        unsafe { compress_each_64(src, mask, dst) }
    }

    /// [`Self::compress_u8_64`] for 64-bit elements.
    ///
    /// # Safety
    /// As for [`Self::compress_u8_64`].
    #[inline(always)]
    unsafe fn compress_u64_64(self, src: *const u64, mask: u64, dst: *mut u64) -> usize {
        // SAFETY: forwarded to the caller.
        unsafe { compress_each_64(src, mask, dst) }
    }

    /// Returns whether `values` continues a non-decreasing sequence of `Ordered` key places
    /// (signed non-sentinel keys ascending, with `sentinel` keys sorted at the very end after all
    /// non-sentinel keys), updating `prev` and `has_seen_sentinel`.
    #[inline(always)]
    fn is_non_decreasing_i64(
        self,
        values: &[i64],
        sentinel: i64,
        prev: &mut Option<i64>,
        has_seen_sentinel: &mut bool,
    ) -> bool {
        is_non_decreasing_i64_scalar(values, sentinel, prev, has_seen_sentinel)
    }

    /// Writes a 64-byte cache line from `src` to 64-byte-aligned `dst` using a non-temporal
    /// streaming store where supported (bypassing cache allocation), or a regular 64-byte copy
    /// on tiers without streaming stores. Call [`Self::stream_fence`] once after a batch of
    /// streaming stores before subsequent loads read `dst`.
    ///
    /// # Safety
    /// `src` points to 64 readable bytes, `dst` is 64-byte aligned and points to 64 writable
    /// bytes disjoint from `src`.
    #[inline(always)]
    unsafe fn stream_line_64(self, dst: *mut u8, src: *const u8) {
        debug_assert!((dst as usize).is_multiple_of(64));
        // SAFETY: forwarded to the caller.
        unsafe { std::ptr::copy_nonoverlapping(src, dst, 64) };
    }

    /// Orders all preceding [`Self::stream_line_64`] non-temporal stores before subsequent
    /// memory operations.
    #[inline(always)]
    fn stream_fence(self) {}

    /// Runs `task` in an out-of-line function compiled with this tier's target features,
    /// sharing one copy per `(tier, task)` across callers without dropping back to baseline SSE2.
    #[inline(never)]
    fn call<T: SimdTask>(self, task: T) -> T::Output {
        task.run(self)
    }
}

/// A computation generic over the SIMD tier: [`dispatch`] runs it with the
/// token of one tier. Implementations mark `run` `#[inline(always)]`.
pub trait SimdTask {
    type Output;

    fn run<S: Simd>(self, simd: S) -> Self::Output;
}

/// An instruction set tier of the kernels.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Isa {
    #[cfg(target_arch = "aarch64")]
    Neon,
    #[cfg(target_arch = "x86_64")]
    Sse2,
    /// AVX2 with FMA, POPCNT, BMI1 and BMI2: Intel Haswell and AMD Excavator on.
    #[cfg(target_arch = "x86_64")]
    Avx2,
    /// AVX-512 F, BW, VL and DQ with FMA, POPCNT, BMI1 and BMI2: Intel Skylake-SP and AMD Zen 4 on.
    #[cfg(target_arch = "x86_64")]
    Avx512,
    /// The scalar oracle the other tiers must match.
    #[cfg(test)]
    Scalar,
}

impl Isa {
    /// Every tier of this architecture, best first.
    pub const ALL: &'static [Isa] = &[
        #[cfg(target_arch = "x86_64")]
        Isa::Avx512,
        #[cfg(target_arch = "x86_64")]
        Isa::Avx2,
        #[cfg(target_arch = "x86_64")]
        Isa::Sse2,
        #[cfg(target_arch = "aarch64")]
        Isa::Neon,
        #[cfg(test)]
        Isa::Scalar,
    ];

    /// The best tier this CPU supports.
    pub fn detect() -> Isa {
        #[cfg(target_arch = "aarch64")]
        {
            Isa::Neon
        }
        #[cfg(target_arch = "x86_64")]
        {
            // kernels ask for each batch, and a check of a tier tests a word for each of its features
            static BEST: OnceLock<Isa> = OnceLock::new();
            *BEST.get_or_init(|| {
                if Isa::Avx512.is_supported() {
                    Isa::Avx512
                } else if Isa::Avx2.is_supported() {
                    Isa::Avx2
                } else {
                    Isa::Sse2
                }
            })
        }
    }

    /// Whether this CPU runs the tier.
    pub fn is_supported(self) -> bool {
        #[cfg(test)]
        if self.is_forced() {
            return true;
        }
        match self {
            #[cfg(target_arch = "aarch64")]
            Isa::Neon => true,
            #[cfg(target_arch = "x86_64")]
            Isa::Sse2 => true,
            #[cfg(target_arch = "x86_64")]
            Isa::Avx2 => {
                is_x86_feature_detected!("avx2")
                    && is_x86_feature_detected!("fma")
                    && is_x86_feature_detected!("popcnt")
                    && is_x86_feature_detected!("bmi1")
                    && is_x86_feature_detected!("bmi2")
            }
            #[cfg(target_arch = "x86_64")]
            Isa::Avx512 => {
                is_x86_feature_detected!("avx512f")
                    && is_x86_feature_detected!("avx512bw")
                    && is_x86_feature_detected!("avx512vl")
                    && is_x86_feature_detected!("avx512dq")
                    && is_x86_feature_detected!("fma")
                    && is_x86_feature_detected!("popcnt")
                    && is_x86_feature_detected!("bmi1")
                    && is_x86_feature_detected!("bmi2")
            }
            #[cfg(test)]
            Isa::Scalar => true,
        }
    }

    /// Tests only: whether `QDB_KERNEL_TEST_FORCE_ISA`, a comma-separated
    /// list of tier names, declares the tier supported whatever CPUID says.
    /// Rosetta 2 runs AVX2 code but hides AVX2 from CPUID, so x86-64 tests
    /// under Rosetta force `avx2` to test that tier.
    #[cfg(test)]
    fn is_forced(self) -> bool {
        std::env::var("QDB_KERNEL_TEST_FORCE_ISA")
            .is_ok_and(|names| names.split(',').any(|name| name.trim() == self.name()))
    }

    /// The tier's name, as diagnostics print it.
    pub fn name(self) -> &'static str {
        match self {
            #[cfg(target_arch = "aarch64")]
            Isa::Neon => "neon",
            #[cfg(target_arch = "x86_64")]
            Isa::Sse2 => "sse2",
            #[cfg(target_arch = "x86_64")]
            Isa::Avx2 => "avx2",
            #[cfg(target_arch = "x86_64")]
            Isa::Avx512 => "avx512",
            #[cfg(test)]
            Isa::Scalar => "scalar",
        }
    }

    /// The tier named `name` ([`Self::name`]), for benchmarks that compare
    /// tiers.
    pub fn from_name(name: &str) -> Option<Isa> {
        Self::ALL.iter().copied().find(|isa| isa.name() == name)
    }

    /// Maximum bitset size (in bits) supported by register-resident `reg_bitset_*_64` on this ISA.
    #[inline(always)]
    pub const fn reg_bitset_max_bits(self) -> usize {
        match self {
            #[cfg(target_arch = "aarch64")]
            Isa::Neon => neon::Neon::REG_BITSET_MAX_BITS,
            #[cfg(target_arch = "x86_64")]
            Isa::Sse2 => sse2::Sse2::REG_BITSET_MAX_BITS,
            #[cfg(target_arch = "x86_64")]
            Isa::Avx2 => avx2::Avx2::REG_BITSET_MAX_BITS,
            #[cfg(target_arch = "x86_64")]
            Isa::Avx512 => avx512::Avx512::REG_BITSET_MAX_BITS,
            #[cfg(test)]
            Isa::Scalar => scalar::Scalar::REG_BITSET_MAX_BITS,
        }
    }
}

/// A tier this CPU supports. Holding one is the proof [`dispatch`] needs to
/// run the tier's instructions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tier(Isa);

impl Tier {
    /// The best tier of this CPU.
    pub fn detect() -> Self {
        Self(Isa::detect())
    }

    /// `isa`, if this CPU supports it.
    pub fn new(isa: Isa) -> KernelResult<Self> {
        if isa.is_supported() {
            Ok(Self(isa))
        } else {
            Err(KernelError::invalid(format!(
                "the CPU does not support the instruction set [isa={}]",
                isa.name()
            )))
        }
    }

    pub fn isa(self) -> Isa {
        self.0
    }

    /// The tier, if its registers hold 512 bits.
    #[inline]
    pub fn wide(self) -> Option<Wide> {
        match self.0 {
            #[cfg(target_arch = "x86_64")]
            Isa::Avx512 => Some(Wide::Avx512),
            #[cfg(test)]
            Isa::Scalar => Some(Wide::Scalar),
            _ => None,
        }
    }

    /// Whether this tier benefits from wide (256/512-bit) 4x8-byte transposed gather.
    #[inline(always)]
    pub fn has_wide_gather_4x8(self) -> bool {
        match self.0 {
            #[cfg(target_arch = "x86_64")]
            Isa::Avx2 | Isa::Avx512 => true,
            _ => false,
        }
    }

    /// Maximum bitset size (in bits) supported by register-resident `reg_bitset_*_64` on this tier.
    #[inline(always)]
    pub const fn reg_bitset_max_bits(self) -> usize {
        self.0.reg_bitset_max_bits()
    }
}

/// A tier whose registers hold 512 bits, see [`Tier::wide`]. AArch64 has none.
#[derive(Clone, Copy)]
pub enum Wide {
    #[cfg(target_arch = "x86_64")]
    Avx512,
    /// Tests only: runs on any CPU what this tier runs, with the same vectors.
    #[cfg(test)]
    Scalar,
}

impl Wide {
    /// As [`dispatch`], for a task that only such a tier runs.
    #[inline]
    #[cfg_attr(not(any(target_arch = "x86_64", test)), allow(unused_variables))]
    pub fn run<T: SimdTask>(self, task: T) -> T::Output {
        match self {
            // SAFETY: the CPU supports the tier, which only `Tier::wide` returns.
            #[cfg(target_arch = "x86_64")]
            Wide::Avx512 => unsafe { avx512::run(task) },
            #[cfg(test)]
            Wide::Scalar => task.run(scalar::Scalar),
        }
    }
}

/// Runs `task` with the token of `tier`.
#[inline]
pub fn dispatch<T: SimdTask>(tier: Tier, task: T) -> T::Output {
    match tier.0 {
        #[cfg(target_arch = "aarch64")]
        Isa::Neon => task.run(neon::Neon),
        #[cfg(target_arch = "x86_64")]
        Isa::Sse2 => task.run(sse2::Sse2),
        // SAFETY: a `Tier` holds only tiers the CPU supports.
        #[cfg(target_arch = "x86_64")]
        Isa::Avx2 => unsafe { avx2::run(task) },
        // SAFETY: as for AVX2.
        #[cfg(target_arch = "x86_64")]
        Isa::Avx512 => unsafe { avx512::run(task) },
        #[cfg(test)]
        Isa::Scalar => task.run(scalar::Scalar),
    }
}

/// [`Simd::booleans`] as the compiler narrows masks.
#[inline(always)]
fn booleans<M: MaskElement>(mask: Mask<M, 32>) -> u8x32 {
    mask.cast::<i8>().select(u8x32::splat(1), u8x32::splat(0))
}

/// The number beside the first of the 3 pairs of a line whose words are both `equal`, a bit
/// for each word, or the last number, see [`Simd::number_of_pair`].
#[cfg(target_arch = "x86_64")]
#[inline(always)]
fn number_beside(line: &[u32; 16], equal: u32) -> u32 {
    // the words from 6 on are numbers
    let found = equal & equal >> 1 & 0b01_0101 | 1 << 6;
    // two words of a pair for every 4 bytes of a number
    let offset = found.trailing_zeros() as usize * 2;
    // SAFETY: the offset is 0, 4, 8 or 12, and 4 numbers follow the pairs.
    unsafe { *line.as_ptr().add(12).byte_add(offset) }
}

/// [`Simd::shuffle`] a lane at a time.
#[cfg(any(test, target_arch = "x86_64"))]
#[inline(always)]
fn shuffle_each(table: u8x16, indexes: u8x16) -> u8x16 {
    let table = table.to_array();
    let byte = |index: u8| {
        if index < 128 {
            table[index as usize % 16]
        } else {
            0
        }
    };
    u8x16::from_array(indexes.to_array().map(byte))
}

/// [`Simd::expand_u64`] a lane at a time.
///
/// # Safety
/// As for [`Simd::expand_u64`].
#[inline(always)]
unsafe fn expand_each<T: Copy, const N: usize>(
    values: *const T,
    mask: u8,
    null: [T; N],
    out: *mut T,
) -> *const T {
    let mut values = values;
    for lane in 0..8 {
        let bit = mask as usize >> lane & 1;
        // SAFETY: at most 7 values precede the one of a lane, and there are 8 lanes.
        unsafe {
            *out.add(lane) = select_unpredictable(bit != 0, *values, null[lane % N]);
            values = values.add(bit);
        }
    }
    values
}

/// For each mask of `LANES` bits, the place among the values of the set bits that each lane takes, and
/// 128 for the lane of a clear bit.
const fn build_expand<const LANES: usize, const MASKS: usize>() -> [[u8; LANES]; MASKS] {
    let mut table = [[128u8; LANES]; MASKS];
    let mut mask = 0;
    while mask < MASKS {
        let mut taken = 0;
        let mut lane = 0;
        while lane < LANES {
            if mask >> lane & 1 != 0 {
                table[mask][lane] = taken;
                taken += 1;
            }
            lane += 1;
        }
        mask += 1;
    }
    table
}

/// Scalar fallback for [`Simd::compress_u8_64`]..[`Simd::compress_u64_64`].
///
/// # Safety
/// As for [`Simd::compress_u8_64`].
#[inline(always)]
unsafe fn compress_each_64<T: Copy>(src: *const T, mask: u64, dst: *mut T) -> usize {
    if mask == 0 {
        return 0;
    }
    if mask == u64::MAX {
        if src != dst {
            // SAFETY: caller guarantees 64 readable elements at `src` and 64 writable at `dst`;
            // copy as raw bytes to allow unaligned source/destination columns.
            unsafe { std::ptr::copy(src.cast::<u8>(), dst.cast::<u8>(), 64 * size_of::<T>()) };
        }
        return 64;
    }
    let mut written = 0usize;
    let mut bits = mask;
    while bits != 0 {
        let lane = bits.trailing_zeros() as usize;
        // SAFETY: `lane < 64` and `written <= lane < 64`, and caller ensures `dst <= src` or
        // disjoint buffers with 64 elements each.
        unsafe {
            dst.add(written)
                .write_unaligned(src.add(lane).read_unaligned())
        };
        written += 1;
        bits &= bits - 1;
    }
    written
}

/// Scalar oracle and tail helper for [`Simd::is_non_decreasing_i64`].
#[inline(always)]
pub(super) fn is_non_decreasing_i64_scalar(
    values: &[i64],
    sentinel: i64,
    prev: &mut Option<i64>,
    has_seen_sentinel: &mut bool,
) -> bool {
    for &key in values {
        if key == sentinel {
            *has_seen_sentinel = true;
        } else if *has_seen_sentinel {
            return false;
        } else if let Some(last) = *prev {
            if key < last {
                return false;
            }
            *prev = Some(key);
        } else {
            *prev = Some(key);
        }
    }
    true
}

/// Positions of the set bits of each byte value, ascending, then zeros:
/// `COMPRESS8[0b1010_0100] = [2, 5, 7, 0, 0, 0, 0, 0]`. The tiers without a
/// compress instruction turn 8 mask bits into 8 row offsets with one load.
static COMPRESS8: [[u8; 8]; 256] = build_compress8();

const fn build_compress8() -> [[u8; 8]; 256] {
    let mut table = [[0u8; 8]; 256];
    let mut byte = 0;
    while byte < 256 {
        let mut found = 0;
        let mut bit = 0;
        while bit < 8 {
            if byte & (1 << bit) != 0 {
                table[byte][found] = bit as u8;
                found += 1;
            }
            bit += 1;
        }
        byte += 1;
    }
    table
}
