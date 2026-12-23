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
//! key with a slot's tuples, turning a row mask into row indexes) run on
//! vector registers. QuestDB ships for AArch64 and x86-64 only and builds
//! without `target-cpu`, so the tiers are:
//!
//! - **AArch64: `Isa::Neon`.** NEON is part of the architecture.
//! - **x86-64: `Isa::Sse2`, `Isa::Avx2`, `Isa::Avx512`.** SSE2 is the
//!   baseline of x86-64; the higher tiers run where the CPU has them.
//!
//! [`Isa::detect`] picks the best tier once, when a kernel object is created,
//! and the object keeps it: every lane and every probe of one key set runs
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
//! The stages exchange a chunk's rows as a [`RowMask`], bit `i` for chunk row
//! `i`, rather than as index lists: filters then cost a bit operation per
//! row, and only the last stage turns the mask into row indexes, with
//! [`Simd::compress`].

#[cfg(target_arch = "x86_64")]
mod avx2;
#[cfg(target_arch = "x86_64")]
mod avx512;
#[cfg(target_arch = "aarch64")]
mod neon;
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

use crate::kernel::error::{KernelError, KernelResult};
use std::simd::u8x16;

/// Rows per stage of the staged kernels. Big enough to keep many cache
/// misses in flight, small enough that the stage arrays stay in L1 and on
/// the stack.
pub const CHUNK: usize = 256;

/// Words in a [`RowMask`].
pub const MASK_WORDS: usize = CHUNK / 64;

/// One bit per row of a chunk: bit `i % 64` of word `i / 64` is row `i`.
pub type RowMask = [u64; MASK_WORDS];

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

    pub fn merge(self, other: Self) -> Self {
        Self {
            min: self.min.min(other.min),
            max: self.max.max(other.max),
            has_sentinel: self.has_sentinel || other.has_sentinel,
        }
    }
}

/// Bytes of zeros after the last tuple of a fixed-width sub-table, so that a
/// tuple compare may load a whole window ([`Simd::U64_WINDOW`]) at any
/// tuple.
pub const TUPLE_PADDING: usize = 32;

/// The scan of [`Simd::find_u64`] over tuples of `$width` bytes, `$window`
/// bytes of them per step, in which method `$first` finds the first match.
/// The padding after the last tuple keeps every window inside `$tuples`. A
/// macro, as a function would take `$first` as a closure: see the module
/// documentation.
macro_rules! find_tuple {
    ($simd:ident.$first:ident($key:ident), $width:literal, $window:expr, $tuples:ident[$begin:ident..$end:ident]) => {{
        let step = $window / $width;
        let mut at = $begin;
        while at < $end {
            let Some(window) = $tuples
                .get(at * $width..)
                .and_then(|rest| rest.first_chunk::<TUPLE_PADDING>())
            else {
                break;
            };
            let position = $simd.$first(window, $key);
            if position < step {
                // A first match past `end` is another slot's: no tuple of the
                // range matched.
                return (at + position).min($end);
            }
            at += step;
        }
        $end
    }};
}

/// The vector primitives of one tier. Every method is `#[inline(always)]`
/// in every implementation, so that it compiles with the target features of
/// the [`dispatch`] function it inlines into.
pub trait Simd: Copy {
    /// Bytes [`Self::first_u64`] compares, and [`Self::contains_u64`] and
    /// [`Self::find_u64`] per step, from the slot's first tuple on: the probe
    /// prefetches the last of them too. At most [`TUPLE_PADDING`].
    const U64_WINDOW: usize;

    /// Bytes [`Self::first_u32`] compares. At most [`TUPLE_PADDING`].
    const U32_WINDOW: usize;

    /// Sets `hashes[i]` to the word hash ([`crate::kernel::hash`]) of
    /// `words[i]` for every `i < len`. The lanes after `len`, up to the next
    /// multiple of [`WORD_LANES`], may be hashed too.
    fn hash_words(self, words: &Words, hashes: &mut [u64; CHUNK], len: usize);

    /// Folds the first `len` keys of `words`, padded as [`Words`] says, into
    /// `range`. `sentinel` counts in `has_sentinel` only, never in the min or
    /// max.
    fn fold_range(self, words: &Words, len: usize, sentinel: i64, range: &mut KeyRange);

    /// The position of the first tuple that equals `key` among the 8-byte
    /// tuples in the first [`Self::U64_WINDOW`] bytes of `window`, or at least
    /// their number when none does.
    fn first_u64(self, window: &[u8; TUPLE_PADDING], key: u64) -> usize;

    /// [`Self::first_u64`] for 4-byte tuples in [`Self::U32_WINDOW`] bytes.
    fn first_u32(self, window: &[u8; TUPLE_PADDING], key: u32) -> usize;

    /// Whether one of tuples `begin..end` of `tuples` equals `key`: whether
    /// [`Self::find_u64`] finds one. A tier that tells it for less overrides
    /// it.
    #[inline(always)]
    fn contains_u64(self, tuples: &[u8], begin: usize, end: usize, key: u64) -> bool {
        self.find_u64(tuples, begin, end, key) < end
    }

    /// [`Self::contains_u64`] for 4-byte keys.
    #[inline(always)]
    fn contains_u32(self, tuples: &[u8], begin: usize, end: usize, key: u32) -> bool {
        self.find_u32(tuples, begin, end, key) < end
    }

    /// The index of the first of tuples `begin..end` of `tuples`, 8-byte
    /// keys back to back followed by [`TUPLE_PADDING`] bytes, that equals
    /// `key`, or `end` when none does. Compares [`Self::U64_WINDOW`] bytes
    /// of tuples per step, from tuple `begin` on, and stops at the first
    /// match. Returns `end` for an empty range (`begin >= end`) and for a
    /// range outside `tuples`.
    #[inline(always)]
    fn find_u64(self, tuples: &[u8], begin: usize, end: usize, key: u64) -> usize {
        find_tuple!(self.first_u64(key), 8, Self::U64_WINDOW, tuples[begin..end])
    }

    /// [`Self::find_u64`] for 4-byte keys.
    #[inline(always)]
    fn find_u32(self, tuples: &[u8], begin: usize, end: usize, key: u32) -> usize {
        find_tuple!(self.first_u32(key), 4, Self::U32_WINDOW, tuples[begin..end])
    }

    /// The bytes of `table` that the lanes of `indexes` name: each lane below 16
    /// names one, and a lane of 128 or more becomes 0.
    fn shuffle(self, table: u8x16, indexes: u8x16) -> u8x16;

    /// Writes `base + i` for every set bit `i` of `mask`, in ascending order,
    /// to `out` from index `written` on, and returns `written` plus the
    /// number of indexes it wrote. Entries of `out` after the returned index
    /// may change. `out` must have room for every index: at most `written`
    /// set bits precede row `base` in the caller's output.
    fn compress(self, mask: &RowMask, base: usize, out: &mut [i32], written: usize) -> usize;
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
    /// AVX2 with FMA and POPCNT: Intel Haswell and AMD Excavator on.
    #[cfg(target_arch = "x86_64")]
    Avx2,
    /// AVX-512 F, BW, VL and DQ with POPCNT: Intel Skylake-SP and AMD Zen 4 on.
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
            if Isa::Avx512.is_supported() {
                Isa::Avx512
            } else if Isa::Avx2.is_supported() {
                Isa::Avx2
            } else {
                Isa::Sse2
            }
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
            }
            #[cfg(target_arch = "x86_64")]
            Isa::Avx512 => {
                is_x86_feature_detected!("avx512f")
                    && is_x86_feature_detected!("avx512bw")
                    && is_x86_feature_detected!("avx512vl")
                    && is_x86_feature_detected!("avx512dq")
                    && is_x86_feature_detected!("popcnt")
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

/// Positions of the set bits of each byte value, ascending, then zeros:
/// `COMPRESS8[0b1010_0100] = [2, 5, 7, 0, 0, 0, 0, 0]`. The tiers without a
/// compress instruction turn 8 mask bits into 8 row offsets with one load.
static COMPRESS8: [[u8; 8]; 256] = build_compress8();

/// Set bits of each byte value.
static COUNT8: [u8; 256] = build_count8();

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

const fn build_count8() -> [u8; 256] {
    let mut table = [0u8; 256];
    let mut byte = 0;
    while byte < 256 {
        table[byte] = (byte as u32).count_ones() as u8;
        byte += 1;
    }
    table
}

/// The 8 entries of `out` at `written`, when they fit. A tier stores 8 row
/// indexes there with full-width stores; near the end of `out` it stores
/// them to a stack buffer and [`copy_tail`] moves the ones that count.
#[inline(always)]
fn dst8(out: &mut [i32], written: usize) -> Option<&mut [i32; 8]> {
    out.get_mut(written..)
        .and_then(|rest| rest.first_chunk_mut::<8>())
}

/// Copies the first `count` indexes of `buffer` to `out` at `written`.
#[inline(always)]
fn copy_tail(out: &mut [i32], written: usize, buffer: &[i32; 8], count: usize) {
    if let (Some(dst), Some(src)) = (out.get_mut(written..written + count), buffer.get(..count)) {
        dst.copy_from_slice(src);
    }
}

/// Iterates the set bits of a [`RowMask`] in ascending order.
pub struct SetBits<'a> {
    mask: &'a RowMask,
    word: usize,
    bits: u64,
}

impl<'a> SetBits<'a> {
    #[inline(always)]
    pub fn new(mask: &'a RowMask) -> Self {
        Self { mask, word: 0, bits: mask[0] }
    }
}

impl Iterator for SetBits<'_> {
    type Item = usize;

    #[inline(always)]
    fn next(&mut self) -> Option<usize> {
        while self.bits == 0 {
            self.word += 1;
            self.bits = *self.mask.get(self.word)?;
        }
        let row = self.word * 64 + self.bits.trailing_zeros() as usize;
        self.bits &= self.bits - 1;
        Some(row)
    }
}

/// The mask of rows `0..len`.
#[inline(always)]
pub fn rows_below(len: usize) -> RowMask {
    let mut mask = [0u64; MASK_WORDS];
    for (w, word) in mask.iter_mut().enumerate() {
        let start = w * 64;
        *word = if len >= start + 64 {
            u64::MAX
        } else if len > start {
            (1u64 << (len - start)) - 1
        } else {
            0
        };
    }
    mask
}
