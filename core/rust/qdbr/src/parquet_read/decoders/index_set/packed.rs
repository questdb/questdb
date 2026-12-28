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

//! Looks bit-packed indexes up in an [`IndexSet`], 64 at a time: their bits fill a word.
//!
//! Indexes of up to 8 bits, those of a dictionary of up to 256 entries, unpack to bytes
//! and look up in registers, whatever the set. Wider ones unpack to words, 16 at a time,
//! and then load their entries of a table, or compare with the ends of a set that has
//! every entry between them, such as the one entry of an equality.
//!
//! # Measured
//!
//! Random indexes, a third of the entries in the set, in ns per row on an Apple M4 Pro, for
//! loops on their own. The first line is what this module does, and in the second table the
//! first two. In runs of 504 indexes, as writers cut them, `benches/index_set.rs` measures
//! 0.10 for up to 8 bits, 0.18 for a set without gaps and 0.29 for a table.
//!
//! | up to 8 bits                                         | ns          |
//! |------------------------------------------------------|-------------|
//! | bytes, lookup of 256 entries by 3 shuffles           | 0.085       |
//! | the same, with the width known to the compiler       | 0.087       |
//! | compare with the ends of a set without gaps          | 0.056       |
//! | words, 16 at a time                                  | 0.30        |
//! | index after index, a table of a byte an entry        | 0.64 - 0.80 |
//!
//! | 9 to 16 bits                                         | ns          |
//! |------------------------------------------------------|-------------|
//! | compare with the ends of a set without gaps          | 0.125       |
//! | table of a byte an entry, 4 chains of 16 loads       | 0.17        |
//! | the same, with the indexes moved out of the lanes    | 0.18        |
//! | the entries put in a vector, then compared           | 0.23        |
//! | table of a bit an entry, word after word             | 0.31        |
//! | table of a bit an entry, by vector gathers           | 0.36        |
//! | the unpacking of the decoder, then the byte table    | 0.29 - 0.36 |
//!
//! A table of bits wins only where that of bytes outgrows the caches: 0.35 against 0.50
//! for 1_000_000 entries. The 0.03 that a compare saves for narrow indexes are not worth a
//! third kind of step.
//!
//! # On x86
//!
//! Estimates of llvm-mca for a step within a run, per row: instructions and cycles.
//!
//! | step              | AVX2 | Haswell | Zen 3 | AVX-512 | Ice Lake | Zen 4 |
//! |-------------------|------|---------|-------|---------|----------|-------|
//! | up to 8 bits      | 1.31 | 0.42    | 0.22  | 0.73    | 0.20     | 0.15  |
//! | wider, no gaps    | 2.17 | 0.78    | 0.42  | 1.44    | 0.34     | 0.30  |
//! | wider, table      | 4.97 | 1.51    | 1.33  | 4.77    | 1.34     | 1.34  |
//!
//! The vector part of the first row takes 0.78 and 0.38 instructions. The others append the
//! word, which crosses two words of the rows where a run does not start at a multiple of
//! 64, and check the ends of the bytes and of the rows. A lookup in a table takes 3 at
//! least, to load the index, to load the entry and to add its bit, and takes 3.5. A gather
//! would do with 1.3 on AVX-512, but costs more cycles on Haswell and Zen 3, and many times
//! more where the microcode of the CPU keeps gathers from leaking.

use super::row_bits::RowBits;
use super::set::IndexSet;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::parquet_read::decoders::simd_unpack::{NarrowPlan, WidePlan};
use std::ops::Range;
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::num::SimdUint;
use std::simd::{simd_swizzle, u32x16, u8x16, u8x64};

/// The indexes of a step, which end on a byte whatever their width.
pub const STEP: usize = 64;
/// The widest index that unpacks to a byte.
const NARROW: usize = 8;
/// The widest index that a word holds wherever in a byte it starts.
const SHUFFLED: usize = 25;
/// The bytes that the lanes of a register load from: 16 from any of the first 64 on.
const LOADED: usize = 80;
/// The bytes that a step reads from, for the widest index.
const WIDE_WINDOW: usize = STEP / 8 * 32 + LOADED;

/// How the indexes of a width lie in the bytes, and how a step unpacks them.
pub struct Packing {
    width: usize,
    lanes: Lanes,
}

#[derive(Copy, Clone)]
enum Lanes {
    Narrow(Narrow),
    Wide(Wide),
}

impl Packing {
    /// The packing of indexes of `width` bits, from 1 to 32.
    pub fn new(width: usize) -> Self {
        let lanes = if width <= NARROW {
            Lanes::Narrow(Narrow::new(width))
        } else {
            Lanes::Wide(Wide::new(width))
        };
        Self { width, lanes }
    }

    /// The index `at` of `input`.
    pub fn index_at(&self, input: &[u8], at: usize) -> u32 {
        index_at(input, self.width, at)
    }

    /// Appends to `out` whether `set` has each of the indexes `range` of `input`, and
    /// returns the largest index of the range, or of the up to 7 before it that end on the
    /// same byte. Takes `indexes` for itself.
    pub fn test(
        &self,
        tier: Tier,
        input: &[u8],
        range: Range<usize>,
        set: &IndexSet,
        indexes: &mut [u32; STEP],
        out: &mut RowBits,
    ) -> u32 {
        dispatch(
            tier,
            Test { packing: self, input, range, set, indexes, out },
        )
    }
}

struct Test<'a, 'b> {
    packing: &'a Packing,
    input: &'a [u8],
    range: Range<usize>,
    set: &'a IndexSet,
    indexes: &'a mut [u32; STEP],
    out: &'a mut RowBits<'b>,
}

impl SimdTask for Test<'_, '_> {
    type Output = u32;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> u32 {
        let Self {
            packing: &Packing { width, lanes },
            input,
            range,
            set,
            indexes,
            out,
        } = self;
        match lanes {
            Lanes::Narrow(lanes) => {
                let step = TestNarrow {
                    lanes,
                    entries: set.first_entries().map(repeat),
                    largest: u8x64::splat(0),
                };
                steps(simd, input, width, range, step, out)
            }
            Lanes::Wide(lanes) => {
                let largest = u32x16::splat(0);
                if let Some((least, greatest)) = set.span() {
                    let lookup = Span {
                        least: least as u32,
                        length: (greatest - least) as u32,
                    };
                    let step = TestWide { lanes, lookup, indexes, largest };
                    steps(simd, input, width, range, step, out)
                } else {
                    let step = TestWide {
                        lanes,
                        lookup: Table(set.table()),
                        indexes,
                        largest,
                    };
                    steps(simd, input, width, range, step, out)
                }
            }
        }
    }
}

/// See [`Packing::test`].
#[inline(always)]
fn steps<const WINDOW: usize, S: Simd>(
    simd: S,
    input: &[u8],
    width: usize,
    range: Range<usize>,
    mut step: impl Step<WINDOW>,
    out: &mut RowBits,
) -> u32 {
    // 8 indexes end on a byte
    let mut at = range.start / 8 * width;
    let mut drop = range.start % 8;
    let mut left = range.len();
    let mut tail = [0; WINDOW];
    while left > 0 {
        let rest = input.get(at..).unwrap_or_default();
        let window = match rest.first_chunk() {
            Some(window) if drop + left >= STEP => window,
            // what follows the range has no part in the largest index
            _ => {
                let bits = (drop + left).min(STEP) * width;
                let bytes = rest.get(..bits.div_ceil(8)).unwrap_or(rest);
                tail.fill(0);
                tail[..bytes.len()].copy_from_slice(bytes);
                let whole = bits / 8;
                if whole < bytes.len() {
                    tail[whole] &= (1 << (bits % 8)) - 1;
                }
                &tail
            }
        };
        let bits = step.test(simd, window);
        if drop == 0 && left >= STEP {
            out.push_word(bits);
            left -= STEP;
        } else {
            let some = left.min(STEP - drop);
            out.push(bits >> drop, some);
            left -= some;
            drop = 0;
        }
        at += STEP / 8 * width;
    }
    step.largest()
}

/// What tests the 64 indexes at the start of a window.
trait Step<const WINDOW: usize> {
    /// Whether the set has each of the indexes. Of one outside the dictionary the bit is
    /// of no meaning.
    fn test<S: Simd>(&mut self, simd: S, window: &[u8; WINDOW]) -> u64;

    /// The largest index so far.
    fn largest(&self) -> u32;
}

/// Unpacks indexes of up to 8 bits to bytes via the shared [`NarrowPlan`] (or a direct load for
/// 8-bit indexes).
#[derive(Copy, Clone)]
enum Narrow {
    Packed(&'static NarrowPlan),
    Byte8,
}

impl Narrow {
    fn new(width: usize) -> Self {
        if width == 8 {
            Self::Byte8
        } else {
            Self::Packed(NarrowPlan::for_width(width))
        }
    }

    #[inline(always)]
    fn unpack<S: Simd>(self, simd: S, window: &[u8; LOADED]) -> u8x64 {
        match self {
            // SAFETY: `LOADED == 80 >= NarrowPlan::min_load_bytes <= 58` for `1..=7`.
            Self::Packed(plan) => unsafe { plan.unpack_64_raw(simd, window.as_ptr()) },
            Self::Byte8 => u8x64::from_slice(&window[..STEP]),
        }
    }
}

/// Bit `h` in byte `h`, and from 8 on again.
const BITS: u8x64 = {
    let mut bits = [0; 64];
    let mut at = 0;
    while at < 64 {
        bits[at] = 1 << (at % 8);
        at += 1;
    }
    u8x64::from_array(bits)
};

/// Tests indexes of up to 8 bits in registers.
struct TestNarrow {
    lanes: Narrow,
    /// See [`IndexSet::first_entries`].
    entries: [u8x64; 2],
    largest: u8x64,
}

impl Step<LOADED> for TestNarrow {
    #[inline(always)]
    fn test<S: Simd>(&mut self, simd: S, window: &[u8; LOADED]) -> u64 {
        let indexes = self.lanes.unpack(simd, window);
        self.largest = self.largest.simd_max(indexes);
        // a lane of 128 or more takes no byte of a table
        let low = indexes & u8x64::splat(0x8F);
        let [first, second] = self.entries;
        let entries =
            simd.shuffle_lanes(first, low) | simd.shuffle_lanes(second, low ^ u8x64::splat(0x80));
        let bits = simd.shuffle_lanes(BITS, indexes >> u8x64::splat(4));
        (entries & bits).simd_ne(u8x64::splat(0)).to_bitmask()
    }

    #[inline(always)]
    fn largest(&self) -> u32 {
        self.largest.reduce_max() as u32
    }
}

/// Unpacks indexes of more than 8 bits to words, 32 at a time via the shared [`WidePlan`] for
/// `9..=25` bits, or scalar bit extraction for `26..=32` bits.
#[derive(Copy, Clone)]
enum Wide {
    Packed(&'static WidePlan),
    Scalar(usize),
}

impl Wide {
    fn new(width: usize) -> Self {
        if width <= SHUFFLED {
            Self::Packed(WidePlan::for_width(width))
        } else {
            Self::Scalar(width)
        }
    }

    /// Unpacks the 32 indexes `32 * half .. 32 * (half + 1)`.
    #[inline(always)]
    fn unpack_pair<S: Simd>(
        self,
        simd: S,
        window: &[u8; WIDE_WINDOW],
        half: usize,
    ) -> (u32x16, u32x16) {
        match self {
            Self::Packed(plan) => {
                // SAFETY: `half <= 1` and `WIDE_WINDOW == 336 >= plan.step_bytes + plan.min_load_bytes <= 203`.
                unsafe { plan.unpack_32_raw(simd, window.as_ptr().add(half * plan.step_bytes)) }
            }
            Self::Scalar(width) => {
                let base = half * 32;
                let lo = u32x16::from_array(std::array::from_fn(|at| {
                    index_at(window, width, base + at)
                }));
                let hi = u32x16::from_array(std::array::from_fn(|at| {
                    index_at(window, width, base + 16 + at)
                }));
                (lo, hi)
            }
        }
    }
}

/// Tests indexes of more than 8 bits, which `indexes` takes from one loop to the next:
/// a lookup loads them faster than it moves them out of registers.
struct TestWide<'a, L> {
    lanes: Wide,
    lookup: L,
    indexes: &'a mut [u32; STEP],
    largest: u32x16,
}

impl<L: Lookup> Step<WIDE_WINDOW> for TestWide<'_, L> {
    #[inline(always)]
    fn test<S: Simd>(&mut self, simd: S, window: &[u8; WIDE_WINDOW]) -> u64 {
        let mask = u32x16::splat(self.lookup.mask());
        for half in 0..2 {
            let (lo, hi) = self.lanes.unpack_pair(simd, window, half);
            self.largest = self.largest.simd_max(lo).simd_max(hi);
            self.indexes[half * 32..half * 32 + 16].copy_from_slice((lo & mask).as_array());
            self.indexes[half * 32 + 16..half * 32 + 32].copy_from_slice((hi & mask).as_array());
        }
        // SAFETY: the mask went over the indexes.
        unsafe { self.lookup.test(self.indexes) }
    }

    #[inline(always)]
    fn largest(&self) -> u32 {
        self.largest.reduce_max()
    }
}

/// How to look up the indexes of a step in a set.
trait Lookup: Copy {
    /// The bits that an index keeps for the lookup.
    fn mask(self) -> u32;

    /// Whether the set has each of `indexes`.
    ///
    /// # Safety
    /// No index has a bit that [`Lookup::mask`] lacks.
    unsafe fn test(self, indexes: &[u32; STEP]) -> u64;
}

/// See [`IndexSet::table`].
#[derive(Copy, Clone)]
struct Table<'a>(&'a [u8]);

impl Lookup for Table<'_> {
    #[inline(always)]
    fn mask(self) -> u32 {
        (self.0.len() - 1) as u32
    }

    #[inline(always)]
    unsafe fn test(self, indexes: &[u32; STEP]) -> u64 {
        let mut bits = 0;
        // each step of a chain waits for the one before, so 4 chains run side by side
        for (group, indexes) in indexes.as_chunks::<16>().0.iter().enumerate() {
            let mut chain = 0;
            for &index in indexes.iter().rev() {
                // SAFETY: the length of the table is a power of two, so an index within
                // the mask, which is one less, is below it.
                let entry = unsafe { *self.0.get_unchecked(index as usize) };
                chain = chain * 2 + entry as u32;
            }
            bits |= (chain as u64) << (group * 16);
        }
        bits
    }
}

/// See [`IndexSet::span`]: the least entry, and how far the greatest one is from it.
#[derive(Copy, Clone)]
struct Span {
    least: u32,
    length: u32,
}

impl Lookup for Span {
    #[inline(always)]
    fn mask(self) -> u32 {
        u32::MAX
    }

    #[inline(always)]
    unsafe fn test(self, indexes: &[u32; STEP]) -> u64 {
        // an index below the least wraps to more than the length; x86 compares signed
        // numbers only, whose order is that of these with the highest bit flipped
        const FLIP: u32 = 1 << 31;
        let least = u32x16::splat(self.least ^ FLIP);
        let length = u32x16::splat(self.length ^ FLIP).cast::<i32>();
        let mut bits = 0;
        for (group, indexes) in indexes.as_chunks().0.iter().enumerate() {
            let distances = (u32x16::from_array(*indexes) - least).cast::<i32>();
            bits |= distances.simd_le(length).to_bitmask() << (group * 16);
        }
        bits
    }
}

/// `lane` in each lane.
#[inline(always)]
fn repeat(lane: [u8; 16]) -> u8x64 {
    simd_swizzle!(u8x16::from_array(lane), {
        let mut from = [0; 64];
        let mut at = 0;
        while at < 64 {
            from[at] = at % 16;
            at += 1;
        }
        from
    })
}

/// The index `at` of those of `width` bits that `input` holds.
#[inline(always)]
fn index_at(input: &[u8], width: usize, at: usize) -> u32 {
    let bit = at * width;
    let mut bytes = [0; 8];
    // up to 39 bits, from any bit of the first byte on
    for (to, from) in bytes.iter_mut().zip(input.iter().skip(bit / 8)) {
        *to = *from;
    }
    (u64::from_le_bytes(bytes) >> (bit % 8) & (u64::MAX >> (64 - width))) as u32
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::parquet_read::decoders::index_set::tests::tiers;

    /// The caller checks index after index when the largest one is outside the dictionary,
    /// so bits that are no index of the range must not count.
    #[test]
    fn largest_index_ignores_what_follows_the_range() {
        let tas = TestAllocatorState::new();
        let set = IndexSet::new(&tas.allocator());
        for tier in tiers() {
            for width in 1..=32 {
                let packing = Packing::new(width);
                // index 1 all through the range, and bits that are set after it
                for count in [1, 7, 8, 56, 63, 64, 65, 120, 504, 511] {
                    for after in [0, 1, 400] {
                        let mut input = vec![0u8; (count * width).div_ceil(8) + after];
                        for bit in 0..input.len() * 8 {
                            if bit >= count * width || bit % width == 0 {
                                input[bit / 8] |= 1 << (bit % 8);
                            }
                        }
                        for start in [0, count / 2] {
                            let mut words = vec![0; count.div_ceil(64)];
                            let mut out = RowBits::new(&mut words, 0);
                            let indexes = &mut [0; STEP];
                            let largest =
                                packing.test(tier, &input, start..count, &set, indexes, &mut out);
                            assert_eq!(
                                largest, 1,
                                "{tier:?} width={width} count={count} after={after} start={start}"
                            );
                        }
                    }
                }
            }
        }
    }
}
