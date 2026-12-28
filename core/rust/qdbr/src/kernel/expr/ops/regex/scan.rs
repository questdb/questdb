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

//! Finds where the units of a text enter or leave a set, many at a time.
//!
//! A search takes a vector of units and has a bit for each that is in the set. It reads no
//! unit outside of the text: the last block of a text ends where the text does, and starts
//! with units that the search knows already. A text shorter than a block comes in pieces of
//! 16 units with zeros behind them.
//!
//! The sets here have ASCII characters, and all of the other units or none
//! ([`Text`] tells no others apart).

use crate::kernel::expr::ops::regex::text::Text;
use crate::kernel::simd::Simd as Isa;
use std::simd::prelude::*;

/// A set of units in the form that vectors test.
#[derive(Copy, Clone, Debug)]
pub struct ByteSet {
    kind: Kind,
}

#[derive(Copy, Clone, Debug)]
enum Kind {
    Empty,
    One(Equal),
    Two(Either),
    Range(Within),
    Many(Table),
}

/// Any set.
#[derive(Copy, Clone, Debug)]
struct Table {
    ascii: Nibbles,
    /// Whether [`Self::ascii`] has the bytes that are not in the set: it has no others than
    /// ASCII.
    is_inverted: bool,
    /// All of the set, for a tier that cannot look up.
    ranges: Option<[Within; 4]>,
    bits: [u64; 4],
}

/// Which bytes of a block are in a set.
trait Test: Copy {
    fn test<S: Isa, const N: usize>(self, simd: S, bytes: Simd<u8, N>) -> Mask<i8, N>;
}

#[derive(Copy, Clone)]
struct Never;

impl Test for Never {
    #[inline(always)]
    fn test<S: Isa, const N: usize>(self, _: S, _: Simd<u8, N>) -> Mask<i8, N> {
        Mask::splat(false)
    }
}

#[derive(Copy, Clone, Debug)]
struct Equal(u8);

impl Test for Equal {
    #[inline(always)]
    fn test<S: Isa, const N: usize>(self, _: S, bytes: Simd<u8, N>) -> Mask<i8, N> {
        bytes.simd_eq(Simd::splat(self.0))
    }
}

#[derive(Copy, Clone, Debug)]
struct Either(u8, u8);

impl Test for Either {
    #[inline(always)]
    fn test<S: Isa, const N: usize>(self, simd: S, bytes: Simd<u8, N>) -> Mask<i8, N> {
        Equal(self.0).test(simd, bytes) | Equal(self.1).test(simd, bytes)
    }
}

/// The bytes from `from` on, `more` after it. 0 follows on 0xFF.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
struct Within {
    from: u8,
    more: u8,
}

impl Test for Within {
    #[inline(always)]
    fn test<S: Isa, const N: usize>(self, _: S, bytes: Simd<u8, N>) -> Mask<i8, N> {
        (bytes - Simd::splat(self.from)).simd_le(Simd::splat(self.more))
    }
}

impl Test for [Within; 4] {
    #[inline(always)]
    fn test<S: Isa, const N: usize>(self, simd: S, bytes: Simd<u8, N>) -> Mask<i8, N> {
        let [a, b, c, d] = self.map(|range| range.test(simd, bytes));
        a | b | c | d
    }
}

/// For each low half of an ASCII byte a bit for each high half with which the byte is in
/// the set.
#[derive(Copy, Clone, Debug)]
struct Nibbles([u8; 16]);

/// [`Nibbles`], or with `INVERTED` the bytes that are not in it.
#[derive(Copy, Clone)]
struct Lookup<const INVERTED: bool>(Nibbles);

impl<const INVERTED: bool> Test for Lookup<INVERTED> {
    #[inline(always)]
    fn test<S: Isa, const N: usize>(self, simd: S, bytes: Simd<u8, N>) -> Mask<i8, N> {
        /// The bit of each high half. The bytes that are not ASCII have none.
        const BITS: [u8; 16] = [1, 2, 4, 8, 16, 32, 64, 128, 0, 0, 0, 0, 0, 0, 0, 0];
        let look_up = #[inline(always)]
        |table: [u8; 16], halves: Simd<u8, N>| {
            let tables = Simd::from_array(std::array::from_fn(
                #[inline(always)]
                |lane| table[lane % 16],
            ));
            simd.shuffle_lanes(tables, halves.resize(0)).resize::<N>(0)
        };
        let row = look_up(self.0 .0, bytes & Simd::splat(0x0F));
        let bit = look_up(BITS, bytes >> Simd::splat(4));
        let found = row & bit;
        if INVERTED {
            found.simd_eq(Simd::splat(0))
        } else {
            found.simd_ne(Simd::splat(0))
        }
    }
}

/// A look at each byte by itself, for the sets that nothing else tests.
#[derive(Copy, Clone)]
struct Bits([u64; 4]);

impl Test for Bits {
    #[inline(always)]
    fn test<S: Isa, const N: usize>(self, _: S, bytes: Simd<u8, N>) -> Mask<i8, N> {
        Mask::from_array(bytes.to_array().map(|byte| has(&self.0, byte)))
    }
}

#[inline(always)]
fn has(bits: &[u64; 4], byte: u8) -> bool {
    bits[byte as usize / 64] >> (byte % 64) & 1 != 0
}

/// `$search` with `$test`, the [`Test`] of `$set` on the tier `$simd`.
macro_rules! by_kind {
    ($set:expr, $S:ty, $test:ident => $search:expr) => {
        match $set.kind {
            Kind::Empty => {
                let $test = Never;
                $search
            }
            Kind::One($test) => $search,
            Kind::Two($test) => $search,
            Kind::Range($test) => $search,
            Kind::Many(Table { ascii, is_inverted, ranges, bits }) => {
                if <$S>::HAS_SHUFFLE && is_inverted {
                    let $test = Lookup::<true>(ascii);
                    $search
                } else if <$S>::HAS_SHUFFLE {
                    let $test = Lookup::<false>(ascii);
                    $search
                } else if let Some($test) = ranges {
                    $search
                } else {
                    let $test = Bits(bits);
                    $search
                }
            }
        }
    };
}

impl ByteSet {
    pub const EMPTY: Self = Self { kind: Kind::Empty };
    pub const ALL: Self = Self {
        kind: Kind::Range(Within { from: 0, more: u8::MAX }),
    };

    /// The set of the ASCII characters with a bit in `ascii`, and of all other units with
    /// `has_others`.
    pub fn new(ascii: [u64; 2], has_others: bool) -> Self {
        let others = if has_others { u64::MAX } else { 0 };
        let bits = [ascii[0], ascii[1], others, others];
        let is_in = |byte: u8| has(&bits, byte);
        // the ranges, one of which may go on from 0xFF to 0
        let starts = (0..=u8::MAX).filter(|&byte| is_in(byte) && !is_in(byte.wrapping_sub(1)));
        let mut ranges = [Within { from: 0, more: 0 }; 4];
        let mut count = 0;
        for from in starts {
            let more = (0..u8::MAX).take_while(|&more| is_in(from.wrapping_add(more + 1)));
            let range = Within { from, more: more.count() as u8 };
            // the ranges that are left repeat the last one
            if let Some(rest) = ranges.get_mut(count..) {
                rest.fill(range);
            }
            count += 1;
        }
        let size: u32 = bits.iter().map(|bits| bits.count_ones()).sum();
        let [first, second, ..] = ranges;
        let kind = match (size, count) {
            (0, _) => Kind::Empty,
            (256, _) => return Self::ALL,
            (1, _) => Kind::One(Equal(first.from)),
            (2, 1) => Kind::Two(Either(first.from, first.from.wrapping_add(1))),
            (2, _) => Kind::Two(Either(first.from, second.from)),
            (_, 1) => Kind::Range(first),
            _ => Kind::Many(Table {
                ascii: Nibbles(std::array::from_fn(|low| {
                    let is_listed = |high: &u8| is_in(high << 4 | low as u8) != has_others;
                    (0..8)
                        .filter(is_listed)
                        .fold(0, |row, high| row | 1 << high)
                })),
                is_inverted: has_others,
                ranges: (count <= ranges.len()).then_some(ranges),
                bits,
            }),
        };
        Self { kind }
    }

    /// The first unit of `text` from `at` on that is in the set, or the end of the text, or
    /// `at` when that is past it.
    #[inline(always)]
    pub fn first<S: Isa, T: Text>(&self, simd: S, text: T, at: usize) -> usize {
        by_kind!(self, S, test => if S::HAS_WIDE_BYTES {
            first::<S, T, 64>(simd, test, text, at)
        } else {
            first::<S, T, 32>(simd, test, text, at)
        })
    }

    /// Where the last unit of `text` from `floor` to `end` that is in the set ends, or
    /// `floor`.
    #[inline(always)]
    pub fn last<S: Isa, T: Text>(&self, simd: S, text: T, floor: usize, end: usize) -> usize {
        by_kind!(self, S, test => if S::HAS_WIDE_BYTES {
            last::<S, T, 64>(simd, test, text, floor, end)
        } else {
            last::<S, T, 32>(simd, test, text, floor, end)
        })
    }

    /// A bit for each of the 64 units of `text` from `at` on, or of those that it has, that
    /// says whether the unit is in the set.
    #[inline(always)]
    pub fn members<S: Isa, T: Text>(&self, simd: S, text: T, at: usize) -> u64 {
        let count = 64.min(text.len() - at);
        by_kind!(self, S, test => places::<S, T, 64>(simd, test, text, at, count))
    }
}

/// The first `unit` of `text`, an ASCII character, from `at` on, or the end of the text.
#[inline(always)]
pub fn find_unit<S: Isa, T: Text>(simd: S, unit: u8, text: T, at: usize) -> usize {
    if S::HAS_WIDE_BYTES {
        first::<S, T, 64>(simd, Equal(unit), text, at)
    } else {
        first::<S, T, 32>(simd, Equal(unit), text, at)
    }
}

#[inline(always)]
fn first<S: Isa, T: Text, const N: usize>(
    simd: S,
    test: impl Test,
    text: T,
    mut at: usize,
) -> usize {
    let len = text.len();
    while at + N <= len {
        // SAFETY: the text has the block.
        let block = unsafe { text.block::<N>(at) };
        let places = simd.places(test.test(simd, block));
        if places != 0 {
            return at + places.trailing_zeros() as usize;
        }
        at += N;
    }
    if at >= len {
        return at;
    }
    let rest = len - at;
    let places = if let Some(block) = text.wide(simd, at) {
        simd.places(test.test(simd, block))
    } else if len >= N {
        // SAFETY: the text has the block.
        let block = unsafe { text.block::<N>(len - N) };
        simd.places(test.test(simd, block)) >> (N - rest)
    } else {
        while at < len {
            let places = simd.places(test.test(simd, text.padded(at)));
            if places != 0 {
                return len.min(at + places.trailing_zeros() as usize);
            }
            at += 16;
        }
        return len;
    };
    // the end of the text ends the search
    at + (places | 1 << rest).trailing_zeros() as usize
}

#[inline(always)]
fn last<S: Isa, T: Text, const N: usize>(
    simd: S,
    test: impl Test,
    text: T,
    floor: usize,
    mut end: usize,
) -> usize {
    while end - floor >= N {
        // SAFETY: the text has the block.
        let block = unsafe { text.block::<N>(end - N) };
        let places = simd.places(test.test(simd, block));
        if places != 0 {
            return end - N + (64 - places.leading_zeros() as usize);
        }
        end -= N;
    }
    if end == floor {
        return floor;
    }
    let places = places::<S, T, N>(simd, test, text, floor, end - floor);
    floor + (64 - places.leading_zeros() as usize)
}

/// A bit for each of the `count` units of `text` from `at` on, 1 to `N`, that says whether
/// `test` holds for it.
#[inline(always)]
fn places<S: Isa, T: Text, const N: usize>(
    simd: S,
    test: impl Test,
    text: T,
    at: usize,
    count: usize,
) -> u64 {
    let len = text.len();
    let places = if at + N <= len {
        // SAFETY: the text has the block.
        simd.places(test.test(simd, unsafe { text.block::<N>(at) }))
    } else if len >= N {
        // SAFETY: the text has the block.
        let block = unsafe { text.block::<N>(len - N) };
        simd.places(test.test(simd, block)) >> (N - (len - at))
    } else {
        let mut mask = 0u64;
        for piece in 0..count.div_ceil(16) {
            let units = text.padded(at + piece * 16);
            mask |= simd.places(test.test(simd, units)) << (piece * 16);
        }
        mask
    };
    places & u64::MAX >> (64 - count)
}

/// Whether `text` has no control character from `at` on. It may deny that when one is before
/// `at`, and for a text shorter than a block.
#[inline(always)]
pub fn is_printable<S: Isa, T: Text>(simd: S, text: T, at: usize) -> bool {
    #[inline(always)]
    fn is_printable<S: Isa, T: Text, const N: usize>(simd: S, text: T, mut at: usize) -> bool {
        let Some(last) = text.len().checked_sub(N) else {
            return false;
        };
        // SAFETY: the text has the block, here and below.
        let mut least = unsafe { text.block::<N>(last) };
        while at < last {
            least = least.simd_min(unsafe { text.block::<N>(at) });
            at += N;
        }
        simd.places(least.simd_lt(Simd::splat(b' '))) == 0
    }
    if S::HAS_WIDE_BYTES {
        is_printable::<S, T, 64>(simd, text, at)
    } else {
        is_printable::<S, T, 32>(simd, text, at)
    }
}
