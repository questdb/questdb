/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

//! The rows of a frame whose symbol is one of some keys, and the symbols of keys.

use crate::kernel::bitmap_index::Direction;
use crate::kernel::key_rows::marks::list;
use crate::kernel::simd::{dispatch, RowList, Simd, SimdTask, Tier, WORD};
use std::array::from_fn;
use std::ops::Range;
use std::ptr;
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{i32x16, u32x16};

/// The most keys that every symbol is compared with, which costs 0.5 instructions a key with 4
/// lanes. More have a bit each, whose test costs 6 for any number of them.
pub const MAX_COMPARED: usize = 16;
const LANES: usize = i32x16::LEN;
/// What stands for a row without a symbol at the end of a word: no key has it.
const NO_SYMBOL: i32 = -1;

/// The keys of an index as symbols: NULL is the smallest INT, and the others are less by one.
#[derive(Copy, Clone)]
enum Keys {
    Compared([i32; MAX_COMPARED], usize),
    /// A bit for each key.
    Bits(*const [u64]),
}

/// The rows of a span that no list has come to, with the symbol of each of them at its place in the
/// frame.
pub struct Symbols {
    values: *const i32,
    left: Range<usize>,
    keys: Keys,
}

impl Symbols {
    pub fn new(values: *const i32, rows: &Range<usize>, keys: &[i32], bits: &[u64]) -> Self {
        let keys = match keys.len() <= MAX_COMPARED {
            true => {
                let symbol = |at| match keys.get(at) {
                    Some(0) | None => i32::MIN,
                    Some(key) => key - 1,
                };
                Keys::Compared(from_fn(symbol), keys.len())
            }
            false => Keys::Bits(ptr::from_ref(bits)),
        };
        Self { values, left: rows.clone(), keys }
    }

    /// Writes the next rows with one of the keys to `output`, see
    /// [`KeyRows::next`](super::KeyRows::next).
    ///
    /// # Safety
    /// As for [`KeyRows::of_symbols`](super::KeyRows::of_symbols).
    pub unsafe fn next(&mut self, tier: Tier, direction: Direction, output: &mut [u32]) -> usize {
        dispatch(tier, Next { symbols: self, direction, output })
    }

    #[inline(always)]
    fn rows(&self, values: &[i32]) -> u64 {
        match self.keys {
            // the compiler knows how many comparisons a loop has, for the usual numbers
            Keys::Compared(keys, 1) => compared(values, &keys[..1]),
            Keys::Compared(keys, 2) => compared(values, &keys[..2]),
            Keys::Compared(keys, 3) => compared(values, &keys[..3]),
            Keys::Compared(keys, count) => compared(values, &keys[..count.min(MAX_COMPARED)]),
            // SAFETY: the bits stay for the span.
            Keys::Bits(bits) => listed(values, unsafe { bits.as_ref() }.unwrap_or_default()),
        }
    }
}

struct Next<'a> {
    symbols: &'a mut Symbols,
    direction: Direction,
    output: &'a mut [u32],
}

impl SimdTask for Next<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        let Self { symbols, direction, output } = self;
        let mut written = 0;
        while written < output.len() && !symbols.left.is_empty() {
            let left = symbols.left.clone();
            let word = match direction {
                Direction::OldestFirst => left.start / WORD,
                Direction::NewestFirst => (left.end - 1) / WORD,
            };
            let rows = left.start.max(word * WORD)..left.end.min((word + 1) * WORD);
            let values = symbols.values.wrapping_add(rows.start);
            // SAFETY: the column has a symbol for each row of the span.
            let values = unsafe { std::slice::from_raw_parts(values, rows.len()) };
            let mut word = symbols.rows(values);
            written = list(simd, &mut word, rows.start, direction, output, written);
            // up to the rows that the output had no room for
            match direction {
                Direction::OldestFirst if word != 0 => {
                    symbols.left.start = rows.start + word.trailing_zeros() as usize;
                }
                Direction::NewestFirst if word != 0 => {
                    symbols.left.end = rows.start + WORD - word.leading_zeros() as usize;
                }
                Direction::OldestFirst => symbols.left.start = rows.end,
                Direction::NewestFirst => symbols.left.end = rows.start,
            }
        }
        written
    }
}

/// The rows of a word with one of the symbols of `keys`.
#[inline(always)]
fn compared(values: &[i32], keys: &[i32]) -> u64 {
    let mut rows = 0;
    for (at, values) in values.chunks(LANES).enumerate() {
        let values = i32x16::load_or(values, i32x16::splat(NO_SYMBOL));
        let mut found = values.simd_ne(values);
        for &key in keys {
            found |= values.simd_eq(i32x16::splat(key));
        }
        rows |= found.to_bitmask() << (at * LANES % WORD);
    }
    rows
}

/// The rows of a word whose key has a bit in `bits`. All but the loads of the bits goes by lanes: a
/// gather costs more than the loads, where there is one.
#[inline(always)]
fn listed(values: &[i32], bits: &[u64]) -> u64 {
    let size = bits.len() * 2;
    if size == 0 {
        return 0;
    }
    let halves = bits.as_ptr().cast::<u32>();
    let mut rows = 0;
    for (at, values) in values.chunks(LANES).enumerate() {
        let values = i32x16::load_or(values, i32x16::splat(NO_SYMBOL));
        // NULL, the smallest INT, is key 0, and symbol 0 is key 1
        let keys = values.simd_max(i32x16::splat(-1)).cast::<u32>() + u32x16::splat(1);
        let places = keys >> u32x16::splat(5);
        let places_in = places.simd_min(u32x16::splat(size as u32 - 1)).to_array();
        // SAFETY: the places are less than the size, and a word is two halves, the lower one first.
        let halves = u32x16::from_array(from_fn(|lane| unsafe {
            *halves.add(places_in[lane] as usize)
        }));
        // the bit of the key as the sign
        let signs = halves << (!keys & u32x16::splat(31));
        let found = signs.cast::<i32>().simd_lt(i32x16::splat(0))
            & places.simd_lt(u32x16::splat(size as u32));
        rows |= found.to_bitmask() << (at * LANES % WORD);
    }
    match values.len() {
        WORD.. => rows,
        count => rows & ((1 << count) - 1),
    }
}

/// Writes the symbols of the keys whose bits are set in `keys`, the first of which stands for
/// the key `first`, to `output`, in the order of the keys and without NULL. It starts at the
/// word `from`, and returns the word to go on with, behind the last one at the end, and the
/// number of the symbols. The output has room for a word or more.
pub fn list_symbols(
    tier: Tier,
    keys: &[u64],
    first: usize,
    from: usize,
    output: &mut [u32],
) -> (usize, usize) {
    dispatch(tier, ListSymbols { keys, first, from, output })
}

struct ListSymbols<'a> {
    keys: &'a [u64],
    first: usize,
    from: usize,
    output: &'a mut [u32],
}

impl SimdTask for ListSymbols<'_> {
    type Output = (usize, usize);

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> (usize, usize) {
        let room = self.output.len();
        let mut list = RowList::new(self.output);
        let mut at = self.from;
        while let Some(&word) = self.keys.get(at).filter(|_| list.count() + WORD <= room) {
            let Some(base) = at
                .checked_mul(WORD)
                .and_then(|offset| self.first.checked_add(offset))
            else {
                break;
            };
            match base {
                // NULL is the key before that of the first symbol
                0 => list.put(simd, word >> 1, 0),
                key => list.put(simd, word, key - 1),
            }
            at += 1;
        }
        (at, list.count())
    }
}
