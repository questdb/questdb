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

//! The sort of entries by codes of their keys: the bits in which the keys differ,
//! packed next to each other.
//!
//! In a text many bits are the same for all rows: a digit varies in 4 of its 8 bits,
//! a letter in 5. Passes over the bits as they are would leave ranges of many rows,
//! where as many bits of a code tell nearly all rows apart. A code with the place of
//! its entry takes 8 bytes, so the passes also move less, and the entries themselves
//! move once.
//!
//! For a million texts of 24 digits this takes 14 ns per row, and passes over the bits of
//! the words 23. For keys of fixed size, whose bits lie close, codes lose: 5.6 ns against
//! 2.8 for 100,000 random numbers.

use crate::kernel::prefetch::prefetch_read;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::sort::entry::Entry;
use crate::kernel::sort::run::{radix, Digit};
use std::slice;

/// The most bits of a code, and of the place of an entry.
const MAX_BITS: u32 = 32;
/// How many entries ahead the last step prefetches the one it moves.
const ENTRIES_AHEAD: usize = 16;

/// Packs the bits of a word that a mask has, in their order. Six steps each move the
/// bits that have to go right by 1, 2, 4, ... places (Warren, Hacker's Delight, 7-4).
struct Packing {
    mask: u64,
    /// The bits that a step moves.
    moves: [u64; 6],
}

impl Packing {
    fn new(mask: u64) -> Self {
        let mut moves = [0; 6];
        let mut rest = mask;
        // the bits with an odd number of gaps to their right, of those still to count
        let mut gaps = !mask << 1;
        for (step, moved) in moves.iter_mut().enumerate() {
            let odd = (0..6).fold(gaps, |parity, shift| parity ^ parity << (1 << shift));
            *moved = odd & rest;
            rest = rest ^ *moved | *moved >> (1 << step);
            gaps &= !odd;
        }
        Self { mask, moves }
    }

    #[inline(always)]
    fn pack(&self, word: u64) -> u64 {
        let steps = self.moves.iter().enumerate();
        steps.fold(word & self.mask, |bits, (step, moves)| {
            let moved = bits & moves;
            bits ^ moved | moved >> (1 << step)
        })
    }
}

/// Writes the codes of `entries`, each with the place of the entry in the low half.
struct Pack<'a, E> {
    entries: &'a [E],
    word: usize,
    packing: Packing,
    codes: &'a mut [u64],
}

impl<E: Entry> SimdTask for Pack<'_, E> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        // checked here, the word needs no check in the loop, which would keep it scalar
        assert!(self.word < E::WORDS);
        for (place, (code, entry)) in self.codes.iter_mut().zip(self.entries).enumerate() {
            *code = self.packing.pack(entry.word(self.word)) << MAX_BITS | place as u64;
        }
    }
}

/// Sorts `entries` by the bits `mask` has of word `word` into `other`, of the same
/// size, in passes of at most `pass_bits` bits. The mask has at most [`MAX_BITS`] bits.
/// Keeps the order of equal ones.
pub fn sort_by_codes<E: Entry>(
    tier: Tier,
    entries: &[E],
    other: &mut [E],
    word: usize,
    mask: u64,
    pass_bits: u32,
) {
    const { assert!(size_of::<E>() >= 2 * size_of::<u64>() && align_of::<E>() >= align_of::<u64>()) };
    let len = entries.len();
    assert!(len == other.len() && len as u64 <= 1 << MAX_BITS);
    let packing = Packing::new(mask);
    let bits = mask.count_ones();
    let passes = bits.div_ceil(pass_bits);
    // the codes take the last two longs per entry of `other`, and end in the last one
    let spare = size_of::<E>() / size_of::<u64>() - 2;
    let start = other.as_mut_ptr();
    // SAFETY: this is the memory of `other`, which has these longs for each of its
    // entries and is aligned for them. An entry consists of longs, see `Entry`.
    let codes = unsafe {
        let codes = start.cast::<u64>().add(spare * len);
        slice::from_raw_parts_mut(codes, 2 * len)
    };
    let (first, last) = codes.split_at_mut(len);
    let is_even = passes.is_multiple_of(2);
    let (from, to) = if is_even {
        (last, first)
    } else {
        (first, last)
    };
    dispatch(tier, Pack { entries, word, packing, codes: from });
    let digit = Digit::of(bits.div_ceil(passes));
    let is_other = radix(
        tier,
        from,
        to,
        #[inline(always)]
        |code| code >> MAX_BITS,
        digit,
        passes,
    );
    // each pass moves the codes, as each bit of the mask differs in some of them
    assert!(is_other != is_even);
    // SAFETY: the codes ended in the last longs of `other`. They are read before an entry
    // goes over them, as entry `at` ends at or before the end of code `at`, and that is
    // where the codes of the next entries start. Each holds a place in `entries`.
    unsafe {
        let codes = start.cast::<u64>().add((spare + 1) * len).cast_const();
        for at in 0..len {
            let ahead = *codes.add((at + ENTRIES_AHEAD).min(len - 1)) as u32;
            prefetch_read(entries.as_ptr().wrapping_add(ahead as usize));
            let place = *codes.add(at) as u32 as usize;
            start.add(at).write(*entries.get_unchecked(place));
        }
    }
}
