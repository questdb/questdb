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
//! Runs: rows after one another with one key, of which a table need see the first one alone.
//!
//! The rows of a GROUP BY often come in the order of the key, or in that of another column that
//! rises with it, so that each row has the key of the row before it. The search of a table takes
//! tens of instructions, and far more for a new key, where it takes few to compare two
//! neighbours and to repeat a number. The first row of a chunk always begins a run.
//!
//! # What it costs
//!
//! Instructions, counted in the compiled loops:
//!
//! | loop | SSE2 | AVX2 | AVX-512 |
//! |---|---|---|---|
//! | the list of the first rows, for each row | 4.0 | 2.0 | 0.7 |
//! | the word of the first row, for each run | 6 | 6 | 6 |
//! | the number for all rows, for each run of up to 8 | 17 | 15 | 14 |

use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier, Words, CHUNK};
use std::simd::cmp::SimdPartialEq;
use std::simd::{u32x16, u64x8};

/// The rows whose flags fill a word.
const STEP: usize = u64::BITS as usize;

/// What the keys of a chunk are told apart by.
#[derive(Copy, Clone)]
pub enum Told<'a> {
    /// Words. Hashes tell keys apart as far as a table by hash does.
    Words(&'a [u64; CHUNK]),
    Pairs(&'a [[u64; 2]; CHUNK]),
    /// The numbers of the keys, at most those of a chunk.
    Numbers(&'a [u32]),
}

/// The rows of a chunk that begin a run, ascending.
pub struct Starts {
    /// The number of all rows follows the last one.
    rows: [u32; CHUNK + 1],
    len: usize,
    count: usize,
}

impl Starts {
    pub fn new() -> Self {
        Self { rows: [0; CHUNK + 1], len: 0, count: 0 }
    }

    /// Makes them those of the first `rows` rows of a chunk with `keys`.
    pub fn find(&mut self, tier: Tier, keys: Told, rows: usize) {
        let rows = match keys {
            Told::Numbers(numbers) => rows.min(numbers.len()),
            _ => rows,
        };
        self.count = rows.min(CHUNK);
        dispatch(tier, FindStarts { keys, starts: self });
    }

    /// The number of rows among which they are.
    pub fn count(&self) -> usize {
        self.count
    }

    pub fn rows(&self) -> &[u32] {
        self.rows.get(..self.len).unwrap_or_default()
    }

    /// The first row of each run and the row after its last one.
    pub fn ranges(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        let bounds = self.rows.get(..=self.len).unwrap_or_default();
        let ranges = bounds.array_windows();
        ranges.map(|&[start, end]| (start as usize, end as usize))
    }

    /// Gives all rows of each run what `own` has for the run.
    pub fn spread<T: Copy>(&self, own: &[T], all: &mut [T]) {
        // most runs are shorter than this, and what is too much gets overwritten
        const LANES: usize = 8;
        for ((start, end), &value) in self.ranges().zip(own) {
            let done = match all.get_mut(start..start + LANES) {
                Some(first) => {
                    first.fill(value);
                    start + LANES
                }
                None => start,
            };
            if done < end {
                all.get_mut(done..end).unwrap_or_default().fill(value);
            }
        }
    }
}

struct FindStarts<'a> {
    keys: Told<'a>,
    starts: &'a mut Starts,
}

impl SimdTask for FindStarts<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        match self.keys {
            Told::Words(words) => self.find(simd, |first| flags_of_words(words, first)),
            Told::Pairs(pairs) => self.find(simd, |first| flags_of_pairs(pairs, first)),
            Told::Numbers(numbers) => self.find(simd, |first| flags_of_numbers(numbers, first)),
        }
    }
}

impl FindStarts<'_> {
    /// `flags_of` tells for [`STEP`] rows from one on, a multiple of that, which differ from the
    /// row before them. The flags of the first row and of those past the last do not matter.
    #[inline(always)]
    fn find<S: Simd>(self, simd: S, flags_of: impl Fn(usize) -> u64) {
        let Self { starts, .. } = self;
        let rows = starts.count;
        starts.len = 0;
        for first in (0..rows).step_by(STEP) {
            let mut flags = flags_of(first) | (first == 0) as u64;
            let left = rows - first;
            if left < STEP {
                flags &= (1 << left) - 1;
            }
            // SAFETY: the list has room for all rows of a chunk, and at most `first` are there.
            starts.len += unsafe {
                let end = starts.rows.as_mut_ptr().add(starts.len);
                simd.write_rows(flags, first as u32, end)
            };
        }
        if let Some(end) = starts.rows.get_mut(starts.len) {
            *end = rows as u32;
        }
    }
}

/// Flags of the rows from `first` on whose word differs from the one before.
#[inline(always)]
fn flags_of_words(words: &[u64; CHUNK], first: usize) -> u64 {
    debug_assert!(first.is_multiple_of(STEP) && first < CHUNK);
    let flags_from = |place: usize| {
        // SAFETY: the chunk has 8 words from each multiple of 8 on, and one before all but the
        // first.
        let (own, before) = unsafe {
            let own = (words.as_ptr().add(place) as *const u64x8).read_unaligned();
            let before = match place {
                0 => own.rotate_elements_right::<1>(),
                _ => (words.as_ptr().add(place - 1) as *const u64x8).read_unaligned(),
            };
            (own, before)
        };
        own.simd_ne(before).to_bitmask()
    };
    (0..STEP)
        .step_by(8)
        .fold(0, |flags, from| flags | flags_from(first + from) << from)
}

/// [`flags_of_words`] for keys of two words.
#[inline(always)]
fn flags_of_pairs(pairs: &[[u64; 2]; CHUNK], first: usize) -> u64 {
    debug_assert!(first.is_multiple_of(STEP) && first < CHUNK);
    let words = pairs.as_flattened().as_ptr();
    let changes_from = |place: usize| {
        // SAFETY: as in `flags_of_words`, for two words a row.
        let (own, before) = unsafe {
            let own = (words.add(place) as *const u64x8).read_unaligned();
            let before = match place {
                0 => own.rotate_elements_right::<2>(),
                _ => (words.add(place - 2) as *const u64x8).read_unaligned(),
            };
            (own, before)
        };
        own ^ before
    };
    let flags_from = |row: usize| {
        let (firsts, seconds) = changes_from(2 * row).deinterleave(changes_from(2 * row + 8));
        (firsts | seconds).simd_ne(u64x8::splat(0)).to_bitmask()
    };
    (0..STEP)
        .step_by(8)
        .fold(0, |flags, from| flags | flags_from(first + from) << from)
}

/// [`flags_of_words`] for numbers, of which there may be fewer.
#[inline(always)]
fn flags_of_numbers(numbers: &[u32], first: usize) -> u64 {
    const LANES: usize = u32x16::LEN;
    let rows = numbers.len().saturating_sub(first).min(STEP);
    let mut flags = 0;
    for from in (0..rows).step_by(LANES) {
        let place = first + from;
        // the numbers from the one before on, or from the first one on, which has none before it
        let near = numbers.get(place.saturating_sub(1)..).unwrap_or_default();
        let changes = match near.first_chunk::<{ LANES + 1 }>() {
            Some(near) if place > 0 => {
                let (before, own) = (&near[..LANES], &near[1..]);
                u32x16::from_slice(own)
                    .simd_ne(u32x16::from_slice(before))
                    .to_bitmask()
            }
            Some(near) => {
                let own = u32x16::from_slice(&near[..LANES]);
                own.simd_ne(own.rotate_elements_right::<1>()).to_bitmask()
            }
            None => {
                let pairs = near.windows(2).take(LANES).zip((place == 0) as u32..);
                let is_change = |pair: &[u32]| pair.first() != pair.last();
                pairs.fold(0, |all, (pair, at)| all | (is_change(pair) as u64) << at)
            }
        };
        flags |= changes << from;
    }
    flags
}

/// The keys of the runs of a chunk, one for each.
pub struct RunKeys {
    words: Words,
    hashes: Words,
    pairs: [[u64; 2]; CHUNK],
}

impl RunKeys {
    pub fn new() -> Self {
        Self {
            words: Words::new(),
            hashes: Words::new(),
            pairs: [[0; 2]; CHUNK],
        }
    }

    /// Takes the words of the rows `starts` of a chunk, and their pairs for a table that holds
    /// them. Hashes the words for one that `needs_hashes`.
    pub fn take(
        &mut self,
        tier: Tier,
        words: &[u64; CHUNK],
        pairs: Option<&[[u64; 2]; CHUNK]>,
        needs_hashes: bool,
        starts: &Starts,
    ) {
        let starts = starts.rows();
        dispatch(
            tier,
            TakeRuns { words, pairs, needs_hashes, starts, keys: self },
        );
    }

    pub fn words(&self) -> &[u64; CHUNK] {
        &self.words.0
    }

    pub fn hashes(&self) -> &[u64; CHUNK] {
        &self.hashes.0
    }

    pub fn pairs(&self) -> &[[u64; 2]; CHUNK] {
        &self.pairs
    }
}

struct TakeRuns<'a> {
    words: &'a [u64; CHUNK],
    pairs: Option<&'a [[u64; 2]; CHUNK]>,
    needs_hashes: bool,
    starts: &'a [u32],
    keys: &'a mut RunKeys,
}

impl SimdTask for TakeRuns<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        let Self { words, pairs, needs_hashes, starts, keys } = self;
        for (word, &row) in keys.words.0.iter_mut().zip(starts) {
            *word = words[row as usize % CHUNK];
        }
        if let Some(pairs) = pairs {
            for (pair, &row) in keys.pairs.iter_mut().zip(starts) {
                *pair = pairs[row as usize % CHUNK];
            }
        }
        if needs_hashes {
            simd.hash_words(&keys.words, &mut keys.hashes.0, starts.len());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::hash::hash_word;
    use crate::kernel::simd::Isa;
    use crate::kernel::test_seed;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    /// The tiers of the CPU, and the scalar one.
    fn all_tiers() -> impl Iterator<Item = Tier> {
        let isas = Isa::ALL.iter().filter(|isa| isa.is_supported());
        isas.chain([&Isa::Scalar])
            .map(|&isa| Tier::new(isa).unwrap())
    }

    /// `CHUNK` numbers in runs of up to `longest`. The last one is next to the first one when the
    /// chunk counts as a circle, where a search that looks at the wrong neighbour goes astray.
    fn numbers_in_runs(longest: usize, rng: &mut StdRng) -> Vec<u32> {
        let mut numbers = vec![];
        while numbers.len() < CHUNK {
            let number = (numbers.last().copied().unwrap_or(0) + rng.random_range(1..3)) % 3;
            numbers.resize(numbers.len() + rng.random_range(1..=longest), number);
        }
        numbers.truncate(CHUNK);
        numbers
    }

    #[test]
    fn finds_the_first_row_of_each_run() {
        let mut rng = StdRng::seed_from_u64(test_seed());
        for longest in [1, 2, 5, 40, 400] {
            let numbers = numbers_in_runs(longest, &mut rng);
            let words: [u64; CHUNK] = std::array::from_fn(|row| (numbers[row] as u64) << 40);
            // runs that differ in either word
            let pairs: [[u64; 2]; CHUNK] = std::array::from_fn(|row| match numbers[row] {
                0 => [7, 7],
                1 => [7, 8],
                _ => [8, 8],
            });
            for rows in 0..=CHUNK {
                let is_start = |row: &usize| *row == 0 || numbers[*row] != numbers[row - 1];
                let expected: Vec<usize> = (0..rows).filter(is_start).collect();
                let ends = expected.iter().skip(1).copied().chain([rows]);
                let ranges: Vec<(usize, usize)> = expected.iter().copied().zip(ends).collect();
                for tier in all_tiers() {
                    for keys in [
                        Told::Words(&words),
                        Told::Pairs(&pairs),
                        Told::Numbers(&numbers[..rows]),
                    ] {
                        let mut starts = Starts::new();
                        starts.find(tier, keys, rows);
                        let found = starts.rows().iter().map(|&row| row as usize);
                        assert_eq!(found.collect::<Vec<_>>(), expected, "{rows} rows");
                        assert_eq!(starts.count(), rows);
                        assert_eq!(starts.ranges().collect::<Vec<_>>(), ranges);
                    }
                }
            }
        }
    }

    #[test]
    fn gives_all_rows_of_a_run_what_its_first_one_has() {
        let mut rng = StdRng::seed_from_u64(test_seed());
        let tier = Tier::detect();
        for longest in [1, 3, 9, 100] {
            let numbers = numbers_in_runs(longest, &mut rng);
            for rows in [0, 1, 7, 8, 9, 100, 255, 256] {
                let mut starts = Starts::new();
                starts.find(tier, Told::Numbers(&numbers), rows);
                let own: Vec<u64> = (100..).take(starts.rows().len()).collect();
                let mut all = vec![7; rows + 3];
                starts.spread(&own, &mut all[..rows]);
                let runs = (0..rows as u32).scan(99, |run, row| {
                    *run += starts.rows().contains(&row) as u64;
                    Some(*run)
                });
                let mut expected: Vec<u64> = runs.collect();
                expected.extend([7; 3]);
                assert_eq!(all, expected);
            }
        }
    }

    #[test]
    fn takes_the_keys_of_the_first_rows() {
        let mut rng = StdRng::seed_from_u64(test_seed());
        let words: [u64; CHUNK] = std::array::from_fn(|_| rng.random_range(0..3u64) << 33);
        let pairs = words.map(|word| [word, !word]);
        for tier in all_tiers() {
            let mut starts = Starts::new();
            starts.find(tier, Told::Words(&words), CHUNK);
            let count = starts.rows().len();
            let expected = starts.rows().iter().map(|&row| words[row as usize]);
            let expected: Vec<u64> = expected.collect();
            let mut keys = RunKeys::new();
            keys.take(tier, &words, Some(&pairs), true, &starts);
            assert_eq!(keys.words()[..count], expected);
            let hashes: Vec<u64> = expected.iter().map(|&word| hash_word(word)).collect();
            assert_eq!(keys.hashes()[..count], hashes);
            let pairs: Vec<[u64; 2]> = expected.iter().map(|&word| [word, !word]).collect();
            assert_eq!(keys.pairs()[..count], pairs);
        }
    }
}
