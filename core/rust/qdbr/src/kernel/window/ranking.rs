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

//! Functions of a row's place in its partition: `row_number`, `rank`, `dense_rank`,
//! `percent_rank`, `cume_dist`, `ntile`.
//!
//! The peers of a row are the rows that the ORDER BY of the window does not tell apart. A
//! mark says where each group of them starts. What 8 rows learn from their marks is in a
//! table, and a vector makes the 8 results of it. On an ARM core that takes 0.16 of the 0.26
//! nanoseconds per row that `cume_dist` takes row by row, 0.09 of 0.26 for `dense_rank`, and
//! as long as row by row for `rank`: 0.26. There the rank that 8 rows leave to the next ones
//! has to come from the marks. Read out of the vector it takes 0.45.
//!
//! The parts divide what a cast makes DOUBLEs. A sum with 2^52 saves half of the instructions
//! of the cast without AVX-512, but none of the time: the division takes it.

use crate::allocator::QdbAllocator;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::simd::{dispatch, Tier};
use crate::kernel::sort::run::Loop;
use crate::kernel::window::marks::{every, Marks};
use crate::kernel::window::memory::{Buffer, Cells};
use crate::kernel::window::{Function, Pass, Rows, Run, TASK};
use std::ops::Range;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::{SimdFloat, SimdUint};
use std::simd::{Select, Simd};

/// What a row learns of its place.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Place {
    /// `row_number()`: the number of the row, from 1.
    RowNumber,
    /// `rank()`: the number of its first peer.
    Rank,
    /// `dense_rank()`: the number of its group of peers.
    DenseRank,
    /// `percent_rank()`: the part of the other rows before its first peer.
    PercentRank,
    /// `cume_dist()`: the part of the rows up to its last peer.
    CumeDist,
    /// `ntile(n)`: the number of its bucket, of so many buckets of as many rows or one row
    /// less.
    Ntile(u64),
}

pub struct Ranking {
    place: Place,
    /// LONGs, or the DOUBLEs of the two parts.
    results: Cells,
    tier: Tier,
    allocator: QdbAllocator,
}

impl Ranking {
    /// # Safety
    /// The function runs over rows with a cell for the result each.
    pub unsafe fn new(
        place: Place,
        results: Cells,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if place == Place::Ntile(0) {
            return Err(KernelError::invalid("ntile() of no buckets"));
        }
        Ok(Self { place, results, tier, allocator: allocator.clone() })
    }

    /// What the row at `position` leaves to the next one of the partition that starts at
    /// `start`: its rank, or the number of its group of peers.
    #[inline(always)]
    fn rank(&self, rows: &Rows, start: usize, position: usize) -> u64 {
        let Some(peers) = rows.peers else {
            return 1;
        };
        match self.place {
            Place::DenseRank => {
                (peers.count_before(position + 1) - peers.count_before(start)) as u64
            }
            _ => (peers.last_before(position + 1) - start) as u64 + 1,
        }
    }

    #[inline(always)]
    fn write(
        &self,
        rows: &Rows,
        piece: &Range<usize>,
        rank: &mut u64,
        buffer: &mut Buffer,
    ) -> KernelResult<()> {
        // SAFETY: `new` asked for a cell per result, and a position is in one task.
        unsafe {
            self.results.write_all(
                rows.output_order(),
                piece.clone(),
                buffer,
                #[inline(always)]
                |out: &mut [u64]| {
                    rows.partitions.for_each_run(
                        piece.clone(),
                        #[inline(always)]
                        |run| {
                            let out = &mut out[run.lo - piece.start..run.hi - piece.start];
                            match self.place {
                                Place::RowNumber => count_up((run.lo - run.start) as u64 + 1, out),
                                Place::Ntile(buckets) => ntile(buckets, run, out),
                                _ => {
                                    if run.lo == run.start {
                                        *rank = 0;
                                    } else if run.lo.is_multiple_of(TASK) {
                                        // the first row of the task
                                        *rank = self.rank(rows, run.start, run.lo - 1);
                                    }
                                    self.place(rows.peers, run, rank, out);
                                }
                            }
                            Ok(())
                        },
                    )
                },
            )
        }
    }

    /// Writes the results of `run`, a partition's part of a piece. `rank` is what the row
    /// before it leaves, see [`Ranking::rank`].
    #[inline(always)]
    fn place(&self, peers: Option<&Marks>, run: Run, rank: &mut u64, out: &mut [u64]) {
        let Some(peers) = peers else {
            // all rows are peers
            return match self.place {
                Place::PercentRank => out.fill(0f64.to_bits()),
                Place::CumeDist => out.fill(1f64.to_bits()),
                _ => out.fill(1),
            };
        };
        let before = run.lo - run.start;
        let marks = MarksFrom { marks: peers, first: run.lo };
        match self.place {
            Place::Rank => ranks(
                marks,
                before,
                rank,
                out,
                #[inline(always)]
                |ranks| ranks,
            ),
            Place::PercentRank => {
                let others = Simd::splat((run.end - run.start - 1).max(1) as f64);
                ranks(
                    marks,
                    before,
                    rank,
                    out,
                    #[inline(always)]
                    |ranks| ((ranks - Eight::splat(1)).cast::<f64>() / others).to_bits(),
                )
            }
            Place::DenseRank => dense_ranks(marks, rank, out),
            Place::CumeDist => {
                let rows = Simd::splat((run.end - run.start) as f64);
                // the rows up to the last peer of the row before the next ones
                let mut end = (peers.next(run.hi).min(run.end) - run.start) as u64;
                for_each_eight::<true>(
                    marks,
                    before,
                    out,
                    #[inline(always)]
                    |before, marks| {
                        let nexts = wide(TABLES.nexts[marks as usize]);
                        let is_later = nexts.simd_eq(Eight::splat(0));
                        let ends = is_later.select(Eight::splat(end), Eight::splat(before) + nexts);
                        end = if marks == 0 {
                            end
                        } else {
                            before + marks.trailing_zeros() as u64
                        };
                        (ends.cast::<f64>() / rows).to_bits()
                    },
                )
            }
            Place::RowNumber | Place::Ntile(_) => {}
        }
    }
}

/// Which of the rows that get results start a group of peers.
pub trait PeerMarks: Copy {
    /// A bit for each of `rows`, 64 at most, that of the first in the lowest.
    fn word(self, rows: Range<usize>) -> u64;
}

/// The marks from position `first` on.
#[derive(Copy, Clone)]
struct MarksFrom<'a> {
    marks: &'a Marks,
    first: usize,
}

impl PeerMarks for MarksFrom<'_> {
    #[inline(always)]
    fn word(self, rows: Range<usize>) -> u64 {
        self.marks.word_from(self.first + rows.start) & every(rows.len())
    }
}

/// The marks as words of 64 rows. It is asked for whole words, and for the rows of the last one.
impl PeerMarks for &[u64] {
    #[inline(always)]
    fn word(self, rows: Range<usize>) -> u64 {
        self[rows.start / 64]
    }
}

/// The results of 8 rows.
type Eight = Simd<u64, 8>;

/// What each of 8 rows learns from their marks, that of the first row in the lowest bit.
struct Tables {
    /// The marks up to the row.
    counts: [[u8; 8]; 256],
    /// The number, from 1, of the last marked row up to the row, or 0.
    lasts: [[u8; 8]; 256],
    /// The rows before the next marked one after the row, or 0.
    nexts: [[u8; 8]; 256],
}

static TABLES: Tables = Tables::new();

impl Tables {
    const fn new() -> Self {
        let mut tables = Self {
            counts: [[0; 8]; 256],
            lasts: [[0; 8]; 256],
            nexts: [[0; 8]; 256],
        };
        let mut marks = 0;
        while marks < 256 {
            let mut row = 0;
            while row < 8 {
                let up_to = marks as u8 & (u8::MAX >> (7 - row));
                let after = marks as u8 & !(u8::MAX >> (7 - row));
                tables.counts[marks][row] = up_to.count_ones() as u8;
                tables.lasts[marks][row] = 8 - up_to.leading_zeros() as u8;
                if after != 0 {
                    tables.nexts[marks][row] = after.trailing_zeros() as u8;
                }
                row += 1;
            }
            marks += 1;
        }
        tables
    }
}

#[inline(always)]
fn wide(numbers: [u8; 8]) -> Eight {
    Simd::from_array(numbers).cast()
}

/// Writes what `result` makes of the ranks of rows of a partition after `before` others, of
/// which the last has the rank `rank`, see [`for_each_eight`].
#[inline(always)]
pub fn ranks(
    marks: impl PeerMarks,
    before: usize,
    rank: &mut u64,
    out: &mut [u64],
    result: impl Fn(Eight) -> Eight,
) {
    for_each_eight::<false>(
        marks,
        before,
        out,
        #[inline(always)]
        |before, marks| {
            let lasts = wide(TABLES.lasts[marks as usize]);
            let is_earlier = lasts.simd_eq(Eight::splat(0));
            let ranks = is_earlier.select(Eight::splat(*rank), Eight::splat(before) + lasts);
            // from the marks: a lane of the vector would come later
            let last = before + 8 - marks.leading_zeros() as u64;
            *rank = if marks == 0 { *rank } else { last };
            result(ranks)
        },
    );
}

/// Writes the numbers of the groups of peers of rows, where the row before them is in group
/// `rank`, see [`for_each_eight`].
#[inline(always)]
pub fn dense_ranks(marks: impl PeerMarks, rank: &mut u64, out: &mut [u64]) {
    for_each_eight::<false>(
        marks,
        0,
        out,
        #[inline(always)]
        |_, marks| {
            let ranks = Eight::splat(*rank) + wide(TABLES.counts[marks as usize]);
            // Computing the increment in GPR avoids shattering the 8-byte LUT load on AVX-512.
            *rank += marks.count_ones() as u64;
            ranks
        },
    );
}

/// Writes the results of rows of a partition 8 at a time, from the last ones to the first if
/// `IS_BACK`. `results` makes 8 of the number of rows of the partition before them, `before` for
/// the first, and of their marks, that of the first in the lowest bit and none after the rows.
#[inline(always)]
fn for_each_eight<const IS_BACK: bool>(
    marks: impl PeerMarks,
    before: usize,
    out: &mut [u64],
    mut results: impl FnMut(u64, u8) -> Eight,
) {
    let nth = |index, count| if IS_BACK { count - 1 - index } else { index };
    let words = out.len().div_ceil(64);
    for index in 0..words {
        let first = nth(index, words) * 64;
        let len = (out.len() - first).min(64);
        let marks = marks.word(first..first + len);
        let eights = len.div_ceil(8);
        for index in 0..eights {
            let at = nth(index, eights) * 8;
            let results = results((before + first + at) as u64, (marks >> at) as u8).to_array();
            let out = &mut out[first + at..];
            match out.first_chunk_mut() {
                Some(out) => *out = results,
                None => out
                    .iter_mut()
                    .zip(results)
                    .for_each(|(out, result)| *out = result),
            }
        }
    }
}

/// Writes the numbers from `first` on.
#[inline(always)]
pub fn count_up(first: u64, out: &mut [u64]) {
    for (index, out) in out.iter_mut().enumerate() {
        *out = first + index as u64;
    }
}

/// Writes the bucket of each row of `run`, of `buckets`.
#[inline(always)]
fn ntile(buckets: u64, run: Run, mut out: &mut [u64]) {
    let rows = (run.end - run.start) as u64;
    let (size, larger) = (rows / buckets, rows % buckets);
    // the rows in the buckets that have a row more than `size`
    let in_larger = larger * (size + 1);
    let first = (run.lo - run.start) as u64;
    // the bucket of the first row, counted from 0, and the rows after it there
    let (mut bucket, mut left) = if first < in_larger {
        (first / (size + 1), size + 1 - first % (size + 1))
    } else {
        // `size` is not 0: all rows are in the larger buckets otherwise
        let index = first - in_larger;
        (larger + index / size, size - index % size)
    };
    while !out.is_empty() {
        let (same, after) = out.split_at_mut(out.len().min(left as usize));
        same.fill(bucket + 1);
        bucket += 1;
        left = if bucket < larger { size + 1 } else { size };
        out = after;
    }
}

impl Function for Ranking {
    fn evaluate<'a>(&'a self, rows: &'a Rows<'a>, _task: usize) -> KernelResult<Option<Pass<'a>>> {
        let mut buffer = Buffer::new(self.allocator.clone());
        let mut rank = 0;
        Ok(Some(Box::new(move |piece, _| {
            dispatch(
                self.tier,
                Loop(
                    #[inline(always)]
                    || self.write(rows, piece, &mut rank, &mut buffer),
                ),
            )
        })))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::simd::Isa;

    #[test]
    fn dense_ranks_matches_scalar_across_all_bytes_and_tiers() {
        // Pack all 256 possible 8-bit mark patterns into 32 u64 words (2048 rows).
        let mut words = [0u64; 32];
        for b in 0..256usize {
            words[b / 8] |= (b as u64) << ((b % 8) * 8);
        }
        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            for len in (0..=73).chain([128, 511, 512, 513, 2048]) {
                let mut rank = 7u64;
                let mut out = vec![0u64; len];
                dispatch(
                    tier,
                    Loop(
                        #[inline(always)]
                        || dense_ranks(&words[..], &mut rank, &mut out),
                    ),
                );
                let mut expected_rank = 7u64;
                for (row, &actual) in out.iter().enumerate() {
                    let bit = (words[row / 64] >> (row % 64)) & 1;
                    expected_rank += bit;
                    assert_eq!(
                        actual,
                        expected_rank,
                        "{}: len={len} row={row}",
                        tier.isa().name()
                    );
                }
                // `dense_ranks` advances `rank` by full 8-row chunks covered; check exact
                // value when `len` is a multiple of 8 (or when tail bits beyond `len` are 0).
                if len % 8 == 0 {
                    assert_eq!(
                        rank,
                        expected_rank,
                        "{}: final rank len={len}",
                        tier.isa().name()
                    );
                }
            }
        }
    }
}
