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

//! A set of rows of a frame that gives them back in order, and the lists of the rows of words.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::bitmap_index::Direction;
use crate::kernel::error::KernelResult;
use crate::kernel::simd::{dispatch, first_rows, RowList, Simd, SimdTask, Tier, WORD};
use std::ops::Range;

/// The rows of a word up to which they are listed one by one: a word of a set that a few keys
/// have most often has one or two, and the vectors that list all bits of a word take longer.
const FEW: usize = 4;

/// Rows of a frame, a bit for each.
///
/// A set with few rows costs little, however long the frame is: `used` leads to the words that
/// have rows, and the rows leave the words as they are listed, so that none needs to be cleared.
pub struct Marks {
    /// The row of the frame that bit 0 of the first word stands for.
    first: usize,
    /// The span of rows accepted by the current set.
    span_rows: Range<usize>,
    words: AcVec<u64>,
    /// A bit for each word that may have rows.
    used: AcVec<u64>,
    /// The rows in the words before each of those that have some, see [`Self::sort`].
    ranks: AcVec<u32>,
    /// The words of `used` that a list has not come to.
    left: Range<usize>,
}

impl Marks {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            first: 0,
            span_rows: 0..0,
            words: AcVec::new_in(allocator.clone()),
            used: AcVec::new_in(allocator.clone()),
            ranks: AcVec::new_in(allocator.clone()),
            left: 0..0,
        }
    }

    /// Makes room for sets of `rows` neighbouring rows.
    pub fn reserve(&mut self, rows: usize) -> KernelResult<()> {
        // a set may begin and end within a word
        let words = rows.div_ceil(WORD) + 1;
        if self.words.len() < words {
            // the words last, as their number tells that there is room for both
            self.used.resize(words.div_ceil(WORD), 0)?;
            self.words.resize(words, 0)?;
        }
        Ok(())
    }

    /// Begins an empty set of some of `rows`, for which there is room.
    pub fn begin(&mut self, rows: &Range<usize>) {
        // what the consumer of the last set did not read
        for (at, used) in self.used.iter_mut().enumerate() {
            for bit in bits(std::mem::take(used)) {
                if let Some(word) = self.words.get_mut(at * WORD + bit) {
                    *word = 0;
                }
            }
        }
        self.span_rows = rows.clone();
        self.first = rows.start / WORD * WORD;
        self.left = 0..(rows.end.saturating_sub(self.first)).div_ceil(WORD * WORD);
    }

    /// Adds rows of those that the set began with; it leaves out others outside the span.
    #[inline(always)]
    pub fn add(&mut self, rows: impl Iterator<Item = usize>) {
        let span = self.span_rows.clone();
        for row in rows {
            if !span.contains(&row) {
                continue;
            }
            let row = row - self.first;
            self.put(row / WORD, 1 << (row % WORD));
        }
    }

    pub fn add_range(&mut self, rows: Range<usize>) {
        // an empty range may lie anywhere
        if rows.is_empty() {
            return;
        }
        let (start, end) = (rows.start - self.first, rows.end - self.first);
        for at in start / WORD..end.div_ceil(WORD) {
            let before = first_rows(start.saturating_sub(at * WORD));
            self.put(at, first_rows(end - at * WORD) & !before);
        }
    }

    /// Adds the rows whose bits `rows` has to the word at `at`.
    #[inline(always)]
    fn put(&mut self, at: usize, rows: u64) {
        if let (Some(word), Some(used)) = (self.words.get_mut(at), self.used.get_mut(at / WORD)) {
            *word |= rows;
            *used |= 1 << (at % WORD);
        }
    }

    /// Writes `rows`, those of the set in any order, to `sorted` in the order of `direction`, and where
    /// each of them was in `rows` to `places`. Returns the number of the rows of the set, which is
    /// less where `rows` has one twice.
    pub fn sort(
        &mut self,
        tier: Tier,
        direction: Direction,
        rows: &[u32],
        sorted: &mut [u32],
        places: &mut [u32],
    ) -> KernelResult<usize> {
        if self.ranks.len() < self.words.len() {
            self.ranks.resize(self.words.len(), 0)?;
        }
        let marks = self;
        Ok(dispatch(
            tier,
            Sort { marks, direction, rows, sorted, places },
        ))
    }

    /// Takes the next rows out of the set, and writes them to `output`. Returns their number,
    /// less than the length of the output only with the last ones.
    pub fn next(&mut self, tier: Tier, direction: Direction, output: &mut [u32]) -> usize {
        dispatch(tier, Next { marks: self, direction, output })
    }
}

struct Sort<'a> {
    marks: &'a mut Marks,
    direction: Direction,
    rows: &'a [u32],
    sorted: &'a mut [u32],
    places: &'a mut [u32],
}

impl SimdTask for Sort<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, _: S) -> usize {
        let Self { marks, direction, rows, sorted, places } = self;
        let Marks { first, span_rows, words, used, ranks, left } = marks;
        let used_end = left.end.min(used.len());
        let used_start = left.start.min(used_end);
        let mut count = 0;
        for step in used_start..used_end {
            let at = match direction {
                Direction::OldestFirst => step,
                Direction::NewestFirst => used_start + used_end - 1 - step,
            };
            let mut used = used.get(at).copied().unwrap_or(0);
            while used != 0 {
                let bit = match direction {
                    Direction::OldestFirst => used.trailing_zeros(),
                    Direction::NewestFirst => 63 - used.leading_zeros(),
                };
                used ^= 1 << bit;
                let word = at * WORD + bit as usize;
                if let (Some(rows), Some(rank)) = (words.get(word), ranks.get_mut(word)) {
                    *rank = count;
                    count += rows.count_ones();
                }
            }
        }
        for (place, &row) in (0..).zip(rows) {
            if !span_rows.contains(&(row as usize)) {
                continue;
            }
            let at = (row as usize) - *first;
            let (word, bit) = (at / WORD, at % WORD);
            let (Some(&marked), Some(rank)) = (words.get(word), ranks.get(word)) else {
                continue;
            };
            if marked & (1u64 << bit) == 0 {
                continue;
            }
            let before = match direction {
                Direction::OldestFirst => marked & first_rows(bit),
                Direction::NewestFirst => marked >> bit >> 1,
            };
            let to = (rank + before.count_ones()) as usize;
            if let (Some(sorted), Some(was)) = (sorted.get_mut(to), places.get_mut(to)) {
                (*sorted, *was) = (row, place);
            }
        }
        count as usize
    }
}

struct Next<'a> {
    marks: &'a mut Marks,
    direction: Direction,
    output: &'a mut [u32],
}

impl SimdTask for Next<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        let Self { marks, direction, output } = self;
        let mut written = 0;
        while !marks.left.is_empty() {
            let at = match direction {
                Direction::OldestFirst => marks.left.start,
                Direction::NewestFirst => marks.left.end - 1,
            };
            let Some(used) = marks.used.get_mut(at) else {
                break;
            };
            while *used != 0 {
                let bit = match direction {
                    Direction::OldestFirst => used.trailing_zeros(),
                    Direction::NewestFirst => 63 - used.leading_zeros(),
                };
                let word = at * WORD + bit as usize;
                let Some(rows) = marks.words.get_mut(word) else {
                    break;
                };
                let first = marks.first + word * WORD;
                written = list(simd, rows, first, direction, output, written);
                if *rows != 0 {
                    return written;
                }
                *used ^= 1 << bit;
            }
            match direction {
                Direction::OldestFirst => marks.left.start += 1,
                Direction::NewestFirst => marks.left.end -= 1,
            }
        }
        written
    }
}

/// Takes rows out of `word`, whose bit 0 is row `first`, and writes them to `output` from
/// `written` on, until it is full. Returns `written` and their number.
#[inline(always)]
pub fn list<S: Simd>(
    simd: S,
    word: &mut u64,
    first: usize,
    direction: Direction,
    output: &mut [u32],
    written: usize,
) -> usize {
    let output = output.get_mut(written..).unwrap_or_default();
    let count = word.count_ones() as usize;
    let mut taken = match count <= output.len() {
        true => std::mem::take(word),
        false => cut(word, output.len(), direction),
    };
    let count = match output.first_chunk_mut::<FEW>() {
        Some(output) if count <= FEW => {
            // the places behind the last row get a value, too, which the next rows overwrite
            for output in output {
                *output = first as u32 + taken.trailing_zeros();
                taken &= taken.wrapping_sub(1);
            }
            count
        }
        _ => {
            let mut rows = RowList::new(output);
            rows.put(simd, taken, first);
            rows.count()
        }
    };
    if direction == Direction::NewestFirst {
        output[..count].reverse();
    }
    written + count
}

/// Takes the first `count` rows, in the direction, out of a word that has more.
#[cold]
fn cut(word: &mut u64, count: usize, direction: Direction) -> u64 {
    let turn = |rows: u64| match direction {
        Direction::OldestFirst => rows,
        Direction::NewestFirst => rows.reverse_bits(),
    };
    let left = turn((0..count).fold(turn(*word), |rows, _| rows & rows.wrapping_sub(1)));
    std::mem::replace(word, left) ^ left
}

/// The bits of a word that are set.
fn bits(mut word: u64) -> impl Iterator<Item = usize> {
    std::iter::from_fn(move || {
        (word != 0).then(|| {
            let bit = word.trailing_zeros() as usize;
            word &= word - 1;
            bit
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    #[test]
    fn add_ignores_out_of_span_rows_and_sort_respects_left_range() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut marks = Marks::new(&alloc);
        // Reserve a large historical buffer first, then begin a narrow span inside word 0.
        marks.reserve(100_000).unwrap();
        marks.begin(&(10..20));
        // Rows 5 (below start) and 25 (above end, yet inside `words`) must be ignored.
        marks.add([5, 18, 12, 25, 15].into_iter());
        let rows = [5u32, 18, 12, 25, 15];
        let mut sorted = [0u32; 5];
        let mut places = [0u32; 5];
        let count = marks
            .sort(
                Tier::detect(),
                Direction::OldestFirst,
                &rows,
                &mut sorted,
                &mut places,
            )
            .unwrap();
        assert_eq!(count, 3);
        assert_eq!(&sorted[..3], &[12, 15, 18]);
        assert_eq!(&places[..3], &[2, 4, 1]);

        // NewestFirst must also scan `left` and produce exact reverse order.
        let count_rev = marks
            .sort(
                Tier::detect(),
                Direction::NewestFirst,
                &rows,
                &mut sorted,
                &mut places,
            )
            .unwrap();
        assert_eq!(count_rev, 3);
        assert_eq!(&sorted[..3], &[18, 15, 12]);
        assert_eq!(&places[..3], &[1, 4, 2]);
    }
}
