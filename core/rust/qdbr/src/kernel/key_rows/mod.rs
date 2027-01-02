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

//! The rows that an index read selects: those of some symbols in a range of the rows of a frame.
//!
//! A driver has one [`KeyRows`] for all the ranges that it reads. It begins a range with where
//! the rows of the keys are, and [`KeyRows::next`] lists them in the order of the read, as many
//! as a batch takes:
//!
//! - *One key of a [`BitmapIndex`]*: the rows come straight from the blocks of the index, so a
//!   consumer that stops early leaves the other blocks alone.
//! - *Several keys*: each key adds its rows to a set of [`Marks`], which gives them back in
//!   order. A merge of the lists would cost more with every key. The set holds the rows of a
//!   window of the range at a time, see [`Windows`]. Lists that another index gives come in with
//!   [`KeyRows::mark`]. Where the caller has values beside the rows, [`KeyRows::sort`] tells where
//!   each of them goes.
//! - *The symbols of the rows*, where the keys have so many rows that an index is no help.
//!
//! A driver reads the ranges of a partition in the order of the read, so each key goes on in
//! the block where the range before ended.

pub mod elias_fano;
#[cfg(feature = "jni-exports")]
mod ffi;
mod marks;
mod symbols;
#[cfg(test)]
pub(crate) mod tests;

use crate::allocator::{take_last_alloc_error, AcVec, QdbAllocator};
use crate::kernel::bitmap_index::{BitmapIndex, Direction, List};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::key_rows::marks::Marks;
use crate::kernel::key_rows::symbols::Symbols;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use std::ops::Range;
use std::ptr;
use std::simd::num::SimdUint;
use std::simd::u64x8;
use std::sync::atomic::{AtomicU64, Ordering};

pub use symbols::{list_symbols, MAX_COMPARED};

/// How far behind the key that is read those lie whose rows the caches get.
const AHEAD: usize = 16;
/// The key of NULL in an index.
const NULL_KEY: i32 = 0;
/// The rows of the smallest window, whose [`Marks`] take a quarter of a first-level cache.
const MIN_WINDOW: usize = 1 << 16;
/// A window with less than one row in as many has few.
const SPARSE: usize = 64;
/// The rows of a window for each key, whose list each window looks at.
const WINDOW_OF_KEY: usize = 16;
/// The rows of a key in a window that the caller reads, whose read begins with a search each time:
/// with fewer, the search takes most of it.
const ROWS_OF_SEARCH: usize = 256;

/// The rows of a frame that a read covers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Span {
    /// The row of the partition that is row 0 of the frame.
    pub first: u64,
    pub rows: Range<usize>,
    pub direction: Direction,
}

/// What lists the rows of a span.
enum Source {
    Key(KeyList),
    Marks(Windows),
    Symbols(Symbols),
}

/// The windows of a span, whose rows [`Marks`] put in order one window after the other: a consumer
/// that stops early leaves the others alone, and the marks stay in the caches. The windows grow
/// while they have few rows, so that no key is looked up for nothing again and again.
struct Windows {
    /// The index that has the keys, and the NULL rows above its column, or none where the caller
    /// adds the rows.
    index: Option<(BitmapIndex, Range<usize>)>,
    keys: usize,
    /// The rows of the span that no window had yet.
    left: Range<usize>,
    size: usize,
    /// The rows that the last window listed.
    listed: usize,
}

/// The rows of one key of an index.
struct KeyList {
    index: BitmapIndex,
    /// The NULL rows above the column that are left, which the index does not have.
    top: Range<usize>,
    /// The rows of a block that are left.
    run: *const [AtomicU64],
    /// Whether no later block has a row of the span.
    is_last: bool,
}

/// The rows of some keys of an index that the spans so far did not come to.
struct Lists {
    /// The index of the cached lists, or `None` when none are cached.
    index: Option<BitmapIndex>,
    /// The cached key values, compared by content to avoid raw-pointer ABA hazards.
    keys: AcVec<i32>,
    direction: Direction,
    /// The row of the partition that the last span ended at.
    reached: u64,
    lists: AcVec<List>,
}

/// See the [module](self).
pub struct KeyRows {
    tier: Tier,
    span: Span,
    source: Source,
    marks: Marks,
    lists: Lists,
}

impl KeyRows {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            tier: Tier::detect(),
            span: Span {
                first: 0,
                rows: 0..0,
                direction: Direction::OldestFirst,
            },
            source: Source::Marks(Windows::new(None, 0, 0..0)),
            marks: Marks::new(allocator),
            lists: Lists {
                index: None,
                keys: AcVec::new_in(allocator.clone()),
                direction: Direction::OldestFirst,
                reached: 0,
                lists: AcVec::new_in(allocator.clone()),
            },
        }
    }

    /// Begins a span with the rows of some keys of an index, 0 for NULL, and returns the number
    /// of keys that it found. It ends before the others where a writer is about to change one:
    /// the caller waits, and calls again.
    ///
    /// # Safety
    /// The index is as [`BitmapIndex::list`] says, and it and the keys stay for all spans.
    pub unsafe fn of_index(
        &mut self,
        span: Span,
        index: &BitmapIndex,
        keys: &[i32],
    ) -> KernelResult<usize> {
        // SAFETY: forwarded to the caller, in the whole function.
        let found = unsafe { self.lists.find(&span, index, keys) }?;
        if found < keys.len() {
            return Ok(found);
        }
        let top = match keys.contains(&NULL_KEY) {
            true => span.top(index),
            false => 0..0,
        };
        if keys.len() == 1 {
            let run = ptr::slice_from_raw_parts(ptr::null(), 0);
            self.span = span;
            self.source = Source::Key(KeyList { index: *index, top, run, is_last: false });
            return Ok(found);
        }
        self.begin_windows(span, Some((*index, top)), keys.len())?;
        Ok(found)
    }

    /// Begins a span whose rows the caller adds, those of `keys` lists: for each window that
    /// [`Self::next_window`] gives it calls [`Self::mark`], and then [`Self::next`].
    pub fn of_windows(&mut self, span: Span, keys: usize) -> KernelResult<()> {
        self.begin_windows(span, None, keys)
    }

    /// Begins a span whose rows the caller adds all at once with [`Self::mark`].
    pub fn of_marks(&mut self, span: Span) -> KernelResult<()> {
        self.marks.reserve(span.rows.len())?;
        self.marks.begin(&span.rows);
        self.span = span;
        self.source = Source::Marks(Windows::new(None, 0, 0..0));
        Ok(())
    }

    fn begin_windows(
        &mut self,
        span: Span,
        index: Option<(BitmapIndex, Range<usize>)>,
        keys: usize,
    ) -> KernelResult<()> {
        let windows = Windows::new(index, keys, span.rows.clone());
        self.marks.reserve(windows.size)?;
        self.marks.begin(&(0..0));
        self.span = span;
        self.source = Source::Marks(windows);
        Ok(())
    }

    /// Begins the next window of a span of [`Self::of_windows`], once the consumer took the rows of
    /// the last one, and returns its rows, or none after the last one.
    pub fn next_window(&mut self) -> Option<Range<usize>> {
        match &mut self.source {
            Source::Marks(windows) => windows.next(self.span.direction, &mut self.marks),
            _ => None,
        }
    }

    /// Adds rows of the frame, in any order, before the consumer takes some.
    pub fn mark(&mut self, rows: &[u32]) {
        self.marks.add(rows.iter().map(|&row| row as usize));
    }

    /// Writes `rows`, rows of `span` in any order, each once, to `sorted` in the order of the span,
    /// and where each of them was in `rows` to `places`. Both are as long. It ends the span before.
    pub fn sort(
        &mut self,
        span: Span,
        rows: &[u32],
        sorted: &mut [u32],
        places: &mut [u32],
    ) -> KernelResult<()> {
        let direction = span.direction;
        self.of_marks(span)?;
        self.mark(rows);
        let count = self
            .marks
            .sort(self.tier, direction, rows, sorted, places)?;
        match count == rows.len() {
            true => Ok(()),
            false => Err(KernelError::invalid(
                "a list has a row twice, or one outside its span",
            )),
        }
    }

    /// Begins a span with the rows whose symbol is one of `keys`, keys of an index, for which
    /// `bits` has a bit each if they are more than [`MAX_COMPARED`]. A column without values,
    /// whose address is null, has NULL in every row.
    ///
    /// # Safety
    /// `values` has a symbol for each row of the span, at its place in the frame, and maybe for no
    /// other. It and `bits` stay until the next span begins.
    pub unsafe fn of_symbols(
        &mut self,
        span: Span,
        values: *const i32,
        keys: &[i32],
        bits: &[u64],
    ) -> KernelResult<()> {
        if !keys.iter().all(|&k| k >= 0) {
            return Err(KernelError::invalid(
                "symbol index keys must be non-negative",
            ));
        }
        if values.is_null() {
            let rows = span.rows.clone();
            self.of_marks(span)?;
            if keys.contains(&NULL_KEY) {
                self.marks.add_range(rows);
            }
            return Ok(());
        }
        if !values.is_aligned() {
            return Err(KernelError::invalid("misaligned symbol column"));
        }
        self.source = Source::Symbols(Symbols::new(values, &span.rows, keys, bits));
        self.span = span;
        Ok(())
    }

    /// Writes the next rows of the span to `output`, as rows of the frame, and returns their
    /// number: fewer than there is room for only with the last ones, or the last ones of a window
    /// of the caller.
    ///
    /// # Safety
    /// What the span began with is still there.
    pub unsafe fn next(&mut self, output: &mut [u32]) -> usize {
        // SAFETY: forwarded to the caller.
        unsafe {
            match &mut self.source {
                Source::Key(key) => match self.lists.lists.first_mut() {
                    Some(list) => key.next(self.tier, &self.span, list, output),
                    None => 0,
                },
                Source::Marks(windows) => {
                    let (span, marks) = (&self.span, &mut self.marks);
                    let mut written = 0;
                    while let Some(free) = output.get_mut(written..) {
                        let count = marks.next(self.tier, span.direction, free);
                        windows.listed += count;
                        written += count;
                        if written == output.len()
                            || !windows.fill(span, &mut self.lists.lists, marks)
                        {
                            break;
                        }
                    }
                    written
                }
                Source::Symbols(symbols) => symbols.next(self.tier, self.span.direction, output),
            }
        }
    }
}

impl Span {
    /// Rows of the frame as rows of the partition.
    fn partition_rows(&self, rows: &Range<usize>) -> Range<u64> {
        self.first + rows.start as u64..self.first + rows.end as u64
    }

    /// The rows of the frame that are NULL as the column has no values for them.
    fn top(&self, index: &BitmapIndex) -> Range<usize> {
        let end = index.column_top.saturating_sub(self.first) as usize;
        self.rows.start..end.clamp(self.rows.start, self.rows.end.max(self.rows.start))
    }
}

impl Windows {
    fn new(index: Option<(BitmapIndex, Range<usize>)>, keys: usize, rows: Range<usize>) -> Self {
        let size = MIN_WINDOW
            .max(keys.saturating_mul(WINDOW_OF_KEY))
            .min(rows.len());
        // the first window grows after no other
        Self { index, keys, left: rows, size, listed: size }
    }

    fn next(&mut self, direction: Direction, marks: &mut Marks) -> Option<Range<usize>> {
        if self.left.is_empty() {
            return None;
        }
        let few = match self.index {
            Some(_) => self.keys,
            None => self.keys.saturating_mul(ROWS_OF_SEARCH),
        };
        if self.listed < few.max(self.size / SPARSE) {
            let size = (2 * self.size).min(self.left.len());
            match marks.reserve(size) {
                Ok(()) => self.size = size,
                // the windows stay as small as the memory of the query
                Err(_) => drop(take_last_alloc_error()),
            }
        }
        self.listed = 0;
        let Range { start, end } = self.left;
        let rows = match direction {
            Direction::OldestFirst => {
                self.left.start = end.min(start + self.size);
                start..self.left.start
            }
            Direction::NewestFirst => {
                self.left.end = start.max(end.saturating_sub(self.size));
                self.left.end..end
            }
        };
        marks.begin(&rows);
        Some(rows)
    }

    /// Begins the next window with the rows that the keys have in it, and tells whether there is one.
    ///
    /// # Safety
    /// As for [`KeyRows::of_index`], from whose keys `lists` come.
    unsafe fn fill(&mut self, span: &Span, lists: &mut [List], marks: &mut Marks) -> bool {
        let Some((index, top)) = self.index.clone() else {
            return false;
        };
        let direction = span.direction;
        let Some(window) = self.next(direction, marks) else {
            return false;
        };
        marks.add_range(top.start.max(window.start)..top.end.min(window.end));
        let rows = span.partition_rows(&window);
        for at in 0..lists.len() {
            if let Some(next) = lists.get(at + AHEAD) {
                index.prefetch(next, direction);
            }
            let Some(list) = lists.get_mut(at) else {
                break;
            };
            // SAFETY: forwarded to the caller.
            while let Some((run, is_last)) = unsafe { next_run(&index, list, &rows, direction) } {
                marks.add(
                    run.iter()
                        .map(|row| (row.load(Ordering::Relaxed) - span.first) as usize),
                );
                if is_last {
                    break;
                }
            }
        }
        true
    }
}

impl Lists {
    /// Finds the lists of the keys, unless those of the last span go on in this one, and returns
    /// their number, see [`KeyRows::of_index`].
    ///
    /// # Safety
    /// As for [`KeyRows::of_index`].
    unsafe fn find(
        &mut self,
        span: &Span,
        index: &BitmapIndex,
        keys: &[i32],
    ) -> KernelResult<usize> {
        let rows = span.partition_rows(&span.rows);
        let is_ahead = match span.direction {
            Direction::OldestFirst => rows.start >= self.reached,
            Direction::NewestFirst => rows.end <= self.reached,
        };
        if self.index != Some(*index)
            || self.keys.as_slice() != keys
            || self.direction != span.direction
            || !is_ahead
        {
            self.index = None;
            self.lists.clear();
            self.keys.clear();
            self.lists.reserve(keys.len())?;
            self.keys.extend_from_slice(keys)?;
            self.index = Some(*index);
            self.direction = span.direction;
            self.reached = match span.direction {
                Direction::OldestFirst => 0,
                Direction::NewestFirst => u64::MAX,
            };
        }
        for &key in keys.iter().skip(self.lists.len()) {
            // SAFETY: forwarded to the caller.
            let Some(list) = (unsafe { index.list(key, span.direction) }) else {
                return Ok(self.lists.len());
            };
            self.lists.push(list)?;
        }
        self.reached = match span.direction {
            Direction::OldestFirst => rows.end,
            Direction::NewestFirst => rows.start,
        };
        Ok(keys.len())
    }
}

impl KeyList {
    /// Writes the next rows of the key to `output`, see [`KeyRows::next`].
    ///
    /// # Safety
    /// As for [`KeyRows::of_index`].
    unsafe fn next(
        &mut self,
        tier: Tier,
        span: &Span,
        list: &mut List,
        output: &mut [u32],
    ) -> usize {
        let direction = span.direction;
        let rows = span.partition_rows(&span.rows);
        let mut written = match direction {
            Direction::OldestFirst => self.next_top(direction, output),
            Direction::NewestFirst => 0,
        };
        while let Some(free) = output.get_mut(written..).filter(|free| !free.is_empty()) {
            // SAFETY: the run lies in the index, and is empty before the first one.
            let run = unsafe { self.run.as_ref() }.unwrap_or_default();
            if run.is_empty() {
                if self.is_last {
                    break;
                }
                // SAFETY: forwarded to the caller.
                let Some(next) = (unsafe { next_run(&self.index, list, &rows, direction) }) else {
                    self.is_last = true;
                    break;
                };
                (self.run, self.is_last) = (next.0, next.1);
                continue;
            }
            let count = run.len().min(free.len());
            let (taken, left) = match direction {
                Direction::OldestFirst => run.split_at(count),
                Direction::NewestFirst => {
                    let (left, taken) = run.split_at(run.len() - count);
                    (taken, left)
                }
            };
            self.run = left;
            dispatch(
                tier,
                Copy {
                    rows: taken,
                    first: span.first,
                    direction,
                    output: free,
                },
            );
            written += count;
        }
        if direction == Direction::NewestFirst {
            if let Some(free) = output.get_mut(written..) {
                written += self.next_top(direction, free);
            }
        }
        written
    }

    /// Writes the next of the rows above the column.
    fn next_top(&mut self, direction: Direction, output: &mut [u32]) -> usize {
        let count = self.top.len().min(output.len());
        match direction {
            Direction::OldestFirst => {
                let rows = self.top.start..;
                output
                    .iter_mut()
                    .zip(rows)
                    .for_each(|(output, row)| *output = row as u32);
                self.top.start += count;
            }
            Direction::NewestFirst => {
                let rows = self.top.clone().rev();
                output
                    .iter_mut()
                    .zip(rows)
                    .for_each(|(output, row)| *output = row as u32);
                self.top.end -= count;
            }
        }
        count
    }
}

/// Finds the next block of a list with rows in `rows`, and returns these, and whether no later
/// block has more. The list stays at a block that has rows behind the range, for the next one.
///
/// # Safety
/// As for [`BitmapIndex::rows`].
#[inline(always)]
unsafe fn next_run<'a>(
    index: &BitmapIndex,
    list: &mut List,
    rows: &Range<u64>,
    direction: Direction,
) -> Option<(&'a [AtomicU64], bool)> {
    // SAFETY: forwarded to the caller, in the whole function.
    while let Some(block) = unsafe { index.rows(list, direction) } {
        let first = block.first()?.load(Ordering::Relaxed);
        let last = block.last()?.load(Ordering::Relaxed);
        let start = match first < rows.start {
            true if last < rows.start => block.len(),
            true => block.partition_point(|row| row.load(Ordering::Relaxed) < rows.start),
            false => 0,
        };
        let end = match last >= rows.end {
            true if first >= rows.end => 0,
            true => block.partition_point(|row| row.load(Ordering::Relaxed) < rows.end),
            false => block.len(),
        };
        let is_last = match direction {
            Direction::OldestFirst => end < block.len(),
            Direction::NewestFirst => start > 0,
        };
        if !is_last {
            unsafe { index.advance(list, direction) };
        }
        match block.get(start..end) {
            Some(run) if !run.is_empty() => return Some((run, is_last)),
            _ if is_last => return None,
            _ => {}
        }
    }
    None
}

/// Writes rows of a partition as rows of a frame.
struct Copy<'a> {
    rows: &'a [AtomicU64],
    /// The row of the partition that is row 0 of the frame.
    first: u64,
    direction: Direction,
    output: &'a mut [u32],
}

impl SimdTask for Copy<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _: S) {
        let n = self.output.len().min(self.rows.len());
        let first = u64x8::splat(self.first);
        match self.direction {
            Direction::OldestFirst => {
                let (out_chunks, out_tail) = self.output[..n].as_chunks_mut::<8>();
                let (row_chunks, row_tail) = self.rows[..n].as_chunks::<8>();
                for (dst, src) in out_chunks.iter_mut().zip(row_chunks) {
                    let vals = u64x8::from_array([
                        src[0].load(Ordering::Relaxed),
                        src[1].load(Ordering::Relaxed),
                        src[2].load(Ordering::Relaxed),
                        src[3].load(Ordering::Relaxed),
                        src[4].load(Ordering::Relaxed),
                        src[5].load(Ordering::Relaxed),
                        src[6].load(Ordering::Relaxed),
                        src[7].load(Ordering::Relaxed),
                    ]);
                    *dst = (vals - first).cast::<u32>().to_array();
                }
                for (dst, src) in out_tail.iter_mut().zip(row_tail) {
                    *dst = src.load(Ordering::Relaxed).wrapping_sub(self.first) as u32;
                }
            }
            Direction::NewestFirst => {
                let (out_chunks, out_tail) = self.output[..n].as_chunks_mut::<8>();
                let rows = &self.rows[self.rows.len() - n..];
                let mut end = n;
                for dst in out_chunks {
                    end -= 8;
                    let src = &rows[end..end + 8];
                    let vals = u64x8::from_array([
                        src[7].load(Ordering::Relaxed),
                        src[6].load(Ordering::Relaxed),
                        src[5].load(Ordering::Relaxed),
                        src[4].load(Ordering::Relaxed),
                        src[3].load(Ordering::Relaxed),
                        src[2].load(Ordering::Relaxed),
                        src[1].load(Ordering::Relaxed),
                        src[0].load(Ordering::Relaxed),
                    ]);
                    *dst = (vals - first).cast::<u32>().to_array();
                }
                for (dst, src) in out_tail.iter_mut().zip(rows[..end].iter().rev()) {
                    *dst = src.load(Ordering::Relaxed).wrapping_sub(self.first) as u32;
                }
            }
        }
    }
}

#[cfg(test)]
mod symbol_key_validation_tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    #[test]
    fn of_symbols_rejects_negative_keys() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut kr = KeyRows::new(&alloc);
        let span = Span {
            first: 0,
            rows: 0..4,
            direction: Direction::OldestFirst,
        };
        let vals = [0i32, 1, 2, 3];
        for bad in [&[-1i32][..], &[0, i32::MIN][..]] {
            // SAFETY: `vals` has 4 readable entries.
            let err = unsafe { kr.of_symbols(span.clone(), vals.as_ptr(), bad, &[]) }.unwrap_err();
            assert!(err.message().contains("non-negative"), "unexpected: {err}");
        }
    }

    #[test]
    fn copy_simd_matches_scalar_both_directions_across_tiers() {
        use crate::kernel::simd::Isa;

        let first = 1_000_000u64;
        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };
            for len in [0usize, 1, 7, 8, 9, 16, 17, 65] {
                let rows: Vec<AtomicU64> = (0..len)
                    .map(|i| AtomicU64::new(first + (i as u64) * 3 + 5))
                    .collect();
                for direction in [Direction::OldestFirst, Direction::NewestFirst] {
                    let mut out = vec![0xDEAD_BEEFu32; len];
                    dispatch(
                        tier,
                        Copy { rows: &rows, first, direction, output: &mut out },
                    );
                    let mut expected: Vec<u32> = (0..len).map(|i| (i as u32) * 3 + 5).collect();
                    if direction == Direction::NewestFirst {
                        expected.reverse();
                    }
                    assert_eq!(
                        out,
                        expected,
                        "isa={} len={len} dir={direction:?}",
                        isa.name()
                    );
                }
            }
        }
    }

    #[test]
    fn copy_simd_truncates_from_newest_end_in_newest_first() {
        use crate::kernel::simd::Isa;

        let first = 500_000u64;
        let total = 21usize;
        let rows: Vec<AtomicU64> = (0..total)
            .map(|i| AtomicU64::new(first + (i as u64) * 10 + 7))
            .collect();
        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };
            for out_len in [0usize, 1, 5, 8, 11, 16, 19, total] {
                for direction in [Direction::OldestFirst, Direction::NewestFirst] {
                    let mut out = vec![0xDEAD_BEEFu32; out_len];
                    dispatch(
                        tier,
                        Copy { rows: &rows, first, direction, output: &mut out },
                    );
                    let expected: Vec<u32> = match direction {
                        Direction::OldestFirst => {
                            (0..out_len).map(|i| (i as u32) * 10 + 7).collect()
                        }
                        Direction::NewestFirst => ((total - out_len)..total)
                            .rev()
                            .map(|i| (i as u32) * 10 + 7)
                            .collect(),
                    };
                    assert_eq!(
                        out,
                        expected,
                        "isa={} out_len={out_len} dir={direction:?}",
                        isa.name()
                    );
                }
            }
        }
    }
}
