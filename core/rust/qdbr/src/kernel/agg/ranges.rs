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

//! Adds up ranges of the rows of a batch, which may share rows.
//!
//! A range by itself takes its rows from the memory where they lie. Integers in ranges of a few
//! rows add up without a look at where each range ends, which no CPU foresees: the sum of a range
//! is the difference of two sums of all rows from the first one on, see [`Fold::SUMS_INTEGERS`].
//!
//! Ranges that rise, as the windows of rows in the order of time do, share most of them: for
//! those that hold the last row of the first one, the *front* has the state of the rows of each up
//! to that row, from the last range to the first, and the *back* that of the rows behind it. So a
//! row counts at most twice and a range takes three merges, however long it is.
//!
//! [`Slide`](crate::kernel::window::aggregate::Slide) does the same for the frames of a window
//! function, whose ranges start and end at every row: it has a state in front for each row, and
//! loops for ranges that move by one row. Here a range moves on by any number of rows, and what
//! lies between two of them is added with SIMD.

use crate::allocator::AcVec;
use crate::kernel::agg::fold::{add_range, Fold, FoldKernel, Row, SHORT_RUN};
use crate::kernel::agg::States;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::BATCH_ROWS;
use std::mem::MaybeUninit;
use std::ops::Range;

/// See [`Aggregate::over_ranges`](crate::kernel::agg::Aggregate::over_ranges).
pub trait OverRanges {
    /// Adds the rows of each of `ranges`, of a batch of `rows` rows, to the state at its place.
    fn add_each(
        &self,
        args: &[Vector],
        rows: usize,
        ranges: &[Range<usize>],
        states: States,
    ) -> KernelResult<()>;

    /// The same for ranges that rise: none starts or ends before the one before it does. `front`
    /// is memory for states.
    fn add_rising(
        &self,
        args: &[Vector],
        rows: usize,
        ranges: &[Range<usize>],
        states: States,
        front: &mut AcVec<u64>,
    ) -> KernelResult<()>;
}

/// Runs [`OverRanges::add_each`] for `fold`.
pub(super) fn add_each_fold<F: Fold>(
    fold: F,
    tier: Tier,
    args: &[Vector],
    rows: usize,
    ranges: &[Range<usize>],
    states: States,
) -> KernelResult<()> {
    check(rows, ranges, states)?;
    let columns = F::Row::columns(args, Sel::All(rows))?;
    dispatch(tier, Each { fold, columns, rows, ranges, states });
    Ok(())
}

/// Runs [`OverRanges::add_rising`] for `fold`.
pub(super) fn add_rising_fold<F: Fold>(
    fold: F,
    tier: Tier,
    args: &[Vector],
    rows: usize,
    ranges: &[Range<usize>],
    states: States,
    front: &mut AcVec<u64>,
) -> KernelResult<()> {
    check(rows, ranges, states)?;
    let columns = F::Row::columns(args, Sel::All(rows))?;
    let words = (ranges.len() * size_of::<F::State>()).div_ceil(8);
    if front.len() < words {
        front.resize(words, 0)?;
    }
    let front = front.as_mut_ptr().cast();
    dispatch(tier, Rising { fold, columns, ranges, states, front });
    Ok(())
}

impl<F: Fold> OverRanges for FoldKernel<F> {
    fn add_each(
        &self,
        args: &[Vector],
        rows: usize,
        ranges: &[Range<usize>],
        states: States,
    ) -> KernelResult<()> {
        if const { F::TAKES_COMPACT } && args.first().is_some_and(Vector::is_compact) {
            return self
                .fold
                .add_each_compact(self.tier, args, rows, ranges, states);
        }
        add_each_fold(self.fold, self.tier, args, rows, ranges, states)
    }

    fn add_rising(
        &self,
        args: &[Vector],
        rows: usize,
        ranges: &[Range<usize>],
        states: States,
        front: &mut AcVec<u64>,
    ) -> KernelResult<()> {
        if const { F::TAKES_COMPACT } && args.first().is_some_and(Vector::is_compact) {
            return self
                .fold
                .add_rising_compact(self.tier, args, rows, ranges, states, front);
        }
        add_rising_fold(self.fold, self.tier, args, rows, ranges, states, front)
    }
}

/// Fails unless there is a state for each range, all of them ranges of `rows` rows.
fn check(rows: usize, ranges: &[Range<usize>], states: States) -> KernelResult<()> {
    states.check(ranges.len())?;
    let is_inside =
        |all, range: &Range<usize>| all & (range.start <= range.end) & (range.end <= rows);
    if !ranges.iter().fold(true, is_inside) {
        return Err(KernelError::invalid("a range past the rows of its batch"));
    }
    Ok(())
}

struct Each<'a, F: Fold> {
    fold: F,
    columns: <F::Row as Row>::Columns<'a>,
    rows: usize,
    ranges: &'a [Range<usize>],
    states: States<'a>,
}

impl<F: Fold> SimdTask for Each<'_, F> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        let Self { fold, columns, rows, ranges, states } = self;
        if F::SUMS_INTEGERS && rows <= MOST_ROWS.min(ranges.len() * SHORT_RUN) {
            let values = F::Row::dense(&columns).and_then(|values| values.get(..rows));
            // SAFETY: `check` let pass ranges of these rows alone.
            let add = |values| unsafe { add_differences(fold, values, ranges, states) };
            if values.is_some_and(add) {
                return;
            }
        }
        for (range, state) in ranges.iter().zip(states.iter()) {
            state.write(add_range(fold, simd, state.read(), &columns, range.clone()));
        }
    }
}

/// The most rows of which the sums from the first one on are kept.
const MOST_ROWS: usize = BATCH_ROWS;
/// Integers from `-LIMIT` on and below `LIMIT` add up without an overflow.
const LIMIT: i64 = 1 << (i64::BITS - 2 - MOST_ROWS.ilog2());

/// Adds the integers `values`, at most [`MOST_ROWS`], of each range as the difference of the sums
/// at its ends. Returns false when a value is NULL or so large that a sum may not fit.
///
/// # Safety
/// The ranges are ranges of the values.
#[inline(always)]
unsafe fn add_differences<F: Fold>(
    fold: F,
    values: &[F::Row],
    ranges: &[Range<usize>],
    states: States,
) -> bool {
    let mut places = 0;
    for &value in values {
        places |= F::integer(value).wrapping_add(LIMIT) as u64;
    }
    if places >= 2 * LIMIT as u64 {
        return false;
    }
    let mut sums = [const { MaybeUninit::<i64>::uninit() }; MOST_ROWS + 1];
    let mut sum = 0;
    sums[0].write(sum);
    for (&value, after) in values.iter().zip(&mut sums[1..]) {
        sum += F::integer(value);
        after.write(sum);
    }
    for (range, state) in ranges.iter().zip(states.iter()) {
        if range.is_empty() {
            continue;
        }
        debug_assert!(range.end <= values.len());
        // SAFETY: the loop wrote the sum after each value, the one before the first came first,
        // and the rest is forwarded to the caller.
        let sum_at = |row: usize| unsafe { sums.get_unchecked(row).assume_init() };
        let sum = sum_at(range.end) - sum_at(range.start);
        let added = fold.of_sum(sum, (range.end - range.start) as i64);
        state.write(fold.merge(state.read(), added));
    }
    true
}

struct Rising<'a, F: Fold> {
    fold: F,
    columns: <F::Row as Row>::Columns<'a>,
    ranges: &'a [Range<usize>],
    states: States<'a>,
    /// Room for a state per range, without any alignment.
    front: *mut F::State,
}

impl<F: Fold> SimdTask for Rising<'_, F> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        let Self { fold, columns, ranges, states, front } = self;
        let add = |state, rows| add_range(fold, simd, state, &columns, rows);
        let mut states = states.iter();
        let mut rest = ranges;
        while let Some(first) = rest.first() {
            // the ranges that start before this row have those before it in front
            let border = first.end;
            let starts_before = |range: &&Range<usize>| range.start < border;
            let count = rest.iter().take_while(starts_before).count().max(1);
            let (group, others) = rest.split_at(count);
            rest = others;
            let (mut state, mut start) = (fold.empty(), border);
            for (at, range) in group.iter().enumerate().rev() {
                // the rows of this range alone go before those of the later ones
                state = fold.merge(add(fold.empty(), range.start..start), state);
                start = range.start;
                // SAFETY: there is room for a state per range, and a group has no more.
                unsafe { front.add(at).write_unaligned(state) };
            }
            let (mut back, mut end) = (fold.empty(), border);
            for (at, (range, own)) in group.iter().zip(&mut states).enumerate() {
                back = add(back, end..range.end);
                end = range.end;
                // SAFETY: the loop above wrote it.
                let front = unsafe { front.add(at).read_unaligned() };
                own.write(fold.merge(own.read(), fold.merge(front, back)));
            }
        }
    }
}
