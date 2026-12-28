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

//! Adds up windows whose filter or aggregates read both sides, all of a left batch together.
//!
//! The rows of the windows form pairs of a left and a right row, a batch at a time. The
//! caller evaluates the filter and the arguments of the aggregates for them.
//!
//! # The row that prevails
//!
//! With a filter it is the latest row before the window that passes, and there is none when
//! a row at the first time of the window passes. So the pairs come in this order:
//!
//! 1. the rows at the first time of each window;
//! 2. for the left rows without a match there, the rows before the window, from the last
//!    one back until one passes: one of each at first, then two, then four, so a row that
//!    passes early costs few pairs;
//! 3. the other rows of each window.
//!
//! When the row that prevails is in the left side, a search ahead of the join found it with
//! the same filter, and the second step has one pair per left row.
//!
//! The rows of a window then add up in the order of their times, and a row that fails fails
//! its window only when something reads it.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::{State, States};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::rows::{holds, split};
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::lists::{copied, renew_all, Excess, Renew};
use crate::kernel::row_store::{ColumnReader, RowBatch};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::time::at_places;
use crate::kernel::time::positions::{Arrays, Positions};
use crate::kernel::time::window::driver::{Batch, Rest};
use crate::kernel::time::window::frames::Frames;
use crate::kernel::time::window::prevailing::PrevailingSpec;
use crate::kernel::time::window::ranges::Heaps;
use crate::kernel::time::window::totals::Totals;
use crate::kernel::time::window::{no_argument, Planned, WindowSpec};
use crate::kernel::BATCH_ROWS;
use std::ops::Range;
use std::simd::prelude::*;

/// The windows of a batch, and where their rows are.
#[derive(Copy, Clone)]
pub struct WindowRows<'a> {
    pub right: Positions<'a>,
    pub frames: &'a Frames,
    /// The left rows with the row that prevails in their windows, unless that is among the
    /// rows of the right side.
    pub prevailing: Option<&'a [u32]>,
}

/// What a join has evaluated for each pair of a left row and a right row of its window, over
/// the columns `left` of the left side, and then those that the right side keeps by position.
#[derive(Copy, Clone, Debug)]
pub struct PairParts<'a> {
    pub left: &'a [u32],
    /// Whether the first output is a BOOLEAN, without which a pair is left out.
    pub has_filter: bool,
    /// The types of the outputs behind it: the arguments of the aggregates, and the BOOLEAN
    /// conditions of those that take only some rows.
    pub args: &'a [SqlType],
}

/// The pairs of a join as its plan knows them.
pub struct PairSpec {
    left: AcVec<u32>,
    has_filter: bool,
    /// The types of all outputs.
    outputs: AcVec<SqlType>,
}

impl PairSpec {
    pub fn new(parts: PairParts, allocator: &QdbAllocator) -> KernelResult<Self> {
        let left = copied(parts.left, allocator)?;
        let mut outputs = AcVec::new_in(allocator.clone());
        if parts.has_filter {
            outputs.push(SqlType::BOOLEAN)?;
        }
        outputs.extend(parts.args.iter().copied())?;
        Ok(Self { left, has_filter: parts.has_filter, outputs })
    }
}

/// The pairs that come next.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Step {
    /// Those at the first time of a window, when a filter tells which row prevails.
    Ties,
    /// Those before a window.
    Candidates,
    /// The others.
    Rows,
    Done,
}

/// A left row that looks for the row that prevails.
#[derive(Copy, Clone, Debug)]
struct Search {
    row: u32,
    /// The positions of the candidates left.
    first: usize,
    end: usize,
}

impl Search {
    /// The next candidates, at most `depth`.
    fn next(&self, depth: usize) -> Range<usize> {
        self.first.max(self.end.saturating_sub(depth))..self.end
    }
}

/// A batch of pairs.
struct PairBatch {
    left: AcVec<u32>,
    /// The states of the left rows.
    states: AcVec<u64>,
    /// The positions of the right rows, those of one left row after the other.
    right: AcVec<Range<usize>>,
    /// The token of each right row, if a call reads them.
    tokens: AcVec<i64>,
    has_tokens: bool,
    /// Whether the right rows are those that prevail, whose values the left ones have.
    is_in_left: bool,
}

/// Pairs that add to their windows, ascending.
struct Passing {
    pairs: AcVec<u32>,
    /// The states of their left rows, unless they are all pairs of the batch.
    states: AcVec<u64>,
}

impl Renew for Passing {
    fn renew(&mut self, excess: &mut Excess) {
        renew_all(&mut [&mut self.pairs, &mut self.states], excess);
    }
}

impl Passing {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            pairs: AcVec::new_in(allocator.clone()),
            states: AcVec::new_in(allocator.clone()),
        }
    }

    /// Finds the states of the pairs among `all`, those of the pairs of the batch.
    fn find_states(&mut self, tier: Tier, all: &[u64]) -> KernelResult<()> {
        self.states.clear();
        if self.pairs.len() < all.len() {
            self.states.resize(self.pairs.len(), 0)?;
            let (pairs, states) = (&self.pairs, &mut self.states);
            dispatch(tier, TakeStates { all, pairs, states });
        }
        Ok(())
    }

    /// The pairs `range` with their states, which are `all` when every pair passes.
    fn range<'a>(&'a self, range: Range<usize>, all: &'a [u64]) -> Option<(&'a [u32], &'a [u64])> {
        let states = if self.pairs.len() < all.len() {
            &self.states
        } else {
            all
        };
        Some((self.pairs.get(range.clone())?, states.get(range)?))
    }
}

/// The loop of [`Passing::find_states`].
struct TakeStates<'a> {
    all: &'a [u64],
    pairs: &'a [u32],
    states: &'a mut [u64],
}

impl SimdTask for TakeStates<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let (blocks, rest) = self.pairs.as_chunks::<8>();
        let (targets, last) = self.states.as_chunks_mut::<8>();
        for (pairs, states) in blocks.iter().zip(targets) {
            let (own, _) = at_places(self.all, u32x8::from_array(*pairs));
            *states = own.to_array();
        }
        let (own, _) = at_places(self.all, u32x8::load_or_default(rest));
        let own = own.to_array().into_iter();
        last.iter_mut()
            .zip(own)
            .for_each(|(state, own)| *state = own);
    }
}

impl Renew for PairBatch {
    fn renew(&mut self, excess: &mut Excess) {
        let Self { left, states, right, tokens, .. } = self;
        renew_all(&mut [left, states, right, tokens], excess);
    }
}

impl PairBatch {
    fn new(has_tokens: bool, allocator: &QdbAllocator) -> Self {
        Self {
            left: AcVec::new_in(allocator.clone()),
            states: AcVec::new_in(allocator.clone()),
            right: AcVec::new_in(allocator.clone()),
            tokens: AcVec::new_in(allocator.clone()),
            has_tokens,
            is_in_left: false,
        }
    }

    fn len(&self) -> usize {
        self.left.len()
    }

    fn is_empty(&self) -> bool {
        self.left.is_empty()
    }

    fn room(&self) -> usize {
        BATCH_ROWS - self.len()
    }

    fn clear(&mut self) {
        self.left.clear();
        self.states.clear();
        self.right.clear();
        self.tokens.clear();
        self.is_in_left = false;
    }

    /// Adds pairs of the left row `row`, whose states are at `state`, with the rows at
    /// `positions`.
    #[inline(always)]
    fn push(&mut self, row: usize, state: u64, positions: Range<usize>) -> KernelResult<()> {
        self.left.extend_with(positions.len(), row as u32)?;
        self.states.extend_with(positions.len(), state)?;
        if self.has_tokens {
            self.tokens
                .extend(positions.clone().map(|position| position as i64))?;
        }
        Ok(self.right.push(positions)?)
    }

    /// Adds a pair of each of the left rows `rows` and the row that prevails in its window.
    fn push_prevailing(
        &mut self,
        rows: impl Iterator<Item = u32>,
        totals: &Totals,
    ) -> KernelResult<()> {
        self.left.extend(rows)?;
        self.is_in_left = !self.is_empty();
        for &row in self.left.iter() {
            self.states.push(totals.of_row(row as usize))?;
            if self.has_tokens {
                // before those of the rows of all windows
                self.tokens.push(row as i64 - BATCH_ROWS as i64)?;
            }
        }
        Ok(())
    }

    /// The left row of a pair.
    fn left_of(&self, pair: u32) -> u32 {
        self.left.get(pair as usize).copied().unwrap_or(0)
    }

    /// Writes the columns of the pairs to `output`.
    ///
    /// # Safety
    /// The left rows are rows of `batch`, whose columns are readable, and the right ones
    /// those of `right`. The pairs stay for as long as `output` is read.
    unsafe fn write(
        &self,
        spec: &WindowSpec,
        batch: &Batch,
        right: &Positions,
        output: &mut RowBatch,
    ) -> KernelResult<()> {
        output.clear();
        // SAFETY: forwarded to the caller, here and below.
        unsafe { output.borrow_rows(&self.left) };
        let prevailing = spec.prevailing.as_ref().filter(|_| self.is_in_left);
        let prevailing = prevailing.map_or(&[][..], PrevailingSpec::columns);
        for &column in spec.pairs()?.left.iter().chain(prevailing) {
            let desc = batch.columns.get(column as usize);
            let desc = desc.ok_or_else(|| KernelError::invalid("no such left column"))?;
            unsafe { output.select(desc) }?;
        }
        if !self.is_in_left {
            for (at, &ty) in spec.columns.iter().enumerate() {
                let symbols = right.column(at)?.symbols;
                output.compute(ty, symbols, |vector, errors| {
                    let target = vector.dense_bytes(self.len())?.as_mut_ptr();
                    // SAFETY: the vector has room for the value of each pair.
                    unsafe { right.gather(at, vector.width(), &self.right, target, errors) }
                })?;
            }
        }
        output.end(self.len(), None)
    }
}

/// The state of one driver that adds up windows by pairs.
pub struct Pairs {
    batch: PairBatch,
    /// Whether the caller evaluates the pairs.
    is_waiting: bool,
    step: Step,
    /// Left rows covered by the current pass (whole batch, or one row at a time when growing).
    row_range: Range<usize>,
    /// The next window of the step, and how many of its rows the step has paired.
    row: usize,
    paired: usize,
    /// Whether a row at the first time of the window of each left row passed.
    is_settled: AcVec<bool>,
    searches: AcVec<Search>,
    /// The most pairs that each search may have in a batch.
    depth: usize,
    /// The values that the caller computed, and these as arguments of each call.
    outputs: AcVec<ColumnReader>,
    args: AcVec<AcVec<Vector>>,
    passing: Passing,
    /// Those of them that the condition of a call keeps.
    kept: Passing,
    tier: Tier,
}

/// [`Pairs::restart`] forgets the rest.
impl Renew for Pairs {
    fn renew(&mut self, excess: &mut Excess) {
        let Self {
            batch,
            is_settled,
            searches,
            outputs,
            passing,
            kept,
            ..
        } = self;
        outputs.iter_mut().for_each(|own| own.renew(excess));
        renew_all(&mut [batch, is_settled, searches, passing, kept], excess);
    }
}

impl Pairs {
    pub fn new(
        spec: &WindowSpec,
        pairs: &PairSpec,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut outputs = AcVec::with_capacity_in(pairs.outputs.len(), allocator.clone())?;
        for &ty in pairs.outputs.iter() {
            outputs.push(ColumnReader::new(ty, allocator)?)?;
        }
        let mut args = AcVec::with_capacity_in(spec.calls.len(), allocator.clone())?;
        for call in spec.calls.iter() {
            args.push(call.vectors(allocator)?)?;
        }
        Ok(Self {
            batch: PairBatch::new(spec.calls.iter().any(|call| call.has_tokens), allocator),
            is_waiting: false,
            step: Step::Done,
            row_range: 0..0,
            row: 0,
            paired: 0,
            is_settled: AcVec::new_in(allocator.clone()),
            searches: AcVec::new_in(allocator.clone()),
            depth: 1,
            outputs,
            args,
            passing: Passing::new(allocator),
            kept: Passing::new(allocator),
            tier: Tier::detect(),
        })
    }

    /// Begins with the windows of a batch.
    pub fn restart(&mut self) -> KernelResult<()> {
        self.restart_range(0..BATCH_ROWS)
    }

    /// Begins with the windows of the left rows in `range`.
    pub fn restart_range(&mut self, range: Range<usize>) -> KernelResult<()> {
        self.is_waiting = false;
        if self.is_settled.len() < range.end {
            self.is_settled.resize(range.end, false)?;
        }
        if let Some(settled) = self.is_settled.get_mut(range.clone()) {
            settled.fill(false);
        }
        self.searches.clear();
        self.row_range = range;
        self.begin(Step::Ties);
        Ok(())
    }

    fn begin(&mut self, step: Step) {
        (self.step, self.row, self.paired) = (step, self.row_range.start, 0);
    }

    /// Writes the next pairs, if any, of `windows` to `output`. They wait for their values, see
    /// [`Pairs::resolve`].
    ///
    /// # Safety
    /// The columns of `batch` and what the right side points at are readable.
    pub unsafe fn advance(
        &mut self,
        spec: &WindowSpec,
        windows: WindowRows,
        totals: &Totals,
        batch: &Batch,
        output: &mut RowBatch,
    ) -> KernelResult<Rest> {
        if !self.is_waiting {
            let (tier, rows) = (self.tier, batch.rows);
            let task = Propose { pairs: self, windows, totals, rows };
            if !dispatch(tier, task)? {
                return Ok(Rest::Nothing);
            }
        }
        self.is_waiting = true;
        // SAFETY: forwarded to the caller.
        unsafe { self.batch.write(spec, batch, &windows.right, output) }?;
        Ok(Rest::Pairs)
    }

    /// Adds the pairs to the states of their windows, by what they evaluate to, and ends
    /// `batch` before the first left row that fails.
    ///
    /// # Safety
    /// As for [`Pairs::advance`], and the columns describe readable memory.
    pub unsafe fn resolve(
        &mut self,
        spec: &WindowSpec,
        totals: &mut Totals,
        batch: &mut Batch,
        columns: &[ColumnDesc],
    ) -> KernelResult<()> {
        if !std::mem::take(&mut self.is_waiting) {
            return Err(KernelError::invalid("no pairs wait for their values"));
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.add(spec, totals, batch, columns) }
    }

    /// Lists the next pairs of the windows of the first `rows` left rows, and returns whether
    /// there are any.
    #[inline(always)]
    fn propose(&mut self, source: WindowRows, totals: &Totals, rows: usize) -> KernelResult<bool> {
        self.batch.clear();
        let WindowRows { frames, prevailing, .. } = source;
        let end_row = rows.min(self.row_range.end);
        let windows = frames.windows().get(..end_row).unwrap_or_default();
        loop {
            match self.step {
                Step::Ties | Step::Rows => {
                    while let Some(window) = windows.get(self.row) {
                        let candidates = frames.candidates().get(self.row);
                        let ties_end = candidates.map_or(window.start, |own| own.ties_end);
                        let (start, end) = match self.step {
                            Step::Ties => (window.start, ties_end),
                            _ => (ties_end, window.end),
                        };
                        let start = start + self.paired;
                        let taken = (end - start).min(self.batch.room());
                        if taken > 0 {
                            let state = totals.of_row(self.row);
                            self.batch.push(self.row, state, start..start + taken)?;
                        }
                        if start + taken < end {
                            self.paired += taken;
                            return Ok(true);
                        }
                        (self.row, self.paired) = (self.row + 1, 0);
                    }
                    if !self.batch.is_empty() {
                        return Ok(true);
                    }
                    if self.step == Step::Rows {
                        self.begin(Step::Done);
                    } else if let Some(prevailing) = prevailing {
                        self.begin(Step::Rows);
                        let start_row = self.row_range.start;
                        let first_pos =
                            prevailing.partition_point(|&row| (row as usize) < start_row);
                        let is_settled = &self.is_settled;
                        let is_open = |row: &u32| is_settled.get(*row as usize) == Some(&false);
                        let own = prevailing[first_pos..]
                            .iter()
                            .copied()
                            .take_while(|&row| (row as usize) < end_row)
                            .filter(is_open);
                        self.batch.push_prevailing(own, totals)?;
                        if !self.batch.is_empty() {
                            return Ok(true);
                        }
                    } else {
                        self.begin_searches(frames, end_row)?;
                    }
                }
                Step::Candidates if self.searches.is_empty() => self.begin(Step::Rows),
                Step::Candidates => {
                    self.search(totals)?;
                    return Ok(true);
                }
                Step::Done => return Ok(false),
            }
        }
    }

    /// Begins to look for the rows that prevail, for the left rows without a match at the
    /// first time of their windows.
    fn begin_searches(&mut self, frames: &Frames, end_row: usize) -> KernelResult<()> {
        self.searches.clear();
        let start_row = self.row_range.start;
        let windows = frames.windows().get(start_row..end_row).unwrap_or_default();
        let candidates = frames
            .candidates()
            .get(start_row..end_row)
            .unwrap_or_default();
        for (offset, (window, own)) in windows.iter().zip(candidates).enumerate() {
            let row = start_row + offset;
            if own.first < window.start && self.is_settled.get(row) != Some(&true) {
                let (first, end) = (own.first, window.start);
                self.searches.push(Search { row: row as u32, first, end })?;
            }
        }
        self.depth = 1;
        self.begin(Step::Candidates);
        Ok(())
    }

    /// Lists the next candidates of the searches.
    #[inline(always)]
    fn search(&mut self, totals: &Totals) -> KernelResult<()> {
        // there are at most as many searches as rows in a batch
        self.depth = self.depth.min(BATCH_ROWS / self.searches.len()).max(1);
        for search in self.searches.iter() {
            let row = search.row as usize;
            self.batch
                .push(row, totals.of_row(row), search.next(self.depth))?;
        }
        Ok(())
    }

    /// Adds the pairs that pass to the states of their left rows.
    ///
    /// # Safety
    /// As for [`Pairs::resolve`].
    unsafe fn add(
        &mut self,
        spec: &WindowSpec,
        totals: &mut Totals,
        batch: &mut Batch,
        columns: &[ColumnDesc],
    ) -> KernelResult<()> {
        let has_filter = spec.pairs()?.has_filter;
        for (at, output) in self.outputs.iter_mut().enumerate() {
            let desc = columns.get(at).ok_or_else(no_argument)?;
            // SAFETY: forwarded to the caller.
            unsafe { output.read(desc, at as u32, self.batch.len(), self.tier) }?;
        }
        let mut failure = self.pass(has_filter)?;
        self.passing.find_states(self.tier, &self.batch.states)?;
        let first_arg = has_filter as usize;
        for (at, call) in spec.calls.iter().enumerate() {
            if let Some(&arg) = call.args.first() {
                let desc = columns
                    .get(first_arg + arg as usize)
                    .ok_or_else(no_argument)?;
                let symbols = if desc.ty == SqlType::SYMBOL.code() && desc.layout != layout::DICT {
                    desc.symbols
                } else {
                    0
                };
                // SAFETY: forwarded to the caller.
                unsafe { totals.set_symbols(at, symbols) }?;
            }
            let own = self.add_to(at, call, first_arg, totals.heap(at)?)?;
            if own.is_some_and(|(pair, _)| failure.is_none_or(|(first, _)| pair < first)) {
                failure = own;
            }
        }
        if let Some((pair, error)) = failure {
            let row = self.batch.left_of(pair);
            // SAFETY: forwarded to the caller.
            unsafe { batch.end_at(row as usize, error) }?;
            let kept = self.searches.partition_point(|search| search.row < row);
            self.searches.truncate(kept);
        }
        Ok(())
    }

    /// Lists the pairs that add to a window in `passing`, up to the first one whose filter
    /// failed, which it returns.
    fn pass(&mut self, has_filter: bool) -> KernelResult<Option<(u32, CellError)>> {
        self.passing.pairs.clear();
        let len = self.batch.len() as u32;
        let Some(filter) = self.outputs.first().filter(|_| has_filter) else {
            self.passing.pairs.extend(0..len)?;
            return Ok(None);
        };
        if self.step == Step::Candidates {
            let passes = filter.vector().values()?;
            let Self { searches, passing, depth, .. } = self;
            let passing = &mut passing.pairs;
            let failure = settle(searches, *depth, passes, filter.errors(), passing)?;
            *depth *= 2;
            return Ok(failure);
        }
        let failure = filter.errors().first().map(|error| (error.row, *error));
        let sel = Sel::All(failure.map_or(len, |(pair, _)| pair) as usize);
        let (tier, value) = (self.tier, filter.vector());
        split::<u8, _>(tier, value, sel, holds, &mut self.passing.pairs, None)?;
        if self.step == Step::Ties {
            for &pair in self.passing.pairs.iter() {
                let row = self.batch.left_of(pair) as usize;
                if let Some(is_settled) = self.is_settled.get_mut(row) {
                    *is_settled = true;
                }
            }
        }
        Ok(failure)
    }

    /// Lists the pairs that pass and that `condition`, one of the outputs, keeps in `kept`, up
    /// to the first one whose condition failed, which it returns.
    fn keep(&mut self, condition: usize) -> KernelResult<Option<(u32, CellError)>> {
        let condition = self.outputs.get(condition).ok_or_else(no_argument)?;
        let passing = &self.passing.pairs;
        let passes = |error: &&CellError| passing.binary_search(&error.row).is_ok();
        let failure = condition.errors().iter().find(passes);
        let failure = failure.map(|error| (error.row, *error));
        let count = failure.map_or(passing.len(), |(first, _)| {
            passing.partition_point(|&pair| pair < first)
        });
        let sel = if count == self.batch.len() {
            Sel::All(count)
        } else {
            Sel::Rows(passing.get(..count).unwrap_or_default())
        };
        self.kept.pairs.clear();
        let (tier, value) = (self.tier, condition.vector());
        split::<u8, _>(tier, value, sel, holds, &mut self.kept.pairs, None)?;
        self.kept.find_states(tier, &self.batch.states)?;
        Ok(failure)
    }

    /// Adds the pairs that pass to the states of a call, and returns the first one with a
    /// condition, or an argument that the call reads, that failed.
    fn add_to(
        &mut self,
        at: usize,
        call: &Planned,
        first_arg: usize,
        heap: &mut Heap,
    ) -> KernelResult<Option<(u32, CellError)>> {
        let condition = call
            .condition
            .map(|own| self.keep(first_arg + own as usize));
        let failure = condition.transpose()?.flatten();
        let own = if call.condition.is_some() {
            &self.kept
        } else {
            &self.passing
        };
        let args = self.args.get_mut(at).ok_or_else(no_argument)?;
        let (outputs, len, all) = (&self.outputs, self.batch.len(), &self.batch.states);
        let output_of = |arg: u32| outputs.get(first_arg + arg as usize);
        let mut has_errors = false;
        for (vector, &arg) in args.iter_mut().zip(call.args.iter()) {
            let output = output_of(arg).ok_or_else(no_argument)?;
            has_errors |= !output.errors().is_empty();
            // SAFETY: the values stay until the next pairs.
            unsafe { vector.borrow(output.vector().bytes().as_ptr(), len, false) };
            vector.set_symbols(output.vector().symbols().copied());
        }
        if call.has_tokens {
            let vector = args.get_mut(call.args.len()).ok_or_else(no_argument)?;
            // SAFETY: as above.
            unsafe { vector.borrow(self.batch.tokens.as_ptr().cast(), len, false) };
        }
        let mut update = |range: Range<usize>| {
            let (pairs, states) = own.range(range, all).ok_or_else(no_argument)?;
            let sel = if pairs.len() == len {
                Sel::All(len)
            } else {
                Sel::Rows(pairs)
            };
            // SAFETY: the addresses are those of the states of left rows.
            let states = unsafe { States::new(states, call.offset as u64) };
            call.located(call.aggregate.update(args, sel, states, heap))
        };
        let count = own.pairs.len();
        if !has_errors {
            return update(0..count).map(|()| failure);
        }
        let (mut added, whole) = (0, own.range(0..count, all));
        let (pairs, states) = whole.ok_or_else(no_argument)?;
        for (index, (&pair, &state)) in pairs.iter().zip(states).enumerate() {
            let error_of = |arg| {
                let errors = output_of(arg)?.errors();
                let own = errors.binary_search_by_key(&pair, |error| error.row);
                errors.get(own.ok()?).copied()
            };
            if call.args.iter().all(|&arg| error_of(arg).is_none()) {
                continue;
            }
            update(added..index)?;
            added = index;
            // SAFETY: the state is that of the left row.
            let state = unsafe { State::at((state + call.offset as u64) as *mut u8) };
            let is_first_read = || call.aggregate.reads(args, pair as usize, Some(state));
            if let Some(error) = call.failure(error_of, is_first_read)? {
                return Ok(Some((pair, error)));
            }
        }
        update(added..count).map(|()| failure)
    }
}

/// [`Pairs::propose`] as a task.
struct Propose<'a> {
    pairs: &'a mut Pairs,
    windows: WindowRows<'a>,
    totals: &'a Totals,
    rows: usize,
}

impl SimdTask for Propose<'_> {
    type Output = KernelResult<bool>;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> KernelResult<bool> {
        self.pairs.propose(self.windows, self.totals, self.rows)
    }
}

/// Leaves the last pair of each search that passes in `passing`, and only the searches that go
/// on. Returns the first pair that failed with none of its search behind it that passes.
fn settle(
    searches: &mut AcVec<Search>,
    depth: usize,
    passes: &[u8],
    errors: &[CellError],
    passing: &mut AcVec<u32>,
) -> KernelResult<Option<(u32, CellError)>> {
    let (mut pair, mut kept) = (0, 0);
    let mut failure = None;
    for at in 0..searches.len() {
        let mut search = searches[at];
        let next = search.next(depth);
        let own = pair..pair + next.len();
        pair = own.end;
        search.end = next.start;
        let last = passes.get(own.clone()).unwrap_or_default();
        let last = last.iter().rposition(|&passes| passes != 0);
        let last = last.map(|place| own.start + place);
        // a pair that failed has any value, so the last one that seems to pass counts too
        let read = last.unwrap_or(own.start)..own.end;
        let mut failed = errors.iter().rev();
        if let Some(error) = failed.find(|error| read.contains(&(error.row as usize))) {
            failure = Some((error.row, *error));
            break;
        }
        if let Some(last) = last {
            passing.push(last as u32)?;
        } else if search.first < search.end {
            searches[kept] = search;
            kept += 1;
        }
    }
    searches.truncate(kept);
    Ok(failure)
}
