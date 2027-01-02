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

//! Adds up windows whose aggregates read the right side alone, all of a left batch together.
//!
//! Windows that rise with the left rows share most of their rows: an aggregate adds those up once
//! for all windows, see [`shares_rows`] and [`OverRanges::add_rising`].
//!
//! For all others the rows of many windows form one [`Piece`], and an aggregate adds them where
//! they lie, all windows in one call. One without such a loop
//! ([`OverRanges`](crate::kernel::agg::ranges::OverRanges)) runs once over a copy of all rows where
//! the windows have a few rows each, and otherwise once per window, see [`LONG_RANGE`]. A window
//! of many rows is the rows at its ends and the states of the [`blocks`](super::blocks) between
//! them. An aggregate whose state grows, such as a set of distinct values, has no blocks and reads
//! every row.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::ranges::OverRanges;
use crate::kernel::agg::{SharedStates, State, States};
use crate::kernel::error::{KernelError, KernelErrorKind, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::time::positions::{gather, Arrays, Positions};
use crate::kernel::time::window::blocks::{Blocks, BLOCK};
use crate::kernel::time::window::driver::Rest;
use crate::kernel::time::window::prevailing::PrevailingRows;
use crate::kernel::time::window::totals::Totals;
use crate::kernel::time::window::{no_argument, Planned, WindowSpec};
use std::ops::Range;

/// The rows that the aggregates add at a time.
const PIECE: usize = 1 << 11;
/// The rows that a range has on average from which on each range is folded by itself, where its
/// values lie, instead of a copy of all of them. With 10 rows that made a join with `sum()` 14%
/// faster (25.5 instead of 29.6 ns per left row, M4 Pro). With 3 and 6 rows both take as long.
const LONG_RANGE: usize = 8;
/// What a window costs beside its rows when it shares them, in rows that SIMD adds.
const SHARING_COST: usize = 16;
/// The most rows that windows share, all of which one call adds.
const MOST_SHARED: usize = 1 << 22;
/// Minimum average non-empty window length before keyed batches reorder by key to run `add_rising`.
const MIN_KEYED_SHARED_AVG: usize = 2 * BLOCK;
/// Maximum distinct key count for 1-pass counting sort by key id; larger key spaces radix-sort `start`.
const MAX_KEYED_COUNT_SORT: usize = 4_096;
/// The pieces after which a call returns, so that its caller can cancel the query.
const PIECES: usize = if cfg!(test) { 2 } else { 64 };

/// The heaps in which the states of the calls grow.
pub trait Heaps {
    fn heap(&mut self, call: usize) -> KernelResult<&mut Heap>;
}

/// Rows in ranges of positions, and the states that each range adds to.
pub struct Piece {
    ranges: AcVec<Range<usize>>,
    /// The address of the states of each range.
    states: AcVec<u64>,
    rows: usize,
    /// The address of the states of each row, once an aggregate runs over all rows.
    row_states: AcVec<u64>,
    /// The values of the rows by column, for the same.
    values: AcVec<AcVec<u64>>,
    has_values: AcVec<bool>,
    tokens: AcVec<i64>,
    /// The arguments of each call.
    args: AcVec<AcVec<Vector>>,
}

impl Renew for Piece {
    fn renew(&mut self, excess: &mut Excess) {
        self.clear();
        let Self { ranges, states, row_states, values, tokens, .. } = self;
        values.iter_mut().for_each(|own| own.renew(excess));
        renew_all(&mut [ranges, states, row_states, tokens], excess);
    }
}

/// Whether the windows rise, none starts or ends before the one before it does, and share so many
/// rows that adding each row once or twice costs less than each window with rows of its own. An
/// empty window has no place.
pub fn shares_rows(windows: &[Range<usize>], has_blocks: bool) -> bool {
    // the rows at the ends of a window, and its blocks
    let most = if has_blocks { 3 * BLOCK } else { usize::MAX };
    let (mut last, mut own, mut shared) = (0..0, 0, 0);
    for window in windows.iter().filter(|window| !window.is_empty()) {
        if window.start < last.start || window.end < last.end {
            return false;
        }
        own += window.len().min(most);
        shared += SHARING_COST + 2 * (window.end - window.start.max(last.end));
        last = window.clone();
    }
    shared < own.min(MOST_SHARED)
}

/// Reusable scratch buffers for ordering keyed batch windows by key/start before `add_rising`.
pub struct KeyedOrderScratch {
    order: AcVec<u32>,
    tmp: AcVec<u32>,
    counts: AcVec<u32>,
}

impl Renew for KeyedOrderScratch {
    fn renew(&mut self, excess: &mut Excess) {
        let Self { order, tmp, counts } = self;
        renew_all(&mut [order, tmp, counts], excess);
    }
}

impl KeyedOrderScratch {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            order: AcVec::new_in(allocator.clone()),
            tmp: AcVec::new_in(allocator.clone()),
            counts: AcVec::new_in(allocator.clone()),
        }
    }

    /// Orders non-empty windows by key/start into `self.order` and returns whether the ordered
    /// sequence is rising and shares enough rows to beat per-window scanning / block merging.
    /// Short windows (`avg < MIN_KEYED_SHARED_AVG`) return `false` without sorting. Under a query
    /// memory limit, allocation failure degrades cleanly to `Ok(false)` rather than aborting.
    pub fn try_order(
        &mut self,
        windows: &[Range<usize>],
        key_ids: Option<(&[u32], usize)>,
        has_blocks: bool,
    ) -> KernelResult<bool> {
        let has_limit = self.order.allocator().query_limit().is_some();
        match self.try_order_inner(windows, key_ids, has_blocks) {
            Ok(is_ordered) => Ok(is_ordered),
            Err(err) if has_limit && matches!(err.kind(), KernelErrorKind::OutOfMemory(_)) => {
                self.order.clear();
                Ok(false)
            }
            Err(err) => Err(err),
        }
    }

    fn try_order_inner(
        &mut self,
        windows: &[Range<usize>],
        key_ids: Option<(&[u32], usize)>,
        has_blocks: bool,
    ) -> KernelResult<bool> {
        let mut non_empty = 0usize;
        let mut total_len = 0usize;
        let mut max_start = 0usize;
        for window in windows {
            let len = window.len();
            if len > 0 {
                non_empty += 1;
                total_len += len;
                max_start = max_start.max(window.start);
            }
        }
        if non_empty < 2 || total_len < non_empty.saturating_mul(MIN_KEYED_SHARED_AVG) {
            self.order.clear();
            return Ok(false);
        }

        // Fast 1-pass stable counting sort by `key_id` when slice keys have bounded cardinality
        // proportional to `non_empty` so tiny batches skip clearing thousands of buckets.
        let mut is_sorted = false;
        let max_count_sort = MAX_KEYED_COUNT_SORT.min(non_empty.saturating_mul(8).max(256));
        if let Some((keys, key_count)) = key_ids {
            if key_count > 0 && key_count <= max_count_sort && keys.len() >= windows.len() {
                self.counts.clear();
                self.counts.resize(key_count, 0)?;
                let mut is_valid = true;
                for (row, window) in windows.iter().enumerate() {
                    if !window.is_empty() {
                        let k = keys[row] as usize;
                        if k >= key_count {
                            is_valid = false;
                            break;
                        }
                        self.counts[k] += 1;
                    }
                }
                if is_valid {
                    let mut sum = 0u32;
                    for c in &mut self.counts[..key_count] {
                        let n = *c;
                        *c = sum;
                        sum += n;
                    }
                    self.order.resize(non_empty, 0)?;
                    for (row, window) in windows.iter().enumerate() {
                        if !window.is_empty() {
                            let k = keys[row] as usize;
                            let dst = self.counts[k] as usize;
                            self.counts[k] = (dst + 1) as u32;
                            self.order[dst] = row as u32;
                        }
                    }
                    is_sorted = true;
                }
            }
        }

        if !is_sorted {
            self.order.clear();
            self.order.reserve(non_empty)?;
            for (row, window) in windows.iter().enumerate() {
                if !window.is_empty() {
                    self.order.push(row as u32)?;
                }
            }
            if max_start <= u32::MAX as usize {
                // Stable 8-bit LSD radix sort on `window.start as u32`, skipping zero-variance bytes.
                let mut hist = [0u32; 256];
                self.tmp.resize(non_empty, 0)?;
                let mut shift = 0u32;
                let max_u32 = max_start as u32;
                while shift < 32 && (max_u32 >> shift) != 0 {
                    hist.fill(0);
                    for &row in self.order.iter() {
                        let byte = ((windows[row as usize].start as u32) >> shift) & 0xFF;
                        hist[byte as usize] += 1;
                    }
                    let first_byte =
                        ((windows[self.order[0] as usize].start as u32) >> shift) & 0xFF;
                    if hist[first_byte as usize] as usize != non_empty {
                        let mut sum = 0u32;
                        for count in &mut hist {
                            let n = *count;
                            *count = sum;
                            sum += n;
                        }
                        for &row in self.order.iter() {
                            let byte = ((windows[row as usize].start as u32) >> shift) & 0xFF;
                            let dst = hist[byte as usize] as usize;
                            hist[byte as usize] = (dst + 1) as u32;
                            self.tmp[dst] = row;
                        }
                        std::mem::swap(&mut self.order, &mut self.tmp);
                    }
                    shift += 8;
                }
            } else {
                self.order.sort_by_key(|&row| windows[row as usize].start);
            }
        }

        // Verify the strict `add_rising` precondition and sharing cost model on the ordered windows.
        let most = if has_blocks { 3 * BLOCK } else { usize::MAX };
        let (mut last, mut own, mut shared) = (0..0, 0usize, 0usize);
        for &row in self.order.iter() {
            let window = &windows[row as usize];
            if window.start < last.start || window.end < last.end {
                self.order.clear();
                return Ok(false);
            }
            own += window.len().min(most);
            shared += SHARING_COST + 2 * (window.end - window.start.max(last.end));
            last = window.clone();
        }
        if shared < own.min(MOST_SHARED) {
            Ok(true)
        } else {
            self.order.clear();
            Ok(false)
        }
    }

    pub fn rows(&self) -> &[u32] {
        &self.order
    }
}

/// The first failure encountered while scanning a left row's window for cell errors.
pub enum RowFailure {
    Cell(CellError),
    Query(KernelError),
}

impl Piece {
    pub fn new(spec: &WindowSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        let columns = spec.columns.len();
        let mut values = AcVec::with_capacity_in(columns, allocator.clone())?;
        values.resize_with(columns, || AcVec::new_in(allocator.clone()))?;
        let mut has_values = AcVec::with_capacity_in(columns, allocator.clone())?;
        has_values.resize(columns, false)?;
        let mut args = AcVec::with_capacity_in(spec.calls.len(), allocator.clone())?;
        for call in spec.calls.iter() {
            args.push(call.vectors(allocator)?)?;
        }
        Ok(Self {
            ranges: AcVec::new_in(allocator.clone()),
            states: AcVec::new_in(allocator.clone()),
            rows: 0,
            row_states: AcVec::new_in(allocator.clone()),
            values,
            has_values,
            tokens: AcVec::new_in(allocator.clone()),
            args,
        })
    }

    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    pub fn is_full(&self) -> bool {
        self.rows == PIECE
    }

    fn clear(&mut self) {
        self.ranges.clear();
        self.states.clear();
        self.rows = 0;
        self.row_states.clear();
        self.tokens.clear();
        self.has_values.fill(false);
    }

    /// Takes the rows at `positions`, which add to the states at `state`, as far as there is
    /// room, and returns their number.
    #[inline(always)]
    pub fn push(&mut self, positions: Range<usize>, state: u64) -> KernelResult<usize> {
        let rows = positions.len().min(PIECE - self.rows);
        if rows > 0 {
            self.ranges.push(positions.start..positions.start + rows)?;
            self.states.push(state)?;
            self.rows += rows;
        }
        Ok(rows)
    }

    /// Adds the rows to the states of `calls`, and takes the rows out.
    pub fn add<'a>(
        &mut self,
        calls: impl Iterator<Item = (usize, &'a Planned)>,
        arrays: &impl Arrays,
        heaps: &mut impl Heaps,
    ) -> KernelResult<()> {
        let is_long = self.rows >= LONG_RANGE * self.ranges.len();
        for (at, call) in calls {
            let heap = heaps.heap(at)?;
            let result = if let Some(ranges) = call.over_ranges() {
                self.add_each((at, call), ranges, arrays)
            } else if is_long {
                self.add_ranges((at, call), arrays, heap)
            } else {
                self.add_rows((at, call), arrays, heap)
            };
            if result.is_err() {
                self.clear();
                return call.located(result);
            }
        }
        self.clear();
        Ok(())
    }

    /// Adds the rows of all ranges to their states in one call.
    fn add_each(
        &mut self,
        (at, call): (usize, &Planned),
        over_ranges: &dyn OverRanges,
        arrays: &impl Arrays,
    ) -> KernelResult<()> {
        let Self { ranges, states, args, .. } = self;
        let args = args.get_mut(at).ok_or_else(no_argument)?;
        let end = ranges.iter().fold(0, |end, range| end.max(range.end));
        read_in_place(args, call, arrays, end)?;
        // SAFETY: each address is that of the states of a left row or of a block.
        let states = unsafe { States::new(states, call.offset as u64) };
        over_ranges.add_each(args, end, ranges, states)
    }

    /// Adds the rows of one range after the other to its state.
    fn add_ranges(
        &mut self,
        (at, call): (usize, &Planned),
        arrays: &impl Arrays,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        if call.has_tokens {
            self.make_tokens(arrays)?;
        }
        let Self { ranges, states, args, tokens, .. } = self;
        let args = args.get_mut(at).ok_or_else(no_argument)?;
        for (vector, &column) in args.iter_mut().zip(call.args.iter()) {
            // SAFETY: the dictionary stays as long as the right side.
            vector.set_symbols(unsafe { arrays.column(column as usize)?.dictionary() }?);
        }
        // SAFETY: each address is that of the states of a left row or of a block.
        let states = unsafe { States::new(states, call.offset as u64) };
        let mut row = 0;
        for (range, state) in ranges.iter().zip(states.iter()) {
            let rows = range.len();
            for (vector, &column) in args.iter_mut().zip(call.args.iter()) {
                let values = arrays.column(column as usize)?.values;
                let values = values.wrapping_add(range.start * vector.width());
                // SAFETY: the array has a value for each position, and stays.
                unsafe { vector.borrow(values, rows, false) };
            }
            if call.has_tokens {
                let vector = args.get_mut(call.args.len()).ok_or_else(no_argument)?;
                // SAFETY: there is a token for each row of all ranges.
                unsafe { vector.borrow(tokens.as_ptr().wrapping_add(row).cast(), rows, false) };
            }
            call.aggregate
                .update_all(args, Sel::All(rows), state, heap)?;
            row += rows;
        }
        Ok(())
    }

    /// Adds all rows at once, each to the state of its range.
    fn add_rows(
        &mut self,
        (at, call): (usize, &Planned),
        arrays: &impl Arrays,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        if self.row_states.is_empty() {
            for (range, &state) in self.ranges.iter().zip(self.states.iter()) {
                self.row_states.extend_with(range.len(), state)?;
            }
        }
        self.load((at, call), arrays)?;
        let args = self.args.get(at).ok_or_else(no_argument)?;
        // SAFETY: as for `add_ranges`.
        let states = unsafe { States::new(&self.row_states, call.offset as u64) };
        call.aggregate
            .update(args, Sel::All(self.rows), states, heap)
    }

    /// The error of the first row of a window with a value that failed and that a call reads,
    /// or a query error hit while updating the state before it, given the rows before it: the row
    /// that prevails, if the left side has one, and those at `window`. The piece is empty, before
    /// and afterwards.
    #[cold]
    fn first_failure(
        &mut self,
        (at, call): (usize, &Planned),
        right: &Positions,
        prevailing: Option<(&PrevailingRows, usize)>,
        window: &Range<usize>,
    ) -> KernelResult<Option<RowFailure>> {
        let allocator = self.ranges.allocator().clone();
        let mut heap = Heap::new(allocator.clone());
        let mut own = AcVec::new_in(allocator);
        own.resize(call.aggregate.state_size().div_ceil(8).max(1), 0u64)?;
        let first = own.as_mut_ptr() as u64;
        // SAFETY: the state is memory of its own, of the size that the aggregate asks for.
        let state = unsafe {
            call.aggregate.init(States::new(&[first], 0));
            State::at(own.as_mut_ptr().cast())
        };
        // the calls find their states behind it
        let base = first.wrapping_sub(call.offset as u64);
        if let Some((arrays, position)) = prevailing {
            let error = self.add_one((at, call), arrays, position, state, &mut heap)?;
            if error.is_some() {
                return Ok(error);
            }
        }
        let mut added = window.start;
        loop {
            let failed = right.failed_in(&(added..window.end));
            let Some(position) = failed.first().map(|cell| cell.row as usize) else {
                return Ok(None);
            };
            while added < position {
                let rows = self.push(added..position, base)?;
                let result = self.add_ranges((at, call), right, &mut heap);
                self.clear();
                match call.located(result) {
                    Ok(()) => {}
                    Err(error) if error.is_query() => return Ok(Some(RowFailure::Query(error))),
                    Err(error) => return Err(error),
                }
                added += rows;
            }
            let error = self.add_one((at, call), right, position, state, &mut heap)?;
            if error.is_some() {
                return Ok(error);
            }
            added += 1;
        }
    }

    /// Adds the row at `position` to `state`, unless a value failed that the call reads or the
    /// update hits a query error, whose failure it returns.
    #[cold]
    fn add_one(
        &mut self,
        (at, call): (usize, &Planned),
        arrays: &impl Arrays,
        position: usize,
        state: State,
        heap: &mut Heap,
    ) -> KernelResult<Option<RowFailure>> {
        self.push(position..position + 1, 0)?;
        self.load((at, call), arrays)?;
        let args = self.args.get(at).ok_or_else(no_argument)?;
        let error = call.failure(
            |arg| arrays.error(arg as usize, position),
            || call.aggregate.reads(args, 0, Some(state)),
        )?;
        let failure = if let Some(cell) = error {
            Some(RowFailure::Cell(cell))
        } else {
            match call.located(call.aggregate.update_all(args, Sel::All(1), state, heap)) {
                Ok(()) => None,
                Err(error) if error.is_query() => Some(RowFailure::Query(error)),
                Err(error) => {
                    self.clear();
                    return Err(error);
                }
            }
        };
        self.clear();
        Ok(failure)
    }

    /// Has the arguments of a call read copies of the values of all rows.
    fn load(&mut self, (at, call): (usize, &Planned), arrays: &impl Arrays) -> KernelResult<()> {
        if call.has_tokens {
            self.make_tokens(arrays)?;
        }
        let Self { ranges, rows, values, has_values, tokens, args, .. } = self;
        let args = args.get_mut(at).ok_or_else(no_argument)?;
        for (vector, &column) in args.iter_mut().zip(call.args.iter()) {
            let column = column as usize;
            let own = arrays.column(column)?;
            let copy = values.get_mut(column).ok_or_else(no_argument)?;
            let has_values = has_values.get_mut(column).ok_or_else(no_argument)?;
            if !std::mem::replace(has_values, true) {
                let words = (*rows * vector.width()).div_ceil(8);
                if copy.len() < words {
                    copy.resize(words, 0)?;
                }
                let target = copy.as_mut_ptr().cast();
                // SAFETY: the array has a value for each position, and the copy has room
                // for those of the rows.
                unsafe { gather(own.values, vector.width(), ranges, target) }?;
            }
            // SAFETY: the copy stays until the next rows, and the dictionary as long as the
            // right side.
            unsafe {
                vector.borrow(copy.as_ptr().cast(), *rows, false);
                vector.set_symbols(own.dictionary()?);
            }
        }
        if call.has_tokens {
            let vector = args.get_mut(call.args.len()).ok_or_else(no_argument)?;
            // SAFETY: as above.
            unsafe { vector.borrow(tokens.as_ptr().cast(), *rows, false) };
        }
        Ok(())
    }

    /// Lists the token of each row.
    fn make_tokens(&mut self, arrays: &impl Arrays) -> KernelResult<()> {
        if self.tokens.is_empty() {
            for range in self.ranges.iter() {
                self.tokens
                    .extend(range.clone().map(|position| arrays.token(position)))?;
            }
        }
        Ok(())
    }
}

/// Has the arguments of a call read the values of the first `rows` positions where they lie.
fn read_in_place(
    args: &mut [Vector],
    call: &Planned,
    arrays: &impl Arrays,
    rows: usize,
) -> KernelResult<()> {
    for (vector, &column) in args.iter_mut().zip(call.args.iter()) {
        let column = arrays.column(column as usize)?;
        // SAFETY: the array has a value for each position, and stays, as the dictionary does.
        unsafe {
            vector.borrow(column.values, rows, false);
            vector.set_symbols(column.dictionary()?);
        }
    }
    Ok(())
}

/// What comes next for a batch.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Step {
    /// Adds the rows that prevail, if the left side has them, and those that the windows share.
    Prevailing,
    /// Adds the rows up to the first block of each window, or all of them without a block.
    First,
    /// Adds the blocks.
    Middle,
    /// Adds the rows behind the last block.
    Last,
    Done,
}

/// The state of one driver that adds up windows.
pub struct Ranges {
    piece: Piece,
    /// States of the left rows, and those of blocks that add to them.
    into: AcVec<u64>,
    from: AcVec<u64>,
    /// The windows that share rows, with their states in `into`, and memory for states.
    rising: AcVec<Range<usize>>,
    front: AcVec<u64>,
    /// Reusable ordering buffers for keyed long-window `add_rising` sharing.
    keyed_order: KeyedOrderScratch,
    /// Whether the calls that add up ranges are through with the batch.
    is_shared: bool,
    step: Step,
    /// The next window of the step, and how many of its rows the step has added.
    row: usize,
    added: usize,
}

/// [`Ranges::restart`] forgets the rest.
impl Renew for Ranges {
    fn renew(&mut self, excess: &mut Excess) {
        let Self { piece, into, from, rising, front, keyed_order, .. } = self;
        renew_all(&mut [piece, into, from, rising, front, keyed_order], excess);
    }
}

impl Ranges {
    pub fn new(spec: &WindowSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            piece: Piece::new(spec, allocator)?,
            into: AcVec::new_in(allocator.clone()),
            from: AcVec::new_in(allocator.clone()),
            rising: AcVec::new_in(allocator.clone()),
            front: AcVec::new_in(allocator.clone()),
            keyed_order: KeyedOrderScratch::new(allocator),
            is_shared: false,
            step: Step::Done,
            row: 0,
            added: 0,
        })
    }

    /// Begins with the windows of a batch.
    pub fn restart(&mut self) {
        self.into.clear();
        self.from.clear();
        self.begin(Step::Prevailing);
    }

    fn begin(&mut self, step: Step) {
        (self.step, self.row, self.added) = (step, 0, 0);
    }

    /// The first of `windows` that has a value which failed and which an aggregate reads,
    /// with its error.
    pub fn first_failure(
        &mut self,
        spec: &WindowSpec,
        right: &Positions,
        prevailing: Option<&PrevailingRows>,
        windows: &[Range<usize>],
    ) -> KernelResult<Option<(usize, RowFailure)>> {
        if right.failed.is_empty() && !prevailing.is_some_and(PrevailingRows::has_errors) {
            return Ok(None);
        }
        for (row, window) in windows.iter().enumerate() {
            let is_own =
                |arrays: &&PrevailingRows| arrays.rows().binary_search(&(row as u32)).is_ok();
            let first = prevailing.filter(is_own).map(|arrays| (arrays, row));
            for call in spec.calls.iter().enumerate() {
                if let Some(error) = self.piece.first_failure(call, right, first, window)? {
                    return Ok(Some((row, error)));
                }
            }
        }
        Ok(None)
    }

    /// Adds rows to the states of their windows, up to a bounded number of them.
    #[allow(clippy::too_many_arguments)]
    pub fn advance(
        &mut self,
        spec: &WindowSpec,
        right: &Positions,
        blocks: Option<&Blocks>,
        prevailing: Option<&PrevailingRows>,
        windows: &[Range<usize>],
        key_ids: Option<(&[u32], usize)>,
        totals: &mut Totals,
    ) -> KernelResult<Rest> {
        let has_prefixes = blocks.is_some_and(|blocks| blocks.prefixes().is_some());
        let tree_blocks = blocks
            .filter(|blocks| blocks.has_tree() && (has_prefixes || !spec.has_prefix_arrays()));
        for _ in 0..PIECES {
            let (grows, next) = match (self.step, tree_blocks) {
                (Step::Prevailing, _) => {
                    if spec.fixed_scan_calls(has_prefixes).next().is_none() {
                        self.begin(Step::Done);
                        return Ok(Rest::Nothing);
                    }
                    if let Some(prevailing) = prevailing {
                        self.add_prevailing(spec, prevailing, windows.len(), has_prefixes, totals)?;
                    }
                    let has_fixed_ranges = spec
                        .fixed_scan_calls(has_prefixes)
                        .any(|(_, call)| call.over_ranges().is_some());
                    if has_fixed_ranges && shares_rows(windows, tree_blocks.is_some()) {
                        self.is_shared = true;
                        self.add_shared(spec, right, windows, has_prefixes, totals)?;
                    } else if has_fixed_ranges
                        && spec.source.is_keyed()
                        && self
                            .keyed_order
                            .try_order(windows, key_ids, tree_blocks.is_some())?
                    {
                        self.is_shared = true;
                        self.add_shared_ordered(spec, right, windows, has_prefixes, totals)?;
                    } else {
                        self.is_shared = false;
                    }
                    self.begin(Step::First);
                    continue;
                }
                (Step::First, Some(_)) => (false, Step::Middle),
                (Step::Middle, Some(blocks)) => {
                    self.add_blocks(spec, blocks, windows, has_prefixes, totals)?;
                    self.begin(Step::Last);
                    continue;
                }
                (Step::First | Step::Middle | Step::Last, _) => (false, Step::Done),
                (Step::Done, _) => return Ok(Rest::Nothing),
            };
            let calls = calls_left(spec, grows, self.is_shared, has_prefixes);
            let has_calls = calls.clone().next().is_some();
            if !has_calls || !self.fill(windows, tree_blocks.is_some(), totals)? {
                self.begin(next);
            }
            if !self.piece.is_empty() {
                self.piece.add(calls, right, totals)?;
            }
        }
        Ok(Rest::Some)
    }

    /// Adds the rows that prevail to the windows of the first `rows` left rows, for fixed-size
    /// aggregates; growing calls fold prevailing rows per master row in [`Totals::finish`].
    pub(super) fn add_prevailing(
        &mut self,
        spec: &WindowSpec,
        prevailing: &PrevailingRows,
        rows: usize,
        has_prefixes: bool,
        totals: &mut Totals,
    ) -> KernelResult<()> {
        if spec.fixed_scan_calls(has_prefixes).next().is_none() {
            return Ok(());
        }
        for row in prevailing.rows().iter().map(|&row| row as usize) {
            if row < rows {
                self.piece.push(row..row + 1, totals.of_row(row))?;
            }
        }
        if !self.piece.is_empty() {
            self.piece
                .add(spec.fixed_scan_calls(has_prefixes), prevailing, totals)?;
        }
        Ok(())
    }

    /// Adds the rows of `windows`, which rise, to the states of the calls that add up ranges.
    fn add_shared(
        &mut self,
        spec: &WindowSpec,
        right: &Positions,
        windows: &[Range<usize>],
        has_prefixes: bool,
        totals: &Totals,
    ) -> KernelResult<()> {
        let Self { piece, into, rising, front, .. } = self;
        rising.clear();
        into.clear();
        for (row, window) in windows.iter().enumerate() {
            if !window.is_empty() {
                rising.push(window.clone())?;
                into.push(totals.of_row(row))?;
            }
        }
        let rows = rising.last().map_or(0, |last| last.end);
        for (at, call) in spec.fixed_scan_calls(has_prefixes) {
            if let Some(ranges) = call.over_ranges() {
                let args = piece.args.get_mut(at).ok_or_else(no_argument)?;
                read_in_place(args, call, right, rows)?;
                // SAFETY: each address is that of the states of a left row.
                let states = unsafe { States::new(into, call.offset as u64) };
                call.located(ranges.add_rising(args, rows, rising, states, front))?;
            }
        }
        into.clear();
        Ok(())
    }

    /// Adds the keyed batch's windows in the rising order recorded in `self.keyed_order`.
    fn add_shared_ordered(
        &mut self,
        spec: &WindowSpec,
        right: &Positions,
        windows: &[Range<usize>],
        has_prefixes: bool,
        totals: &Totals,
    ) -> KernelResult<()> {
        let Self { piece, into, rising, front, keyed_order, .. } = self;
        let order = keyed_order.rows();
        rising.clear();
        into.clear();
        rising.reserve(order.len())?;
        into.reserve(order.len())?;
        for &row in order {
            let row = row as usize;
            rising.push(windows[row].clone())?;
            into.push(totals.of_row(row))?;
        }
        let rows = rising.last().map_or(0, |last| last.end);
        for (at, call) in spec.fixed_scan_calls(has_prefixes) {
            if let Some(ranges) = call.over_ranges() {
                let args = piece.args.get_mut(at).ok_or_else(no_argument)?;
                read_in_place(args, call, right, rows)?;
                // SAFETY: each address is that of the states of a left row.
                let states = unsafe { States::new(into, call.offset as u64) };
                call.located(ranges.add_rising(args, rows, rising, states, front))?;
            }
        }
        into.clear();
        Ok(())
    }

    /// Takes the next rows of the step into the piece, and returns whether the step has more.
    fn fill(
        &mut self,
        windows: &[Range<usize>],
        has_blocks: bool,
        totals: &Totals,
    ) -> KernelResult<bool> {
        while let Some(window) = windows.get(self.row) {
            let is_long = has_blocks && window.len() >= 2 * BLOCK;
            let rows = match self.step {
                Step::First if is_long => window.start..window.start.next_multiple_of(BLOCK),
                Step::Last if is_long => window.end - window.end % BLOCK..window.end,
                Step::Last => 0..0,
                _ => window.clone(),
            };
            let rest = rows.start + self.added..rows.end;
            let wanted = rest.len();
            let taken = self.piece.push(rest, totals.of_row(self.row))?;
            if taken < wanted {
                self.added += taken;
                return Ok(true);
            }
            (self.row, self.added) = (self.row + 1, 0);
        }
        Ok(false)
    }

    /// Adds the blocks of the long windows.
    fn add_blocks(
        &mut self,
        spec: &WindowSpec,
        blocks: &Blocks,
        windows: &[Range<usize>],
        has_prefixes: bool,
        totals: &mut Totals,
    ) -> KernelResult<()> {
        let Self { into, from, is_shared, .. } = self;
        let calls = calls_left(spec, false, *is_shared, has_prefixes);
        if calls.clone().next().is_none() {
            return Ok(());
        }
        for (row, window) in windows.iter().enumerate() {
            if window.len() < 2 * BLOCK {
                continue;
            }
            let state = totals.of_row(row);
            let whole = window.start.div_ceil(BLOCK)..window.end / BLOCK;
            blocks.cover(whole, |block| {
                into.push(state)?;
                Ok(from.push(block)?)
            })?;
            if from.len() >= PIECE {
                merge(calls.clone(), totals, into, from)?;
            }
        }
        merge(calls, totals, into, from)
    }
}

/// The calls that grow, or the others, without those that add up ranges if they are through, and
/// without fixed calls evaluated via prefix sums when prefixes are ready.
pub fn calls_left(
    spec: &WindowSpec,
    grows: bool,
    is_shared: bool,
    has_prefixes: bool,
) -> impl Iterator<Item = (usize, &Planned)> + Clone {
    let calls = spec.calls(grows);
    calls.filter(move |(_, call)| {
        (grows || !call.is_prefixed(has_prefixes))
            && (!is_shared || grows || call.over_ranges().is_none())
    })
}

/// Merges the states of `from` into those of `into` at the same place, those of `calls`, and
/// empties both.
fn merge<'a>(
    calls: impl Iterator<Item = (usize, &'a Planned)>,
    totals: &mut Totals,
    into: &mut AcVec<u64>,
    from: &mut AcVec<u64>,
) -> KernelResult<()> {
    if !into.is_empty() {
        for (at, call) in calls {
            let offset = call.offset as u64;
            // SAFETY: the states are those of the left rows, which nobody else uses, and
            // those of blocks, which an aggregate of a fixed size only reads.
            let (into, from) =
                unsafe { (States::new(into, offset), SharedStates::new(from, offset)) };
            call.located(call.aggregate.merge(into, from, totals.heap(at)?))?;
        }
    }
    into.clear();
    from.clear();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    #[test]
    fn keyed_order_scratch_long_vs_short_radix_and_non_rising_rejection() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut scratch = KeyedOrderScratch::new(&alloc);

        // 1. Short windows (< MIN_KEYED_SHARED_AVG) must return false immediately.
        let short: Vec<Range<usize>> = (0..32)
            .map(|i| {
                let k = i % 4;
                let base = k * 100 + (i / 4) * 2;
                base..base + (MIN_KEYED_SHARED_AVG - 1).max(1)
            })
            .collect();
        let short_keys: Vec<u32> = (0..32).map(|i| (i % 4) as u32).collect();
        assert!(!scratch
            .try_order(&short, Some((&short_keys, 4)), false)
            .unwrap());
        assert!(scratch.rows().is_empty());

        // 2. Interleaved long rising windows across 4 keys with empty windows mixed in.
        let win_len = MIN_KEYED_SHARED_AVG * 4;
        let stride = 1_000usize;
        let mut long = Vec::new();
        let mut long_keys = Vec::new();
        for step in 0..20usize {
            for k in 0..4usize {
                if step == 5 && k == 2 {
                    long.push(0..0);
                    long_keys.push(u32::MAX);
                } else {
                    let start = k * stride + step * 2;
                    long.push(start..start + win_len);
                    long_keys.push(k as u32);
                }
            }
        }
        assert!(!shares_rows(&long, false));

        // 2a. Counting-sort path with `key_ids`.
        assert!(scratch
            .try_order(&long, Some((&long_keys, 4)), false)
            .unwrap());
        let ordered_by_key: Vec<u32> = scratch.rows().to_vec();
        assert_eq!(ordered_by_key.len(), 79);
        for pair in ordered_by_key.windows(2) {
            let a = &long[pair[0] as usize];
            let b = &long[pair[1] as usize];
            assert!(a.start <= b.start && a.end <= b.end);
        }

        // 2b. Radix-sort path with `key_ids = None` (collected right side) matches exact order.
        assert!(scratch.try_order(&long, None, false).unwrap());
        assert_eq!(scratch.rows(), &ordered_by_key[..]);

        // 2c. Radix-sort fallback when `key_count > MAX_KEYED_COUNT_SORT`.
        assert!(scratch
            .try_order(&long, Some((&long_keys, MAX_KEYED_COUNT_SORT + 10)), false)
            .unwrap());
        assert_eq!(scratch.rows(), &ordered_by_key[..]);

        // 3. Non-rising / nested window within a key must be rejected cleanly.
        let mut nested = long.clone();
        // Shrink end of row 8 (same key 0, later start) below row 4's end.
        nested[8] = nested[8].start..nested[4].end - 1;
        assert!(!scratch
            .try_order(&nested, Some((&long_keys, 4)), false)
            .unwrap());
        assert!(scratch.rows().is_empty());

        // 4. Empty and single non-empty window return false.
        assert!(!scratch.try_order(&[], None, false).unwrap());
        assert!(!scratch
            .try_order(std::slice::from_ref(&(0..win_len)), None, false)
            .unwrap());

        let mut excess = Excess::new(usize::MAX);
        scratch.renew(&mut excess);
        drop(scratch);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn keyed_order_scratch_degrades_on_oom_and_gates_small_batch_counting_sort() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let win_len = MIN_KEYED_SHARED_AVG * 4;

        // 1. Small batch (`non_empty = 8`) with large `key_count = 2000` (> max(8*8, 256) = 256):
        //    skips counting sort (does not allocate 2000-slot `counts`) and orders via radix sort.
        let small = [
            1_000..1_000 + win_len,
            0..win_len,
            1_002..1_002 + win_len,
            2..2 + win_len,
            1_004..1_004 + win_len,
            4..4 + win_len,
            1_006..1_006 + win_len,
            6..6 + win_len,
        ];
        let small_keys = [1_500u32, 3, 1_500, 3, 1_500, 3, 1_500, 3];
        let mut scratch = KeyedOrderScratch::new(&alloc);
        assert!(scratch
            .try_order(&small, Some((&small_keys, 2_000)), false)
            .unwrap());
        assert_eq!(scratch.counts.capacity(), 0);
        assert_eq!(scratch.rows(), &[1, 3, 5, 7, 0, 2, 4, 6]);
        drop(scratch);
        assert_eq!(tas.rss_mem_used(), 0);

        // 2. Under a tight query memory limit, OOM inside `try_order` degrades cleanly to
        //    `Ok(false)` instead of aborting the query.
        let mut long = Vec::new();
        let mut long_keys = Vec::new();
        for step in 0..64usize {
            for k in 0..4usize {
                let start = k * 1_000 + step * 2;
                long.push(start..start + win_len);
                long_keys.push(k as u32);
            }
        }
        let tracked_tas = TestAllocatorState::new().with_memory_tracker();
        tracked_tas.set_tracker_limit(64);
        let tracked_alloc = tracked_tas.allocator();
        let mut limited = KeyedOrderScratch::new(&tracked_alloc);
        assert!(!limited
            .try_order(&long, Some((&long_keys, 4)), false)
            .unwrap());
        assert!(limited.rows().is_empty());
        assert!(!limited.try_order(&long, None, false).unwrap());
        assert!(limited.rows().is_empty());
        drop(limited);
        assert_eq!(tracked_tas.rss_mem_used(), 0);
    }
}
