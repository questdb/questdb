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

//! Aggregates over the frames of a stream.
//!
//! A frame that only grows is one aggregate. One that slides is the aggregate of two
//! stacks, as in [`aggregate`](crate::kernel::window::aggregate), which both lie in the
//! queue of its rows: an entry of the *front* has the aggregate of the rows from its own to
//! the end of the front in place of its row, and the rows behind the front have theirs in
//! `back`. When the last row of the front leaves, those behind become the next front. So a
//! row costs two additions and a merge, however long the frame.
//!
//! It is hard to predict when rows of interleaved partitions take their turn, though. A frame
//! of at most [`SHORT_ROWS`] adds its rows anew, in 1.5 to 2.7 ns per row in place of 3.8 to 4.3
//! with up to 100 partitions. From 8 rows on the stacks win.
//!
//! Frames of a few ROWS have no queue, see [`near`](super::near).

use crate::allocator::QdbAllocator;
use crate::kernel::agg::fold::{Fold, Row};
use crate::kernel::agg::heap::Heap;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::window::aggregate::{Results, WindowFold};
use crate::kernel::window::arguments::Loaded;
use crate::kernel::window::failures::Failures;
use crate::kernel::window::frame::{has_time_entered, has_time_left, Frame, UNBOUNDED_PRECEDING};
use crate::kernel::window::memory::{Buffer, Order};
use crate::kernel::window::stream::queue::Queue;
use crate::kernel::window::stream::{put, size_of_state, Batch, Packed, States, Step};
use std::marker::PhantomData;

/// The aggregate of the rows of a partition up to the current one.
pub struct Running<F, R> {
    fold: F,
    loaded: Loaded,
    results: R,
    buffer: Buffer,
    tier: Tier,
}

impl<F: WindowFold, R> Running<F, R> {
    /// `widths` are those of the values that `F` reads.
    pub fn new(
        fold: F,
        widths: &[usize],
        results: R,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let loaded = Loaded::of_widths(widths, allocator)?;
        Ok(Self {
            fold,
            loaded,
            results,
            buffer: Buffer::new(allocator.clone()),
            tier,
        })
    }
}

impl<F: WindowFold, R: Results<F::Out>> Step for Running<F, R> {
    fn state_size(&self) -> usize {
        size_of_state::<Packed<F::State>>()
    }

    unsafe fn begin(&self, state: *mut u8) {
        // SAFETY: forwarded to the caller.
        unsafe { put(state, Packed(self.fold.empty())) };
    }

    unsafe fn run(&mut self, batch: &Batch) -> KernelResult<()> {
        dispatch(self.tier, RunningBatch { running: self, batch })
    }

    fn failures(&mut self) -> Option<&mut Failures> {
        self.results.failures()
    }
}

/// A batch, compiled for the CPU's SIMD tier.
struct RunningBatch<'a, F, R> {
    running: &'a mut Running<F, R>,
    batch: &'a Batch<'a>,
}

impl<F: WindowFold, R: Results<F::Out>> SimdTask for RunningBatch<'_, F, R> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Running { fold, loaded, results, buffer, .. } = self.running;
        let Batch { rows, states, arguments, results: cells, .. } = *self.batch;
        // SAFETY: [`Step::run`] asks for what each of the calls needs.
        unsafe {
            loaded.load_columns(arguments, rows)?;
            let columns = loaded.columns::<F::Row>()?;
            results.write(
                cells,
                Order::Same(rows),
                0..rows,
                buffer,
                #[inline(always)]
                |out| match states {
                    States::One(address) => {
                        let state = &mut *(address as *mut Packed<F::State>);
                        state.0 = fold.running(simd, state.0, &columns, 0, out);
                        Ok(())
                    }
                    States::Each(..) | States::EachFar(..) => states.for_each(
                        rows,
                        #[inline(always)]
                        |row, state: &mut Packed<F::State>| {
                            let next = fold.add(state.0, F::Row::get(&columns, row));
                            out[row] = fold.finish(next);
                            state.0 = next;
                            Ok(())
                        },
                    ),
                },
            )
        }
    }
}

/// The rows of a frame that adds them anew at most.
const SHORT_ROWS: u64 = 4;

/// How the rows of a frame tell their distance from the current one.
pub trait Distance: 'static {
    /// Whether the distance is the number of rows.
    const IS_IN_ROWS: bool;

    /// What a row keeps for it.
    type Mark: Copy;

    /// # Safety
    /// `row` is one of `batch`, which has timestamps if the distance is one in time.
    unsafe fn mark(batch: &Batch, row: usize) -> Self::Mark;

    /// Whether the earlier row `before` has entered the upper bound (`nearest` away from `after`).
    fn has_entered(before: (u64, Self::Mark), after: (u64, Self::Mark), nearest: u64) -> bool;

    /// Whether the earlier row `before` has fallen strictly more than `farthest` behind `after`.
    fn has_left(before: (u64, Self::Mark), after: (u64, Self::Mark), farthest: u64) -> bool;
}

/// ROWS.
pub struct InRows;

/// RANGE.
pub struct InTime;

impl Distance for InRows {
    const IS_IN_ROWS: bool = true;

    type Mark = ();

    #[inline(always)]
    unsafe fn mark(_batch: &Batch, _row: usize) {}

    #[inline(always)]
    fn has_entered(before: (u64, ()), after: (u64, ()), nearest: u64) -> bool {
        after.0 - before.0 >= nearest
    }

    #[inline(always)]
    fn has_left(before: (u64, ()), after: (u64, ()), farthest: u64) -> bool {
        after.0 - before.0 > farthest
    }
}

impl Distance for InTime {
    const IS_IN_ROWS: bool = false;

    type Mark = i64;

    #[inline(always)]
    unsafe fn mark(batch: &Batch, row: usize) -> i64 {
        // SAFETY: forwarded to the caller.
        batch.times.map_or(0, |times| unsafe { times.read(row) })
    }

    #[inline(always)]
    fn has_entered(before: (u64, i64), after: (u64, i64), nearest: u64) -> bool {
        has_time_entered(before.1, after.1, nearest)
    }

    #[inline(always)]
    fn has_left(before: (u64, i64), after: (u64, i64), farthest: u64) -> bool {
        has_time_left(before.1, after.1, farthest)
    }
}

/// How far the first and the last row of a frame are from the current one, before it.
#[derive(Copy, Clone)]
pub struct Span {
    pub farthest: u64,
    pub nearest: u64,
    /// Whether the frame starts with the partition, so that no row leaves it.
    pub is_open: bool,
}

impl Span {
    pub fn of(frame: Frame) -> KernelResult<Self> {
        if !frame.is_stream() {
            return Err(KernelError::invalid(format!(
                "a stream with later rows in {frame:?}"
            )));
        }
        Ok(Self {
            farthest: if frame.lo.is_unbounded_preceding() {
                UNBOUNDED_PRECEDING.unsigned_abs()
            } else if frame.lo.is_preceding() {
                frame.lo.offset.as_u64()
            } else {
                0
            },
            nearest: if frame.hi.is_preceding() {
                frame.hi.offset.as_u64()
            } else {
                0
            },
            is_open: frame.lo.is_unbounded_preceding(),
        })
    }

    /// Whether the frame has at most [`SHORT_ROWS`] rows, if its distances are in rows.
    pub fn is_short(self) -> bool {
        !self.is_open && self.farthest < self.nearest + SHORT_ROWS
    }
}

/// What a row of a frame has: its values, or the aggregate from it to the end of the front.
pub union Value<R: Copy, S: Copy> {
    pub row: R,
    pub aggregate: S,
}

impl<R: Copy, S: Copy> Copy for Value<R, S> {}

impl<R: Copy, S: Copy> Clone for Value<R, S> {
    fn clone(&self) -> Self {
        *self
    }
}

#[derive(Copy, Clone)]
struct Entry<M, V> {
    mark: M,
    value: V,
}

/// The frame of the last row of a partition. Rows go by their number in the partition.
#[repr(C, packed(8))]
struct Sliding<E, S> {
    /// The rows from `first` to before `rows`.
    queue: Queue<E>,
    /// The first row of the frame.
    first: u64,
    /// The end of the front.
    middle: u64,
    /// The end of the frame.
    end: u64,
    /// The rows so far.
    rows: u64,
    /// The aggregate of the rows from `middle` to before `end`, or of an open frame.
    back: S,
}

impl<E, S: Copy> Copy for Sliding<E, S> {}

impl<E, S: Copy> Clone for Sliding<E, S> {
    fn clone(&self) -> Self {
        *self
    }
}

type EntryOf<F, D> = Entry<<D as Distance>::Mark, Value<<F as Fold>::Row, <F as Fold>::State>>;

/// Execution state of [`Slid`] without its result writer, reusable inside [`AdaptiveRange`].
pub(super) struct SlidCore<F, D> {
    fold: F,
    span: Span,
    loaded: Loaded,
    buffer: Buffer,
    heap: Heap,
    distance: PhantomData<D>,
}

impl<F: WindowFold, D: Distance> SlidCore<F, D> {
    pub(super) fn new(
        fold: F,
        span: Span,
        widths: &[usize],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Ok(Self {
            fold,
            span,
            loaded: Loaded::of_widths(widths, allocator)?,
            buffer: Buffer::new(allocator.clone()),
            heap: Heap::new(allocator.clone()),
            distance: PhantomData,
        })
    }

    pub(super) fn clear(&mut self) {
        self.heap.clear(true);
    }

    pub(super) fn state_size(&self) -> usize {
        size_of_state::<Sliding<EntryOf<F, D>, F::State>>()
    }

    pub(super) unsafe fn begin(&self, state: *mut u8) {
        let back = self.fold.empty();
        let queue = Queue::<EntryOf<F, D>>::EMPTY;
        // SAFETY: forwarded to the caller.
        unsafe {
            put(
                state,
                Sliding { queue, first: 0, middle: 0, end: 0, rows: 0, back },
            )
        };
    }

    /// Runs `batch` and writes outputs through `results`.
    ///
    /// # Safety
    /// As for [`Step::run`].
    pub(super) unsafe fn run_with<R: Results<F::Out>>(
        &mut self,
        batch: &Batch,
        results: &R,
    ) -> KernelResult<()> {
        let Self { fold, span, loaded, buffer, heap, .. } = self;
        let rows = batch.rows;
        // SAFETY: forwarded to the caller.
        unsafe {
            loaded.load_columns(batch.arguments, rows)?;
            let columns = loaded.columns::<F::Row>()?;
            results.write(
                batch.results,
                Order::Same(rows),
                0..rows,
                buffer,
                #[inline(always)]
                |out| {
                    if D::IS_IN_ROWS && span.is_short() {
                        return batch.states.for_each(
                            rows,
                            #[inline(always)]
                            |row, state| {
                                let values = F::Row::get(&columns, row);
                                let mark = D::mark(batch, row);
                                out[row] =
                                    add_anew::<F, D>(*fold, *span, mark, values, state, heap)?;
                                Ok(())
                            },
                        );
                    }
                    batch.states.for_each(
                        rows,
                        #[inline(always)]
                        |row, state| {
                            let values = F::Row::get(&columns, row);
                            let mark = D::mark(batch, row);
                            out[row] = slide::<F, D>(*fold, *span, mark, values, state, heap)?;
                            Ok(())
                        },
                    )
                },
            )
        }
    }
}

impl<F: WindowFold> SlidCore<F, InTime> {
    /// Populates a fresh `Sliding` state from the trailing rows `first..rows` retained by
    /// `SingleCore` when an adaptive RANGE stream switches to queue-based sliding.
    ///
    /// # Safety
    /// `state_ptr` points to an initialized empty `Sliding` state for this fold; `times` holds
    /// `rows - first` timestamps for `first..rows`; each column in `arg_cells` holds `rows - first`
    /// contiguous values for `first..rows`; `first <= end <= rows`.
    pub(super) unsafe fn seed_from_single(
        &mut self,
        state_ptr: *mut u8,
        rows: usize,
        first: usize,
        end: usize,
        times: &[i64],
        arg_cells: &[crate::kernel::window::memory::Cells],
    ) -> KernelResult<()> {
        let total = rows - first;
        // SAFETY: forwarded to the caller.
        let state = unsafe { &mut *(state_ptr as *mut SlidingOf<F, InTime>) };
        let mut queue = Queue::EMPTY;
        let mut back = self.fold.empty();
        if total > 0 {
            // SAFETY: `arg_cells` holds `total` readable values per argument.
            unsafe { self.loaded.load_columns(arg_cells, total) }?;
            let columns = self.loaded.columns::<F::Row>()?;
            // SAFETY: the state's queue is empty on handoff.
            unsafe { queue.reserve_empty(total as u64, &mut self.heap) }?;
            for (i, &mark) in times.iter().enumerate() {
                // SAFETY: `columns` has `total` readable rows, and `queue` has room.
                let row = unsafe { F::Row::get(&columns, i) };
                let entry = Entry { mark, value: Value { row } };
                unsafe { queue.write((first + i) as u64, entry) };
            }
            for i in 0..(end - first) {
                // SAFETY: `end - first <= total`.
                back = self.fold.add(back, unsafe { F::Row::get(&columns, i) });
            }
        }
        *state = Sliding {
            queue,
            first: first as u64,
            middle: first as u64,
            end: end as u64,
            rows: rows as u64,
            back,
        };
        Ok(())
    }
}

/// An aggregate over frames that lose rows, or end before the current row.
pub struct Slid<F, R, D> {
    core: SlidCore<F, D>,
    results: R,
}

impl<F: WindowFold, R, D: Distance> Slid<F, R, D> {
    /// `widths` are those of the values that `F` reads.
    pub fn new(
        fold: F,
        span: Span,
        widths: &[usize],
        results: R,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Ok(Self {
            core: SlidCore::new(fold, span, widths, allocator)?,
            results,
        })
    }
}

impl<F: WindowFold, R: Results<F::Out>, D: Distance> Step for Slid<F, R, D> {
    fn clear(&mut self) {
        self.core.clear();
    }

    fn state_size(&self) -> usize {
        self.core.state_size()
    }

    unsafe fn begin(&self, state: *mut u8) {
        // SAFETY: forwarded to the caller.
        unsafe { self.core.begin(state) }
    }

    unsafe fn run(&mut self, batch: &Batch) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.core.run_with(batch, &self.results) }
    }

    fn failures(&mut self) -> Option<&mut Failures> {
        self.results.failures()
    }

    fn has_heap_state(&self) -> bool {
        true
    }
}

type SlidingOf<F, D> = Sliding<EntryOf<F, D>, <F as Fold>::State>;

/// Moves a frame of ROWS on to the next row, which has `values`, by the rows it has then.
///
/// # Safety
/// `state` is that of the partition, always moved on by this function, and its memory is of
/// `heap`.
#[inline(always)]
unsafe fn add_anew<F: WindowFold, D: Distance>(
    fold: F,
    span: Span,
    mark: D::Mark,
    values: F::Row,
    state: &mut SlidingOf<F, D>,
    heap: &mut Heap,
) -> KernelResult<F::Out> {
    let (mut queue, number) = (state.queue, state.rows);
    let first = number.saturating_sub(span.farthest);
    // SAFETY: the queue has the rows from `first` on. The rest is forwarded to the caller.
    let result = unsafe {
        queue.reserve(first..number, heap)?;
        queue.write(number, Entry { mark, value: Value { row: values } });
        let frame = first..(number + 1).saturating_sub(span.nearest);
        frame.fold(fold.empty(), |result, at| {
            fold.add(result, queue.read(at).value.row)
        })
    };
    (state.queue, state.rows) = (queue, number + 1);
    Ok(finish(fold, result, first == 0))
}

/// Moves a frame on to the next row, which has `mark` and `values`, by two stacks.
///
/// # Safety
/// As for [`add_anew`].
#[inline(always)]
unsafe fn slide<F: WindowFold, D: Distance>(
    fold: F,
    span: Span,
    mark: D::Mark,
    values: F::Row,
    state: &mut SlidingOf<F, D>,
    heap: &mut Heap,
) -> KernelResult<F::Out> {
    let Span { farthest, nearest, is_open } = span;
    let Sliding {
        mut queue,
        mut first,
        mut middle,
        mut end,
        rows: number,
        mut back,
    } = *state;
    // SAFETY: the queue has the rows from `first` on, an aggregate each before `middle`. The
    // rest is forwarded to the caller.
    let result = unsafe {
        queue.reserve(first..number, heap)?;
        queue.write(number, Entry { mark, value: Value { row: values } });
        let has_entered = |queue: Queue<EntryOf<F, D>>, before: u64| {
            D::has_entered((before, queue.read(before).mark), (number, mark), nearest)
        };
        let has_left = |queue: Queue<EntryOf<F, D>>, before: u64| {
            D::has_left((before, queue.read(before).mark), (number, mark), farthest)
        };
        if nearest == 0 {
            back = fold.add(back, values);
            end = number + 1;
        } else {
            while end <= number && has_entered(queue, end) {
                back = fold.add(back, queue.read(end).value.row);
                end += 1;
            }
        }
        if is_open {
            first = end;
            back
        } else {
            while first < end && has_left(queue, first) {
                first += 1;
            }
            if first >= middle {
                // the rows of the back become the front
                let mut front = fold.empty();
                for at in (first..end).rev() {
                    let Entry { mark, value } = queue.read(at);
                    front = fold.add_before(front, value.row);
                    queue.write(at, Entry { mark, value: Value { aggregate: front } });
                }
                (middle, back) = (end, fold.empty());
                front
            } else {
                fold.merge(queue.read(first).value.aggregate, back)
            }
        }
    };
    *state = Sliding { queue, first, middle, end, rows: number + 1, back };
    // in an open frame no row does, and the two are the same
    Ok(finish(fold, result, first == 0))
}

/// The result of a frame. `is_first`: it starts with the partition.
#[inline(always)]
pub fn finish<F: WindowFold>(fold: F, result: F::State, is_first: bool) -> F::Out {
    match is_first {
        true => fold.finish(result),
        false => fold.finish_later(result),
    }
}
