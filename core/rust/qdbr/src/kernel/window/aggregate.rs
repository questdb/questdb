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

//! Aggregates over the frames of a window: any [`Fold`] over any [`Frame`].
//!
//! # Frames that slide
//!
//! A count and a sum of integers take the rows that join the frame and undo those that
//! leave it, see [`WindowFold::HAS_UNDO`]. Nothing undoes a minimum, and subtracting from a sum
//! of doubles loses digits. Such a frame is the aggregate of two stacks: the *front*, with
//! a state for every first row that a frame may still have, and the *back*, one state of
//! the rows that joined since. Once frames start behind the front, the rows of the back
//! become the next front. So a row costs two additions and a merge, however long the frame.
//!
//! The front holds [`PIECE`] states at most. In a longer frame the last of them includes
//! the rows between front and back, from the [`Tree`] when they are many.
//!
//! What the ways to do it take, in nanoseconds per row on an ARM core. First the maximum of
//! DOUBLEs over `ROWS n PRECEDING`, the slowest of random, rising, falling and equal values:
//!
//! | n       | two stacks | remember its place | monotonic queue | segment tree | doubling | scan |
//! |--------:|-----------:|-------------------:|----------------:|-------------:|---------:|-----:|
//! |       4 |        1.9 |                6.5 |             6.6 |          3.8 |      0.9 |  0.9 |
//! |      16 |        1.8 |                7.5 |             9.9 |          5.9 |      1.5 |  3.2 |
//! |     100 |        1.7 |                 34 |             8.7 |          9.9 |      2.5 |    - |
//! |   1,000 |        1.7 |                263 |             8.8 |           15 |      4.0 |    - |
//! | 100,000 |        2.1 |                  - |              19 |           26 |        - |    - |
//!
//! The place of the maximum is lost whenever it leaves the frame, with falling values in
//! every row. The queue mispredicts a branch per row of random values, and has no states for
//! any other aggregate. The segment tree answers any frame, but each from its leaves up.
//! Doubling, which adds vectors of ever longer frames, wins below some 30 rows, only for
//! frames of ROWS and values without a tolerance: a nanosecond at most, of a window that takes
//! 5 to 20 in all.
//!
//! A sum of DOUBLEs over the same frames takes 1.5 to 2.0 up to 2,000 rows. Adding and
//! subtracting takes 2.5, and drifts. Without the tree, 100,000 rows take 28. Where nothing is
//! lost, undoing wins: 0.54 against 1.0 for a count, 0.95 against 1.6 for a DECIMAL sum in 128
//! bits, 1.8 against 2.8 in 256.
//!
//! A sum that skips NULL counts its rows, too. Where none of the rows is NULL, the
//! [sums alone](Counted) do: 0.80, 0.74 and 0.92 nanoseconds for frames of 8, 100 and 1,000
//! rows, against 0.92, 1.22 and 1.49. The first NULL of a piece ends the look for them, which
//! costs too little to measure where they are many.
//!
//! In the middle of a partition one row joins each frame and one leaves it, for ROWS and for
//! RANGE over regular timestamps. A loop that need not ask saves 0.2 to 0.6 of 1.4 to 2.1
//! nanoseconds per row for frames of 16 rows and more, and on x86 half of the instructions. For
//! a minimum or a maximum it takes vectors, see [`running`](super::running).

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::fold::{Fold, Row};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::vector::{Sel, Value};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::window::arguments::{Argument, Loaded};
use crate::kernel::window::failures::Failures;
use crate::kernel::window::frame::{
    clamp_holes, ArgCache, Exclusion, Frame, FrameMode, PeerBounds,
};
use crate::kernel::window::marks::NONE;
use crate::kernel::window::memory::{repeat, Buffer, Cells, Order};
use crate::kernel::window::running::{one_by_one, one_by_one_after, one_by_one_back};
use crate::kernel::window::tree::{Tree, BLOCK};
use crate::kernel::window::{pieces, task_positions, Function, Pass, Rows, Run, PIECE};
use std::ops::Range;

/// The most rows that a sliding frame loads at once.
const SPAN: usize = 4 * PIECE;

/// Storage for the front-stack states of a [`WindowFold`].
///
/// Most folds store states in a plain [`PlainFront`] (`AcVec<S>`); multi-field states such as
/// [`SumState`](super::sums::SumState) override this with a structure-of-arrays layout so
/// `sliding` and `back` perform contiguous SIMD loads and stores without AoS deinterleave.
pub trait FrontStates<S: Copy>: Send + Sync {
    fn new_in(allocator: QdbAllocator) -> Self;
    fn resize_to(&mut self, len: usize, empty: S) -> KernelResult<()>;
    fn get(&self, index: usize) -> S;
    fn set(&mut self, index: usize, value: S);
}

/// Default array-of-structures front-stack storage backed by [`AcVec`].
pub struct PlainFront<S>(AcVec<S>);

impl<S: Copy + Send + Sync> PlainFront<S> {
    #[inline(always)]
    pub fn as_slice(&self) -> &[S] {
        &self.0[..]
    }

    #[inline(always)]
    pub fn as_mut_slice(&mut self) -> &mut [S] {
        &mut self.0[..]
    }
}

impl<S: Copy + Send + Sync> FrontStates<S> for PlainFront<S> {
    fn new_in(allocator: QdbAllocator) -> Self {
        Self(AcVec::new_in(allocator))
    }

    #[inline(always)]
    fn resize_to(&mut self, len: usize, empty: S) -> KernelResult<()> {
        if self.0.len() < len {
            self.0.resize_with(len, || empty)?;
        }
        Ok(())
    }

    #[inline(always)]
    fn get(&self, index: usize) -> S {
        self.0[index]
    }

    #[inline(always)]
    fn set(&mut self, index: usize, value: S) {
        self.0[index] = value;
    }
}

/// A family of aggregates that windows use.
pub trait WindowFold: Fold<State: Send + Sync> {
    /// Storage for the front stack of [`Slide`] and [`Excluding`].
    type Front: FrontStates<Self::State>;

    /// Whether [`WindowFold::undo`] takes a row out of a state again, for a family where that
    /// leaves the very state that the other rows make.
    const HAS_UNDO: bool = false;

    /// Takes a row out of a state again; called only when [`WindowFold::HAS_UNDO`] is true.
    #[inline(always)]
    fn undo(self, state: Self::State, _row: Self::Row) -> Self::State {
        state
    }

    /// Subtracts `sub` (whose rows are a subset of `state`) from `state`; called only when
    /// [`WindowFold::HAS_UNDO`] is true.
    #[inline(always)]
    fn unmerge(self, state: Self::State, _sub: Self::State) -> Self::State {
        state
    }

    /// Steady 1-in, 1-out sliding step for folds with [`WindowFold::HAS_UNDO`]: adds each row
    /// of `joining` from `join_first` and undoes each row of `leaving` from `leave_first`,
    /// writing `finish(state)` to `out` and returning the updated state.
    ///
    /// # Safety
    /// `leaving` has `out.len()` readable rows from `leave_first`, and `joining` has `out.len()`
    /// readable rows from `join_first`.
    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    unsafe fn undo_steady<S: Simd>(
        self,
        _simd: S,
        mut state: Self::State,
        leaving: &<Self::Row as Row>::Columns<'_>,
        leave_first: usize,
        joining: &<Self::Row as Row>::Columns<'_>,
        join_first: usize,
        out: &mut [Self::Out],
    ) -> Self::State {
        for (offset, out) in out.iter_mut().enumerate() {
            // SAFETY: forwarded to the caller.
            let (old, new) = unsafe {
                (
                    Self::Row::get(leaving, leave_first + offset),
                    Self::Row::get(joining, join_first + offset),
                )
            };
            state = self.undo(self.add(state, new), old);
            *out = self.finish(state);
        }
        state
    }

    /// Steady 1-in, 1-out sliding step for folds with [`WindowFold::HAS_UNDO`] writing raw
    /// [`Fold::State`] values (used by `EXCLUDE` frames so they retain 8-lane SIMD).
    ///
    /// # Safety
    /// `leaving` has `out.len()` readable rows from `leave_first`, and `joining` has `out.len()`
    /// readable rows from `join_first`.
    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    unsafe fn undo_steady_states<S: Simd>(
        self,
        _simd: S,
        mut state: Self::State,
        leaving: &<Self::Row as Row>::Columns<'_>,
        leave_first: usize,
        joining: &<Self::Row as Row>::Columns<'_>,
        join_first: usize,
        out: &mut [Self::State],
    ) -> Self::State {
        for (offset, out) in out.iter_mut().enumerate() {
            // SAFETY: forwarded to the caller.
            let (old, new) = unsafe {
                (
                    Self::Row::get(leaving, leave_first + offset),
                    Self::Row::get(joining, join_first + offset),
                )
            };
            state = self.undo(self.add(state, new), old);
            *out = state;
        }
        state
    }

    /// Whether bounded ROWS frames of a stream without a PARTITION BY are faster piece by piece in
    /// [`Single`](crate::kernel::window::stream::single::Single) than in a queue, as the fold takes
    /// vectors or undoes rows.
    const SLIDES_BY_PIECE: bool = false;

    /// Whether [`Fold::merge`] makes of the states what adding the rows of `from` one by one
    /// to `into` would. Only a frame that starts with its partition asks.
    #[inline(always)]
    fn merges(self, _into: Self::State, _from: Self::State) -> bool {
        true
    }

    /// The result of a frame that slides, once it has left the first row of its partition.
    #[inline(always)]
    fn finish_later(self, state: Self::State) -> Self::Out {
        self.finish(state)
    }

    /// Adds a row for each of `out` and writes the result after it, see [`one_by_one`].
    /// Compiled for the CPU's SIMD tier.
    ///
    /// # Safety
    /// As for that function.
    #[inline(always)]
    unsafe fn running<S: Simd>(
        self,
        _simd: S,
        state: Self::State,
        columns: &<Self::Row as Row>::Columns<'_>,
        first: usize,
        out: &mut [Self::Out],
    ) -> Self::State {
        // SAFETY: forwarded to the caller.
        unsafe { one_by_one(self, state, columns, first, out) }
    }

    /// The same for frames that slide, each with the rows of its state in `front` from
    /// `front_start` on, see [`one_by_one_after`].
    ///
    /// # Safety
    /// As for that function.
    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    unsafe fn sliding<S: Simd>(
        self,
        _simd: S,
        state: Self::State,
        columns: &<Self::Row as Row>::Columns<'_>,
        first: usize,
        front: &Self::Front,
        front_start: usize,
        out: &mut [Self::Out],
    ) -> Self::State {
        // SAFETY: forwarded to the caller.
        unsafe { one_by_one_after(self, state, columns, first, front, front_start, out) }
    }

    /// The same for frames that slide, writing raw [`Fold::State`] values (used by `EXCLUDE`
    /// frames so they retain 8-lane SIMD).
    ///
    /// # Safety
    /// As for [`WindowFold::sliding`].
    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    unsafe fn sliding_states<S: Simd>(
        self,
        _simd: S,
        mut state: Self::State,
        columns: &<Self::Row as Row>::Columns<'_>,
        first: usize,
        front: &Self::Front,
        front_start: usize,
        out: &mut [Self::State],
    ) -> Self::State {
        for (offset, out) in out.iter_mut().enumerate() {
            // SAFETY: forwarded to the caller.
            state = self.add(state, unsafe { Self::Row::get(columns, first + offset) });
            *out = self.merge(front.get(front_start + offset), state);
        }
        state
    }

    /// Adds a row for each of the first `len` slots of `states`, the last one first, and writes
    /// the state after it, see [`one_by_one_back`].
    ///
    /// # Safety
    /// As for that function.
    #[inline(always)]
    unsafe fn back<S: Simd>(
        self,
        _simd: S,
        state: Self::State,
        columns: &<Self::Row as Row>::Columns<'_>,
        first: usize,
        states: &mut Self::Front,
        len: usize,
    ) {
        // SAFETY: forwarded to the caller.
        unsafe { one_by_one_back(self, state, columns, first, states, len) }
    }

    /// Adds a row that lies before those of `state`.
    #[inline(always)]
    fn add_before(self, state: Self::State, row: Self::Row) -> Self::State {
        self.add(state, row)
    }
}

/// A fold whose state has sums, and beside them the number of rows with a value. The other rows
/// leave the sums as they are. So the sums alone do where something else tells the number: a
/// frame of rows that all have a value has as many as rows, and the last rows of a stream have a
/// bit each.
pub trait Counted: WindowFold {
    type Sums: WindowFold<Row = Self::Row>;

    fn sums(self) -> Self::Sums;

    fn has_value(row: Self::Row) -> bool;

    /// Returns whether every row in `range` of `columns` has a value, using SIMD when dense.
    ///
    /// # Safety
    /// Every row in `range` of `columns` is readable.
    #[inline(always)]
    unsafe fn has_values_slice<S: Simd>(
        _simd: S,
        columns: &<Self::Row as Row>::Columns<'_>,
        range: Range<usize>,
    ) -> bool {
        range.fold(
            true,
            #[inline(always)]
            |all, position| {
                // SAFETY: forwarded to the caller.
                all & Self::has_value(unsafe { Self::Row::get(columns, position) })
            },
        )
    }

    /// A row with a value that leaves the sums as they are.
    fn nothing() -> Self::Row;

    /// The result of a frame of `count` rows with a value. `is_first`: it starts with its
    /// partition.
    fn finish_sums(self, sums: <Self::Sums as Fold>::Out, count: f64, is_first: bool) -> Self::Out;

    /// Writes the finished results for `sums` and frame `bounds` (`from`, `to`) of a partition
    /// starting at `partition_start`. `is_constant_count` is true when every frame in the slice
    /// has the same length `to[0] - from[0]`.
    #[inline(always)]
    fn finish_sums_slice<S: Simd>(
        self,
        _simd: S,
        sums: &[<Self::Sums as Fold>::Out],
        partition_start: usize,
        (from, to): (&[usize], &[usize]),
        _is_constant_count: bool,
        out: &mut [Self::Out],
    ) {
        for ((out, &sums), (&from, &to)) in out.iter_mut().zip(sums).zip(from.iter().zip(to)) {
            *out = self.finish_sums(sums, (to - from) as f64, from == partition_start);
        }
    }
}

/// What becomes of the results of a fold.
pub trait Results<T>: Send + Sync {
    /// Has `fill` write the results of the rows at `positions` to their `cells`. A first copy
    /// may lie in `buffer`.
    ///
    /// # Safety
    /// Every row of `order` has a cell for its result, and nothing else uses the cells of
    /// the rows at `positions`.
    unsafe fn write(
        &self,
        cells: Cells,
        order: Order,
        positions: Range<usize>,
        buffer: &mut Buffer,
        fill: impl FnMut(&mut [T]) -> KernelResult<()>,
    ) -> KernelResult<()>;

    /// The same for neighbours that have one result together: `results` has it for the rows up to
    /// each of the positions `ends`.
    ///
    /// # Safety
    /// As for [`Results::write`].
    unsafe fn write_runs(
        &self,
        cells: Cells,
        order: Order,
        positions: Range<usize>,
        buffer: &mut Buffer,
        ends: &[usize],
        results: &[T],
    ) -> KernelResult<()>;

    /// As [`Results::write`], separating the output write order (`write_order`) from the original
    /// row order (`fail_order`) used when recording cell failures.
    ///
    /// # Safety
    /// As for [`Results::write`].
    #[inline(always)]
    unsafe fn write_staged(
        &self,
        cells: Cells,
        write_order: Order,
        _fail_order: Order,
        positions: Range<usize>,
        buffer: &mut Buffer,
        fill: impl FnMut(&mut [T]) -> KernelResult<()>,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.write(cells, write_order, positions, buffer, fill) }
    }

    /// As [`Results::write_runs`], separating `write_order` from `fail_order`.
    ///
    /// # Safety
    /// As for [`Results::write_runs`].
    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    unsafe fn write_runs_staged(
        &self,
        cells: Cells,
        write_order: Order,
        _fail_order: Order,
        positions: Range<usize>,
        buffer: &mut Buffer,
        ends: &[usize],
        results: &[T],
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.write_runs(cells, write_order, positions, buffer, ends, results) }
    }

    /// The results that failed, if any may.
    fn failures(&mut self) -> Option<&mut Failures> {
        None
    }
}

/// Writes the results as they are.
pub struct Plain;

impl<T: Value> Results<T> for Plain {
    #[inline(always)]
    unsafe fn write(
        &self,
        cells: Cells,
        order: Order,
        positions: Range<usize>,
        buffer: &mut Buffer,
        fill: impl FnMut(&mut [T]) -> KernelResult<()>,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { cells.write_all(order, positions, buffer, fill) }
    }

    #[inline(always)]
    unsafe fn write_runs(
        &self,
        cells: Cells,
        order: Order,
        positions: Range<usize>,
        buffer: &mut Buffer,
        ends: &[usize],
        results: &[T],
    ) -> KernelResult<()> {
        let first = positions.start;
        // SAFETY: forwarded to the caller.
        unsafe {
            cells.write_all(
                order,
                positions,
                buffer,
                #[inline(always)]
                |out| {
                    repeat(results, ends, first, out);
                    Ok(())
                },
            )
        }
    }
}

/// An aggregate over the frames of a window.
pub struct Aggregate<F: WindowFold, R> {
    fold: F,
    frame: Frame,
    arguments: AcVec<Argument>,
    cells: Cells,
    results: R,
    /// For ranges of many rows.
    tree: Option<Tree<F>>,
    tier: Tier,
}

impl<F: WindowFold, R: Results<F::Out>> Aggregate<F, R> {
    /// The aggregate `fold` over `frame`.
    ///
    /// # Safety
    /// The function runs over `rows` alone. Each of them has a readable value of the type
    /// that `F` reads in each of `arguments`, a cell for its result in `cells`, and a timestamp
    /// when the frame counts time.
    pub unsafe fn new(
        fold: F,
        frame: Frame,
        arguments: AcVec<Argument>,
        cells: Cells,
        results: R,
        rows: &Rows,
        tier: Tier,
    ) -> KernelResult<Self> {
        let grows = frame.is_running() || frame.is_unexcluded_whole();
        let has_tree = !frame.is_statically_empty()
            && rows.partitions.has_gap(BLOCK)
            && if grows {
                rows.partitions.is_split()
            } else {
                frame.needs_tree((2 * BLOCK) as u64 + 1)
            };
        let tree = match has_tree {
            true => Some(Tree::new(fold, rows.len(), arguments.allocator())?),
            false => None,
        };
        Ok(Self { fold, frame, arguments, cells, results, tree, tier })
    }
}

/// The rows that an aggregate adds up, by position.
pub struct Source<'a, F: WindowFold> {
    pub(crate) fold: F,
    pub(crate) order: Order<'a>,
    /// For ranges of many rows.
    tree: Option<&'a Tree<F>>,
}

impl<F: WindowFold> Copy for Source<'_, F> {}

impl<F: WindowFold> Clone for Source<'_, F> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'a, F: WindowFold> Source<'a, F> {
    /// # Safety
    /// Every row of `order` has a readable value in the cells of each argument that is loaded for
    /// the source, of the type that `F` reads.
    pub unsafe fn new(fold: F, order: Order<'a>, tree: Option<&'a Tree<F>>) -> Self {
        Self { fold, order, tree }
    }

    /// Has `loaded` have the values at `positions`, sharing gathers through `cache` when provided.
    #[inline(always)]
    fn load_with(
        self,
        positions: &Range<usize>,
        loaded: &mut Loaded,
        cache: Option<&mut ArgCache>,
    ) -> KernelResult<()> {
        if loaded.has(positions) {
            return Ok(());
        }
        match cache {
            // SAFETY: `new` asked for readable values; caller detaches `loaded` at piece end.
            Some(cache) => unsafe { loaded.load_cached(self.order, positions.clone(), cache) },
            // SAFETY: `new` asked for readable values.
            None => unsafe { loaded.load(self.order, positions.clone()) },
        }
    }

    /// Has `loaded` have the values at `positions`.
    #[inline(always)]
    fn load(self, positions: &Range<usize>, loaded: &mut Loaded) -> KernelResult<()> {
        self.load_with(positions, loaded, None)
    }

    /// Adds the rows at `positions`, all of one partition, to `state`.
    #[inline(always)]
    fn add<S: Simd>(
        self,
        simd: S,
        mut state: F::State,
        positions: Range<usize>,
        loaded: &mut Loaded,
    ) -> KernelResult<F::State> {
        if positions.is_empty() {
            return Ok(state);
        }
        if positions.len() < 16 && loaded.has(&positions) {
            let columns = loaded.columns::<F::Row>()?;
            let base = loaded.positions.start;
            for pos in positions {
                // SAFETY: `loaded.has(&positions)` guarantees every row in `positions` is loaded.
                state = self
                    .fold
                    .add(state, unsafe { F::Row::get(&columns, pos - base) });
            }
            return Ok(state);
        }
        simd.call(AddRange { source: self, state, positions, loaded })
    }

    /// As [`Source::add`], without the tree.
    #[inline(always)]
    fn add_each<S: Simd>(
        self,
        simd: S,
        state: F::State,
        positions: Range<usize>,
        loaded: &mut Loaded,
    ) -> KernelResult<F::State> {
        if positions.is_empty() {
            return Ok(state);
        }
        simd.call(AddEach { source: self, state, positions, loaded })
    }

    /// Merges `right` (accumulated over `right_range`) into `left`, falling back to adding
    /// `right_range` rows in order when [`WindowFold::merges`] returns `false` (e.g.
    /// `Least::<false>`).
    #[inline(always)]
    fn merge_safe<S: Simd>(
        self,
        simd: S,
        left: F::State,
        right: F::State,
        right_range: Range<usize>,
        loaded: &mut Loaded,
    ) -> KernelResult<F::State> {
        if self.fold.merges(left, right) {
            Ok(self.fold.merge(left, right))
        } else {
            self.add_each(simd, left, right_range, loaded)
        }
    }
}

/// Out-of-line SIMD task for [`Source::add`] so every window scan shares one copy per fold.
struct AddRange<'a, F: WindowFold> {
    source: Source<'a, F>,
    state: F::State,
    positions: Range<usize>,
    loaded: &'a mut Loaded,
}

impl<F: WindowFold> SimdTask for AddRange<'_, F> {
    type Output = KernelResult<F::State>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<F::State> {
        let Self { source, mut state, positions, loaded } = self;
        let mut rest = positions.clone();
        if let Some(tree) = source.tree {
            let blocks = positions.start.div_ceil(BLOCK)..positions.end / BLOCK;
            if blocks.start < blocks.end {
                rest.start = blocks.end * BLOCK;
                let first = positions.start..blocks.start * BLOCK;
                state = source.add_each(simd, state, first, loaded)?;
                state = tree.add(
                    state,
                    blocks,
                    #[inline(always)]
                    |state, block| source.add_each(simd, state, block, loaded),
                )?;
            }
        }
        source.add_each(simd, state, rest, loaded)
    }
}

/// Out-of-line SIMD task for [`Source::add_each`] shared by [`AddRange`] and [`Prepare`].
struct AddEach<'a, F: WindowFold> {
    source: Source<'a, F>,
    state: F::State,
    positions: Range<usize>,
    loaded: &'a mut Loaded,
}

impl<F: WindowFold> SimdTask for AddEach<'_, F> {
    type Output = KernelResult<F::State>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<F::State> {
        let Self { source, mut state, positions, loaded } = self;
        for piece in pieces(positions) {
            source.load(&piece, loaded)?;
            let columns = loaded.part::<F::Row>(&piece)?;
            state = crate::kernel::agg::fold::add_rows_out_of_line(
                source.fold,
                simd,
                state,
                &columns,
                Sel::All(piece.len()),
            );
        }
        Ok(state)
    }
}

/// A way to compute the results of a task, for one partition after another.
pub trait Scan<F: WindowFold> {
    /// Whether it asks for the bounds of the frames.
    const HAS_BOUNDS: bool = false;

    /// Whether it asks for cached per-piece peer group bounds (`EXCLUDE GROUP` / `EXCLUDE TIES`).
    fn needs_peers(&self) -> bool {
        false
    }

    /// Writes the results of `run`, a partition's part of `piece`, whose frames have `bounds`.
    #[inline(always)]
    fn run<S: Simd>(
        &mut self,
        simd: S,
        piece: &Range<usize>,
        run: Run,
        bounds: (&[usize], &[usize]),
        out: &mut [F::Out],
    ) -> KernelResult<()> {
        self.run_cached(simd, piece, run, bounds, None, out)
    }

    /// As [`Scan::run`], optionally sharing argument gathers through `cache`.
    fn run_cached<S: Simd>(
        &mut self,
        simd: S,
        piece: &Range<usize>,
        run: Run,
        bounds: (&[usize], &[usize]),
        cache: Option<&mut ArgCache>,
        out: &mut [F::Out],
    ) -> KernelResult<()>;

    /// As [`Scan::run_cached`], also supplying per-piece peer bounds when [`Scan::needs_peers`]
    /// is true.
    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    fn run_with_peers<S: Simd>(
        &mut self,
        simd: S,
        piece: &Range<usize>,
        run: Run,
        bounds: (&[usize], &[usize]),
        _peers: Option<PeerBounds<'_>>,
        cache: Option<&mut ArgCache>,
        out: &mut [F::Out],
    ) -> KernelResult<()> {
        self.run_cached(simd, piece, run, bounds, cache, out)
    }

    /// Detaches any transient borrows into `ArgCache` at the end of a piece.
    fn end_piece(&mut self) {}
}

/// Frames from the first row of the partition to the current one.
struct Running<'a, F: WindowFold> {
    source: Source<'a, F>,
    /// The first position of the task.
    first: usize,
    loaded: Loaded,
    state: F::State,
    is_cached: bool,
}

impl<F: WindowFold> Scan<F> for Running<'_, F> {
    #[inline(always)]
    fn run_cached<S: Simd>(
        &mut self,
        simd: S,
        piece: &Range<usize>,
        run: Run,
        _bounds: (&[usize], &[usize]),
        cache: Option<&mut ArgCache>,
        out: &mut [F::Out],
    ) -> KernelResult<()> {
        let Self { source, first, loaded, state, is_cached } = self;
        if run.lo == run.start {
            *state = source.fold.empty();
        } else if run.lo == *first {
            *state = source.add(simd, source.fold.empty(), run.start..run.lo, loaded)?;
        }
        if !loaded.has(piece) {
            *is_cached = cache.is_some() && !matches!(source.order, Order::Same(_));
            source.load_with(piece, loaded, cache)?;
        }
        let columns = loaded.columns::<F::Row>()?;
        let first = run.lo - loaded.positions.start;
        // SAFETY: the piece is loaded, a value per row.
        *state = unsafe { source.fold.running(simd, *state, &columns, first, out) };
        Ok(())
    }

    fn end_piece(&mut self) {
        if self.is_cached {
            self.loaded.detach();
            self.is_cached = false;
        }
    }
}

/// Frames of the whole partition, whose rows have one result together.
struct Whole<'a, F: WindowFold> {
    source: Source<'a, F>,
    first: usize,
    /// The rows of the piece, and those of a long partition.
    near: Loaded,
    far: Loaded,
    /// By partition of the piece: the position after its last row there, and its result.
    ends: AcVec<usize>,
    results: AcVec<F::Out>,
}

impl<F: WindowFold> Whole<'_, F> {
    /// Finds the partitions of `piece` and their results.
    #[inline(always)]
    fn run<S: Simd>(
        &mut self,
        simd: S,
        rows: &Rows,
        piece: &Range<usize>,
        cache: &mut ArgCache,
    ) -> KernelResult<()> {
        let Self { source, first, near, far, ends, results } = self;
        // that of a partition that goes on
        let last = results.last().copied().unwrap_or_default();
        ends.clear();
        results.clear();
        let mut is_cached = false;
        let res = rows.partitions.for_each_run(
            piece.clone(),
            #[inline(always)]
            |run| {
                let mut result = last;
                if run.lo == run.start || run.lo == *first {
                    let partition = run.start..run.end;
                    if run.lo == piece.start {
                        // with the end of the last partition, unless that one is long
                        let end = rows.partitions.next(piece.end).min(rows.len());
                        let range = piece.start..end.min(piece.end + PIECE);
                        if range == *piece && !matches!(source.order, Order::Same(_)) {
                            is_cached = true;
                            source.load_with(&range, near, Some(cache))?;
                        } else {
                            source.load(&range, near)?;
                        }
                    }
                    let loaded = if near.has(&partition) {
                        &mut *near
                    } else {
                        &mut *far
                    };
                    let state = source.add(simd, source.fold.empty(), partition, loaded)?;
                    result = source.fold.finish(state);
                }
                ends.push(run.hi)?;
                Ok(results.push(result)?)
            },
        );
        if is_cached {
            near.detach();
        }
        res
    }
}

/// Frames of the whole partition with `EXCLUDE CURRENT ROW`, `EXCLUDE GROUP`, or `EXCLUDE TIES`.
struct Excluding<'a, F: WindowFold> {
    source: Source<'a, F>,
    exclusion: Exclusion,
    first: usize,
    loaded: Loaded,
    extra: Loaded,
    before: F::State,
    after: F::Front,
    is_cached: bool,
    /// Cross-piece peer-group cache when a peer group spans piece boundaries.
    cached_part: usize,
    cached_group_lo: usize,
    cached_left: F::State,
    cached_right: F::State,
    cached_group_out: F::Out,
}

impl<F: WindowFold> Scan<F> for Excluding<'_, F> {
    fn needs_peers(&self) -> bool {
        matches!(self.exclusion, Exclusion::Group | Exclusion::Ties)
    }

    #[inline(always)]
    fn run_cached<S: Simd>(
        &mut self,
        simd: S,
        piece: &Range<usize>,
        run: Run,
        bounds: (&[usize], &[usize]),
        cache: Option<&mut ArgCache>,
        out: &mut [F::Out],
    ) -> KernelResult<()> {
        self.run_with_peers(simd, piece, run, bounds, None, cache, out)
    }

    #[inline(always)]
    fn run_with_peers<S: Simd>(
        &mut self,
        simd: S,
        piece: &Range<usize>,
        run: Run,
        _bounds: (&[usize], &[usize]),
        peers: Option<PeerBounds<'_>>,
        cache: Option<&mut ArgCache>,
        out: &mut [F::Out],
    ) -> KernelResult<()> {
        let Self {
            source,
            exclusion,
            first,
            loaded,
            extra,
            before,
            after,
            is_cached,
            cached_part,
            cached_group_lo,
            cached_left,
            cached_right,
            cached_group_out,
        } = self;
        let fold = source.fold;
        if run.lo == run.start {
            *before = fold.empty();
            *cached_part = NONE;
        } else if run.lo == *first {
            *before = source.add(simd, fold.empty(), run.start..run.lo, extra)?;
        }
        let tail = source.add(simd, fold.empty(), run.hi..run.end, extra)?;
        if !loaded.has(piece) {
            *is_cached = cache.is_some() && !matches!(source.order, Order::Same(_));
            source.load_with(piece, loaded, cache)?;
        }
        let columns = loaded.columns::<F::Row>()?;
        let first_in_loaded = run.lo - loaded.positions.start;
        after.resize_to(out.len() + 1, fold.empty())?;
        after.set(out.len(), tail);
        // SAFETY: the piece is loaded, a value per row.
        unsafe { fold.back(simd, tail, &columns, first_in_loaded, after, out.len()) };

        match *exclusion {
            Exclusion::NoOthers | Exclusion::CurrentRow => {
                for (index, slot) in out.iter_mut().enumerate() {
                    let right = after.get(index + 1);
                    let merged = source.merge_safe(
                        simd,
                        *before,
                        right,
                        run.lo + index + 1..run.end,
                        extra,
                    )?;
                    *slot = fold.finish(merged);
                    // SAFETY: the piece is loaded, a value per row.
                    *before = fold.add(*before, unsafe {
                        F::Row::get(&columns, first_in_loaded + index)
                    });
                }
            }
            Exclusion::Group | Exclusion::Ties => {
                let (peer_lo, peer_hi) =
                    peers.expect("peer bounds required for EXCLUDE GROUP / TIES");
                let mut idx = 0;
                while idx < out.len() {
                    let p_lo = peer_lo[idx];
                    let p_hi = peer_hi[idx];
                    let group_end = p_hi.min(run.hi) - run.lo;
                    let (left, right, group_out) =
                        if *cached_part == run.start && *cached_group_lo == p_lo {
                            (
                                *cached_left,
                                *cached_right,
                                (*exclusion == Exclusion::Group).then_some(*cached_group_out),
                            )
                        } else {
                            let left = if p_lo == run.lo + idx {
                                *before
                            } else {
                                source.add(simd, fold.empty(), run.start..p_lo, extra)?
                            };
                            let right = if p_hi <= run.hi {
                                after.get(p_hi - run.lo)
                            } else {
                                source.add(simd, fold.empty(), p_hi..run.end, extra)?
                            };
                            let group_out = if *exclusion == Exclusion::Group {
                                let merged =
                                    source.merge_safe(simd, left, right, p_hi..run.end, extra)?;
                                Some(fold.finish(merged))
                            } else {
                                None
                            };
                            if p_hi > run.hi {
                                *cached_part = run.start;
                                *cached_group_lo = p_lo;
                                *cached_left = left;
                                *cached_right = right;
                                if let Some(res) = group_out {
                                    *cached_group_out = res;
                                }
                            }
                            (left, right, group_out)
                        };
                    if let Some(res) = group_out {
                        out[idx..group_end].fill(res);
                    } else {
                        // `Exclusion::Ties`: `[run.start, p_lo) + row[k] + [p_hi, run.end)`.
                        for (k, slot) in out[idx..group_end].iter_mut().enumerate() {
                            // SAFETY: the piece is loaded, a value per row.
                            let row = unsafe { F::Row::get(&columns, first_in_loaded + idx + k) };
                            let with_self = fold.add(left, row);
                            let merged =
                                source.merge_safe(simd, with_self, right, p_hi..run.end, extra)?;
                            *slot = fold.finish(merged);
                        }
                    }
                    for k in idx..group_end {
                        // SAFETY: the piece is loaded, a value per row.
                        *before = fold.add(*before, unsafe {
                            F::Row::get(&columns, first_in_loaded + k)
                        });
                    }
                    idx = group_end;
                }
            }
        }
        Ok(())
    }

    fn end_piece(&mut self) {
        if self.is_cached {
            self.loaded.detach();
            self.is_cached = false;
        }
    }
}

/// Extends `vec` to at least `len` elements filled with `empty` without closures (safe inside
/// `#[target_feature]` SIMD tasks).
#[inline(always)]
fn grow_states<T: Copy>(vec: &mut AcVec<T>, len: usize, empty: T) -> KernelResult<()> {
    if vec.len() < len {
        let extra = len - vec.len();
        vec.reserve(extra)?;
        for _ in 0..extra {
            vec.push(empty)?;
        }
    }
    Ok(())
}

/// Non-whole sliding frames with exclusions for folds that support [`WindowFold::HAS_UNDO`]
/// (`CountRows`, `Count<T>`, `DecimalSum<D, P>`), computed via O(N) undo/unmerge.
struct SlidingUndoExcluded<'a, F: WindowFold> {
    source: Source<'a, F>,
    exclusion: Exclusion,
    frame_slide: Slide<F>,
    hole_slide: Slide<F>,
    self_loaded: Loaded,
    is_self_cached: bool,
    h_lo: AcVec<usize>,
    h_hi: AcVec<usize>,
    frame_states: AcVec<F::State>,
    hole_states: AcVec<F::State>,
}

impl<'a, F: WindowFold> SlidingUndoExcluded<'a, F> {
    fn new(
        source: Source<'a, F>,
        exclusion: Exclusion,
        arguments: &AcVec<Argument>,
    ) -> KernelResult<Self> {
        let allocator = arguments.allocator();
        Ok(Self {
            source,
            exclusion,
            frame_slide: Slide::new_unrestricted(source.fold, arguments)?,
            hole_slide: Slide::new_unrestricted(source.fold, arguments)?,
            self_loaded: Loaded::new(arguments, allocator)?,
            is_self_cached: false,
            h_lo: AcVec::new_in(allocator.clone()),
            h_hi: AcVec::new_in(allocator.clone()),
            frame_states: AcVec::new_in(allocator.clone()),
            hole_states: AcVec::new_in(allocator.clone()),
        })
    }
}

impl<F: WindowFold> Scan<F> for SlidingUndoExcluded<'_, F> {
    const HAS_BOUNDS: bool = true;

    fn needs_peers(&self) -> bool {
        matches!(self.exclusion, Exclusion::Group | Exclusion::Ties)
    }

    #[inline(always)]
    fn run_cached<S: Simd>(
        &mut self,
        simd: S,
        piece: &Range<usize>,
        run: Run,
        bounds: (&[usize], &[usize]),
        cache: Option<&mut ArgCache>,
        out: &mut [F::Out],
    ) -> KernelResult<()> {
        self.run_with_peers(simd, piece, run, bounds, None, cache, out)
    }

    #[inline(always)]
    fn run_with_peers<S: Simd>(
        &mut self,
        simd: S,
        piece: &Range<usize>,
        run: Run,
        bounds: (&[usize], &[usize]),
        peers: Option<PeerBounds<'_>>,
        mut cache: Option<&mut ArgCache>,
        out: &mut [F::Out],
    ) -> KernelResult<()> {
        let len = out.len();
        if len == 0 {
            return Ok(());
        }
        let fold = self.source.fold;
        if run.lo == run.start {
            self.frame_slide.begin();
            self.hole_slide.begin();
        }
        grow_states(&mut self.frame_states, len, fold.empty())?;
        self.frame_slide.run_states_cached(
            simd,
            self.source,
            bounds,
            cache.as_deref_mut(),
            &mut self.frame_states[..len],
        )?;
        self.frame_slide.end_piece();

        let (from, to) = bounds;
        match self.exclusion {
            Exclusion::NoOthers => {
                for (slot, &s) in out.iter_mut().zip(&self.frame_states[..len]) {
                    *slot = fold.finish(s);
                }
            }
            Exclusion::CurrentRow => {
                if !self.self_loaded.has(piece) {
                    self.is_self_cached =
                        cache.is_some() && !matches!(self.source.order, Order::Same(_));
                    self.source.load_with(piece, &mut self.self_loaded, cache)?;
                }
                let columns = self.self_loaded.columns::<F::Row>()?;
                let first = run.lo - self.self_loaded.positions.start;
                for i in 0..len {
                    let pos = run.lo + i;
                    let s = if from[i] <= pos && pos < to[i] {
                        // SAFETY: `piece` is loaded, one value per row.
                        fold.undo(self.frame_states[i], unsafe {
                            F::Row::get(&columns, first + i)
                        })
                    } else {
                        self.frame_states[i]
                    };
                    out[i] = fold.finish(s);
                }
                if self.is_self_cached {
                    self.self_loaded.detach();
                    self.is_self_cached = false;
                }
            }
            Exclusion::Group | Exclusion::Ties => {
                if self.h_lo.len() < len {
                    self.h_lo.resize(len, 0)?;
                }
                if self.h_hi.len() < len {
                    self.h_hi.resize(len, 0)?;
                }
                grow_states(&mut self.hole_states, len, fold.empty())?;
                clamp_holes(
                    run.lo,
                    self.exclusion,
                    from,
                    to,
                    peers,
                    &mut self.h_lo[..len],
                    &mut self.h_hi[..len],
                );
                self.hole_slide.run_states_cached(
                    simd,
                    self.source,
                    (&self.h_lo[..len], &self.h_hi[..len]),
                    cache.as_deref_mut(),
                    &mut self.hole_states[..len],
                )?;
                self.hole_slide.end_piece();

                if self.exclusion == Exclusion::Group {
                    for i in 0..len {
                        out[i] =
                            fold.finish(fold.unmerge(self.frame_states[i], self.hole_states[i]));
                    }
                } else {
                    if !self.self_loaded.has(piece) {
                        self.is_self_cached =
                            cache.is_some() && !matches!(self.source.order, Order::Same(_));
                        self.source.load_with(piece, &mut self.self_loaded, cache)?;
                    }
                    let columns = self.self_loaded.columns::<F::Row>()?;
                    let first = run.lo - self.self_loaded.positions.start;
                    for i in 0..len {
                        let pos = run.lo + i;
                        let mut s = fold.unmerge(self.frame_states[i], self.hole_states[i]);
                        if from[i] <= pos && pos < to[i] {
                            // SAFETY: `piece` is loaded, one value per row.
                            s = fold.add(s, unsafe { F::Row::get(&columns, first + i) });
                        }
                        out[i] = fold.finish(s);
                    }
                    if self.is_self_cached {
                        self.self_loaded.detach();
                        self.is_self_cached = false;
                    }
                }
            }
        }
        Ok(())
    }

    fn end_piece(&mut self) {
        self.frame_slide.end_piece();
        self.hole_slide.end_piece();
        if self.is_self_cached {
            self.self_loaded.detach();
            self.is_self_cached = false;
        }
    }
}

/// Non-whole sliding frames with exclusions for folds without [`WindowFold::HAS_UNDO`]: evaluates
/// dual monotone sliding ranges `L = [from, h_lo)` and `R = [h_hi, to)` and merges them (adding
/// the current row between `L` and `R` for `EXCLUDE TIES`).
struct SlidingExcluded<'a, F: WindowFold> {
    source: Source<'a, F>,
    exclusion: Exclusion,
    left_slide: Slide<F>,
    right_slide: Slide<F>,
    self_loaded: Loaded,
    extra: Loaded,
    is_self_cached: bool,
    h_lo: AcVec<usize>,
    h_hi: AcVec<usize>,
    left_states: AcVec<F::State>,
    right_states: AcVec<F::State>,
}

impl<'a, F: WindowFold> SlidingExcluded<'a, F> {
    fn new(
        source: Source<'a, F>,
        exclusion: Exclusion,
        arguments: &AcVec<Argument>,
    ) -> KernelResult<Self> {
        let allocator = arguments.allocator();
        Ok(Self {
            source,
            exclusion,
            left_slide: Slide::new_unrestricted(source.fold, arguments)?,
            right_slide: Slide::new_unrestricted(source.fold, arguments)?,
            self_loaded: Loaded::new(arguments, allocator)?,
            extra: Loaded::new(arguments, allocator)?,
            is_self_cached: false,
            h_lo: AcVec::new_in(allocator.clone()),
            h_hi: AcVec::new_in(allocator.clone()),
            left_states: AcVec::new_in(allocator.clone()),
            right_states: AcVec::new_in(allocator.clone()),
        })
    }
}

impl<F: WindowFold> Scan<F> for SlidingExcluded<'_, F> {
    const HAS_BOUNDS: bool = true;

    fn needs_peers(&self) -> bool {
        matches!(self.exclusion, Exclusion::Group | Exclusion::Ties)
    }

    #[inline(always)]
    fn run_cached<S: Simd>(
        &mut self,
        simd: S,
        piece: &Range<usize>,
        run: Run,
        bounds: (&[usize], &[usize]),
        cache: Option<&mut ArgCache>,
        out: &mut [F::Out],
    ) -> KernelResult<()> {
        self.run_with_peers(simd, piece, run, bounds, None, cache, out)
    }

    #[inline(always)]
    fn run_with_peers<S: Simd>(
        &mut self,
        simd: S,
        piece: &Range<usize>,
        run: Run,
        bounds: (&[usize], &[usize]),
        peers: Option<PeerBounds<'_>>,
        mut cache: Option<&mut ArgCache>,
        out: &mut [F::Out],
    ) -> KernelResult<()> {
        let len = out.len();
        if len == 0 {
            return Ok(());
        }
        let fold = self.source.fold;
        if run.lo == run.start {
            self.left_slide.begin();
            self.right_slide.begin();
        }
        if self.h_lo.len() < len {
            self.h_lo.resize(len, 0)?;
        }
        if self.h_hi.len() < len {
            self.h_hi.resize(len, 0)?;
        }
        grow_states(&mut self.left_states, len, fold.empty())?;
        grow_states(&mut self.right_states, len, fold.empty())?;
        let (from, to) = bounds;
        clamp_holes(
            run.lo,
            self.exclusion,
            from,
            to,
            peers,
            &mut self.h_lo[..len],
            &mut self.h_hi[..len],
        );
        self.left_slide.run_states_cached(
            simd,
            self.source,
            (from, &self.h_lo[..len]),
            cache.as_deref_mut(),
            &mut self.left_states[..len],
        )?;
        self.left_slide.end_piece();

        self.right_slide.run_states_cached(
            simd,
            self.source,
            (&self.h_hi[..len], to),
            cache.as_deref_mut(),
            &mut self.right_states[..len],
        )?;
        self.right_slide.end_piece();

        if self.exclusion == Exclusion::Ties {
            if !self.self_loaded.has(piece) {
                self.is_self_cached =
                    cache.is_some() && !matches!(self.source.order, Order::Same(_));
                self.source.load_with(piece, &mut self.self_loaded, cache)?;
            }
            let columns = self.self_loaded.columns::<F::Row>()?;
            let first = run.lo - self.self_loaded.positions.start;
            for i in 0..len {
                let pos = run.lo + i;
                let mut s = self.left_states[i];
                if from[i] <= pos && pos < to[i] {
                    // SAFETY: `piece` is loaded, one value per row.
                    s = fold.add(s, unsafe { F::Row::get(&columns, first + i) });
                }
                let merged = self.source.merge_safe(
                    simd,
                    s,
                    self.right_states[i],
                    self.h_hi[i]..to[i],
                    &mut self.extra,
                )?;
                out[i] = if from[i] == run.start {
                    fold.finish(merged)
                } else {
                    fold.finish_later(merged)
                };
            }
            if self.is_self_cached {
                self.self_loaded.detach();
                self.is_self_cached = false;
            }
        } else {
            for i in 0..len {
                let merged = self.source.merge_safe(
                    simd,
                    self.left_states[i],
                    self.right_states[i],
                    self.h_hi[i]..to[i],
                    &mut self.extra,
                )?;
                out[i] = if from[i] == run.start {
                    fold.finish(merged)
                } else {
                    fold.finish_later(merged)
                };
            }
        }
        Ok(())
    }

    fn end_piece(&mut self) {
        self.left_slide.end_piece();
        self.right_slide.end_piece();
        if self.is_self_cached {
            self.self_loaded.detach();
            self.is_self_cached = false;
        }
    }
}

/// A [`Scan`] that goes on with the rows of a stream of one partition, as they come.
pub trait Follow<F: WindowFold>: Scan<F> {
    /// There are `rows` rows now. `columns` has the values of the arguments from
    /// [`Follow::first`] on.
    fn follow(&mut self, columns: &[Cells], rows: usize) -> KernelResult<()>;

    /// The first position that the frames of later rows read.
    fn first(&self) -> usize;

    /// Ends the rows, for others from position 0 on.
    fn clear(&mut self);
}

/// Any other frames.
pub struct Sliding<'a, F: WindowFold> {
    source: Source<'a, F>,
    slide: Slide<F>,
}

impl<F: WindowFold> Sliding<'_, F> {
    /// The scan of a stream, whose rows have `arguments` that [come](Follow::follow) later.
    pub fn of_stream(fold: F, frame: Frame, arguments: &AcVec<Argument>) -> KernelResult<Self> {
        let order = Order::Same(0);
        Ok(Self {
            source: Source { fold, order, tree: None },
            slide: Slide::new(fold, frame, arguments)?,
        })
    }
}

impl<F: WindowFold> Follow<F> for Sliding<'_, F> {
    fn follow(&mut self, columns: &[Cells], rows: usize) -> KernelResult<()> {
        self.source.order = Order::Same(rows);
        self.slide.set_columns(columns)
    }

    fn first(&self) -> usize {
        self.slide.first()
    }

    fn clear(&mut self) {
        self.slide.clear();
    }
}

impl<F: WindowFold> Scan<F> for Sliding<'_, F> {
    const HAS_BOUNDS: bool = true;

    #[inline(always)]
    fn run_cached<S: Simd>(
        &mut self,
        simd: S,
        _piece: &Range<usize>,
        run: Run,
        bounds: (&[usize], &[usize]),
        cache: Option<&mut ArgCache>,
        out: &mut [F::Out],
    ) -> KernelResult<()> {
        if run.lo == run.start {
            self.slide.begin();
        }
        self.slide
            .run_cached(simd, self.source, run.start, bounds, cache, out)
    }

    fn end_piece(&mut self) {
        self.slide.end_piece();
    }
}

/// Frames that slide, by their sums alone where all rows have a value, see [`Counted`]. A piece
/// with another row, or with long frames, has [`Sliding`] go on from there.
pub struct SlidingSums<'a, F: Counted> {
    sliding: Sliding<'a, F>,
    source: Source<'a, F::Sums>,
    slide: Slide<F::Sums>,
    /// By row of a piece.
    sums: AcVec<<F::Sums as Fold>::Out>,
    /// Rows that all have a value.
    tested: Range<usize>,
}

impl<F: Counted> SlidingSums<'_, F> {
    /// As [`Sliding::of_stream`].
    pub fn of_stream(fold: F, frame: Frame, arguments: &AcVec<Argument>) -> KernelResult<Self> {
        Sliding::of_stream(fold, frame, arguments)?.with_sums(frame, arguments)
    }

    /// Whether all rows of frames with `bounds` are loaded and have a value.
    #[inline(always)]
    fn has_values<S: Simd>(
        &mut self,
        simd: S,
        (from, to): (&[usize], &[usize]),
        cache: Option<&mut ArgCache>,
    ) -> KernelResult<bool> {
        let Self { source, slide, tested, .. } = self;
        if !slide.load_short_cached(*source, from, to, cache)? {
            return Ok(false);
        }
        let (first, last) = (from[0], to[to.len() - 1]);
        if !tested.contains(&first) {
            *tested = first..first;
        }
        let columns = slide.joining.columns::<F::Row>()?;
        let start = slide.joining.positions.start;
        while tested.end < last {
            // the first NULL ends the test: one that finds many costs next to nothing
            let end = last.min(tested.end + 64);
            // SAFETY: the rows of the frames are loaded, a value per row.
            let has_values =
                unsafe { F::has_values_slice(simd, &columns, tested.end - start..end - start) };
            if !has_values {
                return Ok(false);
            }
            tested.end = end;
        }
        Ok(true)
    }
}

impl<'a, F: Counted> Sliding<'a, F> {
    fn with_sums(
        self,
        frame: Frame,
        arguments: &AcVec<Argument>,
    ) -> KernelResult<SlidingSums<'a, F>> {
        let Source { fold, order, .. } = self.source;
        let sums = fold.sums();
        Ok(SlidingSums {
            sliding: self,
            source: Source { fold: sums, order, tree: None },
            slide: Slide::new(sums, frame, arguments)?,
            sums: AcVec::new_in(arguments.allocator().clone()),
            tested: 0..0,
        })
    }
}

impl<F: Counted> Follow<F> for SlidingSums<'_, F> {
    fn follow(&mut self, columns: &[Cells], rows: usize) -> KernelResult<()> {
        self.source.order = Order::Same(rows);
        self.slide.set_columns(columns)?;
        self.sliding.follow(columns, rows)
    }

    fn first(&self) -> usize {
        // the other one starts over
        if self.slide.after == 0 {
            self.sliding.first()
        } else {
            self.slide.first()
        }
    }

    fn clear(&mut self) {
        self.slide.clear();
        self.sliding.clear();
        self.tested = 0..0;
    }
}

impl<F: Counted> Scan<F> for SlidingSums<'_, F> {
    const HAS_BOUNDS: bool = true;

    #[inline(always)]
    fn run_cached<S: Simd>(
        &mut self,
        simd: S,
        piece: &Range<usize>,
        run: Run,
        bounds: (&[usize], &[usize]),
        mut cache: Option<&mut ArgCache>,
        out: &mut [F::Out],
    ) -> KernelResult<()> {
        if run.lo == run.start {
            self.slide.begin();
        }
        if !self.has_values(simd, bounds, cache.as_deref_mut())? {
            self.slide.begin();
            return self
                .sliding
                .run_cached(simd, piece, run, bounds, cache, out);
        }
        self.sliding.slide.begin();
        let Self { sliding, source, slide, sums, .. } = self;
        if sums.len() < out.len() {
            sums.resize_with(out.len(), Default::default)?;
        }
        let sums = &mut sums[..out.len()];
        slide.run_cached(simd, *source, run.start, bounds, cache, sums)?;
        let is_constant_count = !slide.is_uneven
            && !out.is_empty()
            && bounds.0[out.len() - 1] - bounds.0[0] == out.len() - 1
            && bounds.1[out.len() - 1] - bounds.1[0] == out.len() - 1;
        sliding.source.fold.finish_sums_slice(
            simd,
            sums,
            run.start,
            bounds,
            is_constant_count,
            out,
        );
        Ok(())
    }

    fn end_piece(&mut self) {
        self.slide.end_piece();
        self.sliding.end_piece();
    }
}

/// The aggregates of frames that slide over the rows of a partition, see the [module](self).
pub struct Slide<F: WindowFold> {
    /// Whether the frame starts at the first row of its partition (`UNBOUNDED PRECEDING`), so
    /// no row ever leaves it.
    is_open: bool,
    /// Whether bounds may rise by more than one row at a time.
    pub(crate) is_uneven: bool,
    /// By first row: the aggregate of the rows from there to where the back starts.
    front: F::Front,
    /// The first position of the front, or of the frame that `state` has the rows of.
    start: usize,
    /// The position after the last with a state in the front, or 0 before the first frame of
    /// a partition.
    pub(crate) after: usize,
    /// The aggregate of the back, or of the frame.
    state: F::State,
    /// The position after the last row that `state` has.
    end: usize,
    leaving: Loaded,
    pub(crate) joining: Loaded,
    is_joining_cached: bool,
}

impl<F: WindowFold> Slide<F> {
    pub fn new(fold: F, frame: Frame, arguments: &AcVec<Argument>) -> KernelResult<Self> {
        let allocator = arguments.allocator();
        Ok(Self {
            is_open: frame.lo.is_unbounded_preceding() && frame.exclusion == Exclusion::NoOthers,
            is_uneven: frame.mode != FrameMode::Rows,
            front: F::Front::new_in(allocator.clone()),
            start: 0,
            after: 0,
            state: fold.empty(),
            end: 0,
            leaving: Loaded::new(arguments, allocator)?,
            joining: Loaded::new(arguments, allocator)?,
            is_joining_cached: false,
        })
    }

    /// Creates a `Slide` without open-frame or even-step assumptions (for clamped exclusion
    /// sub-ranges whose bounds can jump unevenly).
    fn new_unrestricted(fold: F, arguments: &AcVec<Argument>) -> KernelResult<Self> {
        let allocator = arguments.allocator();
        Ok(Self {
            is_open: false,
            is_uneven: true,
            front: F::Front::new_in(allocator.clone()),
            start: 0,
            after: 0,
            state: fold.empty(),
            end: 0,
            leaving: Loaded::new(arguments, allocator)?,
            joining: Loaded::new(arguments, allocator)?,
            is_joining_cached: false,
        })
    }

    pub(crate) fn end_piece(&mut self) {
        if self.is_joining_cached {
            self.joining.detach();
            self.is_joining_cached = false;
        }
    }

    /// Starts a partition.
    pub fn begin(&mut self) {
        self.after = 0;
    }

    /// Starts with position 0 again.
    pub fn clear(&mut self) {
        (self.start, self.after, self.end) = (0, 0, 0);
    }

    /// Has the arguments take the values of `columns` from now on, which are the same from
    /// [`Slide::first`] on.
    pub fn set_columns(&mut self, columns: &[Cells]) -> KernelResult<()> {
        self.leaving.set_columns(columns)?;
        self.joining.set_columns(columns)
    }

    /// The first position that the next frames read.
    pub fn first(&self) -> usize {
        self.start.min(self.end)
    }

    /// Writes the results of the frames that have `bounds`, the next ones of the partition that
    /// starts at `start`, sharing gathers of `joining` through `cache` when provided.
    #[inline(always)]
    pub(crate) fn run_cached<S: Simd>(
        &mut self,
        simd: S,
        source: Source<F>,
        start: usize,
        bounds: (&[usize], &[usize]),
        cache: Option<&mut ArgCache>,
        out: &mut [F::Out],
    ) -> KernelResult<()> {
        simd.call(RunSlide { slide: self, source, start, bounds, cache, out })
    }

    #[inline(always)]
    fn run_cached_inner<S: Simd>(
        &mut self,
        simd: S,
        source: Source<F>,
        start: usize,
        bounds: (&[usize], &[usize]),
        cache: Option<&mut ArgCache>,
        out: &mut [F::Out],
    ) -> KernelResult<()> {
        if const { F::HAS_UNDO } {
            self.undo_into::<S, OutSink, true>(simd, source, Some(start), bounds, cache, out)
        } else if self.is_open {
            self.undo_into::<S, OutSink, false>(simd, source, Some(start), bounds, cache, out)
        } else {
            self.stack_into::<S, OutSink>(simd, source, Some(start), bounds, cache, out)
        }
    }

    /// Loads the rows of all of the frames `from..to` when they are few, sharing gathers through
    /// `cache` when provided.
    #[inline(always)]
    pub(crate) fn load_short_cached(
        &mut self,
        source: Source<F>,
        from: &[usize],
        to: &[usize],
        cache: Option<&mut ArgCache>,
    ) -> KernelResult<bool> {
        let (Some(&first), Some(&last)) = (from.first(), to.last()) else {
            return Ok(false);
        };
        // rows that left the first frame are still to be undone
        let first = if self.after == 0 {
            first
        } else {
            first.min(self.start)
        };
        let is_short = last - first <= SPAN;
        if is_short && !self.joining.has(&(first..last)) {
            self.is_joining_cached = cache.is_some() && !matches!(source.order, Order::Same(_));
            source.load_with(&(first..last), &mut self.joining, cache)?;
        }
        Ok(is_short)
    }

    /// Whether each of `bounds` is one more than the one before it.
    #[inline(always)]
    fn is_steady(&self, bounds: &[usize]) -> bool {
        let (Some(&first), Some(&last)) = (bounds.first(), bounds.last()) else {
            return false;
        };
        last - first == bounds.len() - 1
            && (!self.is_uneven
                || bounds.iter().zip(&bounds[1..]).fold(
                    true,
                    #[inline(always)]
                    |is_steady, (before, bound)| is_steady & (bound - before == 1),
                ))
    }

    /// As [`Slide::run`], by the two stacks, writing into `Sink::Item` (`F::Out` via [`OutSink`]
    /// or raw `F::State` via [`StateSink`]) with shared `is_steady` SIMD acceleration.
    #[inline(always)]
    fn stack_into<S: Simd, K: SlideSink<F>>(
        &mut self,
        simd: S,
        source: Source<F>,
        start: Option<usize>,
        (from, to): (&[usize], &[usize]),
        cache: Option<&mut ArgCache>,
        out: &mut [K::Item],
    ) -> KernelResult<()> {
        let fold = source.fold;
        self.load_short_cached(source, from, to, cache)?;
        let last = to[to.len() - 1];
        let mut done = 0;
        while done < out.len() {
            if from[done] >= self.after || to[done] > self.end + SPAN {
                self.turn(simd, source, from[done]..to[done])?;
            }
            if !self.joining.has(&(self.end..to[done])) {
                let next = self.end..last.min(self.end + SPAN);
                source.load(&next, &mut self.joining)?;
            }
            let columns = self.joining.columns::<F::Row>()?;
            let loaded = self.joining.positions.clone();
            // the frames with a state in the front, if they are steady
            let steady = done..out.len().min(done + self.after - from[done]);
            let is_past_start = start.is_none_or(|s| from[done] > s);
            let is_steady = steady.len() > 1
                && is_past_start
                && to[done] >= loaded.start
                && to[steady.end - 1] <= loaded.end
                && self.is_steady(&from[steady.clone()])
                && self.is_steady(&to[steady.clone()]);
            let next = done..if is_steady { done + 1 } else { out.len() };
            let frames = from[next.clone()].iter().zip(&to[next.clone()]);
            let frames = frames.zip(&mut out[next]);
            let (mut state, mut end) = (self.state, self.end);
            for ((&from, &to), out) in frames {
                if from >= self.after || to > loaded.end {
                    break;
                }
                while end < to {
                    // SAFETY: the rows up to `to` are loaded, a value per row.
                    state = fold.add(state, unsafe { F::Row::get(&columns, end - loaded.start) });
                    end += 1;
                }
                let result = fold.merge(self.front.get(from - self.start), state);
                if start == Some(from) {
                    K::write_first(fold, result, out);
                } else {
                    K::write_later(fold, result, out);
                }
                done += 1;
            }
            if is_steady {
                let out = &mut out[done..steady.end];
                let front_start = from[steady.start] + 1 - self.start;
                let first = end - loaded.start;
                // SAFETY: as above, for all frames.
                state = unsafe {
                    K::write_sliding(
                        fold,
                        simd,
                        state,
                        &columns,
                        first,
                        &self.front,
                        front_start,
                        out,
                    )
                };
                end += out.len();
                done = steady.end;
            }
            (self.state, self.end) = (state, end);
        }
        Ok(())
    }

    /// Makes the first rows of `frame` the front, and the others a part of its last state.
    #[inline(always)]
    fn turn<S: Simd>(
        &mut self,
        simd: S,
        source: Source<F>,
        frame: Range<usize>,
    ) -> KernelResult<()> {
        let fold = source.fold;
        let front = frame.start..frame.end.min(frame.start + PIECE);
        let between = front.end..frame.end;
        let mut state = fold.empty();
        if !between.is_empty() {
            state = source.add(simd, state, between, &mut self.leaving)?;
        }
        let loaded = if self.joining.has(&front) {
            &self.joining
        } else {
            source.load(&front, &mut self.leaving)?;
            &self.leaving
        };
        let columns = loaded.columns::<F::Row>()?;
        let first = front.start - loaded.positions.start;
        self.front.resize_to(front.len() + 1, fold.empty())?;
        self.front.set(front.len(), state);
        // SAFETY: the front is loaded, a value per row.
        unsafe { fold.back(simd, state, &columns, first, &mut self.front, front.len()) };
        (self.start, self.after) = (front.start, front.end + 1);
        (self.state, self.end) = (fold.empty(), frame.end);
        Ok(())
    }

    /// As [`Slide::run`], by adding what joins and (when `DOES_UNDO`) undoing what leaves via
    /// the monomorphized [`WindowFold::undo`] trait method, writing into `Sink::Item` with shared
    /// `is_steady` SIMD acceleration.
    #[inline(always)]
    fn undo_into<S: Simd, K: SlideSink<F>, const DOES_UNDO: bool>(
        &mut self,
        simd: S,
        source: Source<F>,
        partition: Option<usize>,
        (from, to): (&[usize], &[usize]),
        cache: Option<&mut ArgCache>,
        out: &mut [K::Item],
    ) -> KernelResult<()> {
        let fold = source.fold;
        let is_short = self.load_short_cached(source, from, to, cache)?;
        let (last_from, last_to) = (from[from.len() - 1], to[to.len() - 1]);
        // the first frame that has left the first row of the partition
        let later = match partition {
            Some(partition) if last_from == partition => out.len(),
            Some(partition) => from.partition_point(|&from| from == partition),
            None => 0,
        };
        let mut done = 0;
        while done < out.len() {
            let (next_from, next_to) = (from[done], to[done]);
            let is_far = next_to > self.end + SPAN
                || next_from > self.start + SPAN
                || (DOES_UNDO && next_from > self.end);
            if self.after == 0 || is_far {
                let (state, first) = match self.after != 0 && next_from == self.start {
                    // the state already has the rows before
                    true => (self.state, self.end),
                    false => (fold.empty(), next_from),
                };
                self.state = source.add(simd, state, first..next_to, &mut self.leaving)?;
                (self.start, self.end, self.after) = (next_from, next_to, usize::MAX);
            }
            if !self.joining.has(&(self.end..next_to)) {
                let next = self.end..last_to.min(self.end + SPAN);
                source.load(&next, &mut self.joining)?;
            }
            if DOES_UNDO && !is_short && !self.leaving.has(&(self.start..next_from)) {
                let next = self.start..last_from.min(self.start + SPAN);
                source.load(&next, &mut self.leaving)?;
            }
            let leaving = if is_short {
                &self.joining
            } else {
                &self.leaving
            };
            let (old, new) = (
                leaving.columns::<F::Row>()?,
                self.joining.columns::<F::Row>()?,
            );
            let (leaving, joining) = (leaving.positions.clone(), self.joining.positions.clone());
            let (mut state, mut start, mut end) = (self.state, self.start, self.end);
            let is_steady = DOES_UNDO
                && out.len() - done > 1
                && done >= later
                && next_from >= leaving.start
                && last_from <= leaving.end
                && next_to >= joining.start
                && last_to <= joining.end
                && self.is_steady(&from[done..])
                && self.is_steady(&to[done..]);
            let next = done..match done < later {
                true => later,
                false if is_steady => done + 1,
                false => out.len(),
            };
            let frames = from[next.clone()].iter().zip(&to[next.clone()]);
            let frames = frames.zip(&mut out[next]);
            for ((&from, &to), out) in frames {
                if (DOES_UNDO && from > leaving.end) || to > joining.end {
                    break;
                }
                while end < to {
                    // SAFETY: the rows up to `to` are loaded, a value per row.
                    state = fold.add(state, unsafe { F::Row::get(&new, end - joining.start) });
                    end += 1;
                }
                if DOES_UNDO {
                    while start < from {
                        // SAFETY: as above, for the rows from the start of the frame on.
                        let row = unsafe { F::Row::get(&old, start - leaving.start) };
                        state = fold.undo(state, row);
                        start += 1;
                    }
                }
                K::write_first(fold, state, out);
                done += 1;
            }
            if is_steady {
                let len = out.len() - done;
                // SAFETY: `leaving.start <= next_from == start`, `last_from <= leaving.end`,
                // `joining.start <= next_to == end`, `last_to <= joining.end`, and `is_steady`
                // guarantees `start + len == last_from` and `end + len == last_to`.
                state = unsafe {
                    K::write_undo_steady(
                        fold,
                        simd,
                        state,
                        &old,
                        start - leaving.start,
                        &new,
                        end - joining.start,
                        &mut out[done..],
                    )
                };
                start += len;
                end += len;
                done = out.len();
            }
            (self.state, self.start, self.end) = (state, start, end);
        }
        Ok(())
    }

    /// Computes raw [`Fold::State`] values for each monotone range `(from[i], to[i])` into
    /// `out`, used by [`SlidingUndoExcluded`] and [`SlidingExcluded`].
    #[inline(always)]
    fn run_states_cached<S: Simd>(
        &mut self,
        simd: S,
        source: Source<F>,
        bounds: (&[usize], &[usize]),
        cache: Option<&mut ArgCache>,
        out: &mut [F::State],
    ) -> KernelResult<()> {
        if out.is_empty() {
            return Ok(());
        }
        if const { F::HAS_UNDO } {
            self.undo_into::<S, StateSink, true>(simd, source, None, bounds, cache, out)
        } else {
            self.stack_into::<S, StateSink>(simd, source, None, bounds, cache, out)
        }
    }
}

/// Output sink unifying finished outputs (`F::Out`) and raw states (`F::State`, used by `EXCLUDE`
/// frames) across [`Slide::stack_into`] and [`Slide::undo_into`].
trait SlideSink<F: WindowFold> {
    type Item;

    fn write_first(fold: F, state: F::State, slot: &mut Self::Item);
    fn write_later(fold: F, state: F::State, slot: &mut Self::Item);

    #[allow(clippy::too_many_arguments)]
    unsafe fn write_sliding<S: Simd>(
        fold: F,
        simd: S,
        state: F::State,
        columns: &<F::Row as Row>::Columns<'_>,
        first: usize,
        front: &F::Front,
        front_start: usize,
        out: &mut [Self::Item],
    ) -> F::State;

    #[allow(clippy::too_many_arguments)]
    unsafe fn write_undo_steady<S: Simd>(
        fold: F,
        simd: S,
        state: F::State,
        leaving: &<F::Row as Row>::Columns<'_>,
        leave_first: usize,
        joining: &<F::Row as Row>::Columns<'_>,
        join_first: usize,
        out: &mut [Self::Item],
    ) -> F::State;
}

struct OutSink;

impl<F: WindowFold> SlideSink<F> for OutSink {
    type Item = F::Out;

    #[inline(always)]
    fn write_first(fold: F, state: F::State, slot: &mut F::Out) {
        *slot = fold.finish(state);
    }

    #[inline(always)]
    fn write_later(fold: F, state: F::State, slot: &mut F::Out) {
        *slot = fold.finish_later(state);
    }

    #[inline(always)]
    unsafe fn write_sliding<S: Simd>(
        fold: F,
        simd: S,
        state: F::State,
        columns: &<F::Row as Row>::Columns<'_>,
        first: usize,
        front: &F::Front,
        front_start: usize,
        out: &mut [F::Out],
    ) -> F::State {
        // SAFETY: forwarded to the caller.
        unsafe { fold.sliding(simd, state, columns, first, front, front_start, out) }
    }

    #[inline(always)]
    unsafe fn write_undo_steady<S: Simd>(
        fold: F,
        simd: S,
        state: F::State,
        leaving: &<F::Row as Row>::Columns<'_>,
        leave_first: usize,
        joining: &<F::Row as Row>::Columns<'_>,
        join_first: usize,
        out: &mut [F::Out],
    ) -> F::State {
        // SAFETY: forwarded to the caller.
        unsafe { fold.undo_steady(simd, state, leaving, leave_first, joining, join_first, out) }
    }
}

struct StateSink;

impl<F: WindowFold> SlideSink<F> for StateSink {
    type Item = F::State;

    #[inline(always)]
    fn write_first(_fold: F, state: F::State, slot: &mut F::State) {
        *slot = state;
    }

    #[inline(always)]
    fn write_later(_fold: F, state: F::State, slot: &mut F::State) {
        *slot = state;
    }

    #[inline(always)]
    unsafe fn write_sliding<S: Simd>(
        fold: F,
        simd: S,
        state: F::State,
        columns: &<F::Row as Row>::Columns<'_>,
        first: usize,
        front: &F::Front,
        front_start: usize,
        out: &mut [F::State],
    ) -> F::State {
        // SAFETY: forwarded to the caller.
        unsafe { fold.sliding_states(simd, state, columns, first, front, front_start, out) }
    }

    #[inline(always)]
    unsafe fn write_undo_steady<S: Simd>(
        fold: F,
        simd: S,
        state: F::State,
        leaving: &<F::Row as Row>::Columns<'_>,
        leave_first: usize,
        joining: &<F::Row as Row>::Columns<'_>,
        join_first: usize,
        out: &mut [F::State],
    ) -> F::State {
        // SAFETY: forwarded to the caller.
        unsafe {
            fold.undo_steady_states(simd, state, leaving, leave_first, joining, join_first, out)
        }
    }
}

/// Out-of-line SIMD task for [`Slide::run_cached`] so `Sliding`, `SlidingSums`, `SingleBatch`,
/// and `SharedScan` share one compiled sliding kernel per fold `F`.
struct RunSlide<'a, F: WindowFold> {
    slide: &'a mut Slide<F>,
    source: Source<'a, F>,
    start: usize,
    bounds: (&'a [usize], &'a [usize]),
    cache: Option<&'a mut ArgCache>,
    out: &'a mut [F::Out],
}

impl<F: WindowFold> SimdTask for RunSlide<'_, F> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        self.slide.run_cached_inner(
            simd,
            self.source,
            self.start,
            self.bounds,
            self.cache,
            self.out,
        )
    }
}

/// Sums a task up for the [`Tree`], compiled for the CPU's SIMD tier.
struct Prepare<'a, F: WindowFold> {
    source: Source<'a, F>,
    tree: &'a Tree<F>,
    loaded: Loaded,
    task: usize,
}

impl<F: WindowFold> SimdTask for Prepare<'_, F> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self { source, tree, mut loaded, task } = self;
        // SAFETY: `Function::prepare` runs once per task.
        unsafe {
            tree.build(
                task,
                source.order.len(),
                #[inline(always)]
                |block| source.add_each(simd, source.fold.empty(), block, &mut loaded),
            )
        }
    }
}

/// Writes the results of a piece, compiled for the CPU's SIMD tier.
struct Next<'a, F: WindowFold, P> {
    rows: &'a Rows<'a>,
    scan: &'a mut P,
    piece: &'a Range<usize>,
    bounds: (&'a [usize], &'a [usize]),
    peers: Option<PeerBounds<'a>>,
    cache: &'a mut ArgCache,
    out: &'a mut [F::Out],
}

impl<F: WindowFold, P: Scan<F>> SimdTask for Next<'_, F, P> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self {
            rows,
            scan,
            piece,
            bounds: (from, to),
            peers,
            cache,
            out,
        } = self;
        for run in rows.partitions.runs(piece.clone()) {
            let at = run.lo - piece.start..run.hi - piece.start;
            let bounds = match P::HAS_BOUNDS {
                true => (&from[at.clone()], &to[at.clone()]),
                false => (from, to),
            };
            let run_peers = peers.map(|(p_lo, p_hi)| (&p_lo[at.clone()], &p_hi[at.clone()]));
            scan.run_with_peers(
                simd,
                piece,
                run,
                bounds,
                run_peers,
                Some(&mut *cache),
                &mut out[at],
            )?;
        }
        Ok(())
    }
}

impl<F: WindowFold, R: Results<F::Out>> Aggregate<F, R> {
    fn loaded(&self) -> KernelResult<Loaded> {
        Loaded::new(&self.arguments, self.arguments.allocator())
    }

    fn source<'a>(&'a self, rows: &Rows<'a>) -> Source<'a, F> {
        // SAFETY: `new` asked for the arguments.
        unsafe { Source::new(self.fold, rows.order, self.tree.as_ref()) }
    }

    /// What writes the results of one piece after another by `scan`.
    fn pass<'a, P: Scan<F> + 'a>(&'a self, rows: &'a Rows<'a>, mut scan: P) -> Pass<'a> {
        let mut buffer = Buffer::new(self.arguments.allocator().clone());
        Box::new(move |piece, frames| {
            // SAFETY: `new` asked for readable sort/timestamp values.
            let (bounds, peers, cache) = unsafe {
                frames.of_full(
                    P::HAS_BOUNDS.then_some(self.frame),
                    scan.needs_peers(),
                    piece,
                )
            }?;
            let (scan, buffer) = (&mut scan, &mut buffer);
            // SAFETY: `Aggregate::new` asked for a cell per result, and a position is in one task.
            let res = unsafe {
                self.results.write_staged(
                    self.cells,
                    rows.output_order(),
                    rows.order,
                    piece.clone(),
                    buffer,
                    |out| {
                        dispatch(
                            self.tier,
                            Next { rows, scan, piece, bounds, peers, cache, out },
                        )
                    },
                )
            };
            scan.end_piece();
            res
        })
    }
}

/// The next piece of a task with frames of whole partitions.
struct NextWhole<'a, 'b, F: WindowFold> {
    rows: &'a Rows<'a>,
    whole: &'a mut Whole<'b, F>,
    piece: &'a Range<usize>,
    cache: &'a mut ArgCache,
}

impl<F: WindowFold> SimdTask for NextWhole<'_, '_, F> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self { rows, whole, piece, cache } = self;
        whole.run(simd, rows, piece, cache)
    }
}

impl<F: WindowFold, R: Results<F::Out>> Function for Aggregate<F, R> {
    fn is_prepared(&self) -> bool {
        self.tree.is_some()
    }

    fn prepare(&self, rows: &Rows, task: usize) -> KernelResult<()> {
        let Some(tree) = &self.tree else {
            return Ok(());
        };
        // SAFETY: `new` asked for the arguments.
        let source = unsafe { Source::new(self.fold, rows.order, None) };
        let loaded = self.loaded()?;
        dispatch(self.tier, Prepare { source, tree, loaded, task })
    }

    fn link(&mut self, _rows: &Rows) -> KernelResult<()> {
        self.tree.as_mut().map_or(Ok(()), Tree::link)
    }

    fn evaluate<'a>(&'a self, rows: &'a Rows<'a>, task: usize) -> KernelResult<Option<Pass<'a>>> {
        let (fold, frame, source) = (self.fold, self.frame, self.source(rows));
        let first = task_positions(task, rows.len()).start;
        let loaded = self.loaded()?;
        Ok(Some(if frame.is_running() {
            let state = fold.empty();
            self.pass(
                rows,
                Running { source, first, loaded, state, is_cached: false },
            )
        } else if !frame.is_whole() {
            if frame.exclusion == Exclusion::NoOthers {
                let slide = Slide::new(fold, frame, &self.arguments)?;
                self.pass(rows, Sliding { source, slide })
            } else if const { F::HAS_UNDO } {
                let scan = SlidingUndoExcluded::new(source, frame.exclusion, &self.arguments)?;
                self.pass(rows, scan)
            } else {
                let scan = SlidingExcluded::new(source, frame.exclusion, &self.arguments)?;
                self.pass(rows, scan)
            }
        } else if frame.exclusion != Exclusion::NoOthers {
            let after = F::Front::new_in(self.arguments.allocator().clone());
            let before = fold.empty();
            let extra = self.loaded()?;
            self.pass(
                rows,
                Excluding {
                    source,
                    exclusion: frame.exclusion,
                    first,
                    loaded,
                    extra,
                    before,
                    after,
                    is_cached: false,
                    cached_part: NONE,
                    cached_group_lo: 0,
                    cached_left: fold.empty(),
                    cached_right: fold.empty(),
                    cached_group_out: Default::default(),
                },
            )
        } else {
            let allocator = self.arguments.allocator();
            let mut whole = Whole {
                source,
                first,
                near: loaded,
                far: self.loaded()?,
                ends: AcVec::new_in(allocator.clone()),
                results: AcVec::new_in(allocator.clone()),
            };
            let mut buffer = Buffer::new(allocator.clone());
            Box::new(move |piece, frames| {
                // SAFETY: `frame` is `None`, so no timestamps are read.
                let (_, cache) = unsafe { frames.of_with_args(None, piece) }?;
                let (whole, buffer) = (&mut whole, &mut buffer);
                dispatch(self.tier, NextWhole { rows, whole, piece, cache })?;
                // SAFETY: `Aggregate::new` asked for a cell per result, and a position is in one task.
                unsafe {
                    self.results.write_runs_staged(
                        self.cells,
                        rows.output_order(),
                        rows.order,
                        piece.clone(),
                        buffer,
                        &whole.ends,
                        &whole.results,
                    )
                }
            })
        }))
    }

    fn failures(&mut self) -> Option<&mut Failures> {
        self.results.failures()
    }
}

/// An aggregate that takes frames that slide by their sums, see [`Counted`].
pub struct AggregateOfSums<F: Counted, R>(pub Aggregate<F, R>);

impl<F: Counted, R: Results<F::Out>> Function for AggregateOfSums<F, R> {
    fn is_prepared(&self) -> bool {
        self.0.is_prepared()
    }

    fn prepare(&self, rows: &Rows, task: usize) -> KernelResult<()> {
        self.0.prepare(rows, task)
    }

    fn link(&mut self, rows: &Rows) -> KernelResult<()> {
        self.0.link(rows)
    }

    fn evaluate<'a>(&'a self, rows: &'a Rows<'a>, task: usize) -> KernelResult<Option<Pass<'a>>> {
        let Aggregate { fold, frame, arguments, .. } = &self.0;
        if frame.is_running() || frame.is_whole() || frame.exclusion != Exclusion::NoOthers {
            return self.0.evaluate(rows, task);
        }
        let (source, slide) = (self.0.source(rows), Slide::new(*fold, *frame, arguments)?);
        let scan = Sliding { source, slide }.with_sums(*frame, arguments)?;
        Ok(Some(self.0.pass(rows, scan)))
    }

    fn failures(&mut self) -> Option<&mut Failures> {
        self.0.failures()
    }
}
