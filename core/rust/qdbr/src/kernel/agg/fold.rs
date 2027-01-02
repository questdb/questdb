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

//! Aggregates whose state has a fixed size and whose update takes one row at a
//! time: a family says how a state takes a row, and [`FoldKernel`] runs it over
//! batches.
//!
//! # Which loops there are
//!
//! Nanoseconds per row with and without each instance, on an Apple M4 Pro with one thread:
//!
//! ```text
//! rows of one group, a block without a test for NULL first
//!   sum(DOUBLE)     without NULL  0.17 -> 0.09    1 of 16 NULL  0.17 -> 0.24
//!   ksum(DOUBLE)    without NULL  0.35 -> 0.19    1 of 16 NULL  0.35 -> 0.49
//! neighbours of one group in registers: 16 rows each, 100 groups
//!   sum(DOUBLE)  5.42 -> 0.51    sum(LONG)  1.61 -> 0.48    variance  8.80 -> 1.85
//! random groups, 100: arguments with a value per row and no selection
//!   sum(LONG)    0.65 -> 0.54    max(DOUBLE)  0.60 -> 0.51    count  0.48 -> 0.43
//! random groups: states loaded ahead
//!                100,000         200,000       1 million       5 million
//!   sum(LONG)    1.36 -> 1.24    1.46 -> 1.34  4.33 -> 1.64    8.00 -> 3.88
//!   avg(DOUBLE)  1.35 -> 1.23    1.47 -> 1.37  2.30 -> 1.76    5.56 -> 3.58
//!   variance     1.95 -> 1.71    2.26 -> 1.87  4.60 -> 3.40    7.26 -> 4.93
//!   count        1.03 -> 1.05    1.07 -> 1.15  1.19 -> 1.39    2.79 -> 2.83
//!   max(DOUBLE)  1.08 -> 1.04    1.08 -> 1.13  1.18 -> 1.38    3.52 -> 2.93
//! ```
//!
//! Runs of 4 rows take 1.2 to 2.0 ns per row as SIMD loops, and 0.7 to 1.0 row by row, so
//! that is how they go up to [`SHORT_RUN`]. States of 8 bytes gain from being loaded ahead
//! only when no cache holds them: see [`Fold::IS_LIGHT`].
//!
//! The conflict detection of AVX-512 brings nothing for random groups: by the estimate of
//! `llvm-mca` a grouped `sum(LONG)` of eight rows with it, a gather and two scatters takes
//! 2.3 (Ice Lake) to 3.1 (Skylake) cycles per row, and 2.0 row by row.

use crate::allocator::AcVec;
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::ranges::OverRanges;
use crate::kernel::agg::{Aggregate, Finish, SharedState, SharedStates, State, States, Tally};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::vector::{OwnedVector, Sel, Value, Vector};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::BATCH_ROWS;
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::ops::Range;
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::Simd as Lanes;

/// A family over fixed types. States and rows pass by value, so a loop keeps
/// them in registers.
pub trait Fold: Copy + Send + Sync + 'static {
    /// The bytes a group keeps, a plain or packed struct of numbers.
    type State: Copy;
    /// The values the family reads of a row: a value, or a tuple of them.
    type Row: Row;
    type Out: Value;

    /// Whether [`Fold::add_run`] is faster than adding row by row.
    const HAS_RUNS: bool = false;
    /// Whether adding a row takes so little that the CPU by itself loads the states of enough
    /// rows ahead, as long as they are in one of its caches.
    const IS_LIGHT: bool = size_of::<Self::State>() <= 8;
    /// Whether a state is made of the sum of [integers](Fold::integer) and their number.
    const SUMS_INTEGERS: bool = false;
    /// Whether an integer sum wraps modulo 2^64 (so 64-bit tally needs only a no-NULL check,
    /// not a range check).
    const WRAPS_INTEGERS: bool = false;
    /// Whether a state depends only on the count of non-NULL rows (so 7..=64 group tally reuses
    /// the shared group histogram without a per-row loop).
    const COUNTS_ONLY: bool = false;
    /// Whether a state is made of the sum of finite `f64` values and their number.
    const SUMS_FLOATS: bool = false;
    /// Whether [`Fold::add_to_present`] skips per-row NULL checks when a batch has no NULLs.
    const HAS_NO_NULL_UPDATE: bool = false;
    /// Whether the fold accepts compact 64-bit decimal vectors, see [`Vector::is_compact`].
    const TAKES_COMPACT: bool = false;

    fn empty(self) -> Self::State;

    fn add(self, state: Self::State, row: Self::Row) -> Self::State;

    /// Returns whether no element of `rows` is NULL (for [`Fold::HAS_NO_NULL_UPDATE`]), compiled
    /// for the CPU's SIMD tier.
    #[inline(always)]
    fn has_no_nulls<S: Simd>(_simd: S, _rows: &[Self::Row]) -> bool {
        false
    }

    /// Returns whether a single scalar row is NULL.
    #[inline(always)]
    fn is_null_row(_row: Self::Row) -> bool {
        false
    }

    /// Adds a guaranteed non-NULL row to `state` in memory.
    #[inline(always)]
    fn add_to_present(self, state: State, row: Self::Row) {
        self.add_to(state, row);
    }

    /// What a row adds to the sum of a family that [sums integers](Fold::SUMS_INTEGERS), and
    /// `i64::MIN` for one that the family leaves out.
    #[inline(always)]
    fn integer(_row: Self::Row) -> i64 {
        i64::MIN
    }

    /// The state of `count` rows, at least one, whose [integers](Fold::integer) have the sum
    /// `sum`.
    #[inline(always)]
    fn of_sum(self, _sum: i64, _count: i64) -> Self::State {
        self.empty()
    }

    /// What a row adds to the sum of a family that [sums floats](Fold::SUMS_FLOATS).
    #[inline(always)]
    fn float_value(_row: Self::Row) -> f64 {
        f64::NAN
    }

    /// The state of `count` finite rows, at least one, whose floats have the sum `sum`.
    #[inline(always)]
    fn of_float_sum(self, _sum: f64, _count: i64) -> Self::State {
        self.empty()
    }

    /// Whether a floating-point sum state holds a finite accumulated sum.
    #[inline(always)]
    fn is_finite_float_state(_state: Self::State) -> bool {
        true
    }

    /// Returns whether `rows` can be summed in 8-way interleaved tally accumulators (no NULLs,
    /// and within overflow-safe bounds for exact integer sums or finite for floats).
    #[inline(always)]
    fn fits_tally<S: Simd>(simd: S, rows: &[Self::Row]) -> bool {
        if Self::COUNTS_ONLY {
            return size_of::<Self::Row>() == 0 || Self::has_no_nulls(simd, rows);
        }
        if Self::SUMS_INTEGERS {
            if size_of::<Self::Row>() <= 4 || Self::WRAPS_INTEGERS {
                return Self::has_no_nulls(simd, rows);
            }
            return fits_tally_integers(rows, Self::integer);
        }
        if Self::SUMS_FLOATS {
            return is_finite_tally_floats(rows, Self::float_value);
        }
        false
    }

    /// Adds a row to the state of its group in memory. The next row of the group waits for what
    /// this one stores, so a family with a wide state exchanges as few of its words as it can.
    #[inline(always)]
    fn add_to(self, state: State, row: Self::Row) {
        let held = state.read();
        if self.reads(held) {
            state.write(self.add(held, row));
        }
    }

    /// Adds a dense run of rows, compiled for the CPU's SIMD tier.
    #[inline(always)]
    fn add_run<S: Simd>(self, _simd: S, state: Self::State, rows: &[Self::Row]) -> Self::State {
        rows.iter().fold(state, |state, &row| self.add(state, row))
    }

    /// Adds every row of `sel`, compiled for the CPU's SIMD tier.
    #[inline(always)]
    fn add_rows<S: Simd>(
        self,
        simd: S,
        mut state: Self::State,
        columns: &<Self::Row as Row>::Columns<'_>,
        sel: Sel,
    ) -> Self::State {
        let (columns, sel) = &neighbours::<Self::Row>(columns, sel);
        if !Self::HAS_RUNS {
            if let Some(value) = Self::Row::shared(columns) {
                for _ in 0..sel.len() {
                    state = self.add(state, value);
                }
                return state;
            }
            if is_held::<Self::Row>(columns, *sel) {
                if Self::Row::is_dense(columns) {
                    // SAFETY: every column is dense and holds every row of `sel`.
                    sel.for_each(|row| {
                        state = self.add(state, unsafe { Self::Row::get(columns, row) });
                    });
                    return state;
                }
                // SAFETY: every column holds every row of `sel`.
                sel.for_each(|row| {
                    state = self.add(state, unsafe { Self::Row::load(columns, row) });
                });
                return state;
            }
            sel.for_each(|row| state = self.add(state, Self::Row::at(columns, row)));
            return state;
        }
        if let (Sel::All(_), Some(rows)) = (sel, Self::Row::dense(columns)) {
            return self.add_run(simd, state, rows);
        }
        let mut run = [const { MaybeUninit::uninit() }; RUN];
        for from in (0..sel.len()).step_by(RUN) {
            let count = (sel.len() - from).min(RUN);
            let rows = gather(
                columns,
                *sel,
                from,
                run.get_mut(..count).unwrap_or_default(),
            );
            state = self.add_run(simd, state, rows);
        }
        state
    }

    fn merge(self, into: Self::State, from: Self::State) -> Self::State;

    fn finish(self, state: Self::State) -> Self::Out;

    /// See [`Aggregate::reads`].
    #[inline(always)]
    fn reads(self, _state: Self::State) -> bool {
        true
    }

    /// Adds each row of `sel` from a compact 64-bit decimal vector to its state.
    fn update_compact(
        self,
        _tier: Tier,
        _args: &[Vector],
        _sel: Sel,
        _states: States,
    ) -> KernelResult<()> {
        Err(KernelError::invalid("aggregate takes no compact decimals"))
    }

    /// Adds every row of `sel` from a compact 64-bit decimal vector to one state.
    fn update_all_compact(
        self,
        _tier: Tier,
        _args: &[Vector],
        _sel: Sel,
        _state: State,
    ) -> KernelResult<()> {
        Err(KernelError::invalid("aggregate takes no compact decimals"))
    }

    /// Adds the rows of each range from a compact 64-bit decimal vector to its state.
    fn add_each_compact(
        self,
        _tier: Tier,
        _args: &[Vector],
        _rows: usize,
        _ranges: &[Range<usize>],
        _states: States,
    ) -> KernelResult<()> {
        Err(KernelError::invalid("aggregate takes no compact decimals"))
    }

    /// Adds the rows of rising ranges from a compact 64-bit decimal vector to their states.
    fn add_rising_compact(
        self,
        _tier: Tier,
        _args: &[Vector],
        _rows: usize,
        _ranges: &[Range<usize>],
        _states: States,
        _front: &mut AcVec<u64>,
    ) -> KernelResult<()> {
        Err(KernelError::invalid("aggregate takes no compact decimals"))
    }

    /// Tallies up to [`TALLY_SLOTS`] groups from a compact 64-bit decimal vector.
    fn tally_compact(
        self,
        _tier: Tier,
        _args: &[Vector],
        _group_bytes: &[u8],
        _counts: &[u32],
        _states: States,
    ) -> KernelResult<bool> {
        Ok(false)
    }
}

/// Maximum number of groups handled by 8-way interleaved tally accumulators.
pub const TALLY_SLOTS: usize = 64;
const TALLY_LANES: usize = 8;
/// Integers in `[-TALLY_LIMIT, TALLY_LIMIT)` sum across up to [`BATCH_ROWS`] rows without overflow.
const TALLY_LIMIT: i64 = 1 << (i64::BITS - 2 - BATCH_ROWS.ilog2());

/// Checks with SIMD whether up to [`BATCH_ROWS`] integer values have no NULL and fit in
/// `[-TALLY_LIMIT, TALLY_LIMIT)`.
#[inline(always)]
pub(super) fn fits_i64_simd(values: &[i64]) -> bool {
    let limit = Lanes::<i64, 8>::splat(TALLY_LIMIT);
    let (chunks, tail) = values.as_chunks::<8>();
    let mut bits = Lanes::<u64, 8>::splat(0);
    for chunk in chunks {
        bits |= (Lanes::from_array(*chunk) + limit).cast::<u64>();
    }
    let mut acc = bits.reduce_or();
    for &v in tail {
        acc |= v.wrapping_add(TALLY_LIMIT) as u64;
    }
    acc < (2 * TALLY_LIMIT as u64)
}

/// Checks with SIMD whether all `f64` values are finite (neither NaN nor +/-Inf).
#[inline(always)]
pub(super) fn is_finite_f64_simd(values: &[f64]) -> bool {
    let zero = Lanes::<f64, 8>::splat(0.0);
    let mut acc = zero;
    let (chunks, tail) = values.as_chunks::<8>();
    for chunk in chunks {
        acc += Lanes::from_array(*chunk) * zero;
    }
    if acc.reduce_sum().is_nan() {
        return false;
    }
    tail.iter().all(|v| v.is_finite())
}

#[inline(always)]
fn fits_tally_integers<R: Copy>(values: &[R], to_int: fn(R) -> i64) -> bool {
    let limit = Lanes::<i64, 8>::splat(TALLY_LIMIT);
    let (chunks, tail) = values.as_chunks::<8>();
    let mut bits = Lanes::<u64, 8>::splat(0);
    for chunk in chunks {
        let v = Lanes::from_array(chunk.map(to_int));
        bits |= (v + limit).cast::<u64>();
    }
    let mut acc = bits.reduce_or();
    for &v in tail {
        acc |= to_int(v).wrapping_add(TALLY_LIMIT) as u64;
    }
    acc < (2 * TALLY_LIMIT as u64)
}

#[inline(always)]
fn is_finite_tally_floats<R: Copy>(values: &[R], to_f64: fn(R) -> f64) -> bool {
    let zero = Lanes::<f64, 8>::splat(0.0);
    let mut acc = zero;
    let (chunks, tail) = values.as_chunks::<8>();
    for chunk in chunks {
        let v = Lanes::from_array(chunk.map(to_f64));
        acc += v * zero;
    }
    if acc.reduce_sum().is_nan() {
        return false;
    }
    tail.iter().all(|&v| to_f64(v).is_finite())
}

/// The rows a run copies when they are not one after another in memory.
pub const RUN: usize = 256;

/// The rows that make a run of a group worth the setup of a SIMD loop.
pub(super) const SHORT_RUN: usize = 8;

/// The columns and the selection of the rows alone when `sel` lists neighbours, as it does for
/// a batch in the order of its groups.
#[inline(always)]
pub fn neighbours<'a, 'b, R: Row>(
    columns: &R::Columns<'a>,
    sel: Sel<'b>,
) -> (R::Columns<'a>, Sel<'b>) {
    if let Sel::Rows(rows @ &[first, .., last]) = sel {
        let from = first as usize;
        if let Some(to) = (last as usize).checked_add(1) {
            if to > from
                && to - from == rows.len()
                && rows
                    .iter()
                    .enumerate()
                    .all(|(index, &row)| row as usize == from + index)
            {
                return (R::part(columns, from, to), Sel::All(to - from));
            }
        }
    }
    (*columns, sel)
}

/// Calls `f` with the values of the rows of `sel`, up to [`RUN`] of them at a time.
#[inline(always)]
pub fn each_run<R: Row>(
    columns: &R::Columns<'_>,
    sel: Sel,
    mut f: impl FnMut(&[R]) -> KernelResult<()>,
) -> KernelResult<()> {
    let (columns, sel) = &neighbours::<R>(columns, sel);
    if let (Sel::All(rows), Some(values)) = (sel, R::dense(columns)) {
        let values = values.get(..*rows).unwrap_or_default();
        for chunk in values.chunks(RUN) {
            f(chunk)?;
        }
        return Ok(());
    }
    let mut run = [const { MaybeUninit::uninit() }; RUN];
    for from in (0..sel.len()).step_by(RUN) {
        let count = (sel.len() - from).min(RUN);
        let run = run.get_mut(..count).unwrap_or_default();
        f(gather(columns, *sel, from, run))?;
    }
    Ok(())
}

/// Whether every row of `sel` lies within `R::rows(columns)`.
#[inline(always)]
pub fn is_held<R: Row>(columns: &R::Columns<'_>, sel: Sel) -> bool {
    let end = match sel {
        Sel::All(rows) => rows,
        Sel::Rows(rows) => rows
            .iter()
            .copied()
            .max()
            .map_or(0, |last| last as usize + 1),
    };
    end <= R::rows(columns)
}

/// Copies the values of the rows of `sel` from the place `from` on into `run`, and returns them.
///
/// It checks all rows at once and copies values that the columns have row by row without a
/// product for the address, so that a row takes a load of its index, one of its value and a
/// store.
#[inline(always)]
pub fn gather<'a, R: Row>(
    columns: &R::Columns<'_>,
    sel: Sel,
    from: usize,
    run: &'a mut [MaybeUninit<R>],
) -> &'a [R] {
    if let Some(value) = R::shared(columns) {
        run.fill(MaybeUninit::new(value));
        // SAFETY: every value is written.
        return unsafe { run.assume_init_ref() };
    }
    let end = match sel {
        Sel::All(_) => from + run.len(),
        Sel::Rows(rows) => {
            let slice = rows
                .get(from..from + run.len())
                .unwrap_or_else(|| rows.get(from..).unwrap_or_default());
            slice
                .iter()
                .copied()
                .max()
                .map_or(0, |last| last as usize + 1)
        }
    };
    let is_held = end <= R::rows(columns);
    match is_held && R::is_dense(columns) {
        // SAFETY: the columns are dense and have all of these rows.
        true => copy_rows(run, sel, from, |row| unsafe { R::get(columns, row) }),
        false => copy_rows(run, sel, from, |row| match is_held {
            // SAFETY: the columns have all of these rows.
            true => unsafe { R::load(columns, row) },
            false => R::at(columns, row),
        }),
    }
}

#[inline(always)]
fn copy_rows<'a, R: Copy>(
    run: &'a mut [MaybeUninit<R>],
    sel: Sel,
    from: usize,
    value_of: impl Fn(usize) -> R,
) -> &'a [R] {
    let mut count = run.len();
    match sel {
        Sel::All(_) => {
            for (value, row) in run.iter_mut().zip(from..) {
                value.write(value_of(row));
            }
        }
        Sel::Rows(rows) => {
            let rows = rows.get(from..).unwrap_or_default();
            count = count.min(rows.len());
            for (value, &row) in run.iter_mut().zip(rows) {
                value.write(value_of(row as usize));
            }
        }
    }
    // SAFETY: the loop wrote as many values.
    unsafe { run.get_unchecked(..count).assume_init_ref() }
}

/// The values an aggregate reads of one row.
pub trait Row: Copy + Default + 'static {
    type Columns<'a>: Copy;

    /// The arguments of a batch of `sel`, checked.
    fn columns<'a>(args: &'a [Vector], sel: Sel) -> KernelResult<Self::Columns<'a>>;

    fn at(columns: &Self::Columns<'_>, row: usize) -> Self;

    /// The values as one slice, for a single argument with a value per row.
    fn dense<'a>(_columns: &Self::Columns<'a>) -> Option<&'a [Self]> {
        None
    }

    /// The values of every row, when no argument has a value per row.
    fn shared(columns: &Self::Columns<'_>) -> Option<Self>;

    /// The columns of the rows from `from` to `to` of a batch of all rows.
    fn part<'a>(columns: &Self::Columns<'a>, from: usize, to: usize) -> Self::Columns<'a>;

    /// The number of rows from the first on that every argument has a value for.
    fn rows(columns: &Self::Columns<'_>) -> usize;

    /// The values of `row`.
    ///
    /// # Safety
    /// The row is below [`Row::rows`].
    unsafe fn load(columns: &Self::Columns<'_>, row: usize) -> Self;

    /// Whether every argument has a value per row.
    fn is_dense(columns: &Self::Columns<'_>) -> bool;

    /// The values of `row`.
    ///
    /// # Safety
    /// The columns are [dense](Row::is_dense), and the row is below [`Row::rows`].
    unsafe fn get(columns: &Self::Columns<'_>, row: usize) -> Self;
}

/// An argument: a value per row, or one that every row shares.
#[derive(Copy, Clone)]
pub struct Column<'a, T> {
    ptr: *const T,
    /// 1, or 0 for a value that every row shares.
    step: usize,
    /// The rows the column has values for.
    rows: usize,
    lifetime: PhantomData<&'a [T]>,
}

impl<'a, T: Value> Column<'a, T> {
    pub fn of(vector: &'a Vector, sel: Sel) -> KernelResult<Self> {
        let values = vector.values::<T>()?;
        let is_shared = vector.is_scalar() && !values.is_empty();
        let rows = match sel {
            Sel::All(rows) if is_shared || rows <= values.len() => rows,
            Sel::All(rows) => {
                return Err(KernelError::invalid(format!(
                    "an argument of {} rows in a batch of {rows}",
                    values.len()
                )))
            }
            Sel::Rows(_) if is_shared => usize::MAX,
            Sel::Rows(_) => values.len(),
        };
        Ok(Self {
            ptr: values.as_ptr(),
            step: !is_shared as usize,
            rows,
            lifetime: PhantomData,
        })
    }

    /// The value of `row`; a row past the batch, which no selection holds, reads
    /// the default.
    #[inline(always)]
    pub fn at(&self, row: usize) -> T {
        if row < self.rows {
            // SAFETY: the column has the row.
            unsafe { self.load(row) }
        } else {
            T::default()
        }
    }

    /// The value of `row`.
    ///
    /// # Safety
    /// The row is one of the `rows` the column has values for.
    #[inline(always)]
    pub unsafe fn load(&self, row: usize) -> T {
        // SAFETY: `of` checked that the vector has a value for each row below
        // `rows`, or one value, which `step` 0 reads.
        unsafe { *self.ptr.add(row * self.step) }
    }

    /// The rows from the first on that the column has values for.
    pub fn rows(&self) -> usize {
        self.rows
    }

    pub fn dense(&self) -> Option<&'a [T]> {
        // SAFETY: as for `at`.
        (self.step == 1).then(|| unsafe { std::slice::from_raw_parts(self.ptr, self.rows) })
    }

    /// The value that every row shares.
    pub fn shared(&self) -> Option<T> {
        // SAFETY: a column without a value per row has one.
        (self.step == 0).then(|| unsafe { *self.ptr })
    }

    /// The column of the rows from `from` to `to`, as far as it has them.
    #[inline(always)]
    pub fn part(&self, from: usize, to: usize) -> Self {
        let to = to.min(self.rows);
        let from = from.min(to);
        Self {
            // SAFETY: the column has a value for the row, or ends there.
            ptr: unsafe { self.ptr.add(from * self.step) },
            rows: to - from,
            ..*self
        }
    }

    pub fn is_dense(&self) -> bool {
        self.step == 1
    }

    /// The value of `row`.
    ///
    /// # Safety
    /// The column is dense and has a value for the row.
    #[inline(always)]
    pub unsafe fn get(&self, row: usize) -> T {
        debug_assert!(self.step == 1 && row < self.rows);
        // SAFETY: forwarded to the caller.
        unsafe { *self.ptr.add(row) }
    }
}

/// The argument at `index`.
pub fn argument(args: &[Vector], index: usize) -> KernelResult<&Vector> {
    args.get(index)
        .ok_or_else(|| KernelError::invalid(format!("an aggregate has no argument {index}")))
}

impl Row for () {
    type Columns<'a> = ();

    fn columns<'a>(_args: &'a [Vector], _sel: Sel) -> KernelResult<Self::Columns<'a>> {
        Ok(())
    }

    #[inline(always)]
    fn at(_columns: &(), _row: usize) -> Self {}

    fn shared(_columns: &()) -> Option<Self> {
        Some(())
    }

    #[inline(always)]
    fn part<'a>(_columns: &(), _from: usize, _to: usize) -> Self::Columns<'a> {}

    fn rows(_columns: &()) -> usize {
        usize::MAX
    }

    #[inline(always)]
    unsafe fn load(_columns: &(), _row: usize) -> Self {}

    fn is_dense(_columns: &()) -> bool {
        true
    }

    #[inline(always)]
    unsafe fn get(_columns: &(), _row: usize) -> Self {}
}

impl<T: Value> Row for T {
    type Columns<'a> = Column<'a, T>;

    fn columns<'a>(args: &'a [Vector], sel: Sel) -> KernelResult<Self::Columns<'a>> {
        Column::of(argument(args, 0)?, sel)
    }

    #[inline(always)]
    fn at(columns: &Self::Columns<'_>, row: usize) -> Self {
        columns.at(row)
    }

    fn dense<'a>(columns: &Self::Columns<'a>) -> Option<&'a [Self]> {
        columns.dense()
    }

    fn shared(columns: &Self::Columns<'_>) -> Option<Self> {
        columns.shared()
    }

    #[inline(always)]
    fn part<'a>(columns: &Self::Columns<'a>, from: usize, to: usize) -> Self::Columns<'a> {
        columns.part(from, to)
    }

    fn rows(columns: &Self::Columns<'_>) -> usize {
        columns.rows()
    }

    #[inline(always)]
    unsafe fn load(columns: &Self::Columns<'_>, row: usize) -> Self {
        // SAFETY: forwarded to the caller.
        unsafe { columns.load(row) }
    }

    fn is_dense(columns: &Self::Columns<'_>) -> bool {
        columns.is_dense()
    }

    #[inline(always)]
    unsafe fn get(columns: &Self::Columns<'_>, row: usize) -> Self {
        // SAFETY: forwarded to the caller.
        unsafe { columns.get(row) }
    }
}

macro_rules! row_of {
    ($($value:ident $at:tt),+) => {
        impl<$($value: Value),+> Row for ($($value,)+) {
            type Columns<'a> = ($(Column<'a, $value>,)+);

            fn columns<'a>(args: &'a [Vector], sel: Sel) -> KernelResult<Self::Columns<'a>> {
                Ok(($(Column::of(argument(args, $at)?, sel)?,)+))
            }

            #[inline(always)]
            fn at(columns: &Self::Columns<'_>, row: usize) -> Self {
                ($(columns.$at.at(row),)+)
            }

            fn shared(columns: &Self::Columns<'_>) -> Option<Self> {
                Some(($(columns.$at.shared()?,)+))
            }

            #[inline(always)]
            fn part<'a>(columns: &Self::Columns<'a>, from: usize, to: usize) -> Self::Columns<'a> {
                ($(columns.$at.part(from, to),)+)
            }

            fn rows(columns: &Self::Columns<'_>) -> usize {
                usize::MAX$(.min(columns.$at.rows()))+
            }

            #[inline(always)]
            unsafe fn load(columns: &Self::Columns<'_>, row: usize) -> Self {
                // SAFETY: forwarded to the caller.
                unsafe { ($(columns.$at.load(row),)+) }
            }

            fn is_dense(columns: &Self::Columns<'_>) -> bool {
                $(columns.$at.is_dense())&&+
            }

            #[inline(always)]
            unsafe fn get(columns: &Self::Columns<'_>, row: usize) -> Self {
                // SAFETY: forwarded to the caller.
                unsafe { ($(columns.$at.get(row),)+) }
            }
        }
    };
}

row_of!(A 0, B 1);
row_of!(A 0, B 1, C 2);

/// [`each_row`] with the values that `R` reads of each row.
#[inline(always)]
fn each_value<R: Row>(
    states: States,
    is_far: bool,
    sel: Sel,
    columns: &R::Columns<'_>,
    mut f: impl FnMut(State, R),
) -> KernelResult<()> {
    if let Some(value) = R::shared(columns) {
        states.check(sel.len())?;
        if is_far {
            states.each_ahead(
                false,
                #[inline(always)]
                |_, state| f(state, value),
            );
        } else {
            for state in states.iter() {
                f(state, value);
            }
        }
        return Ok(());
    }
    if is_held::<R>(columns, sel) {
        if R::is_dense(columns) {
            // SAFETY: every column is dense and holds every row of `sel`.
            return each_row(
                states,
                is_far,
                sel,
                |row| unsafe { R::get(columns, row) },
                f,
            );
        }
        // SAFETY: every column holds every row of `sel`.
        return each_row(
            states,
            is_far,
            sel,
            |row| unsafe { R::load(columns, row) },
            f,
        );
    }
    states.check(sel.len())?;
    for (index, state) in states.iter().enumerate() {
        f(state, R::at(columns, sel.row(index)));
    }
    Ok(())
}

/// Calls `f` with each state, the row that adds to it and what `at` loads of the
/// row, and prefetches the states if they are far.
#[inline(always)]
pub fn each_row<R>(
    states: States,
    is_far: bool,
    sel: Sel,
    at: impl Fn(usize) -> R,
    f: impl FnMut(State, R),
) -> KernelResult<()> {
    each_row_from(false, states, is_far, sel, at, f)
}

/// [`each_row`], from the last row to the first when `is_back`.
#[inline(always)]
pub fn each_row_from<R>(
    is_back: bool,
    states: States,
    is_far: bool,
    sel: Sel,
    at: impl Fn(usize) -> R,
    mut f: impl FnMut(State, R),
) -> KernelResult<()> {
    states.check(sel.len())?;
    if is_far {
        match sel {
            Sel::All(_) => states.each_ahead(
                is_back,
                #[inline(always)]
                |index, state| f(state, at(index)),
            ),
            Sel::Rows(rows) => states.each_ahead(
                is_back,
                #[inline(always)]
                |index, state| {
                    // SAFETY: `check` saw as many states as rows.
                    let row = unsafe { *rows.get_unchecked(index) };
                    f(state, at(row as usize));
                },
            ),
        }
        return Ok(());
    }
    match sel {
        Sel::All(rows) => {
            visit(
                is_back,
                (0..rows).zip(states.iter()),
                #[inline(always)]
                |(row, state)| f(state, at(row)),
            );
        }
        Sel::Rows(rows) => {
            visit(
                is_back,
                rows.iter().zip(states.iter()),
                #[inline(always)]
                |(&row, state)| f(state, at(row as usize)),
            );
        }
    }
    Ok(())
}

/// Calls `f` with each of `items`, from the last to the first when `is_back`.
#[inline(always)]
pub(super) fn visit<I: DoubleEndedIterator>(is_back: bool, items: I, mut f: impl FnMut(I::Item)) {
    if is_back {
        for item in items.rev() {
            f(item);
        }
    } else {
        for item in items {
            f(item);
        }
    }
}

/// Calls `f` with each state of `into` and the one of `from` that merges into it.
#[inline(always)]
pub fn each_pair(
    into: States,
    from: SharedStates,
    mut f: impl FnMut(State, SharedState) -> KernelResult<()>,
) -> KernelResult<()> {
    into.check(from.len())?;
    let is_far = into.is_far();
    for (index, (into_state, from_state)) in into.iter().zip(from.iter()).enumerate() {
        if is_far {
            into.prefetch_after(index);
            from.prefetch_after(index);
        }
        f(into_state, from_state)?;
    }
    Ok(())
}

/// The aggregate of a [`Fold`].
pub struct FoldKernel<F> {
    pub(super) fold: F,
    pub(super) tier: Tier,
}

impl<F: Fold> FoldKernel<F> {
    pub fn new(fold: F, tier: Tier) -> Self {
        Self { fold, tier }
    }
}

/// Adds the rows of a batch whose neighbours mostly share a group, a run at a time:
/// the state stays in registers for the run.
struct ReduceRuns<'a, F: Fold> {
    fold: F,
    states: States<'a>,
    columns: <F::Row as Row>::Columns<'a>,
    sel: Sel<'a>,
}

impl<F: Fold> SimdTask for ReduceRuns<'_, F> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        let (fold, sel) = (self.fold, self.sel);
        let shared = F::Row::shared(&self.columns);
        let held_dense = shared.is_none()
            && F::Row::is_dense(&self.columns)
            && is_held::<F::Row>(&self.columns, sel);
        self.states.for_each_run(
            #[inline(always)]
            |state, from, to| {
                let mut run = state.read();
                if let Sel::All(_) = sel {
                    run = add_range(fold, simd, run, &self.columns, from..to);
                } else if to - from < SHORT_RUN {
                    if let Some(value) = shared {
                        for _ in from..to {
                            run = fold.add(run, value);
                        }
                    } else if held_dense {
                        for index in from..to {
                            // SAFETY: dense columns hold every row in `sel`.
                            run = fold
                                .add(run, unsafe { F::Row::get(&self.columns, sel.row(index)) });
                        }
                    } else {
                        for index in from..to {
                            run = fold.add(run, F::Row::at(&self.columns, sel.row(index)));
                        }
                    }
                } else if let Sel::Rows(rows) = sel {
                    let rows = Sel::Rows(rows.get(from..to).unwrap_or_default());
                    run = add_rows_out_of_line(fold, simd, run, &self.columns, rows);
                }
                state.write(run);
            },
        );
    }
}

/// Adds the rows of a range of a batch to `state`.
#[inline(always)]
pub(super) fn add_range<F: Fold, S: Simd>(
    fold: F,
    simd: S,
    mut state: F::State,
    columns: &<F::Row as Row>::Columns<'_>,
    range: Range<usize>,
) -> F::State {
    let rows = range.len();
    if rows < SHORT_RUN {
        if let Some(value) = F::Row::shared(columns) {
            for _ in 0..rows {
                state = fold.add(state, value);
            }
            return state;
        }
        if range.end <= F::Row::rows(columns) && F::Row::is_dense(columns) {
            for row in range {
                // SAFETY: dense columns hold `range.end`.
                state = fold.add(state, unsafe { F::Row::get(columns, row) });
            }
            return state;
        }
        for row in range {
            state = fold.add(state, F::Row::at(columns, row));
        }
        return state;
    }
    let columns = F::Row::part(columns, range.start, range.end);
    add_rows_out_of_line(fold, simd, state, &columns, Sel::All(rows))
}

/// Invokes [`Fold::add_rows`] out of line in the active SIMD tier so `Reduce`, `ReduceRuns`,
/// `Each`, `Rising`, and window `AddEach` share one compiled SIMD reduction per fold `F`.
#[inline(always)]
pub(crate) fn add_rows_out_of_line<F: Fold, S: Simd>(
    fold: F,
    simd: S,
    state: F::State,
    columns: &<F::Row as Row>::Columns<'_>,
    sel: Sel<'_>,
) -> F::State {
    simd.call(AddRowsTask { fold, state, columns, sel })
}

struct AddRowsTask<'a, 'b, 'c, F: Fold> {
    fold: F,
    state: F::State,
    columns: &'a <F::Row as Row>::Columns<'b>,
    sel: Sel<'c>,
}

impl<F: Fold> SimdTask for AddRowsTask<'_, '_, '_, F> {
    type Output = F::State;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> F::State {
        self.fold.add_rows(simd, self.state, self.columns, self.sel)
    }
}

struct Reduce<'a, F: Fold> {
    fold: F,
    state: F::State,
    columns: <F::Row as Row>::Columns<'a>,
    sel: Sel<'a>,
}

impl<F: Fold> SimdTask for Reduce<'_, F> {
    type Output = F::State;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> F::State {
        add_rows_out_of_line(self.fold, simd, self.state, &self.columns, self.sel)
    }
}

struct UpdateFold<'a, F: Fold> {
    fold: F,
    states: States<'a>,
    columns: <F::Row as Row>::Columns<'a>,
    sel: Sel<'a>,
    is_far: bool,
}

impl<F: Fold> SimdTask for UpdateFold<'_, F> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self { fold, states, columns, sel, is_far } = self;
        if F::HAS_NO_NULL_UPDATE {
            if let (Sel::All(rows), Some(slice)) = (sel, F::Row::dense(&columns)) {
                if rows <= slice.len() {
                    let dense = &slice[..rows];
                    if F::has_no_nulls(simd, dense) {
                        states.check(rows)?;
                        if is_far {
                            states.each_ahead(
                                false,
                                #[inline(always)]
                                |index, state| {
                                    // SAFETY: `index < rows == dense.len()`.
                                    fold.add_to_present(state, unsafe {
                                        *dense.get_unchecked(index)
                                    });
                                },
                            );
                        } else {
                            for (state, &row) in states.iter().zip(dense) {
                                fold.add_to_present(state, row);
                            }
                        }
                        return Ok(());
                    }
                }
            }
        }
        each_value::<F::Row>(
            states,
            is_far,
            sel,
            &columns,
            #[inline(always)]
            |state, row| fold.add_to(state, row),
        )
    }
}

/// Runs [`Aggregate::update`] for `fold` over `args`.
pub(super) fn update_fold<F: Fold>(
    fold: F,
    tier: Tier,
    args: &[Vector],
    sel: Sel,
    states: States,
) -> KernelResult<()> {
    let columns = F::Row::columns(args, sel)?;
    if states.has_runs() {
        states.check(sel.len())?;
        dispatch(tier, ReduceRuns { fold, states, columns, sel });
        return Ok(());
    }
    let is_far = match F::IS_LIGHT {
        true => states.is_out_of_cache(),
        false => states.is_far(),
    };
    dispatch(tier, UpdateFold { fold, states, columns, sel, is_far })
}

struct TallyFold<'a, F: Fold> {
    fold: F,
    columns: <F::Row as Row>::Columns<'a>,
    group_bytes: &'a [u8],
    counts: &'a [u32],
    states: States<'a>,
}

impl<F: Fold> SimdTask for TallyFold<'_, F> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> bool {
        let Self { fold, columns, group_bytes, counts, states } = self;
        let rows = group_bytes.len();
        let groups = counts.len();
        if groups == 0 || groups > TALLY_SLOTS || rows > BATCH_ROWS {
            return false;
        }
        if F::COUNTS_ONLY {
            let is_all_present = if size_of::<F::Row>() == 0 {
                true
            } else if let Some(shared) = F::Row::shared(&columns) {
                !F::is_null_row(shared)
            } else if let Some(slice) = F::Row::dense(&columns).and_then(|s| s.get(..rows)) {
                F::has_no_nulls(simd, slice)
            } else {
                false
            };
            if !is_all_present {
                return false;
            }
            for (&count, state) in counts.iter().zip(states.iter()) {
                if count > 0 {
                    let added = fold.of_sum(0, count as i64);
                    state.write(fold.merge(state.read(), added));
                }
            }
            return true;
        }
        if F::SUMS_INTEGERS {
            let Some(values) = F::Row::dense(&columns).and_then(|s| s.get(..rows)) else {
                return false;
            };
            if !F::fits_tally(simd, values) {
                return false;
            }
            let mut acc = [[0i64; TALLY_SLOTS]; TALLY_LANES];
            let (n_chunks, n_tail) = group_bytes.as_chunks::<TALLY_LANES>();
            let (v_chunks, v_tail) = values.as_chunks::<TALLY_LANES>();
            for (n, v) in n_chunks.iter().zip(v_chunks) {
                for l in 0..TALLY_LANES {
                    let g = (n[l] as usize) & (TALLY_SLOTS - 1);
                    acc[l][g] = acc[l][g].wrapping_add(F::integer(v[l]));
                }
            }
            for (&n, &v) in n_tail.iter().zip(v_tail) {
                let g = (n as usize) & (TALLY_SLOTS - 1);
                acc[0][g] = acc[0][g].wrapping_add(F::integer(v));
            }
            for (g, (&count, state)) in counts.iter().zip(states.iter()).enumerate() {
                if count > 0 {
                    let mut sum = 0i64;
                    for lane in &acc {
                        sum = sum.wrapping_add(lane[g]);
                    }
                    let added = fold.of_sum(sum, count as i64);
                    state.write(fold.merge(state.read(), added));
                }
            }
            return true;
        }
        if F::SUMS_FLOATS {
            let Some(values) = F::Row::dense(&columns).and_then(|s| s.get(..rows)) else {
                return false;
            };
            if !F::fits_tally(simd, values) {
                return false;
            }
            let mut acc = [[-0.0f64; TALLY_SLOTS]; TALLY_LANES];
            let (n_chunks, n_tail) = group_bytes.as_chunks::<TALLY_LANES>();
            let (v_chunks, v_tail) = values.as_chunks::<TALLY_LANES>();
            for (n, v) in n_chunks.iter().zip(v_chunks) {
                for l in 0..TALLY_LANES {
                    let g = (n[l] as usize) & (TALLY_SLOTS - 1);
                    acc[l][g] += F::float_value(v[l]);
                }
            }
            for (&n, &v) in n_tail.iter().zip(v_tail) {
                let g = (n as usize) & (TALLY_SLOTS - 1);
                acc[0][g] += F::float_value(v);
            }
            for (g, (&count, state)) in counts.iter().zip(states.iter()).enumerate() {
                if count > 0 {
                    let sum = ((acc[0][g] + acc[1][g]) + (acc[2][g] + acc[3][g]))
                        + ((acc[4][g] + acc[5][g]) + (acc[6][g] + acc[7][g]));
                    let merged =
                        if sum.is_finite() && (0..TALLY_LANES).all(|l| acc[l][g].is_finite()) {
                            let added = fold.of_float_sum(sum, count as i64);
                            let candidate = fold.merge(state.read(), added);
                            F::is_finite_float_state(candidate).then_some(candidate)
                        } else {
                            None
                        };
                    if let Some(candidate) = merged {
                        state.write(candidate);
                    } else {
                        // Partial lane sums or merge with prior state overflowed on cancelling
                        // extreme values; re-add this group's rows in exact row order.
                        let mut st = state.read();
                        for (&n, &v) in group_bytes.iter().zip(values.iter()) {
                            if ((n as usize) & (TALLY_SLOTS - 1)) == g {
                                st = fold.add(st, v);
                            }
                        }
                        state.write(st);
                    }
                }
            }
            return true;
        }
        false
    }
}

/// Runs [`Tally::tally`] for `fold` over `args`.
pub(super) fn tally_fold<F: Fold>(
    fold: F,
    tier: Tier,
    args: &[Vector],
    group_bytes: &[u8],
    counts: &[u32],
    states: States,
) -> KernelResult<bool> {
    if !(F::COUNTS_ONLY || F::SUMS_INTEGERS || F::SUMS_FLOATS) {
        return Ok(false);
    }
    states.check(counts.len())?;
    let columns = F::Row::columns(args, Sel::All(group_bytes.len()))?;
    Ok(dispatch(
        tier,
        TallyFold { fold, columns, group_bytes, counts, states },
    ))
}

/// Runs [`Aggregate::update_all`] for `fold` over `args`.
pub(super) fn update_all_fold<F: Fold>(
    fold: F,
    tier: Tier,
    args: &[Vector],
    sel: Sel,
    state: State,
) -> KernelResult<()> {
    let columns = F::Row::columns(args, sel)?;
    let task = Reduce { fold, state: state.read(), columns, sel };
    state.write(dispatch(tier, task));
    Ok(())
}

impl<F: Fold> Aggregate for FoldKernel<F> {
    fn state_size(&self) -> usize {
        size_of::<F::State>()
    }

    fn init(&self, states: States) {
        let empty = self.fold.empty();
        states.iter().for_each(|state| state.write(empty));
    }

    fn update(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        _heap: &mut Heap,
    ) -> KernelResult<()> {
        if const { F::TAKES_COMPACT } && args.first().is_some_and(Vector::is_compact) {
            return self.fold.update_compact(self.tier, args, sel, states);
        }
        update_fold(self.fold, self.tier, args, sel, states)
    }

    fn update_all(
        &self,
        args: &[Vector],
        sel: Sel,
        state: State,
        _heap: &mut Heap,
    ) -> KernelResult<()> {
        if const { F::TAKES_COMPACT } && args.first().is_some_and(Vector::is_compact) {
            return self.fold.update_all_compact(self.tier, args, sel, state);
        }
        update_all_fold(self.fold, self.tier, args, sel, state)
    }

    fn takes_long_runs(&self) -> bool {
        true
    }

    fn takes_compact(&self) -> bool {
        F::TAKES_COMPACT
    }

    fn reads(&self, _args: &[Vector], _row: usize, state: Option<State>) -> KernelResult<bool> {
        Ok(state.is_none_or(|state| self.fold.reads(state.read())))
    }

    fn over_ranges(&self) -> Option<&dyn OverRanges> {
        Some(self)
    }

    fn tally(&self) -> Option<&dyn Tally> {
        const { F::COUNTS_ONLY || F::SUMS_INTEGERS || F::SUMS_FLOATS || F::TAKES_COMPACT }
            .then_some(self as &dyn Tally)
    }

    fn merge(&self, into: States, from: SharedStates, _heap: &mut Heap) -> KernelResult<()> {
        each_pair(into, from, |into, from| {
            into.write(self.fold.merge(into.read(), from.read()));
            Ok(())
        })
    }
}

impl<F: Fold> Tally for FoldKernel<F> {
    fn tally(
        &self,
        args: &[Vector],
        group_bytes: &[u8],
        counts: &[u32],
        states: States,
    ) -> KernelResult<bool> {
        if const { F::TAKES_COMPACT } && args.first().is_some_and(Vector::is_compact) {
            return self
                .fold
                .tally_compact(self.tier, args, group_bytes, counts, states);
        }
        tally_fold(self.fold, self.tier, args, group_bytes, counts, states)
    }
}

impl<F: Fold> Finish for FoldKernel<F> {
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        _heap: &mut Heap,
        _errors: &mut CellErrors,
    ) -> KernelResult<()> {
        finish_each(
            states,
            out,
            #[inline(always)]
            |state| self.fold.finish(state),
        )
    }
}

/// The results that `R` makes of the states `S` of another aggregate.
pub struct ResultsOf<S, R> {
    result: R,
    state: PhantomData<fn(S)>,
}

impl<S, R> ResultsOf<S, R> {
    pub fn new(result: R) -> Self {
        Self { result, state: PhantomData }
    }
}

impl<S: Copy, T: Value, R: Fn(S) -> T + Send + Sync> Finish for ResultsOf<S, R> {
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        _heap: &mut Heap,
        _errors: &mut CellErrors,
    ) -> KernelResult<()> {
        finish_each(states, out, &self.result)
    }
}

/// Writes the `result` of each state to `out`.
#[inline(always)]
fn finish_each<S: Copy, T: Value>(
    states: States,
    out: &mut OwnedVector,
    result: impl Fn(S) -> T,
) -> KernelResult<()> {
    let is_far = states.is_far();
    let out = out.dense::<T>(states.len())?;
    for (index, (state, out)) in states.iter().zip(out).enumerate() {
        if is_far {
            states.prefetch_after(index);
        }
        *out = result(state.read());
    }
    Ok(())
}
