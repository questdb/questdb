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

//! `sum` and `avg` of decimals over frames.
//!
//! A frame keeps a sum, exact however many rows come and go, and the number of its values. For
//! `avg`, and for the sum of 256-bit values, which may have too many digits, both are the
//! result of the fold, a [`DecimalMean`], of which [`Finished`] makes a decimal: one for each
//! row, or for a frame of the whole partition one for all of its rows.

use crate::allocator::QdbAllocator;
use crate::kernel::agg::decimal::{
    with_decimal, CheckedSum, Decimal, DecimalMean, Failure, Long320, Quotient, Reason,
    Results as GroupResults, Stored, StoredTotal, SumAndCount, Total,
};
use crate::kernel::agg::fail_cell;
use crate::kernel::agg::fold::Fold;
use crate::kernel::agg::types::Nullable;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::ops::decimal::wide::I256;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::Value;
use crate::kernel::simd::Simd;
use crate::kernel::window::aggregate::{PlainFront, Results, WindowFold};
use crate::kernel::window::failures::Failures;
use crate::kernel::window::memory::{repeat, values_in, with_width, Buffer, Cells, Order};
use std::hint::select_unpredictable;
use std::marker::PhantomData;
use std::ops::Range;

impl<T: Total> Default for DecimalMean<T> {
    fn default() -> Self {
        Self { sum: T::ZERO, count: 0 }
    }
}

// SAFETY: packed integers.
unsafe impl Value for DecimalMean<i64> {}
// SAFETY: as above.
unsafe impl Value for DecimalMean<i128> {}
// SAFETY: as above.
unsafe impl Value for DecimalMean<I256> {}
// SAFETY: as above.
unsafe impl Value for DecimalMean<Long320> {}

/// What the sum of decimals of a type is for.
pub(crate) trait Purpose<T: Total>: Copy + Send + Sync + 'static {
    type Out: Value;

    fn finish(mean: DecimalMean<T>) -> Self::Out;
}

/// The result of `sum` for a type with room for the sum of any frame.
#[derive(Copy, Clone, Default)]
pub(crate) struct Sum;

impl<T: StoredTotal> Purpose<T> for Sum {
    type Out = T::Out;

    #[inline(always)]
    fn finish(mean: DecimalMean<T>) -> T::Out {
        let DecimalMean { sum, count } = mean;
        select_unpredictable(count == 0, T::NULL, sum).store()
    }
}

/// The sum and the count, of which [`Finished`] makes the result.
#[derive(Copy, Clone, Default)]
pub(crate) struct Mean;

impl<T: Total> Purpose<T> for Mean
where
    DecimalMean<T>: Value,
{
    type Out = DecimalMean<T>;

    #[inline(always)]
    fn finish(mean: DecimalMean<T>) -> DecimalMean<T> {
        mean
    }
}

/// The sum of decimals.
#[derive(Copy, Clone, Default)]
pub(crate) struct DecimalSum<D, P>(SumAndCount<D>, PhantomData<P>);

impl<D: Decimal, P: Purpose<D::Total>> Fold for DecimalSum<D, P> {
    type State = DecimalMean<D::Total>;
    type Row = D;
    type Out = P::Out;

    const HAS_RUNS: bool = true;

    fn empty(self) -> Self::State {
        self.0.empty()
    }

    #[inline(always)]
    fn add(self, state: Self::State, value: D) -> Self::State {
        self.0.add(state, value)
    }

    #[inline(always)]
    fn add_run<S: Simd>(self, simd: S, state: Self::State, values: &[D]) -> Self::State {
        self.0.add_run(simd, state, values)
    }

    #[inline(always)]
    fn merge(self, into: Self::State, from: Self::State) -> Self::State {
        self.0.merge(into, from)
    }

    #[inline(always)]
    fn finish(self, state: Self::State) -> P::Out {
        P::finish(state)
    }
}

impl<D: Decimal, P: Purpose<D::Total>> WindowFold for DecimalSum<D, P> {
    type Front = PlainFront<Self::State>;

    const HAS_UNDO: bool = true;
    const SLIDES_BY_PIECE: bool = true;

    #[inline(always)]
    fn undo(self, state: Self::State, value: D) -> Self::State {
        let sum = state.sum;
        DecimalMean {
            sum: sum.minus(value.added()),
            count: state.count - !value.is_null() as i64,
        }
    }
}

/// Why a sum has no decimal.
const OVERFLOW: &str = "an overflow occurred";

/// The averages of frames that slide. The values that leave a frame may make a sum of too many
/// digits of one that had room, so any sum of 256 bits has a mean.
struct OfSliding(Quotient);

impl<D: Decimal> GroupResults<SumAndCount<D>> for OfSliding {
    #[inline(always)]
    fn result(&self, state: DecimalMean<D::Total>) -> Result<Option<I256>, Failure> {
        let DecimalMean { sum, count } = state;
        match sum.wide() {
            _ if count == 0 => Ok(None),
            Some(sum) => Ok(Some(self.0.of(sum, count as u64)?)),
            None => Err(Failure::Group(OVERFLOW.into())),
        }
    }
}

/// Makes decimals of sums and their numbers of values.
trait ToDecimals<T: Total>: Send + Sync {
    /// Writes the result of each of `means` to `out`, NULL where there is none. `fail` gets the
    /// place of one that fails, and why.
    fn write(
        &self,
        means: &[DecimalMean<T>],
        out: &mut [u64],
        fail: &mut dyn FnMut(usize, Reason) -> KernelResult<()>,
    ) -> KernelResult<()>;
}

/// The results `results` of sums of values of type `D`, as decimals of the type `ty`.
struct OfSums<D, R> {
    results: R,
    ty: SqlType,
    values: PhantomData<D>,
}

impl<D: Decimal, R: GroupResults<SumAndCount<D>>> ToDecimals<D::Total> for OfSums<D, R> {
    fn write(
        &self,
        means: &[DecimalMean<D::Total>],
        out: &mut [u64],
        fail: &mut dyn FnMut(usize, Reason) -> KernelResult<()>,
    ) -> KernelResult<()> {
        with_decimal!(self.ty, V => {
            let out = values_in::<V>(out, means.len());
            for (at, (&mean, out)) in means.iter().zip(out).enumerate() {
                *out = Nullable::NULL;
                match self.results.result(mean) {
                    Ok(None) => {}
                    Ok(Some(value)) => *out = V::of(value),
                    Err(Failure::Group(reason)) => fail(at, reason)?,
                    // with more than 256 bits a group fails the query, and a frame fails alone
                    Err(Failure::Query(_)) => fail(at, OVERFLOW.into())?,
                }
            }
            Ok(())
        }, Err(KernelError::invalid(format!("decimals as {}", self.ty))))
    }
}

/// Results that are made of sums and their numbers of values, and that may fail.
pub struct Finished<T: Total> {
    decimals: Box<dyn ToDecimals<T>>,
    /// The bytes of a decimal.
    width: usize,
    /// The function and its place in the query, for errors.
    name: &'static str,
    position: i32,
    failures: Failures,
    allocator: QdbAllocator,
}

impl<T: Total> Finished<T>
where
    DecimalMean<T>: Value,
{
    /// The `sum` of values of type `D` as a `result`.
    pub fn sum<D: Decimal<Total = T>>(
        result: SqlType,
        position: i32,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Self::new::<D>(CheckedSum, result, ("sum", position), allocator)
    }

    /// The `avg` of values of type `D`, whose SQL type is `ty`, as a `result`, over frames that
    /// slide, or over any other, whose sum fails with too many digits as that of a group.
    pub fn mean<D: Decimal<Total = T>>(
        ty: SqlType,
        result: SqlType,
        is_sliding: bool,
        position: i32,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let quotient = Quotient::new(ty, result);
        let source = ("avg", position);
        if is_sliding {
            Self::new::<D>(OfSliding(quotient), result, source, allocator)
        } else {
            Self::new::<D>(quotient, result, source, allocator)
        }
    }

    fn new<D: Decimal<Total = T>>(
        results: impl GroupResults<SumAndCount<D>>,
        result: SqlType,
        (name, position): (&'static str, i32),
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let width = result.fixed_width();
        Ok(Self {
            decimals: Box::new(OfSums::<D, _> { results, ty: result, values: PhantomData }),
            width: width.ok_or_else(|| KernelError::invalid("a result without a width"))?,
            name,
            position,
            failures: Failures::new(allocator),
            allocator: allocator.clone(),
        })
    }

    /// Writes the results of `means` to `out`. `rows` has the positions of the rows of each.
    fn finish(
        &self,
        means: &[DecimalMean<T>],
        out: &mut [u64],
        order: Order,
        rows: impl Fn(usize) -> Range<usize>,
    ) -> KernelResult<()> {
        // neighbours that failed for the same reason
        let mut failed: Option<(Reason, Range<usize>)> = None;
        let mut fail = |at: usize, reason: Reason| {
            let own = rows(at);
            match &mut failed {
                Some((last, before)) if *last == reason && before.end == own.start => {
                    before.end = own.end;
                    Ok(())
                }
                _ => self.fail(order, failed.replace((reason, own))),
            }
        };
        self.decimals.write(means, out, &mut fail)?;
        self.fail(order, failed)
    }

    fn fail(&self, order: Order, failed: Option<(Reason, Range<usize>)>) -> KernelResult<()> {
        let Some((reason, positions)) = failed else {
            return Ok(());
        };
        let mut errors = CellErrors::new(self.allocator.clone());
        let message = format!("{} aggregation failed: {reason}", self.name);
        fail_cell(&mut errors, 0, self.position, &message)?;
        for &error in errors.records() {
            let rows = positions.clone().map(|position| order.row(position));
            // SAFETY: the errors outlive the call.
            unsafe { self.failures.push(rows, error) }?;
        }
        Ok(())
    }
    /// Finishes `means` into `out` and scatters the results to `cells`.
    /// Kept out of [`Results::write`] so `fill` compiles inside the caller's SIMD tier while
    /// this non-vectorized finalization stays shared across all folds.
    ///
    /// # Safety
    /// As for [`Results::write`].
    unsafe fn finish_and_scatter(
        &self,
        cells: Cells,
        order: Order,
        positions: Range<usize>,
        means: &[DecimalMean<T>],
        out: &mut [u64],
    ) -> KernelResult<()> {
        let (first, rows) = (positions.start, positions.len());
        self.finish(means, out, order, |at| first + at..first + at + 1)?;
        with_width!(self.width, V => {
            // SAFETY: forwarded to the caller.
            unsafe { cells.scatter::<V>(order, positions, values_in(out, rows)) }
        });
        Ok(())
    }
}

impl<T: Total> Results<DecimalMean<T>> for Finished<T>
where
    DecimalMean<T>: Value,
{
    #[inline(always)]
    unsafe fn write(
        &self,
        cells: Cells,
        order: Order,
        positions: Range<usize>,
        buffer: &mut Buffer,
        mut fill: impl FnMut(&mut [DecimalMean<T>]) -> KernelResult<()>,
    ) -> KernelResult<()> {
        let rows = positions.len();
        let (means, out) = buffer.of_two(rows, (rows * self.width).div_ceil(8))?;
        fill(means)?;
        // SAFETY: forwarded to the caller.
        unsafe { self.finish_and_scatter(cells, order, positions, means, out) }
    }

    unsafe fn write_runs(
        &self,
        cells: Cells,
        order: Order,
        positions: Range<usize>,
        buffer: &mut Buffer,
        ends: &[usize],
        means: &[DecimalMean<T>],
    ) -> KernelResult<()> {
        let (first, rows) = (positions.start, positions.len());
        let words = |rows: usize| (rows * self.width).div_ceil(8);
        let (own, out) = buffer.of_two::<u64>(words(means.len()), words(rows))?;
        let start = |at: usize| at.checked_sub(1).map_or(first, |before| ends[before]);
        self.finish(means, own, order, |at| start(at)..ends[at])?;
        with_width!(self.width, V => {
            let out = values_in::<V>(out, rows);
            repeat(values_in::<V>(own, means.len()), ends, first, out);
            // SAFETY: forwarded to the caller.
            unsafe { cells.scatter(order, positions, out) }
        });
        Ok(())
    }

    fn failures(&mut self) -> Option<&mut Failures> {
        Some(&mut self.failures)
    }
}
