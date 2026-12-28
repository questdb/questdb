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

//! The families of [`agg`](crate::kernel::agg) that windows use, and sums of powers for frames
//! that slide.

use crate::kernel::agg::count::{Count, CountRows};
use crate::kernel::agg::fold::Fold;
use crate::kernel::agg::statistics::{
    canonical, Bivariate, Covariance, Doubles, Moments, Statistic, Variance,
};
use crate::kernel::agg::sum::{Kahan, SumCompensated};
use crate::kernel::agg::types::Nullable;
use crate::kernel::expr::vector::Value;
use crate::kernel::window::aggregate::{Counted, PlainFront, WindowFold};

impl WindowFold for CountRows {
    type Front = PlainFront<Self::State>;

    const HAS_UNDO: bool = true;
    const SLIDES_BY_PIECE: bool = true;

    #[inline(always)]
    fn undo(self, count: i64, _: ()) -> i64 {
        count - 1
    }
}

impl<T: Nullable + Send + Sync> WindowFold for Count<T> {
    type Front = PlainFront<Self::State>;

    const HAS_UNDO: bool = true;
    const SLIDES_BY_PIECE: bool = true;

    #[inline(always)]
    fn undo(self, count: i64, value: T) -> i64 {
        count - !value.is_null() as i64
    }
}

impl WindowFold for SumCompensated<Kahan> {
    type Front = PlainFront<Self::State>;
}
impl<F: Moments<N, M>, const N: usize, const M: usize> WindowFold for Statistic<F, N, M> {
    type Front = PlainFront<Self::State>;
}

/// What [`Powers`] adds up of a row of `M` values.
pub trait Products<const N: usize, const M: usize>: Copy + Send + Sync + 'static {
    fn of(self, row: [f64; M]) -> [f64; N];
}

/// The sums of `[x, x * x]`.
#[derive(Copy, Clone)]
pub struct OfSquares;

impl Products<2, 1> for OfSquares {
    #[inline(always)]
    fn of(self, [x]: [f64; 1]) -> [f64; 2] {
        [x, x * x]
    }
}

/// The sums of `[y, x, y * x]`.
#[derive(Copy, Clone)]
pub struct OfPairs;

impl Products<3, 2> for OfPairs {
    #[inline(always)]
    fn of(self, [y, x]: [f64; 2]) -> [f64; 3] {
        [y, x, y * x]
    }
}

/// The sums of `[y, y * y, x, x * x, y * x]`.
#[derive(Copy, Clone)]
pub struct OfAll;

impl Products<5, 2> for OfAll {
    #[inline(always)]
    fn of(self, [y, x]: [f64; 2]) -> [f64; 5] {
        [y, y * y, x, x * x, y * x]
    }
}

/// The sums of the powers and products of a row's values, for frames that slide: they
/// merge by one addition each, where [`Variance`] and the others divide.
///
/// `R` makes the result of the sums and the number of rows: as a type of its own, it is
/// compiled into the loop over the frames.
#[derive(Copy, Clone)]
pub struct Powers<P, R, const N: usize, const M: usize> {
    products: P,
    result: R,
}

impl<P: Products<N, M>, R: ResultOf<N>, const N: usize, const M: usize> Powers<P, R, N, M> {
    pub fn new(products: P, result: R) -> Self {
        Self { products, result }
    }
}

/// A statistic of `N` sums and the number of rows.
pub trait ResultOf<const N: usize>:
    Fn([f64; N], f64) -> f64 + Copy + Send + Sync + 'static
{
}

impl<const N: usize, T: Fn([f64; N], f64) -> f64 + Copy + Send + Sync + 'static> ResultOf<N> for T {}

#[derive(Copy, Clone)]
pub struct PowerState<const N: usize> {
    sums: [f64; N],
    count: i64,
}

impl<P: Products<N, M>, R: ResultOf<N>, const N: usize, const M: usize> Fold
    for Powers<P, R, N, M>
{
    type State = PowerState<N>;
    type Row = Doubles<M>;
    type Out = f64;

    fn empty(self) -> PowerState<N> {
        PowerState { sums: [0.0; N], count: 0 }
    }

    #[inline(always)]
    fn add(self, state: PowerState<N>, Doubles(row): Doubles<M>) -> PowerState<N> {
        if !Self::has_value(Doubles(row)) {
            return state;
        }
        let row = PowerState { sums: self.products.of(row), count: 1 };
        self.merge(state, row)
    }

    #[inline(always)]
    fn merge(self, into: PowerState<N>, from: PowerState<N>) -> PowerState<N> {
        PowerState {
            sums: plus(into.sums, from.sums),
            count: into.count + from.count,
        }
    }

    #[inline(always)]
    fn finish(self, state: PowerState<N>) -> f64 {
        canonical((self.result)(state.sums, state.count as f64))
    }
}

impl<P: Products<N, M>, R: ResultOf<N>, const N: usize, const M: usize> WindowFold
    for Powers<P, R, N, M>
{
    type Front = PlainFront<Self::State>;
}

impl<P: Products<N, M>, R: ResultOf<N>, const N: usize, const M: usize> Counted
    for Powers<P, R, N, M>
{
    type Sums = PowerSums<P, N, M>;

    #[inline(always)]
    fn sums(self) -> PowerSums<P, N, M> {
        PowerSums(self.products)
    }

    #[inline(always)]
    fn has_value(Doubles(row): Doubles<M>) -> bool {
        row.iter().fold(true, |all, value| all & value.is_finite())
    }

    #[inline(always)]
    fn nothing() -> Doubles<M> {
        Doubles([0.0; M])
    }

    #[inline(always)]
    fn finish_sums(self, Totals(sums): Totals<N>, count: f64, _is_first: bool) -> f64 {
        canonical((self.result)(sums, count))
    }
}

/// The sums of [`Powers`] of rows whose values are all finite.
#[derive(Copy, Clone)]
pub struct PowerSums<P, const N: usize, const M: usize>(P);

#[derive(Copy, Clone)]
#[repr(transparent)]
pub struct Totals<const N: usize>([f64; N]);

impl<const N: usize> Default for Totals<N> {
    fn default() -> Self {
        Self([0.0; N])
    }
}

// SAFETY: they are doubles one after another.
unsafe impl<const N: usize> Value for Totals<N> {}

impl<P: Products<N, M>, const N: usize, const M: usize> Fold for PowerSums<P, N, M> {
    type State = Totals<N>;
    type Row = Doubles<M>;
    type Out = Totals<N>;

    fn empty(self) -> Totals<N> {
        Totals::default()
    }

    #[inline(always)]
    fn add(self, Totals(state): Totals<N>, Doubles(row): Doubles<M>) -> Totals<N> {
        Totals(plus(state, self.0.of(row)))
    }

    #[inline(always)]
    fn merge(self, Totals(into): Totals<N>, Totals(from): Totals<N>) -> Totals<N> {
        Totals(plus(into, from))
    }

    #[inline(always)]
    fn finish(self, state: Totals<N>) -> Totals<N> {
        state
    }
}

impl<P: Products<N, M>, const N: usize, const M: usize> WindowFold for PowerSums<P, N, M> {
    type Front = PlainFront<Self::State>;
}

#[inline(always)]
fn plus<const N: usize>(a: [f64; N], b: [f64; N]) -> [f64; N] {
    std::array::from_fn(
        #[inline(always)]
        |index| a[index] + b[index],
    )
}

/// The sum of the products of the differences from two means, from the sums of `count`
/// rows.
#[inline(always)]
fn centred(products: f64, sum_a: f64, sum_b: f64, count: f64) -> f64 {
    products - sum_a * sum_b / count
}

/// The sum of the squares of the differences from the mean, from the sums of `count` rows.
#[inline(always)]
fn centred_squares(squares: f64, sum: f64, count: f64) -> f64 {
    let squares = centred(squares, sum, sum, count);
    // rounding may leave it below 0; it is NaN if it has no DOUBLE, and stays so
    if squares < 0.0 {
        0.0
    } else {
        squares
    }
}

/// `divide` is one of the results of [`Variance`], which divides the sum of squared
/// differences.
fn variance([sum, squares]: [f64; 2], count: f64, divide: fn([f64; 2], f64) -> f64) -> f64 {
    divide([0.0, centred_squares(squares, sum, count)], count)
}

impl OfSquares {
    pub fn var_pop(sums: [f64; 2], count: f64) -> f64 {
        variance(sums, count, Variance::population)
    }

    pub fn var_samp(sums: [f64; 2], count: f64) -> f64 {
        variance(sums, count, Variance::sample)
    }

    pub fn stddev_pop(sums: [f64; 2], count: f64) -> f64 {
        variance(sums, count, Variance::population_deviation)
    }

    pub fn stddev_samp(sums: [f64; 2], count: f64) -> f64 {
        variance(sums, count, Variance::sample_deviation)
    }
}

impl OfPairs {
    pub fn covar_pop([sum_y, sum_x, sum_xy]: [f64; 3], count: f64) -> f64 {
        Covariance::population([0.0, 0.0, centred(sum_xy, sum_y, sum_x, count)], count)
    }

    pub fn covar_samp([sum_y, sum_x, sum_xy]: [f64; 3], count: f64) -> f64 {
        Covariance::sample([0.0, 0.0, centred(sum_xy, sum_y, sum_x, count)], count)
    }
}

impl OfAll {
    pub fn corr([sum_y, sum_yy, sum_x, sum_xx, sum_xy]: [f64; 5], count: f64) -> f64 {
        let squares_y = centred_squares(sum_yy, sum_y, count);
        let squares_x = centred_squares(sum_xx, sum_x, count);
        let products = centred(sum_xy, sum_y, sum_x, count);
        Bivariate::correlation([0.0, squares_y, 0.0, squares_x, products], count)
    }
}
