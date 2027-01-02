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

//! Variance, standard deviation, covariance, correlation, regression, skewness and
//! kurtosis, by the means and moments of the values, and the weighted averages and
//! deviations. A row counts when all its values are finite.
//!
//! One row after another adds up by a recurrence, which divides and waits for the row
//! before. A run adds up in blocks, see [`Blocks`]: the first look at a block gives its
//! means and the second one the sums of the powers of the differences from them, neither
//! with a division, and the block merges into the state as another group does. The means
//! come from the differences to the first value, so the values of a block that are all
//! equal have no differences at all, and a deviation of 0.

use crate::kernel::agg::fold::{argument, gather, neighbours, Column, Fold, Row, RUN};
use crate::kernel::agg::runs::{reduce_columns, BLOCK, LANES};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::simd::Simd as IsaSimd;
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::simd::num::{SimdFloat, SimdUint};
use std::simd::{Simd, StdFloat};

type Lanes = Simd<f64, LANES>;

/// `sum + a * b`, in one instruction where the tier has one.
#[inline(always)]
fn add_product<S: IsaSimd>(_simd: S, sum: Lanes, a: Lanes, b: Lanes) -> Lanes {
    if S::HAS_FMA {
        a.mul_add(b, sum)
    } else {
        sum + a * b
    }
}

/// The lanes of `a` added to those of `b`, for each of several sums.
#[inline(always)]
fn join<const N: usize>(a: [Lanes; N], b: [Lanes; N]) -> [Lanes; N] {
    std::array::from_fn(
        #[inline(always)]
        |index| a[index] + b[index],
    )
}

/// The doubles of a row, one after the other.
#[derive(Copy, Clone)]
#[repr(transparent)]
pub struct Doubles<const M: usize>(pub(crate) [f64; M]);

impl<const M: usize> Default for Doubles<M> {
    fn default() -> Self {
        Self([0.0; M])
    }
}

impl<const M: usize> Row for Doubles<M> {
    type Columns<'a> = [Column<'a, f64>; M];

    fn columns<'a>(args: &'a [Vector], sel: Sel) -> KernelResult<Self::Columns<'a>> {
        let mut columns = [Column::of(argument(args, 0)?, sel)?; M];
        for (index, column) in columns.iter_mut().enumerate() {
            *column = Column::of(argument(args, index)?, sel)?;
        }
        Ok(columns)
    }

    #[inline(always)]
    fn at(columns: &Self::Columns<'_>, row: usize) -> Self {
        Self(std::array::from_fn(
            #[inline(always)]
            |index| columns[index].at(row),
        ))
    }

    fn shared(columns: &Self::Columns<'_>) -> Option<Self> {
        let mut row = Self::default();
        for (value, column) in row.0.iter_mut().zip(columns) {
            *value = column.shared()?;
        }
        Some(row)
    }

    #[inline(always)]
    fn part<'a>(columns: &Self::Columns<'a>, from: usize, to: usize) -> Self::Columns<'a> {
        columns.each_ref().map(
            #[inline(always)]
            |column| column.part(from, to),
        )
    }

    #[inline(always)]
    fn rows(columns: &Self::Columns<'_>) -> usize {
        columns
            .iter()
            .fold(usize::MAX, |rows, column| rows.min(column.rows()))
    }

    #[inline(always)]
    unsafe fn load(columns: &Self::Columns<'_>, row: usize) -> Self {
        Self(std::array::from_fn(
            // SAFETY: forwarded to the caller.
            #[inline(always)]
            |index| unsafe { columns[index].load(row) },
        ))
    }

    fn is_dense(columns: &Self::Columns<'_>) -> bool {
        columns.iter().all(Column::is_dense)
    }

    #[inline(always)]
    unsafe fn get(columns: &Self::Columns<'_>, row: usize) -> Self {
        Self(std::array::from_fn(
            // SAFETY: forwarded to the caller.
            #[inline(always)]
            |index| unsafe { columns[index].get(row) },
        ))
    }
}

/// A family that adds up a block of rows at once.
pub trait Blocks<const M: usize>: Fold<Row = Doubles<M>> {
    /// Whether a row counts.
    fn is_counted(row: [f64; M]) -> bool;

    /// The state of the rows of `block`, or `None` when its sums do not tell that all of
    /// them count: a value may be NULL, or a sum too large.
    fn state_of<S: IsaSimd>(self, simd: S, block: [&[f64]; M]) -> Option<Self::State>;
}

/// The rows from which on a run adds up in blocks.
const LONG_RUN: usize = 4 * LANES;

/// Adds the rows of `sel` in blocks.
#[inline(always)]
fn add_blocks<S: IsaSimd, F: Blocks<M>, const M: usize>(
    fold: F,
    simd: S,
    mut state: F::State,
    columns: &[Column<'_, f64>; M],
    sel: Sel,
) -> F::State {
    let (columns, sel) = &neighbours::<Doubles<M>>(columns, sel);
    let len = sel.len();
    if len < LONG_RUN {
        for index in 0..len {
            state = fold.add(state, Doubles::at(columns, sel.row(index)));
        }
        return state;
    }
    let is_dense = matches!(sel, Sel::All(_)) && Doubles::is_dense(columns);
    let slices = #[inline(always)]
    |from: usize, to: usize| {
        columns.map(
            #[inline(always)]
            |column| {
                let values = column.dense().unwrap_or_default();
                values.get(from..to).unwrap_or_default()
            },
        )
    };
    for from in (0..len).step_by(BLOCK) {
        let to = (from + BLOCK).min(len);
        if is_dense {
            if let Some(added) = fold.state_of(simd, slices(from, to)) {
                state = fold.merge(state, added);
                continue;
            }
        }
        for from in (from..to).step_by(RUN) {
            let to = (from + RUN).min(to);
            let mut copies = [[const { MaybeUninit::uninit() }; RUN]; M];
            let mut block = slices(from, to);
            if !is_dense {
                for ((values, column), copies) in block.iter_mut().zip(columns).zip(&mut copies) {
                    let copies = copies.get_mut(..to - from).unwrap_or_default();
                    *values = gather::<f64>(column, *sel, from, copies);
                }
                if let Some(added) = fold.state_of(simd, block) {
                    state = fold.merge(state, added);
                    continue;
                }
            }
            let mut all = RUN;
            for values in block {
                all = all.min(values.len());
            }
            // the rows that count, one after another
            let mut rows = [[const { MaybeUninit::uninit() }; RUN]; M];
            let mut count = 0;
            for index in 0..all {
                // SAFETY: each list has at least `all` values.
                let row = block.map(
                    #[inline(always)]
                    |values| unsafe { *values.get_unchecked(index) },
                );
                for (values, value) in rows.iter_mut().zip(row) {
                    // no more rows than fit: this spares the test
                    values[count % RUN].write(value);
                }
                count += F::is_counted(row) as usize;
            }
            let block = rows.each_ref().map(
                #[inline(always)]
                |values: &[MaybeUninit<f64>; RUN]| {
                    let values = values.get(..count).unwrap_or_default();
                    // SAFETY: the loop wrote a value for each row that it counted.
                    unsafe { values.assume_init_ref() }
                },
            );
            state = match fold.state_of(simd, block) {
                Some(added) => fold.merge(state, added),
                None => {
                    for row in 0..count {
                        state = fold.add(
                            state,
                            Doubles(block.map(
                                #[inline(always)]
                                |values| values[row],
                            )),
                        );
                    }
                    state
                }
            };
        }
    }
    state
}

/// A family that keeps `N` moments of rows of `M` values and their count.
pub trait Moments<const N: usize, const M: usize>: Copy + Send + Sync + 'static {
    /// The places of the means of the `M` values among the moments.
    const MEANS: [usize; M];

    /// The moments with a row more, which is the `count`-th.
    fn add(moments: [f64; N], count: f64, row: [f64; M]) -> [f64; N];

    /// The sums of the other moments over a block with the differences of a row more from
    /// the means of the block.
    fn add_differences<S: IsaSimd>(
        simd: S,
        sums: [Lanes; N],
        differences: [Lanes; M],
    ) -> [Lanes; N];

    /// The moments of the rows of two groups, of `counts` rows each.
    fn merge(into: [f64; N], from: [f64; N], counts: (i64, i64)) -> [f64; N];
}

#[derive(Copy, Clone)]
#[repr(C, packed)]
pub struct MomentState<const N: usize> {
    moments: [f64; N],
    count: i64,
}

#[cfg(test)]
impl<const N: usize> MomentState<N> {
    pub(crate) fn moments_for_test(self) -> [f64; N] {
        self.moments
    }
}

/// A statistic: the moments it needs, and what it makes of them and the count.
#[derive(Copy, Clone)]
pub struct Statistic<F, const N: usize, const M: usize> {
    family: PhantomData<F>,
    result: fn([f64; N], f64) -> f64,
}

impl<F, const N: usize, const M: usize> Statistic<F, N, M> {
    pub fn new(_family: F, result: fn([f64; N], f64) -> f64) -> Self {
        Self { family: PhantomData, result }
    }
}

impl<F: Moments<N, M>, const N: usize, const M: usize> Blocks<M> for Statistic<F, N, M> {
    #[inline(always)]
    fn is_counted(row: [f64; M]) -> bool {
        let mut is_all = true;
        for value in row {
            is_all &= value.is_finite();
        }
        is_all
    }

    #[inline(always)]
    fn state_of<S: IsaSimd>(self, simd: S, block: [&[f64]; M]) -> Option<MomentState<N>> {
        let count = block[0].len();
        let firsts = block.map(
            #[inline(always)]
            |values| values.first().copied().unwrap_or(f64::NAN),
        );
        let first = firsts.map(Lanes::splat);
        let sums = reduce_columns(
            simd,
            block,
            firsts,
            [Lanes::splat(0.0); M],
            #[inline(always)]
            |sums, row: [Lanes; M]| {
                std::array::from_fn(
                    #[inline(always)]
                    |index| sums[index] + (row[index] - first[index]),
                )
            },
            join,
        );
        let means: [f64; M] = std::array::from_fn(
            #[inline(always)]
            |index| firsts[index] + sums[index].reduce_sum() / count as f64,
        );
        if !Self::is_counted(means) {
            return None;
        }
        let mean = means.map(Lanes::splat);
        let sums = reduce_columns(
            simd,
            block,
            means,
            [Lanes::splat(0.0); N],
            #[inline(always)]
            |sums, row: [Lanes; M]| {
                let differences = std::array::from_fn(
                    #[inline(always)]
                    |index| row[index] - mean[index],
                );
                F::add_differences(simd, sums, differences)
            },
            join,
        );
        let mut moments = sums.map(|sum| sum.reduce_sum());
        for (place, mean) in F::MEANS.into_iter().zip(means) {
            moments[place] = mean;
        }
        let is_finite = moments.iter().all(|moment| moment.is_finite());
        is_finite.then_some(MomentState { moments, count: count as i64 })
    }
}

impl<F: Moments<N, M>, const N: usize, const M: usize> Fold for Statistic<F, N, M> {
    type State = MomentState<N>;
    type Row = Doubles<M>;
    type Out = f64;

    fn empty(self) -> MomentState<N> {
        MomentState { moments: [0.0; N], count: 0 }
    }

    #[inline(always)]
    fn add(self, state: MomentState<N>, Doubles(row): Doubles<M>) -> MomentState<N> {
        if !Self::is_counted(row) {
            return state;
        }
        let count = state.count + 1;
        MomentState {
            moments: F::add(state.moments, count as f64, row),
            count,
        }
    }

    #[inline(always)]
    fn add_rows<S: IsaSimd>(
        self,
        simd: S,
        state: MomentState<N>,
        columns: &[Column<'_, f64>; M],
        sel: Sel,
    ) -> MomentState<N> {
        add_blocks(self, simd, state, columns, sel)
    }

    #[inline(always)]
    fn merge(self, into: MomentState<N>, from: MomentState<N>) -> MomentState<N> {
        if from.count == 0 {
            into
        } else if into.count == 0 {
            from
        } else {
            let counts = (into.count, from.count);
            MomentState {
                moments: F::merge(into.moments, from.moments, counts),
                count: into.count + from.count,
            }
        }
    }

    #[inline(always)]
    fn finish(self, state: MomentState<N>) -> f64 {
        canonical((self.result)(state.moments, state.count as f64))
    }
}

/// `value`, with the NaN of NULL for any NaN.
#[inline(always)]
pub fn canonical(value: f64) -> f64 {
    if value.is_nan() {
        f64::NAN
    } else {
        value
    }
}

/// The mean of two groups, which keeps a mean both have without intermediate overflow.
#[inline(always)]
fn merged_mean(into: f64, from: f64, (into_count, from_count): (i64, i64)) -> f64 {
    pooled_mean(into, from, into_count as f64, from_count as f64)
}

/// The product of two counts over their sum.
#[inline(always)]
fn weighting((into, from): (i64, i64)) -> f64 {
    from as f64 * into as f64 / (into + from) as f64
}

/// Welford's mean and sum of squared differences from it.
#[derive(Copy, Clone)]
pub struct Variance;

impl Moments<2, 1> for Variance {
    const MEANS: [usize; 1] = [0];

    #[inline(always)]
    fn add([mean, sum]: [f64; 2], count: f64, [x]: [f64; 1]) -> [f64; 2] {
        let new_mean = mean + (x - mean) / count;
        [new_mean, sum + (x - new_mean) * (x - mean)]
    }

    #[inline(always)]
    fn add_differences<S: IsaSimd>(
        simd: S,
        [mean, sum]: [Lanes; 2],
        [x]: [Lanes; 1],
    ) -> [Lanes; 2] {
        [mean, add_product(simd, sum, x, x)]
    }

    #[inline(always)]
    fn merge(into: [f64; 2], from: [f64; 2], counts: (i64, i64)) -> [f64; 2] {
        let delta = into[0] - from[0];
        [
            merged_mean(into[0], from[0], counts),
            from[1] + into[1] + (delta * delta) * weighting(counts),
        ]
    }
}

impl Variance {
    pub fn population([_, sum]: [f64; 2], count: f64) -> f64 {
        if count > 0.0 {
            sum / count
        } else {
            f64::NAN
        }
    }

    pub fn sample([_, sum]: [f64; 2], count: f64) -> f64 {
        if count > 1.0 {
            sum / (count - 1.0)
        } else {
            f64::NAN
        }
    }

    pub fn population_deviation(moments: [f64; 2], count: f64) -> f64 {
        Self::population(moments, count).sqrt()
    }

    pub fn sample_deviation(moments: [f64; 2], count: f64) -> f64 {
        Self::sample(moments, count).sqrt()
    }
}

/// The means of `y` and `x` and the sum of the products of their differences.
#[derive(Copy, Clone)]
pub struct Covariance;

impl Moments<3, 2> for Covariance {
    const MEANS: [usize; 2] = [0, 1];

    #[inline(always)]
    fn add([mean_y, mean_x, sum_xy]: [f64; 3], count: f64, [y, x]: [f64; 2]) -> [f64; 3] {
        let new_x = mean_x + (x - mean_x) / count;
        [
            mean_y + (y - mean_y) / count,
            new_x,
            sum_xy + (y - mean_y) * (x - new_x),
        ]
    }

    #[inline(always)]
    fn add_differences<S: IsaSimd>(
        simd: S,
        [mean_y, mean_x, sum_xy]: [Lanes; 3],
        [y, x]: [Lanes; 2],
    ) -> [Lanes; 3] {
        [mean_y, mean_x, add_product(simd, sum_xy, x, y)]
    }

    #[inline(always)]
    fn merge(into: [f64; 3], from: [f64; 3], counts: (i64, i64)) -> [f64; 3] {
        let (delta_y, delta_x) = (into[0] - from[0], into[1] - from[1]);
        [
            merged_mean(into[0], from[0], counts),
            merged_mean(into[1], from[1], counts),
            from[2] + into[2] + (delta_y * delta_x) * weighting(counts),
        ]
    }
}

impl Covariance {
    pub fn population([_, _, sum_xy]: [f64; 3], count: f64) -> f64 {
        Variance::population([0.0, sum_xy], count)
    }

    pub fn sample([_, _, sum_xy]: [f64; 3], count: f64) -> f64 {
        Variance::sample([0.0, sum_xy], count)
    }
}

/// The means of `y` and `x`, the sums of their squared differences and that of the
/// products: `[mean_y, sum_yy, mean_x, sum_xx, sum_xy]`.
#[derive(Copy, Clone)]
pub struct Bivariate;

impl Moments<5, 2> for Bivariate {
    const MEANS: [usize; 2] = [0, 2];

    #[inline(always)]
    fn add(
        [mean_y, sum_yy, mean_x, sum_xx, sum_xy]: [f64; 5],
        count: f64,
        [y, x]: [f64; 2],
    ) -> [f64; 5] {
        let new_y = mean_y + (y - mean_y) / count;
        let new_x = mean_x + (x - mean_x) / count;
        [
            new_y,
            sum_yy + (y - new_y) * (y - mean_y),
            new_x,
            sum_xx + (x - new_x) * (x - mean_x),
            sum_xy + (y - mean_y) * (x - new_x),
        ]
    }

    #[inline(always)]
    fn add_differences<S: IsaSimd>(
        simd: S,
        [mean_y, sum_yy, mean_x, sum_xx, sum_xy]: [Lanes; 5],
        [y, x]: [Lanes; 2],
    ) -> [Lanes; 5] {
        [
            mean_y,
            add_product(simd, sum_yy, y, y),
            mean_x,
            add_product(simd, sum_xx, x, x),
            add_product(simd, sum_xy, x, y),
        ]
    }

    #[inline(always)]
    fn merge(into: [f64; 5], from: [f64; 5], counts: (i64, i64)) -> [f64; 5] {
        let (delta_y, delta_x) = (into[0] - from[0], into[2] - from[2]);
        let weighting = weighting(counts);
        [
            merged_mean(into[0], from[0], counts),
            from[1] + into[1] + (delta_y * delta_y) * weighting,
            merged_mean(into[2], from[2], counts),
            from[3] + into[3] + (delta_x * delta_x) * weighting,
            from[4] + into[4] + (delta_x * delta_y) * weighting,
        ]
    }
}

impl Bivariate {
    pub fn correlation([_, sum_yy, _, sum_xx, sum_xy]: [f64; 5], count: f64) -> f64 {
        if count <= 1.0 {
            return f64::NAN;
        }
        let product = sum_yy * sum_xx;
        let is_split = !product.is_finite() || (product == 0.0 && sum_yy != 0.0 && sum_xx != 0.0);
        let divisor = if is_split {
            sum_yy.sqrt() * sum_xx.sqrt()
        } else {
            product.sqrt()
        };
        if divisor == 0.0 {
            f64::NAN
        } else {
            (sum_xy / divisor).clamp(-1.0, 1.0)
        }
    }

    pub fn slope([_, _, _, sum_xx, sum_xy]: [f64; 5], count: f64) -> f64 {
        if count <= 0.0 || sum_xx == 0.0 {
            f64::NAN
        } else {
            sum_xy / sum_xx
        }
    }

    pub fn intercept(moments: [f64; 5], count: f64) -> f64 {
        moments[0] - moments[2] * Self::slope(moments, count)
    }

    pub fn r2([_, sum_yy, _, sum_xx, sum_xy]: [f64; 5], count: f64) -> f64 {
        if count <= 0.0 || sum_xx == 0.0 {
            f64::NAN
        } else if sum_yy == 0.0 {
            // a constant y over a varying x fits a horizontal line
            1.0
        } else {
            let r = Self::correlation([0.0, sum_yy, 0.0, sum_xx, sum_xy], count.max(2.0));
            r * r
        }
    }
}

/// The mean and the sums of the second and third powers of the differences from it.
#[derive(Copy, Clone)]
pub struct Skewness;

impl Moments<3, 1> for Skewness {
    const MEANS: [usize; 1] = [0];

    #[inline(always)]
    fn add([mean, m2, m3]: [f64; 3], count: f64, [x]: [f64; 1]) -> [f64; 3] {
        let delta = x - mean;
        let step = delta / count;
        let term = delta * step * (count - 1.0);
        [
            mean + step,
            m2 + term,
            m3 + term * step * (count - 2.0) - 3.0 * step * m2,
        ]
    }

    #[inline(always)]
    fn add_differences<S: IsaSimd>(
        simd: S,
        [mean, m2, m3]: [Lanes; 3],
        [x]: [Lanes; 1],
    ) -> [Lanes; 3] {
        let square = x * x;
        [mean, m2 + square, add_product(simd, m3, square, x)]
    }

    #[inline(always)]
    fn merge(into: [f64; 3], from: [f64; 3], counts: (i64, i64)) -> [f64; 3] {
        let [_, m2_a, m3_a] = into;
        let [_, m2_b, m3_b] = from;
        let (a, b) = (counts.0 as f64, counts.1 as f64);
        let count = a + b;
        let delta = from[0] - into[0];
        let delta2 = delta * delta;
        let delta3 = delta2 * delta;
        [
            pooled_mean(into[0], from[0], a, b),
            m2_a + m2_b + delta2 * a * b / count,
            m3_a + m3_b
                + delta3 * a * b * (a - b) / (count * count)
                + 3.0 * delta * (a * m2_b - b * m2_a) / count,
        ]
    }
}

#[inline(always)]
fn pooled_mean(a: f64, b: f64, a_count: f64, b_count: f64) -> f64 {
    if a == b {
        return a;
    }
    let total = a_count + b_count;
    let weight_b = if total.is_finite() {
        b_count / total
    } else {
        (b_count * 0.5) / (a_count * 0.5 + b_count * 0.5)
    };
    let delta = b - a;
    if delta.is_finite() {
        a + delta * weight_b
    } else {
        let weight_a = if total.is_finite() {
            a_count / total
        } else {
            (a_count * 0.5) / (a_count * 0.5 + b_count * 0.5)
        };
        a * weight_a + b * weight_b
    }
}

impl Skewness {
    /// NULL for a group of one value, or of equal values.
    pub fn population([_, m2, m3]: [f64; 3], count: f64) -> f64 {
        if count < 1.0 || m2 == 0.0 {
            f64::NAN
        } else {
            count.sqrt() * ((m3 / m2) / m2.sqrt())
        }
    }

    pub fn sample([_, m2, m3]: [f64; 3], count: f64) -> f64 {
        if count < 3.0 || m2 == 0.0 {
            f64::NAN
        } else {
            (count * (count - 1.0).sqrt() / (count - 2.0)) * ((m3 / m2) / m2.sqrt())
        }
    }
}

/// The mean and the sums of the second to fourth powers of the differences from it.
#[derive(Copy, Clone)]
pub struct Kurtosis;

impl Moments<4, 1> for Kurtosis {
    const MEANS: [usize; 1] = [0];

    #[inline(always)]
    fn add([mean, m2, m3, m4]: [f64; 4], count: f64, [x]: [f64; 1]) -> [f64; 4] {
        let delta = x - mean;
        let step = delta / count;
        let step2 = step * step;
        let term = delta * step * (count - 1.0);
        let shape = count * count - 3.0 * count + 3.0;
        [
            mean + step,
            m2 + term,
            m3 + term * step * (count - 2.0) - 3.0 * step * m2,
            m4 + term * step2 * shape + 6.0 * step2 * m2 - 4.0 * step * m3,
        ]
    }

    #[inline(always)]
    fn add_differences<S: IsaSimd>(
        simd: S,
        [mean, m2, m3, m4]: [Lanes; 4],
        [x]: [Lanes; 1],
    ) -> [Lanes; 4] {
        let square = x * x;
        [
            mean,
            m2 + square,
            add_product(simd, m3, square, x),
            add_product(simd, m4, square, square),
        ]
    }

    #[inline(always)]
    fn merge(into: [f64; 4], from: [f64; 4], counts: (i64, i64)) -> [f64; 4] {
        let [mean_a, m2_a, m3_a, m4_a] = into;
        let [mean_b, m2_b, m3_b, m4_b] = from;
        let [mean, m2, m3] = Skewness::merge([mean_a, m2_a, m3_a], [mean_b, m2_b, m3_b], counts);
        let (a, b) = (counts.0 as f64, counts.1 as f64);
        let count = a + b;
        let delta = mean_b - mean_a;
        let delta2 = delta * delta;
        let delta4 = delta2 * delta * delta;
        let m4 = m4_a
            + m4_b
            + delta4 * a * b * (a * a - a * b + b * b) / (count * count * count)
            + 6.0 * delta2 * (a * a * m2_b + b * b * m2_a) / (count * count)
            + 4.0 * delta * (a * m3_b - b * m3_a) / count;
        [mean, m2, m3, m4]
    }
}

impl Kurtosis {
    /// NULL for a group of one value, or of equal values.
    pub fn population([_, m2, _, m4]: [f64; 4], count: f64) -> f64 {
        if count < 1.0 || m2 == 0.0 {
            f64::NAN
        } else {
            count * ((m4 / m2) / m2) - 3.0
        }
    }

    pub fn sample([_, m2, _, m4]: [f64; 4], count: f64) -> f64 {
        if count < 4.0 || m2 == 0.0 {
            return f64::NAN;
        }
        let excess = count * ((m4 / m2) / m2) - 3.0;
        ((count - 1.0) / ((count - 2.0) * (count - 3.0))) * ((count + 1.0) * excess + 6.0)
    }
}

/// `weighted_avg(value, weight)`: a zero weight does not count.
#[derive(Copy, Clone)]
pub struct WeightedAverage;

/// A sum of products and that of their weights.
#[derive(Copy, Clone)]
#[repr(C, packed)]
pub struct WeightedSum {
    sum: f64,
    weights: f64,
}

/// The sums of the products and of the weights of a block, and the sign bits of all its
/// weights.
#[inline(always)]
fn weighted_sum<S: IsaSimd>(simd: S, block: [&[f64]; 2]) -> (WeightedSum, u64) {
    let (sum, weights, signs) = reduce_columns(
        simd,
        block,
        [-0.0, 0.0],
        (Lanes::splat(-0.0), Lanes::splat(0.0), Simd::splat(0)),
        #[inline(always)]
        |(sum, weights, signs), [value, weight]: [Lanes; 2]| {
            (
                add_product(simd, sum, value, weight),
                weights + weight,
                signs | weight.to_bits(),
            )
        },
        #[inline(always)]
        |a, b| (a.0 + b.0, a.1 + b.1, a.2 | b.2),
    );
    let sum = WeightedSum {
        sum: sum.reduce_sum(),
        weights: weights.reduce_sum(),
    };
    (sum, signs.reduce_or() & (1 << 63))
}

impl WeightedSum {
    /// Whether every row of a block with these sums is one that counts or adds nothing: a
    /// zero may have the sign of a product with a weight of 0.
    #[inline(always)]
    fn is_sound(self) -> bool {
        let (sum, weights) = (self.sum, self.weights);
        sum.is_finite() && weights.is_finite() && sum != 0.0
    }
}

impl Blocks<2> for WeightedAverage {
    #[inline(always)]
    fn is_counted([value, weight]: [f64; 2]) -> bool {
        value.is_finite() & weight.is_finite() & (weight != 0.0)
    }

    #[inline(always)]
    fn state_of<S: IsaSimd>(self, simd: S, block: [&[f64]; 2]) -> Option<WeightedSum> {
        let (sum, _) = weighted_sum(simd, block);
        sum.is_sound().then_some(sum)
    }
}

impl Fold for WeightedAverage {
    type State = WeightedSum;
    type Row = Doubles<2>;
    type Out = f64;

    fn empty(self) -> WeightedSum {
        WeightedSum { sum: -0.0, weights: 0.0 }
    }

    #[inline(always)]
    fn add(self, state: WeightedSum, Doubles([value, weight]): Doubles<2>) -> WeightedSum {
        let is_row = Self::is_counted([value, weight]);
        WeightedSum {
            sum: state.sum + if is_row { value * weight } else { -0.0 },
            weights: state.weights + if is_row { weight } else { 0.0 },
        }
    }

    #[inline(always)]
    fn add_rows<S: IsaSimd>(
        self,
        simd: S,
        state: WeightedSum,
        columns: &[Column<'_, f64>; 2],
        sel: Sel,
    ) -> WeightedSum {
        add_blocks(self, simd, state, columns, sel)
    }

    #[inline(always)]
    fn merge(self, into: WeightedSum, from: WeightedSum) -> WeightedSum {
        WeightedSum {
            sum: into.sum + from.sum,
            weights: into.weights + from.weights,
        }
    }

    #[inline(always)]
    fn finish(self, state: WeightedSum) -> f64 {
        canonical(state.sum / state.weights)
    }
}

/// `vwap(price, volume)`: only a positive volume counts.
#[derive(Copy, Clone)]
pub struct Vwap;

impl Blocks<2> for Vwap {
    #[inline(always)]
    fn is_counted([price, volume]: [f64; 2]) -> bool {
        price.is_finite() & volume.is_finite() & (volume > 0.0)
    }

    #[inline(always)]
    fn state_of<S: IsaSimd>(self, simd: S, block: [&[f64]; 2]) -> Option<WeightedSum> {
        let (sum, signs) = weighted_sum(simd, block);
        (sum.is_sound() && signs == 0).then_some(sum)
    }
}

impl Fold for Vwap {
    type State = WeightedSum;
    type Row = Doubles<2>;
    type Out = f64;

    fn empty(self) -> WeightedSum {
        WeightedSum { sum: -0.0, weights: 0.0 }
    }

    #[inline(always)]
    fn add(self, state: WeightedSum, Doubles([price, volume]): Doubles<2>) -> WeightedSum {
        let is_row = Self::is_counted([price, volume]);
        WeightedSum {
            sum: state.sum + if is_row { price * volume } else { -0.0 },
            weights: state.weights + if is_row { volume } else { 0.0 },
        }
    }

    #[inline(always)]
    fn add_rows<S: IsaSimd>(
        self,
        simd: S,
        state: WeightedSum,
        columns: &[Column<'_, f64>; 2],
        sel: Sel,
    ) -> WeightedSum {
        add_blocks(self, simd, state, columns, sel)
    }

    #[inline(always)]
    fn merge(self, into: WeightedSum, from: WeightedSum) -> WeightedSum {
        WeightedSum {
            sum: into.sum + from.sum,
            weights: into.weights + from.weights,
        }
    }

    #[inline(always)]
    fn finish(self, state: WeightedSum) -> f64 {
        canonical(state.sum / state.weights)
    }
}

/// `weighted_stddev(value, weight)` with weights that are frequencies, or reliability
/// weights for `IS_RELIABILITY`: a zero weight does not count, and a negative one
/// makes the result NULL.
#[derive(Copy, Clone)]
pub struct WeightedDeviation<const IS_RELIABILITY: bool>;

/// West's recurrence. All fields are NaN once a weight was negative.
#[derive(Copy, Clone)]
#[repr(C, packed)]
pub struct WeightedMoments {
    weights: f64,
    squared_weights: f64,
    mean: f64,
    sum: f64,
}

impl WeightedMoments {
    const NULL: Self = Self {
        weights: f64::NAN,
        squared_weights: f64::NAN,
        mean: f64::NAN,
        sum: f64::NAN,
    };

    #[cfg(test)]
    pub(crate) fn mean_for_test(self) -> f64 {
        self.mean
    }
}

impl<const IS_RELIABILITY: bool> Blocks<2> for WeightedDeviation<IS_RELIABILITY> {
    #[inline(always)]
    fn is_counted([value, weight]: [f64; 2]) -> bool {
        value.is_finite() & weight.is_finite() & (weight != 0.0)
    }

    #[inline(always)]
    fn state_of<S: IsaSimd>(self, simd: S, block: [&[f64]; 2]) -> Option<WeightedMoments> {
        let first = *block[0].first()?;
        let zero = Lanes::splat(0.0);
        let (weights, sum, signs) = reduce_columns(
            simd,
            block,
            [first, 0.0],
            (zero, zero, Simd::splat(0)),
            #[inline(always)]
            |(weights, sum, signs), [value, weight]: [Lanes; 2]| {
                (
                    weights + weight,
                    add_product(simd, sum, value - Lanes::splat(first), weight),
                    signs | weight.to_bits(),
                )
            },
            #[inline(always)]
            |a, b| (a.0 + b.0, a.1 + b.1, a.2 | b.2),
        );
        let weights = weights.reduce_sum();
        let mean = first + sum.reduce_sum() / weights;
        let is_negative = signs.reduce_or() >> 63 != 0;
        if is_negative || !mean.is_finite() || !weights.is_finite() {
            return None;
        }
        let [squared_weights, sum] = reduce_columns(
            simd,
            block,
            [mean, 0.0],
            [zero; 2],
            #[inline(always)]
            |[squared_weights, sum], [value, weight]: [Lanes; 2]| {
                let difference = value - Lanes::splat(mean);
                [
                    add_product(simd, squared_weights, weight, weight),
                    add_product(simd, sum, difference * difference, weight),
                ]
            },
            join,
        )
        .map(|sum| sum.reduce_sum());
        let is_finite = squared_weights.is_finite() && sum.is_finite();
        is_finite.then_some(WeightedMoments { weights, squared_weights, mean, sum })
    }
}

impl<const IS_RELIABILITY: bool> Fold for WeightedDeviation<IS_RELIABILITY> {
    type State = WeightedMoments;
    type Row = Doubles<2>;
    type Out = f64;

    fn empty(self) -> WeightedMoments {
        WeightedMoments {
            weights: 0.0,
            squared_weights: 0.0,
            mean: 0.0,
            sum: 0.0,
        }
    }

    #[inline(always)]
    fn add(self, state: WeightedMoments, Doubles([value, weight]): Doubles<2>) -> WeightedMoments {
        if !Self::is_counted([value, weight]) {
            return state;
        }
        if weight < 0.0 {
            return WeightedMoments::NULL;
        }
        // the first row is its own mean: its difference is 0, whose products cannot overflow
        let old_mean = if state.weights == 0.0 {
            value
        } else {
            state.mean
        };
        let weights = state.weights + weight;
        let delta = value - old_mean;
        let mean = old_mean + (weight / weights) * delta;
        WeightedMoments {
            weights,
            squared_weights: state.squared_weights + weight * weight,
            mean,
            // in this order a product past the range of a DOUBLE makes the result NULL, even where
            // the new mean absorbs the old one and `value - mean` is 0
            sum: state.sum + weight * delta * (value - mean),
        }
    }

    #[inline(always)]
    fn add_rows<S: IsaSimd>(
        self,
        simd: S,
        state: WeightedMoments,
        columns: &[Column<'_, f64>; 2],
        sel: Sel,
    ) -> WeightedMoments {
        add_blocks(self, simd, state, columns, sel)
    }

    #[inline(always)]
    fn merge(self, into: WeightedMoments, from: WeightedMoments) -> WeightedMoments {
        // weights are positive, so only a state of no rows has a sum of 0
        let (into_weights, from_weights) = (into.weights, from.weights);
        if from_weights == 0.0 || into_weights.is_nan() {
            return into;
        }
        if into_weights == 0.0 || from_weights.is_nan() {
            return from;
        }
        let weights = from_weights + into_weights;
        let delta = from.mean - into.mean;
        let mean = pooled_mean(into.mean, from.mean, into_weights, from_weights);
        let spread = (from_weights * delta) / weights * (into_weights * delta);
        WeightedMoments {
            weights,
            squared_weights: from.squared_weights + into.squared_weights,
            mean,
            sum: from.sum + into.sum + spread,
        }
    }

    #[inline(always)]
    fn finish(self, state: WeightedMoments) -> f64 {
        let lost = if IS_RELIABILITY {
            state.squared_weights / state.weights
        } else {
            1.0
        };
        let divisor = state.weights - lost;
        if divisor <= 0.0 {
            f64::NAN
        } else {
            canonical((state.sum / divisor).sqrt())
        }
    }
}
