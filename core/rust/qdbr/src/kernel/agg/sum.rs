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

//! `sum`, `avg`, `ksum`, `nsum` and `geomean` of plain numbers, and the sum of
//! LONG256 values.
//!
//! A sum of floating-point values starts at -0.0, the zero that keeps the sign of
//! what is added to it, so a sum of values that are all -0.0 is -0.0 in any split
//! of its rows.

use crate::kernel::agg::fold::{each_pair, fits_i64_simd, is_finite_f64_simd, Fold, Row};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::limbs::{sum_words, SIGN};
use crate::kernel::agg::runs::{count, reduce, reduce_present, BLOCK, LANES};
use crate::kernel::agg::types::{numbers, Bool, Long256, Nullable, Short, LONG_NULL};
use crate::kernel::agg::{Aggregate, Finish, SharedStates, State, States};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::ops::kernels::Lane;
use crate::kernel::expr::ops::vmath;
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use std::hint::select_unpredictable;
use std::marker::PhantomData;
use std::ops::{Add, Sub};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{Select, Simd};

type Longs = Simd<i64, LANES>;
type Doubles = Simd<f64, LANES>;

/// An integer that `sum` and `avg` add up.
pub trait Whole: Nullable + Send + Sync {
    fn widen(self) -> i64;

    /// The value, or `i64::MIN` for NULL.
    #[inline(always)]
    fn integer(self) -> i64 {
        select_unpredictable(self.is_null(), i64::MIN, self.widen())
    }

    /// The sum of the values that are not NULL, modulo 2^64, and their number.
    fn sum_run<S: IsaSimd>(simd: S, values: &[Self]) -> (i64, i64);
}

/// The sums of two parts of the values and the numbers of their NULLs, added up.
#[inline(always)]
fn join<A: Add<Output = A>, B: Add<Output = B>>(a: (A, B), b: (A, B)) -> (A, B) {
    (a.0 + b.0, a.1 + b.1)
}

impl Whole for i64 {
    #[inline(always)]
    fn widen(self) -> i64 {
        self
    }

    /// NULL adds up like any number, and the count of the NULLs takes it back.
    #[inline(always)]
    fn sum_run<S: IsaSimd>(simd: S, values: &[Self]) -> (i64, i64) {
        let zero = Longs::splat(0);
        let (sum, nulls) = reduce(
            simd,
            values,
            0,
            (zero, zero),
            #[inline(always)]
            |(sum, nulls), values: Longs| {
                let is_null = values.simd_eq(Longs::splat(LONG_NULL));
                (sum + values, simd.add_mask(nulls, is_null))
            },
            join,
        );
        let nulls = nulls.reduce_sum();
        (
            sum.reduce_sum().wrapping_sub(nulls.wrapping_mul(LONG_NULL)),
            values.len() as i64 - nulls,
        )
    }
}

impl Whole for i32 {
    #[inline(always)]
    fn widen(self) -> i64 {
        self as i64
    }

    /// NULL adds up like any number, and the count of the NULLs takes it back.
    #[inline(always)]
    fn sum_run<S: IsaSimd>(simd: S, values: &[Self]) -> (i64, i64) {
        // a lane counts this many
        const RUN: usize = 1 << 30;
        let mut total = (0, 0);
        for values in values.chunks(RUN) {
            let (sum, nulls) = reduce(
                simd,
                values,
                0,
                (Simd::splat(0), Simd::splat(0)),
                #[inline(always)]
                |(sum, nulls): (Simd<i64, 16>, Simd<i32, 16>), values| {
                    let is_null = values.simd_eq(Simd::splat(Self::NULL));
                    (sum + values.cast::<i64>(), simd.add_mask(nulls, is_null))
                },
                join,
            );
            let nulls = nulls.cast::<i64>().reduce_sum();
            let sum = sum.reduce_sum() - nulls * Self::NULL as i64;
            total = join(total, (sum, values.len() as i64 - nulls));
        }
        total
    }
}

/// The sum of numbers of up to 16 bits, NULLs among them.
#[inline(always)]
pub fn sum_shorts<S: IsaSimd, T: Lane>(
    simd: S,
    values: &[T],
    widen: impl Fn(Simd<T, 32>) -> Simd<i16, 32>,
) -> i64 {
    // as many of them add up in 32 bits
    const RUN: usize = 1 << 15;
    let mut total = 0;
    for values in values.chunks(RUN) {
        let sum = reduce(
            simd,
            values,
            T::default(),
            Simd::splat(0),
            #[inline(always)]
            |sum, values| simd.add_pairs(sum, widen(values)),
            #[inline(always)]
            |a, b| a + b,
        );
        total += sum.reduce_sum() as i64;
    }
    total
}

impl Whole for Short {
    #[inline(always)]
    fn widen(self) -> i64 {
        self.0 as i64
    }

    #[inline(always)]
    fn sum_run<S: IsaSimd>(simd: S, values: &[Self]) -> (i64, i64) {
        let sum = sum_shorts(
            simd,
            numbers(values),
            #[inline(always)]
            |values: Simd<i16, 32>| values,
        );
        (sum, values.len() as i64)
    }
}

impl Whole for Bool {
    #[inline(always)]
    fn widen(self) -> i64 {
        (self.0 == 1) as i64
    }

    #[inline(always)]
    fn sum_run<S: IsaSimd>(simd: S, values: &[Self]) -> (i64, i64) {
        let trues = count(
            simd,
            numbers(values),
            0,
            #[inline(always)]
            |values: Simd<u8, 64>| values.simd_eq(Simd::splat(1)),
        );
        (trues, values.len() as i64)
    }
}

/// The exact sum of the values that are not NULL, and their number.
///
/// Two sums that add no NULL give it. With the sign bit turned over NULL is 0, and the
/// numbers have no sign: `high` adds their high halves, which 64 bits hold, and `all` the
/// numbers modulo 2^64, which leaves the sum of the low halves once `high` is taken off.
#[inline(always)]
pub fn sum_exactly<S: IsaSimd>(simd: S, values: &[i64]) -> (i128, i64) {
    let zero = Simd::<u64, LANES>::splat(0);
    let (all, high, nulls) = reduce(
        simd,
        values,
        LONG_NULL,
        (zero, zero, Longs::splat(0)),
        #[inline(always)]
        |(all, high, nulls), values: Longs| {
            let values = values.cast::<u64>() ^ Simd::splat(LONG_NULL as u64);
            let is_null = values.simd_eq(zero);
            (
                all + values,
                high + (values >> Simd::splat(32)),
                simd.add_mask(nulls, is_null),
            )
        },
        #[inline(always)]
        |a, b| (a.0 + b.0, a.1 + b.1, a.2 + b.2),
    );
    // the padding counted as NULL
    let count = values.len().next_multiple_of(LANES) as i64 - nulls.reduce_sum();
    let high = high.reduce_sum();
    let low = all.reduce_sum().wrapping_sub(high << 32);
    let sum = ((high as i128) << 32) + low as i128 + count as i128 * LONG_NULL as i128;
    (sum, count)
}

/// A sum of whole numbers, modulo 2^64, and how many it has.
#[derive(Copy, Clone)]
#[repr(C, packed)]
pub struct Counted {
    sum: i64,
    count: i64,
}

impl Counted {
    #[inline(always)]
    fn plus(self, sum: i64, count: i64) -> Self {
        Self {
            sum: self.sum.wrapping_add(sum),
            count: self.count + count,
        }
    }

    pub fn count(self) -> i64 {
        self.count
    }

    /// The mean of values whose sum is far from the limits of a LONG.
    #[inline(always)]
    fn mean(self) -> f64 {
        mean(self.sum as f64, self.count)
    }

    /// NULL without values, whatever a sum of some wraps to.
    #[inline(always)]
    pub fn sum(self) -> i64 {
        if self.count > 0 {
            self.sum
        } else {
            LONG_NULL
        }
    }
}

/// `sum` of LONG, and of other integers whose `count` a query also asks for. It wraps, and
/// the count tells a sum of no values from one that wraps to NULL, so the sum of the rows does
/// not depend on their order.
#[derive(Copy, Clone, Default)]
pub struct SumCounted<T>(PhantomData<T>);

impl<T: Whole> Fold for SumCounted<T> {
    type State = Counted;
    type Row = T;
    type Out = i64;

    const HAS_RUNS: bool = true;
    const SUMS_INTEGERS: bool = true;
    const WRAPS_INTEGERS: bool = true;
    const HAS_NO_NULL_UPDATE: bool = true;

    #[inline(always)]
    fn has_no_nulls<S: IsaSimd>(simd: S, rows: &[T]) -> bool {
        T::has_no_nulls(simd, rows)
    }

    #[inline(always)]
    fn is_null_row(row: T) -> bool {
        row.is_null()
    }

    #[inline(always)]
    fn add_to_present(self, state: State, value: T) {
        let held = state.read::<Counted>();
        state.write(Counted {
            sum: held.sum.wrapping_add(value.widen()),
            count: held.count + 1,
        });
    }

    #[inline(always)]
    fn integer(value: T) -> i64 {
        value.integer()
    }

    #[inline(always)]
    fn of_sum(self, sum: i64, count: i64) -> Counted {
        Counted { sum, count }
    }

    fn empty(self) -> Counted {
        Counted { sum: 0, count: 0 }
    }

    #[inline(always)]
    fn add(self, state: Counted, value: T) -> Counted {
        let is_value = !value.is_null();
        let sum = if is_value { value.widen() } else { 0 };
        state.plus(sum, is_value as i64)
    }

    #[inline(always)]
    fn add_run<S: IsaSimd>(self, simd: S, state: Counted, values: &[T]) -> Counted {
        let (sum, count) = T::sum_run(simd, values);
        state.plus(sum, count)
    }

    #[inline(always)]
    fn merge(self, into: Counted, from: Counted) -> Counted {
        into.plus(from.sum, from.count)
    }

    #[inline(always)]
    fn finish(self, state: Counted) -> i64 {
        state.sum()
    }
}

/// `sum` of integers of up to 32 bits: NULL without values. A sum gets as low as NULL only
/// after 2^32 rows of the smallest values, so the state needs nothing next to it.
#[derive(Copy, Clone, Default)]
pub struct SumNarrow<T>(PhantomData<T>);

impl<T: Whole> SumNarrow<T> {
    #[inline(always)]
    fn plus(state: i64, sum: i64, is_value: bool) -> i64 {
        let start = if state == LONG_NULL { 0 } else { state };
        select_unpredictable(is_value, start.wrapping_add(sum), state)
    }
}

impl<T: Whole> Fold for SumNarrow<T> {
    type State = i64;
    type Row = T;
    type Out = i64;

    const HAS_RUNS: bool = true;
    const SUMS_INTEGERS: bool = true;
    const HAS_NO_NULL_UPDATE: bool = true;

    #[inline(always)]
    fn has_no_nulls<S: IsaSimd>(simd: S, rows: &[T]) -> bool {
        T::has_no_nulls(simd, rows)
    }

    #[inline(always)]
    fn is_null_row(row: T) -> bool {
        row.is_null()
    }

    #[inline(always)]
    fn add_to_present(self, state: State, value: T) {
        let held = state.read::<i64>();
        let start = if held == LONG_NULL { 0 } else { held };
        state.write(start.wrapping_add(value.widen()));
    }

    #[inline(always)]
    fn integer(value: T) -> i64 {
        value.integer()
    }

    #[inline(always)]
    fn of_sum(self, sum: i64, _count: i64) -> i64 {
        sum
    }

    fn empty(self) -> i64 {
        LONG_NULL
    }

    #[inline(always)]
    fn add(self, state: i64, value: T) -> i64 {
        Self::plus(state, value.widen(), !value.is_null())
    }

    #[inline(always)]
    fn add_run<S: IsaSimd>(self, simd: S, state: i64, values: &[T]) -> i64 {
        let (sum, count) = T::sum_run(simd, values);
        Self::plus(state, sum, count > 0)
    }

    #[inline(always)]
    fn merge(self, into: i64, from: i64) -> i64 {
        Self::plus(into, from, from != LONG_NULL)
    }

    #[inline(always)]
    fn finish(self, state: i64) -> i64 {
        state
    }
}

/// `sum(DOUBLE)` and `sum(FLOAT)`: NaN is NULL, infinities add up, and those of both signs
/// give a NaN, which stays. The state of no values is another NaN, which no sum gives.
#[derive(Copy, Clone, Default)]
pub struct SumFloat<T>(PhantomData<T>);

macro_rules! sum_float {
    ($ty:ident, $mask_ty:ident, $mask_add:ident, $sum_run:ident) => {
        /// `sum` plus the values that are not NaN, and their number. It adds up block by block,
        /// so that the result does not depend on how many blocks a run has.
        #[inline(always)]
        fn $sum_run<S: IsaSimd>(simd: S, mut sum: $ty, values: &[$ty]) -> ($ty, i64) {
            const N: usize = 64 / size_of::<$ty>();
            let start = Simd::<$ty, N>::splat(-0.0);
            let mut count = 0i64;
            for block in values.chunks(BLOCK) {
                let all = reduce(
                    simd,
                    block,
                    -0.0,
                    start,
                    #[inline(always)]
                    |sum, values| sum + values,
                    #[inline(always)]
                    |a, b| a + b,
                )
                .reduce_sum();
                if all.is_finite() && (!sum.is_finite() || (sum + all).is_finite()) {
                    sum += all;
                    count += block.len() as i64;
                    continue;
                }
                if !all.is_nan() {
                    // Partial lane sums overflowed to +/-Inf or an Inf is present; re-add in exact
                    // row order so cancelling extreme finite values stay finite.
                    for &v in block {
                        if !v.is_nan() {
                            sum += v;
                            count += 1;
                        }
                    }
                    continue;
                }
                // Positive `is_present` mask lets AVX-512 share one `vcmpord` mask between
                // masked float add (`vaddpd/ps {k}`) and masked count (`vpaddq/d {k}`).
                let (present, present_count) = reduce(
                    simd,
                    block,
                    <$ty>::NAN,
                    (start, Simd::<$mask_ty, N>::splat(0)),
                    #[inline(always)]
                    |(sum, present_count), values: Simd<$ty, N>| {
                        let is_present = values.simd_eq(values);
                        (
                            simd.$mask_add(sum, is_present, values),
                            simd.add_mask(present_count, is_present),
                        )
                    },
                    join,
                );
                let present_sum = present.reduce_sum();
                if present_sum.is_finite() && (!sum.is_finite() || (sum + present_sum).is_finite())
                {
                    sum += present_sum;
                    count += present_count.cast::<i64>().reduce_sum();
                } else {
                    for &v in block {
                        if !v.is_nan() {
                            sum += v;
                            count += 1;
                        }
                    }
                }
            }
            (sum, count)
        }

        impl SumFloat<$ty> {
            const NONE: $ty = $ty::from_bits($ty::NAN.to_bits() | 1);

            /// The sum that `state` has, one that adds nothing without values.
            #[inline(always)]
            fn sum_of(state: $ty) -> $ty {
                if state.to_bits() == Self::NONE.to_bits() {
                    -0.0
                } else {
                    state
                }
            }

            #[inline(always)]
            fn plus(state: $ty, sum: $ty, is_value: bool) -> $ty {
                select_unpredictable(is_value, Self::sum_of(state) + sum, state)
            }
        }

        impl Fold for SumFloat<$ty> {
            type State = $ty;
            type Row = $ty;
            type Out = $ty;

            const HAS_RUNS: bool = true;
            const SUMS_FLOATS: bool = size_of::<$ty>() == size_of::<f64>();

            #[inline(always)]
            fn float_value(row: $ty) -> f64 {
                row as f64
            }

            #[inline(always)]
            fn of_float_sum(self, sum: f64, _count: i64) -> $ty {
                sum as $ty
            }

            #[inline(always)]
            fn is_finite_float_state(state: $ty) -> bool {
                state.is_finite()
            }

            #[inline(always)]
            fn fits_tally<S: IsaSimd>(_simd: S, rows: &[$ty]) -> bool {
                if size_of::<$ty>() != size_of::<f64>() {
                    return false;
                }
                // SAFETY: `size_of::<$ty>() == size_of::<f64>()` only for `f64`.
                let floats =
                    unsafe { std::slice::from_raw_parts(rows.as_ptr() as *const f64, rows.len()) };
                is_finite_f64_simd(floats)
            }

            fn empty(self) -> $ty {
                Self::NONE
            }

            #[inline(always)]
            fn add(self, state: $ty, value: $ty) -> $ty {
                Self::plus(state, value, !value.is_nan())
            }

            #[inline(always)]
            fn add_run<S: IsaSimd>(self, simd: S, state: $ty, values: &[$ty]) -> $ty {
                let (sum, count) = $sum_run(simd, Self::sum_of(state), values);
                if count > 0 {
                    sum
                } else {
                    state
                }
            }

            #[inline(always)]
            fn merge(self, into: $ty, from: $ty) -> $ty {
                Self::plus(into, from, from.to_bits() != Self::NONE.to_bits())
            }

            #[inline(always)]
            fn finish(self, state: $ty) -> $ty {
                if state.is_nan() {
                    $ty::NAN
                } else {
                    state
                }
            }
        }
    };
}

sum_float!(f64, i64, mask_add_f64, sum_doubles);
sum_float!(f32, i32, mask_add_f32, sum_floats);

/// A sum of doubles and how many it has.
#[derive(Copy, Clone)]
#[repr(C, packed)]
pub struct Mean {
    sum: f64,
    count: i64,
}

impl Mean {
    const EMPTY: Self = Self { sum: -0.0, count: 0 };

    #[inline(always)]
    fn plus(self, sum: f64, count: i64) -> Self {
        Self { sum: self.sum + sum, count: self.count + count }
    }

    pub fn count(self) -> i64 {
        self.count
    }

    #[inline(always)]
    fn get(self) -> f64 {
        mean(self.sum, self.count)
    }

    /// The sum of doubles as `sum` gives it, NULL without values.
    #[inline(always)]
    pub fn sum(self) -> f64 {
        let sum = self.sum;
        if self.count == 0 || sum.is_nan() {
            f64::NAN
        } else {
            sum
        }
    }
}

/// The mean of `count` values, NULL of none.
#[inline(always)]
fn mean(sum: f64, count: i64) -> f64 {
    let mean = sum / count as f64;
    // the NaN of a mean of no values, or of infinities of both signs, is the one NULL has
    if mean.is_nan() {
        f64::NAN
    } else {
        mean
    }
}

/// `avg` of types of up to 16 bits without a NULL. Their sum stays far from the limits of a
/// LONG, so it is exact, and a row takes fewer instructions than with a double.
#[derive(Copy, Clone, Default)]
pub struct AvgNarrow<T>(SumCounted<T>);

impl<T: Whole> Fold for AvgNarrow<T> {
    type State = Counted;
    type Row = T;
    type Out = f64;

    const HAS_RUNS: bool = true;
    const IS_LIGHT: bool = true;
    const SUMS_INTEGERS: bool = true;
    const HAS_NO_NULL_UPDATE: bool = true;

    #[inline(always)]
    fn has_no_nulls<S: IsaSimd>(simd: S, rows: &[T]) -> bool {
        T::has_no_nulls(simd, rows)
    }

    #[inline(always)]
    fn is_null_row(row: T) -> bool {
        row.is_null()
    }

    #[inline(always)]
    fn add_to_present(self, state: State, value: T) {
        self.0.add_to_present(state, value);
    }

    #[inline(always)]
    fn integer(value: T) -> i64 {
        value.integer()
    }

    #[inline(always)]
    fn of_sum(self, sum: i64, count: i64) -> Counted {
        Counted { sum, count }
    }

    fn empty(self) -> Counted {
        const { assert!(size_of::<T>() <= 2) };
        self.0.empty()
    }

    #[inline(always)]
    fn add(self, state: Counted, value: T) -> Counted {
        self.0.add(state, value)
    }

    #[inline(always)]
    fn add_run<S: IsaSimd>(self, simd: S, state: Counted, values: &[T]) -> Counted {
        self.0.add_run(simd, state, values)
    }

    #[inline(always)]
    fn merge(self, into: Counted, from: Counted) -> Counted {
        self.0.merge(into, from)
    }

    #[inline(always)]
    fn finish(self, state: Counted) -> f64 {
        state.mean()
    }
}

/// An exact 128-bit integer sum of LONGs and how many it has, avoiding f64 rounding loss above 2^53.
#[derive(Copy, Clone, Default)]
#[repr(C, packed)]
pub struct MeanLong {
    sum_lo: u64,
    sum_hi: i64,
    count: i64,
}

impl MeanLong {
    const EMPTY: Self = Self { sum_lo: 0, sum_hi: 0, count: 0 };

    #[inline(always)]
    fn from_parts(sum: i128, count: i64) -> Self {
        Self {
            sum_lo: sum as u64,
            sum_hi: (sum >> 64) as i64,
            count,
        }
    }

    #[inline(always)]
    fn sum(self) -> i128 {
        ((self.sum_hi as i128) << 64) | (self.sum_lo as i128)
    }

    #[inline(always)]
    fn plus(self, sum: i128, count: i64) -> Self {
        Self::from_parts(self.sum().wrapping_add(sum), self.count + count)
    }

    pub fn count(self) -> i64 {
        self.count
    }

    #[inline(always)]
    fn get(self) -> f64 {
        if self.count == 0 {
            f64::NAN
        } else {
            self.sum() as f64 / self.count as f64
        }
    }
}

/// `avg` of INT (doubles) and LONG (exact 128-bit sum).
#[derive(Copy, Clone, Default)]
pub struct AvgWhole<T>(PhantomData<T>);

/// An integer whose runs `avg` adds up.
pub trait Averaged: Whole {
    type State: Copy + 'static;

    fn empty_state() -> Self::State;
    fn add_value(state: Self::State, value: Self) -> Self::State;
    fn add_present(state: Self::State, value: Self) -> Self::State;
    fn of_i64_sum(sum: i64, count: i64) -> Self::State;
    fn add_run_state<S: IsaSimd>(simd: S, state: Self::State, values: &[Self]) -> Self::State;
    fn merge_state(into: Self::State, from: Self::State) -> Self::State;
    fn finish_state(state: Self::State) -> f64;
}

/// `sum` as a double, or what adds nothing without values.
#[inline(always)]
fn rounded(sum: f64, count: i64) -> (f64, i64) {
    (if count == 0 { -0.0 } else { sum }, count)
}

impl Averaged for i32 {
    type State = Mean;

    #[inline(always)]
    fn empty_state() -> Mean {
        Mean::EMPTY
    }

    #[inline(always)]
    fn add_value(state: Mean, value: i32) -> Mean {
        let is_value = !value.is_null();
        state.plus(if is_value { value as f64 } else { -0.0 }, is_value as i64)
    }

    #[inline(always)]
    fn add_present(state: Mean, value: i32) -> Mean {
        state.plus(value as f64, 1)
    }

    #[inline(always)]
    fn of_i64_sum(sum: i64, count: i64) -> Mean {
        Mean::EMPTY.plus(sum as f64, count)
    }

    #[inline(always)]
    fn add_run_state<S: IsaSimd>(simd: S, state: Mean, values: &[i32]) -> Mean {
        let (sum, count) = Self::sum_run(simd, values);
        let (sum, count) = rounded(sum as f64, count);
        state.plus(sum, count)
    }

    #[inline(always)]
    fn merge_state(into: Mean, from: Mean) -> Mean {
        into.plus(from.sum, from.count)
    }

    #[inline(always)]
    fn finish_state(state: Mean) -> f64 {
        state.get()
    }
}

impl Averaged for i64 {
    type State = MeanLong;

    #[inline(always)]
    fn empty_state() -> MeanLong {
        MeanLong::EMPTY
    }

    #[inline(always)]
    fn add_value(state: MeanLong, value: i64) -> MeanLong {
        let is_value = !value.is_null();
        let added = if is_value { value as i128 } else { 0 };
        state.plus(added, is_value as i64)
    }

    #[inline(always)]
    fn add_present(state: MeanLong, value: i64) -> MeanLong {
        state.plus(value as i128, 1)
    }

    #[inline(always)]
    fn of_i64_sum(sum: i64, count: i64) -> MeanLong {
        MeanLong::from_parts(sum as i128, count)
    }

    #[inline(always)]
    fn add_run_state<S: IsaSimd>(simd: S, state: MeanLong, values: &[i64]) -> MeanLong {
        let (sum, count) = sum_exactly(simd, values);
        state.plus(sum, count)
    }

    #[inline(always)]
    fn merge_state(into: MeanLong, from: MeanLong) -> MeanLong {
        into.plus(from.sum(), from.count)
    }

    #[inline(always)]
    fn finish_state(state: MeanLong) -> f64 {
        state.get()
    }
}

impl<T: Averaged> Fold for AvgWhole<T> {
    type State = T::State;
    type Row = T;
    type Out = f64;

    const HAS_RUNS: bool = true;
    const SUMS_INTEGERS: bool = true;
    const HAS_NO_NULL_UPDATE: bool = true;

    #[inline(always)]
    fn has_no_nulls<S: IsaSimd>(simd: S, rows: &[T]) -> bool {
        T::has_no_nulls(simd, rows)
    }

    #[inline(always)]
    fn is_null_row(row: T) -> bool {
        row.is_null()
    }

    #[inline(always)]
    fn add_to_present(self, state: State, value: T) {
        state.write(T::add_present(state.read::<T::State>(), value));
    }

    #[inline(always)]
    fn fits_tally<S: IsaSimd>(simd: S, rows: &[T]) -> bool {
        if size_of::<T>() <= 4 {
            T::has_no_nulls(simd, rows)
        } else {
            // SAFETY: `Averaged` is implemented only for `i32` and `i64`.
            let longs =
                unsafe { std::slice::from_raw_parts(rows.as_ptr() as *const i64, rows.len()) };
            fits_i64_simd(longs)
        }
    }

    #[inline(always)]
    fn integer(value: T) -> i64 {
        value.integer()
    }

    #[inline(always)]
    fn of_sum(self, sum: i64, count: i64) -> T::State {
        T::of_i64_sum(sum, count)
    }

    fn empty(self) -> T::State {
        T::empty_state()
    }

    #[inline(always)]
    fn add(self, state: T::State, value: T) -> T::State {
        T::add_value(state, value)
    }

    #[inline(always)]
    fn add_run<S: IsaSimd>(self, simd: S, state: T::State, values: &[T]) -> T::State {
        T::add_run_state(simd, state, values)
    }

    #[inline(always)]
    fn merge(self, into: T::State, from: T::State) -> T::State {
        T::merge_state(into, from)
    }

    #[inline(always)]
    fn finish(self, state: T::State) -> f64 {
        T::finish_state(state)
    }
}

/// `avg(DOUBLE)`: NaN is NULL, infinities add up.
#[derive(Copy, Clone)]
pub struct AvgDouble;

impl Fold for AvgDouble {
    type State = Mean;
    type Row = f64;
    type Out = f64;

    const HAS_RUNS: bool = true;
    const SUMS_FLOATS: bool = true;

    #[inline(always)]
    fn float_value(row: f64) -> f64 {
        row
    }

    #[inline(always)]
    fn of_float_sum(self, sum: f64, count: i64) -> Mean {
        Mean { sum, count }
    }

    #[inline(always)]
    fn is_finite_float_state(state: Mean) -> bool {
        state.sum.is_finite()
    }

    #[inline(always)]
    fn fits_tally<S: IsaSimd>(_simd: S, rows: &[f64]) -> bool {
        is_finite_f64_simd(rows)
    }

    fn empty(self) -> Mean {
        Mean::EMPTY
    }

    #[inline(always)]
    fn add(self, state: Mean, value: f64) -> Mean {
        let is_value = !value.is_nan();
        state.plus(if is_value { value } else { -0.0 }, is_value as i64)
    }

    #[inline(always)]
    fn add_run<S: IsaSimd>(self, simd: S, state: Mean, values: &[f64]) -> Mean {
        let (sum, count) = sum_doubles(simd, state.sum, values);
        Mean { sum, count: state.count + count }
    }

    #[inline(always)]
    fn merge(self, into: Mean, from: Mean) -> Mean {
        into.plus(from.sum, from.count)
    }

    #[inline(always)]
    fn finish(self, state: Mean) -> f64 {
        state.get()
    }
}

/// The sum of the finite values of a group, and the part of them that rounding left out.
#[derive(Copy, Clone)]
#[repr(C, packed)]
pub struct CompensatedSum {
    sum: f64,
    rest: f64,
    count: i64,
}

impl CompensatedSum {
    const EMPTY: Self = Self { sum: -0.0, rest: -0.0, count: 0 };
}

/// A double, or lanes of them.
pub trait Real: Copy + Add<Output = Self> + Sub<Output = Self> {
    /// Returns `rest` where `next` is finite, and `0.0` where `next` overflowed to `+/-Inf` or
    /// `NaN` so overflow preserves `+/-Inf` instead of computing `(+Inf - +Inf) = NaN` in the
    /// compensation term.
    fn keep_finite(next: Self, rest: Self) -> Self;
}

impl Real for f64 {
    #[inline(always)]
    fn keep_finite(next: Self, rest: Self) -> Self {
        if next.is_finite() {
            rest
        } else {
            0.0
        }
    }
}

impl Real for Doubles {
    #[inline(always)]
    fn keep_finite(next: Self, rest: Self) -> Self {
        next.abs()
            .simd_lt(Self::splat(f64::INFINITY))
            .select(rest, Self::splat(0.0))
    }
}

/// How a compensated sum takes a value, as `(sum, rest)`.
pub trait Compensation: Copy + Send + Sync + 'static {
    fn add<R: Real>(sum: (R, R), value: R) -> (R, R);

    /// Adds the sum of other rows.
    fn merge<R: Real>(into: (R, R), from: (R, R)) -> (R, R);

    fn finish(sum: (f64, f64)) -> f64;
}

/// `ksum`: compensated summation keeping residual terms separate across lanes and merges.
#[derive(Copy, Clone)]
pub struct Kahan;

impl Compensation for Kahan {
    #[inline(always)]
    fn add<R: Real>(sum: (R, R), value: R) -> (R, R) {
        Neumaier::add(sum, value)
    }

    #[inline(always)]
    fn merge<R: Real>(into: (R, R), from: (R, R)) -> (R, R) {
        Neumaier::merge(into, from)
    }

    #[inline(always)]
    fn finish(sum: (f64, f64)) -> f64 {
        Neumaier::finish(sum)
    }
}

/// Classic Kahan summation for window `ksum(...) OVER (...)`, matching Java window
/// and live-view implementations bit-for-bit on sequential row order.
#[derive(Copy, Clone)]
pub struct WindowKahan;

impl Compensation for WindowKahan {
    #[inline(always)]
    fn add<R: Real>((sum, rest): (R, R), value: R) -> (R, R) {
        let value = value + rest;
        let next = sum + value;
        (next, R::keep_finite(next, value - (next - sum)))
    }

    #[inline(always)]
    fn merge<R: Real>(into: (R, R), from: (R, R)) -> (R, R) {
        Self::add(Self::add(into, from.0), from.1)
    }

    #[inline(always)]
    fn finish((sum, _): (f64, f64)) -> f64 {
        sum
    }
}

/// `nsum`: Neumaier's summation, which adds the rests up apart.
#[derive(Copy, Clone)]
pub struct Neumaier;

impl Compensation for Neumaier {
    /// Knuth's sum of two numbers gives the rest that Neumaier takes from the larger of
    /// them, without a comparison.
    #[inline(always)]
    fn add<R: Real>((sum, rest): (R, R), value: R) -> (R, R) {
        let next = sum + value;
        let added = next - sum;
        let delta = (sum - (next - added)) + (value - added);
        (next, R::keep_finite(next, rest + delta))
    }

    #[inline(always)]
    fn merge<R: Real>(into: (R, R), from: (R, R)) -> (R, R) {
        let (sum, rest) = Self::add(into, from.0);
        (sum, R::keep_finite(sum, rest + from.1))
    }

    #[inline(always)]
    fn finish((sum, rest): (f64, f64)) -> f64 {
        sum + rest
    }
}

#[derive(Copy, Clone)]
pub struct SumCompensated<C>(pub C);

impl<C: Compensation> SumCompensated<C> {
    /// The sum of the lanes of `(sum, rest)`, each a group of its own.
    #[inline(always)]
    fn join_lanes((sum, rest): (Doubles, Doubles)) -> (f64, f64) {
        let mut all = (-0.0, -0.0);
        for lane in 0..LANES {
            all = C::merge(all, (sum[lane], rest[lane]));
        }
        all
    }
}

impl<C: Compensation> Fold for SumCompensated<C> {
    type State = CompensatedSum;
    type Row = f64;
    type Out = f64;

    const HAS_RUNS: bool = true;

    fn empty(self) -> CompensatedSum {
        CompensatedSum::EMPTY
    }

    #[inline(always)]
    fn add(self, state: CompensatedSum, value: f64) -> CompensatedSum {
        if value.is_finite() {
            let (sum, rest) = C::add((state.sum, state.rest), value);
            CompensatedSum { sum, rest, count: state.count + 1 }
        } else {
            state
        }
    }

    /// Each lane adds up as a group of its own, and the lanes merge as partial states do.
    #[inline(always)]
    fn add_run<S: IsaSimd>(self, simd: S, state: CompensatedSum, values: &[f64]) -> CompensatedSum {
        if values.len() < 4 * LANES {
            let add = |state, &value: &f64| self.add(state, value);
            return values.iter().fold(state, add);
        }
        let none = Doubles::splat(-0.0);
        let (sums, count) = reduce_present(
            simd,
            values,
            -0.0,
            (none, none),
            #[inline(always)]
            |sum, values: Doubles| C::add(sum, values),
            #[inline(always)]
            |a, b| C::merge(a, b),
            #[inline(always)]
            |values| simd.is_nonfinite_f64(values),
            #[inline(always)]
            |(sum, _)| simd.is_nonfinite_f64(sum).any(),
        );
        let (sum, rest) = Self::join_lanes(sums);
        let merged = self.merge(state, CompensatedSum { sum, rest, count });
        if sum.is_finite() && rest.is_finite() && merged.sum.is_finite() && merged.rest.is_finite()
        {
            return merged;
        }
        // Partial lane sums overflowed (e.g. cancelling +/-1e308); re-add in exact row order.
        values.iter().fold(state, |st, &value| self.add(st, value))
    }

    #[inline(always)]
    fn merge(self, into: CompensatedSum, from: CompensatedSum) -> CompensatedSum {
        if from.count == 0 {
            into
        } else if into.count == 0 {
            from
        } else {
            let (sum, rest) = C::merge((into.sum, into.rest), (from.sum, from.rest));
            CompensatedSum { sum, rest, count: into.count + from.count }
        }
    }

    #[inline(always)]
    fn finish(self, state: CompensatedSum) -> f64 {
        let sum = C::finish((state.sum, state.rest));
        if state.count > 0 && !sum.is_nan() {
            sum
        } else {
            f64::NAN
        }
    }
}

/// `geomean`: NULL for a group with a finite value that is not positive.
pub struct Geomean {
    tier: Tier,
}

/// The rows whose logarithms the kernel computes at once.
const LOGS: usize = 256;

impl Geomean {
    pub fn new(tier: Tier) -> Self {
        Self { tier }
    }

    /// Calls `f` with the place in the selection of each value and what it adds to the mean
    /// of the logarithms, nothing when it is not finite.
    fn each_log(
        &self,
        args: &[Vector],
        sel: Sel,
        mut f: impl FnMut(usize, f64, i64),
    ) -> KernelResult<()> {
        let values = f64::columns(args, sel)?;
        let mut logs = [0.0; LOGS];
        for from in (0..sel.len()).step_by(LOGS) {
            let count = (sel.len() - from).min(LOGS);
            for (index, log) in logs.iter_mut().take(count).enumerate() {
                *log = values.at(sel.row(from + index));
            }
            let rounded = count.next_multiple_of(LANES);
            dispatch(self.tier, Logs(&mut logs[..rounded]));
            for (index, &log) in logs.iter().take(count).enumerate() {
                let is_finite = log != f64::INFINITY;
                let log = if is_finite { log } else { 0.0 };
                f(from + index, log, is_finite as i64);
            }
        }
        Ok(())
    }
}

/// Replaces values by their logarithms: infinity for one that is not finite, and NaN
/// for one that is not positive.
struct Logs<'a>(&'a mut [f64]);

impl SimdTask for Logs<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) {
        for values in self.0.as_chunks_mut::<LANES>().0 {
            let value = Doubles::from_array(*values);
            let is_finite = value.abs().simd_lt(Doubles::splat(f64::INFINITY));
            let is_positive = value.simd_gt(Doubles::splat(0.0));
            let log = is_positive.select(vmath::log(value), Doubles::splat(f64::NAN));
            *values = is_finite
                .select(log, Doubles::splat(f64::INFINITY))
                .to_array();
        }
    }
}

/// Replaces means of logarithms by their exponentials, and any NaN by that of NULL.
struct Exponentials<'a>(&'a mut [f64]);

impl SimdTask for Exponentials<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) {
        let null = Doubles::splat(f64::NAN);
        for means in self.0.chunks_mut(LANES) {
            let mean = Doubles::load_or(means, null);
            let mean = mean.is_nan().select(null, vmath::exp(mean)).to_array();
            means.copy_from_slice(&mean[..means.len()]);
        }
    }
}

impl Aggregate for Geomean {
    fn state_size(&self) -> usize {
        size_of::<Mean>()
    }

    fn init(&self, states: States) {
        let empty = Mean { sum: 0.0, count: 0 };
        states.iter().for_each(|state| state.write(empty));
    }

    fn update(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        _heap: &mut Heap,
    ) -> KernelResult<()> {
        states.check(sel.len())?;
        self.each_log(args, sel, |index, log, count| {
            if let Some(state) = states.get(index) {
                state.write(state.read::<Mean>().plus(log, count));
            }
        })
    }

    fn update_all(
        &self,
        args: &[Vector],
        sel: Sel,
        state: State,
        _heap: &mut Heap,
    ) -> KernelResult<()> {
        let mut mean: Mean = state.read();
        self.each_log(args, sel, |_, log, count| mean = mean.plus(log, count))?;
        state.write(mean);
        Ok(())
    }

    fn merge(&self, into: States, from: SharedStates, _heap: &mut Heap) -> KernelResult<()> {
        each_pair(into, from, |into, from| {
            let from: Mean = from.read();
            into.write(into.read::<Mean>().plus(from.sum, from.count));
            Ok(())
        })
    }
}

impl Finish for Geomean {
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        _heap: &mut Heap,
        _errors: &mut CellErrors,
    ) -> KernelResult<()> {
        let out = out.dense::<f64>(states.len())?;
        for (state, out) in states.iter().zip(&mut *out) {
            let Mean { sum, count } = state.read();
            // NaN for no values
            *out = sum / count as f64;
        }
        dispatch(self.tier, Exponentials(out));
        Ok(())
    }
}

/// `sum(LONG256)`. It wraps, and a flag next to it tells a sum of no values
/// from one that wraps to NULL.
#[derive(Copy, Clone)]
pub struct SumLong256;

#[derive(Copy, Clone)]
#[repr(C, packed)]
pub struct Long256Sum {
    /// The lowest word first.
    sum: [u64; 4],
    has_value: bool,
}

impl Fold for SumLong256 {
    type State = Long256Sum;
    type Row = Long256;
    type Out = Long256;

    const HAS_RUNS: bool = true;

    fn empty(self) -> Long256Sum {
        Long256Sum { sum: [0; 4], has_value: false }
    }

    #[inline(always)]
    fn add(self, state: Long256Sum, value: Long256) -> Long256Sum {
        let has_value = !value.is_null();
        let mask = if has_value { u64::MAX } else { 0 };
        let sum = value.0.map(|word| word & mask);
        self.merge(state, Long256Sum { sum, has_value })
    }

    #[inline(always)]
    fn add_run<S: IsaSimd>(self, _simd: S, state: Long256Sum, values: &[Long256]) -> Long256Sum {
        let (sums, nulls) = sum_words(numbers(values), Long256::NULL.0, [0; 4]);
        // the words of the NULLs added up like others
        let nulls_word = nulls as u128 * SIGN as u128;
        let [a, b, c, d] = sums.map(|sum| sum - nulls_word);
        let b = b + (a >> 64);
        let c = c + (b >> 64);
        let d = d + (c >> 64);
        let sum = [a, b, c, d].map(|word| word as u64);
        self.merge(state, Long256Sum { sum, has_value: nulls < values.len() })
    }

    #[inline(always)]
    fn merge(self, into: Long256Sum, from: Long256Sum) -> Long256Sum {
        Long256Sum {
            sum: add_words(into.sum, from.sum),
            has_value: into.has_value | from.has_value,
        }
    }

    #[inline(always)]
    fn finish(self, state: Long256Sum) -> Long256 {
        match state.has_value {
            true => Long256(state.sum),
            false => Long256::NULL,
        }
    }
}

/// `a + b` modulo 2^256, the lowest word first.
#[inline(always)]
fn add_words(a: [u64; 4], b: [u64; 4]) -> [u64; 4] {
    let (w0, carry) = a[0].carrying_add(b[0], false);
    let (w1, carry) = a[1].carrying_add(b[1], carry);
    let (w2, carry) = a[2].carrying_add(b[2], carry);
    let (w3, _) = a[3].carrying_add(b[3], carry);
    [w0, w1, w2, w3]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::simd::{dispatch, Isa, SimdTask, Tier};

    struct SumRunF64<'a>(&'a [f64]);
    impl SimdTask for SumRunF64<'_> {
        type Output = (f64, i64);
        #[inline(always)]
        fn run<S: IsaSimd>(self, simd: S) -> (f64, i64) {
            sum_doubles(simd, -0.0, self.0)
        }
    }

    struct SumRunF32<'a>(&'a [f32]);
    impl SimdTask for SumRunF32<'_> {
        type Output = (f32, i64);
        #[inline(always)]
        fn run<S: IsaSimd>(self, simd: S) -> (f32, i64) {
            sum_floats(simd, -0.0, self.0)
        }
    }

    /// The state of `fold` after runs of `rows` values each.
    struct AddRuns<'a, F: Fold> {
        fold: F,
        values: &'a [F::Row],
        rows: usize,
    }
    impl<F: Fold> SimdTask for AddRuns<'_, F> {
        type Output = F::Out;
        #[inline(always)]
        fn run<S: IsaSimd>(self, simd: S) -> F::Out {
            let runs = self.values.chunks(self.rows);
            let add = |state, run: &[F::Row]| self.fold.add_run(simd, state, run);
            self.fold.finish(runs.fold(self.fold.empty(), add))
        }
    }

    #[test]
    fn a_sum_has_the_same_bits_however_many_blocks_come_at_once() {
        // each addition rounds, and every other block has NULLs
        let value_of = |row: usize| match row % (2 * BLOCK) > BLOCK && row.is_multiple_of(5) {
            true => f64::NAN,
            false => (row + 1) as f64 / 7.0,
        };
        let doubles: Vec<f64> = (0..40 * BLOCK + 77).map(value_of).collect();
        let floats: Vec<f32> = doubles.iter().map(|&value| value as f32).collect();
        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            let sum = |rows| {
                let fold = SumFloat::<f64>::default();
                dispatch(tier, AddRuns { fold, values: &doubles, rows }).to_bits()
            };
            let sum_of_floats = |rows| {
                let fold = SumFloat::<f32>::default();
                dispatch(tier, AddRuns { fold, values: &floats, rows }).to_bits()
            };
            let mean = |rows| {
                dispatch(tier, AddRuns { fold: AvgDouble, values: &doubles, rows }).to_bits()
            };
            for blocks in [2, 3, 14, 32] {
                assert_eq!(sum(BLOCK), sum(blocks * BLOCK), "{tier:?}, {blocks} blocks");
                assert_eq!(
                    sum_of_floats(BLOCK),
                    sum_of_floats(blocks * BLOCK),
                    "{tier:?}"
                );
                assert_eq!(
                    mean(BLOCK),
                    mean(blocks * BLOCK),
                    "{tier:?}, {blocks} blocks"
                );
            }
        }
    }

    struct RawAddRuns<'a, F: Fold> {
        fold: F,
        init: F::State,
        values: &'a [F::Row],
        rows: usize,
    }
    impl<F: Fold> SimdTask for RawAddRuns<'_, F> {
        type Output = F::State;
        #[inline(always)]
        fn run<S: IsaSimd>(self, simd: S) -> F::State {
            if self.values.is_empty() {
                return self.fold.add_run(simd, self.init, &[]);
            }
            let runs = self.values.chunks(self.rows);
            let add = |state, run: &[F::Row]| self.fold.add_run(simd, state, run);
            runs.fold(self.init, add)
        }
    }

    #[test]
    fn special_floats_and_empty_runs_are_consistent_across_block_boundaries() {
        // (a) All-NULL blocks followed by `-0.0`: sign of `-0.0` preserved across chunk sizes.
        let mut neg_zero_f64 = vec![f64::NAN; 2 * BLOCK];
        neg_zero_f64.push(-0.0);
        neg_zero_f64.extend(std::iter::repeat_n(f64::NAN, BLOCK - 1));
        let neg_zero_f32: Vec<f32> = neg_zero_f64.iter().map(|&v| v as f32).collect();

        // (b) `+Inf` in block 0, `-Inf` in block 1, all-NULL in block 2, then `1.0` in block 3:
        // arithmetic NaN must stay distinct from `SumFloat::NONE` across the all-NULL block.
        let mut inf_cancel_f64 = vec![f64::NAN; 3 * BLOCK];
        inf_cancel_f64[17] = f64::INFINITY;
        inf_cancel_f64[BLOCK + 23] = f64::NEG_INFINITY;
        let inf_cancel_f32: Vec<f32> = inf_cancel_f64.iter().map(|&v| v as f32).collect();
        let mut inf_then_one_f64 = inf_cancel_f64.clone();
        inf_then_one_f64.push(1.0);
        let inf_then_one_f32: Vec<f32> = inf_then_one_f64.iter().map(|&v| v as f32).collect();

        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            for blocks in [1, 2, 3, 4] {
                let rows = blocks * BLOCK;
                // (a) `-0.0` after all-NULL blocks
                let s64 = dispatch(
                    tier,
                    AddRuns {
                        fold: SumFloat::<f64>::default(),
                        values: &neg_zero_f64,
                        rows,
                    },
                );
                assert_eq!(s64.to_bits(), (-0.0f64).to_bits(), "{tier:?} f64 {blocks}");
                let s32 = dispatch(
                    tier,
                    AddRuns {
                        fold: SumFloat::<f32>::default(),
                        values: &neg_zero_f32,
                        rows,
                    },
                );
                assert_eq!(s32.to_bits(), (-0.0f32).to_bits(), "{tier:?} f32 {blocks}");
                let a64 = dispatch(
                    tier,
                    AddRuns { fold: AvgDouble, values: &neg_zero_f64, rows },
                );
                assert_eq!(a64.to_bits(), (-0.0f64).to_bits(), "{tier:?} avg {blocks}");

                // (b) `+Inf` + `-Inf` + all-NULL block produces arithmetic NaN != `NONE`
                let raw64 = dispatch(
                    tier,
                    RawAddRuns {
                        fold: SumFloat::<f64>::default(),
                        init: SumFloat::<f64>::default().empty(),
                        values: &inf_cancel_f64,
                        rows,
                    },
                );
                assert!(raw64.is_nan(), "{tier:?} raw64 {blocks}");
                assert_ne!(
                    raw64.to_bits(),
                    SumFloat::<f64>::NONE.to_bits(),
                    "{tier:?} raw64 must be arithmetic NaN, not NONE"
                );
                let raw32 = dispatch(
                    tier,
                    RawAddRuns {
                        fold: SumFloat::<f32>::default(),
                        init: SumFloat::<f32>::default().empty(),
                        values: &inf_cancel_f32,
                        rows,
                    },
                );
                assert!(raw32.is_nan(), "{tier:?} raw32 {blocks}");
                assert_ne!(
                    raw32.to_bits(),
                    SumFloat::<f32>::NONE.to_bits(),
                    "{tier:?} raw32 must be arithmetic NaN, not NONE"
                );
                // Adding a finite block after the all-NULL block must remain NaN (never reset to 1.0)
                let after64 = dispatch(
                    tier,
                    AddRuns {
                        fold: SumFloat::<f64>::default(),
                        values: &inf_then_one_f64,
                        rows,
                    },
                );
                assert_eq!(
                    after64.to_bits(),
                    f64::NAN.to_bits(),
                    "{tier:?} after64 {blocks}"
                );
                let after32 = dispatch(
                    tier,
                    AddRuns {
                        fold: SumFloat::<f32>::default(),
                        values: &inf_then_one_f32,
                        rows,
                    },
                );
                assert_eq!(
                    after32.to_bits(),
                    f32::NAN.to_bits(),
                    "{tier:?} after32 {blocks}"
                );
            }

            // (c) Empty runs `&[]` leave empty and non-empty states bit-for-bit unchanged.
            for init in [
                SumFloat::<f64>::NONE,
                -0.0,
                0.0,
                42.5,
                f64::INFINITY,
                f64::NAN,
            ] {
                let next = dispatch(
                    tier,
                    RawAddRuns {
                        fold: SumFloat::<f64>::default(),
                        init,
                        values: &[],
                        rows: BLOCK,
                    },
                );
                assert_eq!(next.to_bits(), init.to_bits(), "{tier:?} empty f64");
            }
            for init in [
                SumFloat::<f32>::NONE,
                -0.0,
                0.0,
                42.5,
                f32::INFINITY,
                f32::NAN,
            ] {
                let next = dispatch(
                    tier,
                    RawAddRuns {
                        fold: SumFloat::<f32>::default(),
                        init,
                        values: &[],
                        rows: BLOCK,
                    },
                );
                assert_eq!(next.to_bits(), init.to_bits(), "{tier:?} empty f32");
            }
            for init in [
                Mean::EMPTY,
                Mean { sum: -0.0, count: 1 },
                Mean { sum: 7.5, count: 3 },
            ] {
                let next = dispatch(
                    tier,
                    RawAddRuns { fold: AvgDouble, init, values: &[], rows: BLOCK },
                );
                assert_eq!(next.sum.to_bits(), init.sum.to_bits(), "{tier:?} empty avg");
                assert_eq!(next.count(), init.count(), "{tier:?} empty avg count");
            }
        }
    }

    #[test]
    fn sum_float_masked_path_matches_scalar_across_tiers() {
        let cases_f64: Vec<Vec<f64>> = vec![
            vec![],
            vec![f64::NAN],
            vec![f64::NAN; 17],
            vec![-0.0, f64::NAN, -0.0],
            vec![0.0, f64::NAN, -0.0],
            vec![f64::INFINITY, f64::NAN, f64::INFINITY],
            vec![f64::NEG_INFINITY, f64::NAN, f64::NEG_INFINITY],
            vec![f64::INFINITY, f64::NEG_INFINITY, 1.0],
            // Clean first BLOCK (1024), then NaN-spoiled second block + tail
            (0..2100)
                .map(|i| {
                    if i >= BLOCK && i % 17 == 0 {
                        f64::NAN
                    } else {
                        (i % 8) as f64 * 0.25
                    }
                })
                .collect(),
            // Spoiled block 0, clean block 1, spoiled block 2
            (0..2500)
                .map(|i| {
                    if !(BLOCK..2 * BLOCK).contains(&i) && i % 19 == 0 {
                        f64::NAN
                    } else {
                        (i % 4) as f64 * 0.5
                    }
                })
                .collect(),
            (0..1050)
                .map(|i| {
                    if i % 13 == 0 {
                        f64::NAN
                    } else {
                        (i % 7) as f64 * 0.5
                    }
                })
                .collect(),
        ];
        let cases_f32: Vec<Vec<f32>> = vec![
            vec![],
            vec![f32::NAN; 35],
            vec![-0.0f32, f32::NAN, -0.0f32],
            vec![f32::NEG_INFINITY, f32::NAN, f32::NEG_INFINITY],
            vec![f32::INFINITY, f32::NEG_INFINITY, 2.0],
            // Clean first BLOCK (1024), then NaN-spoiled second block + tail
            (0..2100)
                .map(|i| {
                    if i >= BLOCK && i % 17 == 0 {
                        f32::NAN
                    } else {
                        (i % 4) as f32 * 0.25
                    }
                })
                .collect(),
            // Spoiled block 0, clean block 1, spoiled block 2
            (0..2500)
                .map(|i| {
                    if !(BLOCK..2 * BLOCK).contains(&i) && i % 19 == 0 {
                        f32::NAN
                    } else {
                        (i % 4) as f32 * 0.25
                    }
                })
                .collect(),
            (0..1050)
                .map(|i| {
                    if i % 11 == 0 {
                        f32::NAN
                    } else {
                        (i % 5) as f32 * 0.25
                    }
                })
                .collect(),
        ];
        let scalar = Tier::new(Isa::Scalar).unwrap();
        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            for values in &cases_f64 {
                let (s, c) = dispatch(tier, SumRunF64(values));
                let (es, ec) = dispatch(scalar, SumRunF64(values));
                assert_eq!(
                    c,
                    ec,
                    "{}: f64 count len={}",
                    tier.isa().name(),
                    values.len()
                );
                if es.is_nan() {
                    assert!(s.is_nan(), "{}: f64 expected NaN", tier.isa().name());
                } else {
                    assert_eq!(
                        s.to_bits(),
                        es.to_bits(),
                        "{}: f64 sum len={}",
                        tier.isa().name(),
                        values.len()
                    );
                }
            }
            for values in &cases_f32 {
                let (s, c) = dispatch(tier, SumRunF32(values));
                let (es, ec) = dispatch(scalar, SumRunF32(values));
                assert_eq!(
                    c,
                    ec,
                    "{}: f32 count len={}",
                    tier.isa().name(),
                    values.len()
                );
                if es.is_nan() {
                    assert!(s.is_nan(), "{}: f32 expected NaN", tier.isa().name());
                } else {
                    assert_eq!(
                        s.to_bits(),
                        es.to_bits(),
                        "{}: f32 sum len={}",
                        tier.isa().name(),
                        values.len()
                    );
                }
            }
        }
    }

    #[test]
    fn sum_float_non_finite_running_sum_matches_scalar_across_blocks() {
        struct SumFromF64<'a>(f64, &'a [f64]);
        impl SimdTask for SumFromF64<'_> {
            type Output = (f64, i64);

            #[inline(always)]
            fn run<S: IsaSimd>(self, simd: S) -> (f64, i64) {
                sum_doubles(simd, self.0, self.1)
            }
        }
        struct SumFromF32<'a>(f32, &'a [f32]);
        impl SimdTask for SumFromF32<'_> {
            type Output = (f32, i64);

            #[inline(always)]
            fn run<S: IsaSimd>(self, simd: S) -> (f32, i64) {
                sum_floats(simd, self.0, self.1)
            }
        }

        let finite_block: Vec<f64> = (0..1050).map(|i| (i % 13) as f64 - 6.0).collect();
        let mut with_nan_and_finite = finite_block.clone();
        with_nan_and_finite[7] = f64::NAN;
        let mut with_neg_inf = finite_block.clone();
        with_neg_inf[512] = f64::NEG_INFINITY;
        let mut with_pos_inf = finite_block.clone();
        with_pos_inf[512] = f64::INFINITY;
        let scalar = Tier::new(Isa::Scalar).unwrap();

        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            for init in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN, -0.0] {
                for values in [
                    &finite_block,
                    &with_nan_and_finite,
                    &with_neg_inf,
                    &with_pos_inf,
                ] {
                    let (s, c) = dispatch(tier, SumFromF64(init, values));
                    let (es, ec) = dispatch(scalar, SumFromF64(init, values));
                    assert_eq!(c, ec, "f64 count mismatch init={init:?} tier={tier:?}");
                    if es.is_nan() {
                        assert!(s.is_nan(), "f64 expected NaN init={init:?} tier={tier:?}");
                    } else {
                        assert_eq!(
                            s.to_bits(),
                            es.to_bits(),
                            "f64 sum mismatch init={init:?} tier={tier:?}"
                        );
                    }
                }
            }
            let finite_f32: Vec<f32> = (0..1050).map(|i| (i % 7) as f32 * 0.5).collect();
            let mut neg_inf_f32 = finite_f32.clone();
            neg_inf_f32[600] = f32::NEG_INFINITY;
            for init in [f32::INFINITY, f32::NEG_INFINITY, f32::NAN, -0.0] {
                for values in [&finite_f32, &neg_inf_f32] {
                    let (s, c) = dispatch(tier, SumFromF32(init, values));
                    let (es, ec) = dispatch(scalar, SumFromF32(init, values));
                    assert_eq!(c, ec, "f32 count mismatch init={init:?} tier={tier:?}");
                    if es.is_nan() {
                        assert!(s.is_nan(), "f32 expected NaN init={init:?} tier={tier:?}");
                    } else {
                        assert_eq!(
                            s.to_bits(),
                            es.to_bits(),
                            "f32 sum mismatch init={init:?} tier={tier:?}"
                        );
                    }
                }
            }
        }
    }
}
