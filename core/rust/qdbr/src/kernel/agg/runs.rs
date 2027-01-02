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

//! SIMD reductions of a dense run of values.
//!
//! [`reduce`] keeps as many accumulators as the registers of the tier hold next to what a
//! step needs, so no step waits for the one before it and none spills. A lane count is the
//! width of an AVX-512 register: the other tiers take two or four registers for it.
//!
//! The loops over blocks are `for` loops. `fold` of an iterator is a function of its own: left
//! out of line, it has none of the tier's instructions, and neither has the loop in it.
//!
//! # Instructions on x86
//!
//! Estimates, not measurements: the instructions per row of the main loops, which `llvm-mca`
//! reads from the compiled kernels. "Least" is what the work takes with the loads folded into
//! the arithmetic and no loop around it, and C++ the loop of `vec_agg.cpp` for the same tier.
//!
//! ```text
//!                             SSE2               AVX2                 AVX-512
//!                         kernel   C++   least kernel   C++   least kernel   C++
//! sum, avg(DOUBLE)          1.34  3.50   0.250  0.297 2.000   0.125  0.172 1.062
//!   of a block with NULL    3.75         1.250  1.438         0.625  0.833
//! ksum(DOUBLE)              3.88  9.00   1.000  1.438 3.000   0.500  0.719 1.750
//! nsum(DOUBLE)              7.62 14.50   2.000  2.438 4.000   1.000  1.219 2.375
//! sum(FLOAT)                0.67         0.125  0.148         0.063  0.086
//! sum(LONG)                 3.38  5.25   1.000  1.188 1.750   0.500  0.719 0.969
//! avg(LONG)                 6.88  5.50   1.750  1.938 3.250   0.875  1.094 1.188
//! sum, avg(INT)             4.00  4.00   0.750  0.875 1.688   0.375  0.484 0.844
//! sum, avg(SHORT)           0.47  1.25   0.125  0.148 0.250   0.063  0.074 0.250
//! count(DOUBLE)             2.19  3.25   0.750  0.844 0.938   0.250  0.469 0.469
//! count(LONG)               2.69  3.38   0.500  0.594 0.938   0.250  0.469 0.469
//! count(INT)                0.84  0.94   0.250  0.312 0.562   0.125  0.234 0.375
//! min(DOUBLE)               2.25 10.00   0.500  0.594 2.500   0.250  0.344 1.375
//! max(DOUBLE)               1.69 10.00   0.500  0.594 2.500   0.250  0.297 1.375
//! min(LONG)                 6.00 11.00   0.750  0.844 2.250   0.250  0.297 1.062
//! max(LONG)                 3.88  6.00   0.750  0.844 0.938   0.125  0.172 0.219
//! min(INT)                  1.84  4.50   0.250  0.297 1.000   0.125  0.148 0.531
//! max(INT)                  1.66  1.75   0.125  0.148 0.219   0.063  0.086 0.109
//! min, max(SHORT)           0.44  0.38   0.063  0.109 0.188   0.031  0.055 0.172
//! var, stddev(DOUBLE)       4.06         1.500  1.782         0.750  0.891
//! ```
//!
//! What is above the least is the control of the loop, 0.02 to 0.09, a copy of the old sum in
//! the compensated ones, which no execution unit sees, and on AVX-512 the counting of NULLs:
//! LLVM makes two instructions of a sum with a mask, where one could do.
//!
//! SSE2 loads into a register of its own and copies one of two operands, and it compares lanes
//! of 64 bits in four instructions. Its `avg(LONG)` adds 128 bits where the C++ loop wraps at
//! 64, and `min(SHORT)` has the work of C++ in a loop that is unrolled half as often.

use crate::kernel::expr::ops::kernels::Lane;
use crate::kernel::simd::Simd as IsaSimd;
use std::simd::num::SimdInt;
use std::simd::{Mask, Select, Simd, SimdCast};

/// The lanes of an accumulator of 64-bit values.
pub const LANES: usize = 8;

/// The rows of a block, which a family may read again when its first look at them does not
/// do: they stay in the L1 cache.
pub const BLOCK: usize = 1024;

/// Reduces `values` with `step`, `N` at a time, into accumulators that take turns, and
/// joins them. The last values come padded with `pad`, which adds nothing.
#[inline(always)]
pub fn reduce<S: IsaSimd, T: Lane, A: Copy, const N: usize>(
    simd: S,
    values: &[T],
    pad: T,
    start: A,
    step: impl Fn(A, Simd<T, N>) -> A,
    join: impl Fn(A, A) -> A,
) -> A {
    reduce_columns(
        simd,
        [values],
        [pad],
        start,
        #[inline(always)]
        |accumulator, [values]| step(accumulator, values),
        join,
    )
}

/// [`reduce`] of the rows of columns of the same length.
#[inline(always)]
pub fn reduce_columns<S: IsaSimd, T: Lane, A: Copy, const N: usize, const M: usize>(
    _simd: S,
    columns: [&[T]; M],
    pads: [T; M],
    start: A,
    step: impl Fn(A, [Simd<T, N>; M]) -> A,
    join: impl Fn(A, A) -> A,
) -> A {
    // a quarter of the registers is for the values and what a step makes of them
    let accumulators = S::REGISTER_BYTES / 4 * 3 / size_of::<A>();
    if accumulators >= 4 {
        reduce_in::<T, A, N, M, 4>(columns, pads, start, step, join)
    } else if accumulators >= 2 {
        reduce_in::<T, A, N, M, 2>(columns, pads, start, step, join)
    } else {
        reduce_in::<T, A, N, M, 1>(columns, pads, start, step, join)
    }
}

/// [`reduce_columns`] with `K` accumulators.
#[inline(always)]
fn reduce_in<T: Lane, A: Copy, const N: usize, const M: usize, const K: usize>(
    columns: [&[T]; M],
    pads: [T; M],
    start: A,
    step: impl Fn(A, [Simd<T, N>; M]) -> A,
    join: impl Fn(A, A) -> A,
) -> A {
    let len = columns.iter().map(|column| column.len()).min().unwrap_or(0);
    let row_of = columns.map(<[T]>::as_ptr);
    // SAFETY: every column has `len` values, and callers read `N` rows before that.
    let load = |row: usize| {
        row_of.map(
            #[inline(always)]
            |column| unsafe { (column.add(row) as *const Simd<T, N>).read_unaligned() },
        )
    };
    let mut accumulators = [start; K];
    let whole = len - len % (K * N);
    let mut row = 0;
    while row < whole {
        for (index, accumulator) in accumulators.iter_mut().enumerate() {
            *accumulator = step(*accumulator, load(row + index * N));
        }
        row += K * N;
    }
    for accumulator in accumulators.iter_mut() {
        if row + N <= len {
            *accumulator = step(*accumulator, load(row));
            row += N;
        }
    }
    if row < len {
        let mut last = pads.map(|pad| [pad; N]);
        for (last, column) in last.iter_mut().zip(columns) {
            for (last, &value) in last
                .iter_mut()
                .zip(column.get(row..len).unwrap_or_default())
            {
                *last = value;
            }
        }
        accumulators[0] = step(accumulators[0], last.map(Simd::from_array));
    }
    let mut all = accumulators[0];
    for &accumulator in &accumulators[1..] {
        all = join(all, accumulator);
    }
    all
}

/// Whether `test` holds for any of `values`, tested in blocks. `pad` is a value for which
/// it does not hold.
#[inline(always)]
pub fn any<S: IsaSimd, T: Lane, const N: usize>(
    simd: S,
    values: &[T],
    pad: T,
    test: impl Fn(Simd<T, N>) -> Mask<T::Mask, N>,
) -> bool {
    const VECTORS: usize = 32;
    for values in values.chunks(VECTORS * N) {
        let found = reduce(
            simd,
            values,
            pad,
            Mask::splat(false),
            #[inline(always)]
            |any, values| any | test(values),
            #[inline(always)]
            |a, b| a | b,
        );
        if found.any() {
            return true;
        }
    }
    false
}

/// The values of `values` for which `test` holds. `pad` is a value for which it does not
/// hold.
#[inline(always)]
pub fn count<S: IsaSimd, T: Lane, const N: usize>(
    simd: S,
    values: &[T],
    pad: T,
    test: impl Fn(Simd<T, N>) -> Mask<T::Mask, N>,
) -> i64
where
    Simd<T::Mask, N>: SimdInt<Cast<i64> = Simd<i64, N>>
        + std::ops::Sub<Output = Simd<T::Mask, N>>
        + std::ops::Add<Output = Simd<T::Mask, N>>,
    T::Mask: SimdCast + Default,
{
    // Each chunk fits in one signed mask lane without overflow and stays a multiple of 4
    // (the maximum accumulator count in `reduce_in`) so interior chunks avoid tail work.
    let vectors = const {
        match size_of::<T::Mask>() {
            1 => 124,
            2 => 32_764,
            _ => 1 << 24,
        }
    };
    let mut total = 0;
    for values in values.chunks(vectors * N) {
        let counts = reduce(
            simd,
            values,
            pad,
            Simd::splat(T::Mask::default()),
            #[inline(always)]
            |counts: Simd<T::Mask, N>, values| simd.add_mask(counts, test(values)),
            #[inline(always)]
            |a, b| a + b,
        );
        total += counts.cast::<i64>().reduce_sum();
    }
    total
}

/// The values that are not NULL, reduced with `step`, and their number.
///
/// It takes a block as if no value was NULL. A NULL spoils the result, as `is_spoiled`
/// tells, and then the block is reduced again with `none` in place of each NULL. So a block
/// without NULL pays for neither the test nor the count.
#[inline(always)]
#[allow(clippy::too_many_arguments)]
pub fn reduce_present<S: IsaSimd, T: Lane, A: Copy, const N: usize>(
    simd: S,
    values: &[T],
    none: T,
    start: A,
    step: impl Fn(A, Simd<T, N>) -> A,
    join: impl Fn(A, A) -> A,
    is_null: impl Fn(Simd<T, N>) -> Mask<T::Mask, N>,
    is_spoiled: impl Fn(A) -> bool,
) -> (A, i64)
where
    Mask<T::Mask, N>: Select<Simd<T, N>>,
    Simd<T::Mask, N>: SimdInt<Cast<i64> = Simd<i64, N>>
        + std::ops::Sub<Output = Simd<T::Mask, N>>
        + std::ops::Add<Output = Simd<T::Mask, N>>,
    T::Mask: SimdCast + Default,
{
    let mut state = start;
    let mut count = values.len() as i64;
    for values in values.chunks(BLOCK) {
        let all = reduce(simd, values, none, start, &step, &join);
        if !is_spoiled(all) {
            state = join(state, all);
            continue;
        }
        let (present, nulls) = reduce(
            simd,
            values,
            none,
            (start, Simd::splat(T::Mask::default())),
            #[inline(always)]
            |(present, nulls), values| {
                let is_null = is_null(values);
                (
                    step(present, is_null.select(Simd::splat(none), values)),
                    simd.add_mask(nulls, is_null),
                )
            },
            #[inline(always)]
            |a, b| (join(a.0, b.0), a.1 + b.1),
        );
        state = join(state, present);
        count -= nulls.cast::<i64>().reduce_sum();
    }
    (state, count)
}
