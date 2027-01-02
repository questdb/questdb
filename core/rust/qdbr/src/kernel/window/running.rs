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

//! Aggregates of the rows up to each and of those from each on: loops for any of them, and for
//! `min` and `max` loops that compute the results of 8 rows at once.
//!
//! Each of three steps compares a vector with itself, moved by 1, 2 and 4 rows. A value may
//! take part twice, so the first rows compare with themselves. On an ARM core that takes 0.26 of
//! the 0.51 nanoseconds per row of a LONG, and 0.38 of the 0.51 of a DOUBLE. A frame that slides
//! takes both loops, its bounds included 1.0 of 1.7 and 1.2 of 1.5, from 8 rows on. By the
//! estimate of llvm-mca x86 takes these instructions and cycles per row, with AVX2 on Zen 3 and
//! with AVX-512 on Zen 4:
//!
//! |        | row by row, AVX2 | AVX-512    | 8 rows, AVX2 | AVX-512    |
//! |--------|------------------|------------|--------------|------------|
//! | LONG   | 10.3 (2.0)       | 10.3 (2.0) | 3.0 (1.0)    | 1.3 (0.6)  |
//! | DOUBLE | 17.5 (3.1)       | 19.8 (3.5) | 5.4 (1.7)    | 2.9 (1.6)  |
//!
//! SSE2 has no comparison of LONGs: 8 rows at once take 11 cycles per row there, and one after
//! another 2.9.
//!
//! A running sum has no such loop. It would add the values in another order, which changes the
//! last digits. That of DECIMALs checks each step for an overflow. Sums of frames that slide have
//! one, see [`sums`](super::sums).

use crate::kernel::agg::extreme::{Extreme, Largest, Max, Min};
use crate::kernel::agg::fold::{Fold, Row};
use crate::kernel::agg::types::{Decimal128, Decimal256};
use crate::kernel::simd::Simd as IsaSimd;
use crate::kernel::window::aggregate::{FrontStates, PlainFront, WindowFold};
use std::ops::Range;
use std::simd::cmp::SimdOrd;
use std::simd::num::SimdFloat;
use std::simd::{simd_swizzle, Select, Simd, SimdElement};

type Columns<'a, F> = <<F as Fold>::Row as Row>::Columns<'a>;

/// Adds a row of `columns` for each of `out`, from `first` on, and writes the result after it.
///
/// # Safety
/// As for [`Row::get`], for each of these rows.
#[inline(always)]
pub unsafe fn one_by_one<F: WindowFold>(
    fold: F,
    mut state: F::State,
    columns: &Columns<F>,
    first: usize,
    out: &mut [F::Out],
) -> F::State {
    for (row, out) in (first..).zip(out) {
        // SAFETY: forwarded to the caller.
        state = fold.add(state, unsafe { F::Row::get(columns, row) });
        *out = fold.finish(state);
    }
    state
}

/// As [`one_by_one`], where each frame also has the rows of its state in `front`, and none the
/// first row of its partition.
///
/// # Safety
/// As for that function.
#[inline(always)]
pub unsafe fn one_by_one_after<F: WindowFold>(
    fold: F,
    mut state: F::State,
    columns: &Columns<F>,
    first: usize,
    front: &F::Front,
    front_start: usize,
    out: &mut [F::Out],
) -> F::State {
    for (offset, out) in out.iter_mut().enumerate() {
        // SAFETY: forwarded to the caller.
        state = fold.add(state, unsafe { F::Row::get(columns, first + offset) });
        *out = fold.finish_later(fold.merge(front.get(front_start + offset), state));
    }
    state
}

/// As [`one_by_one_after`], writing raw [`Fold::State`] values instead of calling `finish_later`.
///
/// # Safety
/// As for [`one_by_one_after`].
#[inline(always)]
pub unsafe fn one_by_one_after_states<F: WindowFold>(
    fold: F,
    mut state: F::State,
    columns: &Columns<F>,
    first: usize,
    front: &F::Front,
    front_start: usize,
    out: &mut [F::State],
) -> F::State {
    for (offset, out) in out.iter_mut().enumerate() {
        // SAFETY: forwarded to the caller.
        state = fold.add(state, unsafe { F::Row::get(columns, first + offset) });
        *out = fold.merge(front.get(front_start + offset), state);
    }
    state
}

/// Adds a row of `columns` for each of the first `len` slots of `states`, the last one first and
/// that at `first` last, and writes the state after it.
///
/// # Safety
/// As for [`Row::get`], for each of these rows.
#[inline(always)]
pub unsafe fn one_by_one_back<F: WindowFold>(
    fold: F,
    mut state: F::State,
    columns: &Columns<F>,
    first: usize,
    states: &mut F::Front,
    len: usize,
) {
    for index in (0..len).rev() {
        // SAFETY: forwarded to the caller.
        state = fold.add_before(state, unsafe { F::Row::get(columns, first + index) });
        states.set(index, state);
    }
}

/// Values of 8 rows.
type Eight<T> = Simd<T, 8>;

/// A `min` or `max` that computes 8 rows at once.
trait Eights<T: Row + SimdElement>:
    WindowFold<State = T, Row = T, Out = T, Front = PlainFront<T>>
{
    /// What the states keep of values.
    fn keep(values: Eight<T>) -> Eight<T>;

    fn better(a: Eight<T>, b: Eight<T>) -> Eight<T>;

    /// The results of states.
    fn out(kept: Eight<T>) -> Eight<T>;
}

/// The values at `rows`, where they are neighbours and the CPU has vectors to compare them.
#[inline(always)]
fn neighbours<'a, S: IsaSimd, T: Row>(columns: &T::Columns<'a>, rows: Range<usize>) -> &'a [T] {
    let values = T::dense(columns).and_then(|values| values.get(rows));
    values
        .filter(|_| S::REGISTER_BYTES > SSE2_BYTES)
        .unwrap_or(&[])
}

/// As [`one_by_one`], or with a `front` as [`one_by_one_after`], for all rows but the last ones
/// 8 at a time.
///
/// # Safety
/// As for these functions.
#[inline(always)]
unsafe fn eight_by_eight<S: IsaSimd, T: Row + SimdElement, F: Eights<T>, const FINISH: bool>(
    _simd: S,
    fold: F,
    state: T,
    columns: &Columns<F>,
    first: usize,
    front: Option<(&PlainFront<T>, usize)>,
    out: &mut [T],
) -> T {
    let values = neighbours::<S, T>(columns, first..first + out.len()).as_chunks::<8>();
    let front_slice = front.map_or(&[][..], |(f, start)| {
        &f.as_slice()[start..start + out.len()]
    });
    let fronts = front_slice.as_chunks::<8>().0;
    let mut kept = Simd::splat(state);
    let done = 8 * values.0.len();
    for (index, (values, out)) in values.0.iter().zip(out.as_chunks_mut().0).enumerate() {
        let best = F::keep(Simd::from_array(*values));
        let best = F::better(best, simd_swizzle!(best, [0, 0, 2, 2, 4, 4, 6, 6]));
        let best = F::better(best, simd_swizzle!(best, [0, 1, 1, 1, 4, 5, 5, 5]));
        let best = F::better(best, simd_swizzle!(best, [0, 1, 2, 3, 3, 3, 3, 3]));
        let best = F::better(best, kept);
        kept = simd_swizzle!(best, [7; 8]);
        let all = match fronts.get(index) {
            Some(front) => F::better(best, Simd::from_array(*front)),
            None => best,
        };
        *out = if FINISH { F::out(all) } else { all }.to_array();
    }
    let (state, first, out) = (kept[0], first + done, &mut out[done..]);
    // SAFETY: forwarded to the caller.
    unsafe {
        match front {
            Some((front, start)) if FINISH => {
                one_by_one_after(fold, state, columns, first, front, start + done, out)
            }
            Some((front, start)) => {
                one_by_one_after_states(fold, state, columns, first, front, start + done, out)
            }
            None => one_by_one(fold, state, columns, first, out),
        }
    }
}

/// As [`one_by_one_back`], for all rows but the first ones 8 at a time.
///
/// # Safety
/// As for that function.
#[inline(always)]
unsafe fn eight_by_eight_back<S: IsaSimd, T: Row + SimdElement, F: Eights<T>>(
    _simd: S,
    fold: F,
    state: T,
    columns: &Columns<F>,
    first: usize,
    states: &mut PlainFront<T>,
    len: usize,
) {
    let values = neighbours::<S, T>(columns, first..first + len).as_rchunks::<8>();
    let mut kept = Simd::splat(state);
    let left_len = len - 8 * values.1.len();
    let last = &mut states.as_mut_slice()[left_len..len];
    for (values, to) in values.1.iter().zip(last.as_chunks_mut().0).rev() {
        let best = F::keep(Simd::from_array(*values));
        let best = F::better(best, simd_swizzle!(best, [1, 1, 3, 3, 5, 5, 7, 7]));
        let best = F::better(best, simd_swizzle!(best, [2, 2, 2, 3, 6, 6, 6, 7]));
        let best = F::better(best, simd_swizzle!(best, [4, 4, 4, 4, 4, 5, 6, 7]));
        let best = F::better(best, kept);
        kept = simd_swizzle!(best, [0; 8]);
        *to = best.to_array();
    }
    // SAFETY: forwarded to the caller.
    unsafe { one_by_one_back(fold, kept[0], columns, first, states, left_len) }
}

/// The vector registers of the tier without AVX2.
const SSE2_BYTES: usize = 16 * 16;

macro_rules! eights_integer {
    ($($ty:ty),*) => {$(
        impl<const IS_MAX: bool> Eights<$ty> for Extreme<$ty, IS_MAX>
        where
            Self: WindowFold<State = $ty, Row = $ty, Out = $ty, Front = PlainFront<$ty>>,
        {
            #[inline(always)]
            fn keep(values: Eight<$ty>) -> Eight<$ty> {
                values - Simd::splat(!IS_MAX as $ty)
            }

            #[inline(always)]
            fn better(a: Eight<$ty>, b: Eight<$ty>) -> Eight<$ty> {
                if IS_MAX {
                    a.simd_max(b)
                } else {
                    a.simd_min(b)
                }
            }

            #[inline(always)]
            fn out(kept: Eight<$ty>) -> Eight<$ty> {
                kept + Simd::splat(!IS_MAX as $ty)
            }
        }
    )*};
}

eights_integer!(i8, i16, i32, i64);

impl Eights<f64> for Max<f64> {
    #[inline(always)]
    fn keep(values: Eight<f64>) -> Eight<f64> {
        f64::finite_lanes(values)
    }

    #[inline(always)]
    fn better(a: Eight<f64>, b: Eight<f64>) -> Eight<f64> {
        f64::larger_lanes(a, b)
    }

    #[inline(always)]
    fn out(kept: Eight<f64>) -> Eight<f64> {
        kept.is_nan().select(Simd::splat(f64::NAN), kept)
    }
}

macro_rules! eight_by_eight {
    ($($fold:ty),*) => {$(
        impl WindowFold for $fold {
            type Front = PlainFront<Self::State>;

            const SLIDES_BY_PIECE: bool = true;

            #[inline(always)]
            unsafe fn running<S: IsaSimd>(
                self,
                simd: S,
                state: Self::State,
                columns: &Columns<Self>,
                first: usize,
                out: &mut [Self::Out],
            ) -> Self::State {
                // SAFETY: forwarded to the caller.
                unsafe { eight_by_eight::<_, _, _, true>(simd, self, state, columns, first, None, out) }
            }

            #[inline(always)]
            unsafe fn sliding<S: IsaSimd>(
                self,
                simd: S,
                state: Self::State,
                columns: &Columns<Self>,
                first: usize,
                front: &PlainFront<Self::State>,
                front_start: usize,
                out: &mut [Self::Out],
            ) -> Self::State {
                // SAFETY: forwarded to the caller.
                unsafe {
                    eight_by_eight::<_, _, _, true>(
                        simd,
                        self,
                        state,
                        columns,
                        first,
                        Some((front, front_start)),
                        out,
                    )
                }
            }

            #[inline(always)]
            unsafe fn sliding_states<S: IsaSimd>(
                self,
                simd: S,
                state: Self::State,
                columns: &Columns<Self>,
                first: usize,
                front: &PlainFront<Self::State>,
                front_start: usize,
                out: &mut [Self::State],
            ) -> Self::State {
                // SAFETY: forwarded to the caller.
                unsafe {
                    eight_by_eight::<_, _, _, false>(
                        simd,
                        self,
                        state,
                        columns,
                        first,
                        Some((front, front_start)),
                        out,
                    )
                }
            }

            #[inline(always)]
            unsafe fn back<S: IsaSimd>(
                self,
                simd: S,
                state: Self::State,
                columns: &Columns<Self>,
                first: usize,
                states: &mut PlainFront<Self::State>,
                len: usize,
            ) {
                // SAFETY: forwarded to the caller.
                unsafe { eight_by_eight_back(simd, self, state, columns, first, states, len) }
            }
        }
    )*};
}

eight_by_eight!(
    Max<i8>,
    Min<i8>,
    Max<i16>,
    Min<i16>,
    Max<i32>,
    Min<i32>,
    Max<i64>,
    Min<i64>,
    Max<f64>
);

macro_rules! one_by_one {
    ($($ty:ty),*) => {$(
        impl WindowFold for Min<$ty> {
            type Front = PlainFront<Self::State>;
        }
        impl WindowFold for Max<$ty> {
            type Front = PlainFront<Self::State>;
        }
    )*};
}

one_by_one!(Decimal128, Decimal256);
