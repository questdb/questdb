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
use crate::kernel::agg::fold::{Column, Fold, Row};
use crate::kernel::agg::types::{Decimal128, Decimal256, Nullable};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::ops::decimal::wide::I256;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::Value;
use crate::kernel::simd::Simd as IsaSimd;
use crate::kernel::window::aggregate::{PlainFront, Results, WindowFold};
use crate::kernel::window::failures::Failures;
use crate::kernel::window::memory::{repeat, values_in, with_width, Buffer, Cells, Order};
use crate::kernel::window::running::one_by_one;
use crate::kernel::window::sums::after;
use std::hint::select_unpredictable;
use std::marker::PhantomData;
use std::ops::Range;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::SimdInt;
use std::simd::{simd_swizzle, Select, Simd};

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

    /// Finishes 8 `i64`-wide totals into `dst`.
    #[inline(always)]
    fn finish_i64_lanes(sums: Simd<i64, 8>, counts: Simd<i64, 8>, dst: &mut [Self::Out; 8])
    where
        T: From<i64>,
    {
        for i in 0..8 {
            dst[i] = Self::finish(DecimalMean { sum: T::from(sums[i]), count: counts[i] });
        }
    }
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

    #[inline(always)]
    fn finish_i64_lanes(sums: Simd<i64, 8>, counts: Simd<i64, 8>, dst: &mut [T::Out; 8])
    where
        T: From<i64>,
    {
        let is_empty = counts.simd_eq(Simd::splat(0));
        if size_of::<T::Out>() == size_of::<i64>() {
            let vals = is_empty.select(Simd::splat(i64::MIN), sums).to_array();
            // SAFETY: only `T = i64` (`T::Out = i64`) has `size_of::<T::Out>() == 8`.
            unsafe {
                std::ptr::copy_nonoverlapping(vals.as_ptr() as *const T::Out, dst.as_mut_ptr(), 8);
            }
            return;
        }
        if size_of::<T::Out>() == size_of::<Decimal128>() {
            // Sign-extend `i64` into two's-complement big-endian `(hi, lo)` `Decimal128` lanes,
            // replacing empty frames (`count == 0`) with `Decimal128::NULL = [i64::MIN as u64, 0]`.
            let sign = sums >> Simd::splat(63);
            let hi = is_empty
                .select(Simd::splat(i64::MIN), sign)
                .cast::<u64>()
                .to_array();
            let lo = is_empty
                .select(Simd::splat(0), sums)
                .cast::<u64>()
                .to_array();
            let mut out = [Decimal128::NULL; 8];
            for i in 0..8 {
                out[i] = Decimal128([hi[i], lo[i]]);
            }
            // SAFETY: only `T = i128` (`T::Out = Decimal128`) has `size_of::<T::Out>() == 16`.
            unsafe {
                std::ptr::copy_nonoverlapping(out.as_ptr() as *const T::Out, dst.as_mut_ptr(), 8);
            }
            return;
        }
        for i in 0..8 {
            dst[i] = Self::finish(DecimalMean { sum: T::from(sums[i]), count: counts[i] });
        }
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
    fn add_run<S: IsaSimd>(self, simd: S, state: Self::State, values: &[D]) -> Self::State {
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

/// 16-lane Hillis-Steele inclusive prefix sum for `i32x16`.
#[inline(always)]
fn after_i32x16(lanes: Simd<i32, 16>) -> Simd<i32, 16> {
    let zero = Simd::<i32, 16>::splat(0);
    let s = lanes
        + simd_swizzle!(
            lanes,
            zero,
            [16, 0, 16, 2, 16, 4, 16, 6, 16, 8, 16, 10, 16, 12, 16, 14]
        );
    let s = s + simd_swizzle!(
        s,
        zero,
        [16, 16, 1, 1, 16, 16, 5, 5, 16, 16, 9, 9, 16, 16, 13, 13]
    );
    let s = s + simd_swizzle!(
        s,
        zero,
        [16, 16, 16, 16, 3, 3, 3, 3, 16, 16, 16, 16, 11, 11, 11, 11]
    );
    s + simd_swizzle!(
        s,
        zero,
        [16, 16, 16, 16, 16, 16, 16, 16, 7, 7, 7, 7, 7, 7, 7, 7]
    )
}

/// Sink for vectorized steady sliding undo lanes: either a [`Purpose`] output or raw
/// [`DecimalMean`] states (without requiring `DecimalMean<T>: Value` on `DecimalUndo`).
pub(crate) trait DecimalLaneSink<T: Total>: Copy {
    type Out: Copy;

    fn finish(mean: DecimalMean<T>) -> Self::Out;

    #[inline(always)]
    fn finish_i64_lanes(sums: Simd<i64, 8>, counts: Simd<i64, 8>, dst: &mut [Self::Out; 8])
    where
        T: From<i64>,
    {
        for i in 0..8 {
            dst[i] = Self::finish(DecimalMean { sum: T::from(sums[i]), count: counts[i] });
        }
    }
}

#[derive(Copy, Clone)]
pub(crate) struct PurposeOut<P>(PhantomData<P>);

impl<T: Total, P: Purpose<T>> DecimalLaneSink<T> for PurposeOut<P> {
    type Out = P::Out;

    #[inline(always)]
    fn finish(mean: DecimalMean<T>) -> P::Out {
        P::finish(mean)
    }

    #[inline(always)]
    fn finish_i64_lanes(sums: Simd<i64, 8>, counts: Simd<i64, 8>, dst: &mut [P::Out; 8])
    where
        T: From<i64>,
    {
        P::finish_i64_lanes(sums, counts, dst);
    }
}

#[derive(Copy, Clone)]
pub(crate) struct StateOut;

impl<T: Total> DecimalLaneSink<T> for StateOut {
    type Out = DecimalMean<T>;

    #[inline(always)]
    fn finish(mean: DecimalMean<T>) -> DecimalMean<T> {
        mean
    }
}

#[inline(always)]
fn step_undo<D: Decimal>(
    fold: SumAndCount<D>,
    state: DecimalMean<D::Total>,
    old: D,
    new: D,
) -> DecimalMean<D::Total> {
    let added = fold.add(state, new);
    let sum = added.sum;
    DecimalMean {
        sum: sum.minus(old.added()),
        count: added.count - !old.is_null() as i64,
    }
}

/// Vectorized running prefix-sum and steady 1-in 1-out sliding undo for narrow and 64-bit decimals.
pub(crate) trait DecimalUndo: Decimal {
    #[inline(always)]
    unsafe fn running_lanes<S: IsaSimd, P: Purpose<Self::Total>>(
        fold: DecimalSum<Self, P>,
        _simd: S,
        state: DecimalMean<Self::Total>,
        columns: &Column<Self>,
        first: usize,
        out: &mut [P::Out],
    ) -> DecimalMean<Self::Total> {
        // SAFETY: forwarded to the caller.
        unsafe { one_by_one(fold, state, columns, first, out) }
    }

    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    unsafe fn undo_steady_lanes<S: IsaSimd, K: DecimalLaneSink<Self::Total>>(
        fold: SumAndCount<Self>,
        _simd: S,
        mut state: DecimalMean<Self::Total>,
        leaving: &Column<Self>,
        leave_first: usize,
        joining: &Column<Self>,
        join_first: usize,
        out: &mut [K::Out],
    ) -> DecimalMean<Self::Total> {
        for (offset, dst) in out.iter_mut().enumerate() {
            // SAFETY: forwarded to the caller.
            let (old, new) = unsafe {
                (
                    Self::get(leaving, leave_first + offset),
                    Self::get(joining, join_first + offset),
                )
            };
            state = step_undo(fold, state, old, new);
            *dst = K::finish(state);
        }
        state
    }
}

/// Safe magnitude bound for 8-lane i64 prefix deltas: `|v| < 2^58` ensures 8 differences
/// `n - o` accumulate inside `(-2^62, 2^62)` without overflowing `i64`.
const SAFE_I64_LIMIT: i64 = 1i64 << 58;
const SAFE_I64_SUM: i128 = 1i128 << 62;
/// Safe magnitude bound for 16-lane `i32x16` prefix sums: `16 * 2^26 = 2^30 < i32::MAX`.
const SAFE_I32_LIMIT: i32 = 1i32 << 26;

impl DecimalUndo for i64 {
    #[inline(always)]
    unsafe fn running_lanes<S: IsaSimd, P: Purpose<i128>>(
        fold: DecimalSum<i64, P>,
        _simd: S,
        mut state: DecimalMean<i128>,
        columns: &Column<i64>,
        first: usize,
        out: &mut [P::Out],
    ) -> DecimalMean<i128> {
        if let Some(vals) = columns
            .dense()
            .and_then(|values| values.get(first..first + out.len()))
        {
            let (chunks, _) = vals.as_chunks::<8>();
            let (dst_chunks, dst_tail) = out.as_chunks_mut::<8>();
            let done = 8 * dst_chunks.len();
            let null_v = Simd::<i64, 8>::splat(i64::MIN);
            let zero_v = Simd::<i64, 8>::splat(0);
            let lim_v = Simd::<i64, 8>::splat(SAFE_I64_LIMIT);
            let span_v = Simd::<u64, 8>::splat((SAFE_I64_LIMIT as u64) * 2);
            const ONE_TO_EIGHT: Simd<i64, 8> = Simd::from_array([1, 2, 3, 4, 5, 6, 7, 8]);
            for (chunk, dst) in chunks.iter().zip(dst_chunks) {
                let v = Simd::from_array(*chunk);
                let pres = v.simd_ne(null_v);
                let val = pres.select(v, zero_v);
                let safe = ((val + lim_v).cast::<u64>()).simd_lt(span_v);
                if safe.all() {
                    let counts = if pres.all() {
                        Simd::splat(state.count) + ONE_TO_EIGHT
                    } else {
                        after(-pres.to_simd(), 0) + Simd::splat(state.count)
                    };
                    let prefix = after(val, 0);
                    if state.sum.unsigned_abs() <= SAFE_I64_SUM as u128 {
                        let sums = prefix + Simd::splat(state.sum as i64);
                        P::finish_i64_lanes(sums, counts, dst);
                        state = DecimalMean { sum: sums[7] as i128, count: counts[7] };
                    } else {
                        let base = state.sum;
                        for i in 0..8 {
                            dst[i] = P::finish(DecimalMean {
                                sum: base.wrapping_add(prefix[i] as i128),
                                count: counts[i],
                            });
                        }
                        state = DecimalMean {
                            sum: base.wrapping_add(prefix[7] as i128),
                            count: counts[7],
                        };
                    }
                } else {
                    for i in 0..8 {
                        state = fold.add(state, chunk[i]);
                        dst[i] = P::finish(state);
                    }
                }
            }
            for (offset, dst) in dst_tail.iter_mut().enumerate() {
                state = fold.add(state, vals[done + offset]);
                *dst = P::finish(state);
            }
            return state;
        }
        // SAFETY: forwarded to the caller.
        unsafe { one_by_one(fold, state, columns, first, out) }
    }
    #[inline(always)]
    unsafe fn undo_steady_lanes<S: IsaSimd, K: DecimalLaneSink<i128>>(
        fold: SumAndCount<i64>,
        _simd: S,
        mut state: DecimalMean<i128>,
        leaving: &Column<i64>,
        leave_first: usize,
        joining: &Column<i64>,
        join_first: usize,
        out: &mut [K::Out],
    ) -> DecimalMean<i128> {
        if let (Some(old_vals), Some(new_vals)) = (
            leaving
                .dense()
                .and_then(|values| values.get(leave_first..leave_first + out.len())),
            joining
                .dense()
                .and_then(|values| values.get(join_first..join_first + out.len())),
        ) {
            let (o_chunks, _) = old_vals.as_chunks::<8>();
            let (n_chunks, _) = new_vals.as_chunks::<8>();
            let (dst_chunks, dst_tail) = out.as_chunks_mut::<8>();
            let done = 8 * dst_chunks.len();
            let null_v = Simd::<i64, 8>::splat(i64::MIN);
            let zero_v = Simd::<i64, 8>::splat(0);
            let lim_v = Simd::<i64, 8>::splat(SAFE_I64_LIMIT);
            let span_v = Simd::<u64, 8>::splat((SAFE_I64_LIMIT as u64) * 2);
            for ((old_c, new_c), dst) in o_chunks.iter().zip(n_chunks).zip(dst_chunks) {
                let o = Simd::from_array(*old_c);
                let n = Simd::from_array(*new_c);
                let o_pres = o.simd_ne(null_v);
                let n_pres = n.simd_ne(null_v);
                let o_val = o_pres.select(o, zero_v);
                let n_val = n_pres.select(n, zero_v);
                let o_safe = ((o_val + lim_v).cast::<u64>()).simd_lt(span_v);
                let n_safe = ((n_val + lim_v).cast::<u64>()).simd_lt(span_v);
                if (o_safe & n_safe).all() {
                    let cnt_delta = o_pres.to_simd() - n_pres.to_simd();
                    let counts = after(cnt_delta, 0) + Simd::splat(state.count);
                    let val_delta = n_val - o_val;
                    let prefix = after(val_delta, 0);
                    if state.sum.unsigned_abs() <= SAFE_I64_SUM as u128 {
                        let sums = prefix + Simd::splat(state.sum as i64);
                        K::finish_i64_lanes(sums, counts, dst);
                        state = DecimalMean { sum: sums[7] as i128, count: counts[7] };
                    } else {
                        let base = state.sum;
                        for i in 0..8 {
                            dst[i] = K::finish(DecimalMean {
                                sum: base.wrapping_add(prefix[i] as i128),
                                count: counts[i],
                            });
                        }
                        state = DecimalMean {
                            sum: base.wrapping_add(prefix[7] as i128),
                            count: counts[7],
                        };
                    }
                } else {
                    for i in 0..8 {
                        state = step_undo(fold, state, old_c[i], new_c[i]);
                        dst[i] = K::finish(state);
                    }
                }
            }
            for (offset, dst) in dst_tail.iter_mut().enumerate() {
                state = step_undo(
                    fold,
                    state,
                    old_vals[done + offset],
                    new_vals[done + offset],
                );
                *dst = K::finish(state);
            }
            return state;
        }
        for (offset, dst) in out.iter_mut().enumerate() {
            // SAFETY: forwarded to the caller.
            let (old, new) = unsafe {
                (
                    i64::get(leaving, leave_first + offset),
                    i64::get(joining, join_first + offset),
                )
            };
            state = step_undo(fold, state, old, new);
            *dst = K::finish(state);
        }
        state
    }
}

macro_rules! small_decimal_undo {
    ($($ty:ty => $total:ty;)*) => {$(
        impl DecimalUndo for $ty {
            #[inline(always)]
            unsafe fn running_lanes<S: IsaSimd, P: Purpose<$total>>(
                fold: DecimalSum<$ty, P>,
                _simd: S,
                mut state: DecimalMean<$total>,
                columns: &Column<$ty>,
                first: usize,
                out: &mut [P::Out],
            ) -> DecimalMean<$total> {
                if let Some(vals) = columns
                    .dense()
                    .and_then(|values| values.get(first..first + out.len()))
                {
                    let (chunks16, _) = vals.as_chunks::<16>();
                    let (dst_chunks16, _) = out.as_chunks_mut::<16>();
                    let mut done = 16 * dst_chunks16.len();
                    let null16 = Simd::<$ty, 16>::splat(<$ty>::MIN);
                    let zero16 = Simd::<i32, 16>::splat(0);
                    let lim32 = Simd::<i32, 16>::splat(SAFE_I32_LIMIT);
                    let span32 = Simd::<u32, 16>::splat((SAFE_I32_LIMIT as u32) * 2);
                    const ONE_TO_16: Simd<i32, 16> = Simd::from_array([
                        1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16,
                    ]);
                    for (chunk, dst) in chunks16.iter().zip(dst_chunks16) {
                        let v = Simd::<$ty, 16>::from_array(*chunk);
                        let pres = v.simd_ne(null16).cast::<i32>();
                        let val = pres.select(v.cast::<i32>(), zero16);
                        let fits_i32 = size_of::<$ty>() <= 2
                            || ((val + lim32).cast::<u32>()).simd_lt(span32).all();
                        let (lo_prefix, hi_prefix, lo_cnt, hi_cnt) = if fits_i32 {
                            let prefix = after_i32x16(val);
                            let cnt = if pres.all() {
                                ONE_TO_16
                            } else {
                                after_i32x16(-pres.to_simd())
                            };
                            (
                                simd_swizzle!(prefix, [0, 1, 2, 3, 4, 5, 6, 7]).cast::<i64>(),
                                simd_swizzle!(prefix, [8, 9, 10, 11, 12, 13, 14, 15]).cast::<i64>(),
                                simd_swizzle!(cnt, [0, 1, 2, 3, 4, 5, 6, 7]).cast::<i64>(),
                                simd_swizzle!(cnt, [8, 9, 10, 11, 12, 13, 14, 15]).cast::<i64>(),
                            )
                        } else {
                            let lo_v = simd_swizzle!(val, [0, 1, 2, 3, 4, 5, 6, 7]).cast::<i64>();
                            let hi_v = simd_swizzle!(val, [8, 9, 10, 11, 12, 13, 14, 15]).cast::<i64>();
                            let lo_p = after(lo_v, 0);
                            let hi_p = after(hi_v, 0) + Simd::splat(lo_p[7]);
                            let cnt = if pres.all() {
                                ONE_TO_16
                            } else {
                                after_i32x16(-pres.to_simd())
                            };
                            (
                                lo_p,
                                hi_p,
                                simd_swizzle!(cnt, [0, 1, 2, 3, 4, 5, 6, 7]).cast::<i64>(),
                                simd_swizzle!(cnt, [8, 9, 10, 11, 12, 13, 14, 15]).cast::<i64>(),
                            )
                        };
                        let base_cnt = Simd::<i64, 8>::splat(state.count);
                        let counts_lo = lo_cnt + base_cnt;
                        let counts_hi = hi_cnt + base_cnt;
                        let base = state.sum;
                        let [dst_lo, dst_hi] = dst.as_chunks_mut::<8>().0 else {
                            unreachable!("16-element array always yields two 8-element chunks");
                        };
                        if size_of::<$total>() == size_of::<i64>()
                            || base.unsigned_abs() as u128 <= SAFE_I64_SUM as u128
                        {
                            let base_v = Simd::<i64, 8>::splat(base as i64);
                            let sums_lo = lo_prefix + base_v;
                            let sums_hi = hi_prefix + base_v;
                            P::finish_i64_lanes(sums_lo, counts_lo, dst_lo);
                            P::finish_i64_lanes(sums_hi, counts_hi, dst_hi);
                            state = DecimalMean {
                                sum: sums_hi[7] as $total,
                                count: counts_hi[7],
                            };
                        } else {
                            for i in 0..8 {
                                dst_lo[i] = P::finish(DecimalMean {
                                    sum: base.wrapping_add(lo_prefix[i] as $total),
                                    count: counts_lo[i],
                                });
                            }
                            for i in 0..8 {
                                dst_hi[i] = P::finish(DecimalMean {
                                    sum: base.wrapping_add(hi_prefix[i] as $total),
                                    count: counts_hi[i],
                                });
                            }
                            state = DecimalMean {
                                sum: base.wrapping_add(hi_prefix[7] as $total),
                                count: counts_hi[7],
                            };
                        }
                    }
                    // Handle an 8-element remainder in SIMD before the scalar tail.
                    if let (Some(chunk), Some(dst)) = (
                        vals[done..].first_chunk::<8>(),
                        out[done..].first_chunk_mut::<8>(),
                    ) {
                        let null8 = Simd::<$ty, 8>::splat(<$ty>::MIN);
                        let zero8 = Simd::<i64, 8>::splat(0);
                        let v = Simd::from_array(*chunk);
                        let pres = v.simd_ne(null8).cast::<i64>();
                        let val = pres.select(v.cast::<i64>(), zero8);
                        let counts = after(-pres.to_simd(), 0) + Simd::splat(state.count);
                        let prefix = after(val, 0);
                        let base = state.sum;
                        if size_of::<$total>() == size_of::<i64>()
                            || base.unsigned_abs() as u128 <= SAFE_I64_SUM as u128
                        {
                            let sums = prefix + Simd::splat(base as i64);
                            P::finish_i64_lanes(sums, counts, dst);
                            state = DecimalMean { sum: sums[7] as $total, count: counts[7] };
                        } else {
                            for i in 0..8 {
                                dst[i] = P::finish(DecimalMean {
                                    sum: base.wrapping_add(prefix[i] as $total),
                                    count: counts[i],
                                });
                            }
                            state = DecimalMean {
                                sum: base.wrapping_add(prefix[7] as $total),
                                count: counts[7],
                            };
                        }
                        done += 8;
                    }
                    for (offset, dst) in out[done..].iter_mut().enumerate() {
                        state = fold.add(state, vals[done + offset]);
                        *dst = P::finish(state);
                    }
                    return state;
                }
                // SAFETY: forwarded to the caller.
                unsafe { one_by_one(fold, state, columns, first, out) }
            }

            #[inline(always)]
            unsafe fn undo_steady_lanes<S: IsaSimd, K: DecimalLaneSink<$total>>(
                fold: SumAndCount<$ty>,
                _simd: S,
                mut state: DecimalMean<$total>,
                leaving: &Column<$ty>,
                leave_first: usize,
                joining: &Column<$ty>,
                join_first: usize,
                out: &mut [K::Out],
            ) -> DecimalMean<$total> {
                if let (Some(old_vals), Some(new_vals)) = (
                    leaving
                        .dense()
                        .and_then(|values| values.get(leave_first..leave_first + out.len())),
                    joining
                        .dense()
                        .and_then(|values| values.get(join_first..join_first + out.len())),
                ) {
                    let (o_chunks, _) = old_vals.as_chunks::<8>();
                    let (n_chunks, _) = new_vals.as_chunks::<8>();
                    let (dst_chunks, dst_tail) = out.as_chunks_mut::<8>();
                    let done = 8 * dst_chunks.len();
                    let null_v = Simd::<$ty, 8>::splat(<$ty>::MIN);
                    let zero_v = Simd::<i64, 8>::splat(0);
                    for ((old_c, new_c), dst) in o_chunks.iter().zip(n_chunks).zip(dst_chunks) {
                        let o = Simd::from_array(*old_c);
                        let n = Simd::from_array(*new_c);
                        let o_pres = o.simd_ne(null_v).cast::<i64>();
                        let n_pres = n.simd_ne(null_v).cast::<i64>();
                        let o_val = o_pres.select(o.cast::<i64>(), zero_v);
                        let n_val = n_pres.select(n.cast::<i64>(), zero_v);
                        let cnt_delta = o_pres.to_simd() - n_pres.to_simd();
                        let counts = after(cnt_delta, 0) + Simd::splat(state.count);
                        let prefix = after(n_val - o_val, 0);
                        let base = state.sum;
                        if size_of::<$total>() == size_of::<i64>()
                            || base.unsigned_abs() as u128 <= SAFE_I64_SUM as u128
                        {
                            let sums = prefix + Simd::splat(base as i64);
                            K::finish_i64_lanes(sums, counts, dst);
                            state = DecimalMean { sum: sums[7] as $total, count: counts[7] };
                        } else {
                            for i in 0..8 {
                                dst[i] = K::finish(DecimalMean {
                                    sum: base.wrapping_add(prefix[i] as $total),
                                    count: counts[i],
                                });
                            }
                            state = DecimalMean {
                                sum: base.wrapping_add(prefix[7] as $total),
                                count: counts[7],
                            };
                        }
                    }
                    for (offset, dst) in dst_tail.iter_mut().enumerate() {
                        state = step_undo(
                            fold,
                            state,
                            old_vals[done + offset],
                            new_vals[done + offset],
                        );
                        *dst = K::finish(state);
                    }
                    return state;
                }
                for (offset, dst) in out.iter_mut().enumerate() {
                    // SAFETY: forwarded to the caller.
                    let (old, new) = unsafe {
                        (
                            <$ty>::get(leaving, leave_first + offset),
                            <$ty>::get(joining, join_first + offset),
                        )
                    };
                    state = step_undo(fold, state, old, new);
                    *dst = K::finish(state);
                }
                state
            }
        }
    )*};
}

small_decimal_undo! {
    i8 => i64;
    i16 => i64;
    i32 => i128;
}

impl DecimalUndo for Decimal128 {}
impl DecimalUndo for Decimal256 {}

impl<D: DecimalUndo, P: Purpose<D::Total>> WindowFold for DecimalSum<D, P> {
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

    #[inline(always)]
    fn unmerge(self, state: Self::State, sub: Self::State) -> Self::State {
        DecimalMean {
            sum: state.sum.minus(sub.sum),
            count: state.count - sub.count,
        }
    }

    #[inline(always)]
    unsafe fn running<S: IsaSimd>(
        self,
        simd: S,
        state: Self::State,
        columns: &Column<D>,
        first: usize,
        out: &mut [P::Out],
    ) -> Self::State {
        // SAFETY: forwarded to the caller.
        unsafe { D::running_lanes(self, simd, state, columns, first, out) }
    }

    #[inline(always)]
    unsafe fn undo_steady<S: IsaSimd>(
        self,
        simd: S,
        state: Self::State,
        leaving: &Column<D>,
        leave_first: usize,
        joining: &Column<D>,
        join_first: usize,
        out: &mut [P::Out],
    ) -> Self::State {
        // SAFETY: forwarded to the caller.
        unsafe {
            D::undo_steady_lanes::<S, PurposeOut<P>>(
                self.0,
                simd,
                state,
                leaving,
                leave_first,
                joining,
                join_first,
                out,
            )
        }
    }

    #[inline(always)]
    unsafe fn undo_steady_states<S: IsaSimd>(
        self,
        simd: S,
        state: Self::State,
        leaving: &Column<D>,
        leave_first: usize,
        joining: &Column<D>,
        join_first: usize,
        out: &mut [Self::State],
    ) -> Self::State {
        // SAFETY: forwarded to the caller.
        unsafe {
            D::undo_steady_lanes::<S, StateOut>(
                self.0,
                simd,
                state,
                leaving,
                leave_first,
                joining,
                join_first,
                out,
            )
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
    /// Finishes `means` into `out`, recording failures against `fail_order` and scattering the
    /// results to `cells` via `write_order`.
    /// Kept out of [`Results::write`] so `fill` compiles inside the caller's SIMD tier while
    /// this non-vectorized finalization stays shared across all folds.
    ///
    /// # Safety
    /// As for [`Results::write`].
    unsafe fn finish_and_scatter(
        &self,
        cells: Cells,
        write_order: Order,
        fail_order: Order,
        positions: Range<usize>,
        means: &[DecimalMean<T>],
        out: &mut [u64],
    ) -> KernelResult<()> {
        let (first, rows) = (positions.start, positions.len());
        self.finish(means, out, fail_order, |at| first + at..first + at + 1)?;
        with_width!(self.width, V => {
            // SAFETY: forwarded to the caller.
            unsafe { cells.scatter::<V>(write_order, positions, values_in(out, rows)) }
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
        fill: impl FnMut(&mut [DecimalMean<T>]) -> KernelResult<()>,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.write_staged(cells, order, order, positions, buffer, fill) }
    }

    #[inline(always)]
    unsafe fn write_staged(
        &self,
        cells: Cells,
        write_order: Order,
        fail_order: Order,
        positions: Range<usize>,
        buffer: &mut Buffer,
        mut fill: impl FnMut(&mut [DecimalMean<T>]) -> KernelResult<()>,
    ) -> KernelResult<()> {
        let rows = positions.len();
        let (means, out) = buffer.of_two(rows, (rows * self.width).div_ceil(8))?;
        fill(means)?;
        // SAFETY: forwarded to the caller.
        unsafe { self.finish_and_scatter(cells, write_order, fail_order, positions, means, out) }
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
        // SAFETY: forwarded to the caller.
        unsafe { self.write_runs_staged(cells, order, order, positions, buffer, ends, means) }
    }

    unsafe fn write_runs_staged(
        &self,
        cells: Cells,
        write_order: Order,
        fail_order: Order,
        positions: Range<usize>,
        buffer: &mut Buffer,
        ends: &[usize],
        means: &[DecimalMean<T>],
    ) -> KernelResult<()> {
        let (first, rows) = (positions.start, positions.len());
        let words = |rows: usize| (rows * self.width).div_ceil(8);
        let (own, out) = buffer.of_two::<u64>(words(means.len()), words(rows))?;
        let start = |at: usize| at.checked_sub(1).map_or(first, |before| ends[before]);
        self.finish(means, own, fail_order, |at| start(at)..ends[at])?;
        with_width!(self.width, V => {
            let out = values_in::<V>(out, rows);
            repeat(values_in::<V>(own, means.len()), ends, first, out);
            // SAFETY: forwarded to the caller.
            unsafe { cells.scatter(write_order, positions, out) }
        });
        Ok(())
    }

    fn failures(&mut self) -> Option<&mut Failures> {
        Some(&mut self.failures)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::vector::{OwnedVector, Sel};
    use crate::kernel::simd::{dispatch, Isa, SimdTask, Tier};

    struct RunDecTask<'a, D: DecimalUndo, P: Purpose<D::Total>>
    where
        DecimalMean<D::Total>: Value,
    {
        fold: DecimalSum<D, P>,
        state: DecimalMean<D::Total>,
        col: &'a Column<'a, D>,
        out: &'a mut [P::Out],
    }

    impl<D: DecimalUndo, P: Purpose<D::Total>> SimdTask for RunDecTask<'_, D, P>
    where
        DecimalMean<D::Total>: Value,
    {
        type Output = DecimalMean<D::Total>;

        #[inline(always)]
        fn run<S: IsaSimd>(self, simd: S) -> DecimalMean<D::Total> {
            // SAFETY: `col` has `out.len()` dense rows.
            unsafe { self.fold.running(simd, self.state, self.col, 0, self.out) }
        }
    }

    struct UndoDecStatesTask<'a, D: DecimalUndo, P: Purpose<D::Total>>
    where
        DecimalMean<D::Total>: Value,
    {
        fold: DecimalSum<D, P>,
        state: DecimalMean<D::Total>,
        col: &'a Column<'a, D>,
        leave_first: usize,
        join_first: usize,
        out: &'a mut [DecimalMean<D::Total>],
    }

    impl<D: DecimalUndo, P: Purpose<D::Total>> SimdTask for UndoDecStatesTask<'_, D, P>
    where
        DecimalMean<D::Total>: Value,
    {
        type Output = DecimalMean<D::Total>;

        #[inline(always)]
        fn run<S: IsaSimd>(self, simd: S) -> DecimalMean<D::Total> {
            // SAFETY: caller ensures `leave_first..leave_first + out.len()` and
            // `join_first..join_first + out.len()` lie inside `self.col`.
            unsafe {
                self.fold.undo_steady_states(
                    simd,
                    self.state,
                    self.col,
                    self.leave_first,
                    self.col,
                    self.join_first,
                    self.out,
                )
            }
        }
    }

    fn verify_decimal_running<D>(vals: &[D], init_sum: D::Total, init_count: i64)
    where
        D: DecimalUndo,
        D::Total: StoredTotal + PartialEq + std::fmt::Debug,
        <D::Total as StoredTotal>::Out: PartialEq + std::fmt::Debug,
        DecimalMean<D::Total>: Value,
    {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut vec = OwnedVector::new(size_of::<D>(), alloc);
        vec.dense::<D>(vals.len()).unwrap().copy_from_slice(vals);
        let col = Column::<D>::of(&vec, Sel::All(vals.len())).unwrap();
        let init = DecimalMean { sum: init_sum, count: init_count };

        let sum_fold = DecimalSum::<D, Sum>::default();
        let mean_fold = DecimalSum::<D, Mean>::default();

        let mut exp_sum = vec![sum_fold.finish(sum_fold.empty()); vals.len()];
        let mut exp_mean = vec![DecimalMean::default(); vals.len()];
        // SAFETY: `col` has `vals.len()` dense rows.
        let exp_sum_end = unsafe { one_by_one(sum_fold, init, &col, 0, &mut exp_sum) };
        let exp_mean_end = unsafe { one_by_one(mean_fold, init, &col, 0, &mut exp_mean) };

        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            let mut got_sum = vec![sum_fold.finish(sum_fold.empty()); vals.len()];
            let end_sum = dispatch(
                tier,
                RunDecTask {
                    fold: sum_fold,
                    state: init,
                    col: &col,
                    out: &mut got_sum,
                },
            );
            assert_eq!(got_sum, exp_sum, "sum mismatch tier={}", tier.isa().name());
            assert_eq!({ end_sum.sum }, { exp_sum_end.sum });
            assert_eq!({ end_sum.count }, { exp_sum_end.count });

            let mut got_mean = vec![DecimalMean::default(); vals.len()];
            let end_mean = dispatch(
                tier,
                RunDecTask {
                    fold: mean_fold,
                    state: init,
                    col: &col,
                    out: &mut got_mean,
                },
            );
            for (g, e) in got_mean.iter().zip(&exp_mean) {
                assert_eq!({ g.sum }, { e.sum });
                assert_eq!({ g.count }, { e.count });
            }
            assert_eq!({ end_mean.sum }, { exp_mean_end.sum });
            assert_eq!({ end_mean.count }, { exp_mean_end.count });
        }

        // Also verify `undo_steady_states` for a window of width 5 when enough rows exist.
        if vals.len() >= 10 {
            let win = 5;
            let len = vals.len() - win;
            let mut init_win = DecimalSum::<D, Sum>::default().empty();
            for &v in &vals[..win] {
                init_win = sum_fold.add(init_win, v);
            }
            let mut exp_states = Vec::with_capacity(len);
            let mut st = init_win;
            for i in 0..len {
                st = sum_fold.undo(sum_fold.add(st, vals[win + i]), vals[i]);
                exp_states.push(st);
            }
            for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                let mut got = vec![DecimalMean::default(); len];
                let end = dispatch(
                    tier,
                    UndoDecStatesTask {
                        fold: sum_fold,
                        state: init_win,
                        col: &col,
                        leave_first: 0,
                        join_first: win,
                        out: &mut got,
                    },
                );
                for (g, e) in got.iter().zip(&exp_states) {
                    assert_eq!({ g.sum }, { e.sum });
                    assert_eq!({ g.count }, { e.count });
                }
                assert_eq!({ end.sum }, { st.sum });
                assert_eq!({ end.count }, { st.count });
            }
        }
    }

    #[test]
    fn decimal_running_and_undo_states_simd_match_scalar_across_widths_and_bounds() {
        for len in [0usize, 1, 7, 8, 15, 16, 23, 24, 25, 37] {
            let d8: Vec<i8> = (0..len)
                .map(|i| match i % 7 {
                    0 => i8::MIN,
                    1 => i8::MAX,
                    2 => i8::MIN + 1,
                    _ => (i as i8).wrapping_mul(13),
                })
                .collect();
            verify_decimal_running::<i8>(&d8, 0, 0);

            let d16: Vec<i16> = (0..len)
                .map(|i| match i % 6 {
                    0 => i16::MIN,
                    1 => i16::MAX,
                    2 => i16::MIN + 1,
                    _ => (i as i16).wrapping_mul(311),
                })
                .collect();
            verify_decimal_running::<i16>(&d16, 0, 0);

            // Narrow + wide i32 values (crossing SAFE_I32_LIMIT and i32::MAX/MIN+1).
            let d32: Vec<i32> = (0..len)
                .map(|i| match i % 8 {
                    0 => i32::MIN,
                    1 => i32::MAX,
                    2 => i32::MIN + 1,
                    3 => SAFE_I32_LIMIT,
                    _ => (i as i32) * 1000 - 500,
                })
                .collect();
            verify_decimal_running::<i32>(&d32, 0, 0);
            verify_decimal_running::<i32>(&d32, SAFE_I64_SUM + 100, 10);

            // Small + large i64 values (crossing SAFE_I64_LIMIT and SAFE_I64_SUM).
            let d64: Vec<i64> = (0..len)
                .map(|i| match i % 9 {
                    0 => i64::MIN,
                    1 => i64::MAX,
                    2 => i64::MIN + 1,
                    3 => SAFE_I64_LIMIT,
                    4 => -SAFE_I64_LIMIT,
                    _ => (i as i64) * 1_000_000 - 500_000,
                })
                .collect();
            verify_decimal_running::<i64>(&d64, 0, 0);
            verify_decimal_running::<i64>(&d64, SAFE_I64_SUM + 999, 5);
        }
    }
}
