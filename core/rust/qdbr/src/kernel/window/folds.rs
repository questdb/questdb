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

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::count::{Count, CountRows};
use crate::kernel::agg::fold::{Column, Fold, Row};
use crate::kernel::agg::runs::{reduce_columns, LANES};
use crate::kernel::agg::statistics::{
    canonical, Bivariate, Covariance, Doubles, Moments, Statistic, Variance,
};
use crate::kernel::agg::sum::{Kahan, SumCompensated, WindowKahan};
use crate::kernel::agg::types::{
    Bool, Byte, Char, Decimal128, Decimal256, GeoByte, GeoInt, GeoLong, GeoShort, Ipv4, Long256,
    Nullable, Short, Uuid,
};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::vector::{Sel, Value};
use crate::kernel::expr::view::View;
use crate::kernel::simd::Simd as IsaSimd;
use crate::kernel::window::aggregate::{Counted, FrontStates, PlainFront, WindowFold};
use crate::kernel::window::running::{one_by_one, one_by_one_after, one_by_one_back};
use crate::kernel::window::sums::{after, before, div_const_exact};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{Mask, Select, Simd, StdFloat};

impl WindowFold for CountRows {
    type Front = PlainFront<Self::State>;

    const HAS_UNDO: bool = true;
    const SLIDES_BY_PIECE: bool = true;

    #[inline(always)]
    fn undo(self, count: i64, _: ()) -> i64 {
        count - 1
    }

    #[inline(always)]
    fn unmerge(self, state: i64, sub: i64) -> i64 {
        state - sub
    }

    #[inline(always)]
    unsafe fn running<S: IsaSimd>(
        self,
        _simd: S,
        state: i64,
        _columns: &(),
        _first: usize,
        out: &mut [i64],
    ) -> i64 {
        let len = out.len();
        let (chunks, tail) = out.as_chunks_mut::<8>();
        let mut cur = Simd::<i64, 8>::splat(state) + Simd::from_array([1, 2, 3, 4, 5, 6, 7, 8]);
        let step = Simd::<i64, 8>::splat(8);
        for dst in chunks {
            *dst = cur.to_array();
            cur += step;
        }
        let base = state + (8 * (len / 8)) as i64;
        for (i, dst) in tail.iter_mut().enumerate() {
            *dst = base + i as i64 + 1;
        }
        state + len as i64
    }

    #[inline(always)]
    unsafe fn undo_steady<S: IsaSimd>(
        self,
        _simd: S,
        state: i64,
        _leaving: &(),
        _leave_first: usize,
        _joining: &(),
        _join_first: usize,
        out: &mut [i64],
    ) -> i64 {
        out.fill(state);
        state
    }

    #[inline(always)]
    unsafe fn undo_steady_states<S: IsaSimd>(
        self,
        simd: S,
        state: i64,
        leaving: &(),
        leave_first: usize,
        joining: &(),
        join_first: usize,
        out: &mut [i64],
    ) -> i64 {
        // SAFETY: forwarded to the caller (`State == Out == i64`, `finish(s) == s`).
        unsafe { self.undo_steady(simd, state, leaving, leave_first, joining, join_first, out) }
    }
}

/// 8-lane non-NULL mask extraction for vectorized [`Count`] running and undo loops.
pub trait CountLanes: Nullable + Send + Sync {
    const HAS_LANES: bool = false;

    #[inline(always)]
    fn present_mask<S: IsaSimd>(_simd: S, values: &[Self; 8]) -> Mask<i64, 8> {
        Mask::from_array(std::array::from_fn(
            #[inline(always)]
            |i| !values[i].is_null(),
        ))
    }
}

impl CountLanes for f64 {
    const HAS_LANES: bool = true;

    #[inline(always)]
    fn present_mask<S: IsaSimd>(simd: S, values: &[Self; 8]) -> Mask<i64, 8> {
        simd.is_finite_f64(Simd::from_array(*values))
    }
}

impl CountLanes for f32 {
    const HAS_LANES: bool = true;

    #[inline(always)]
    fn present_mask<S: IsaSimd>(_simd: S, values: &[Self; 8]) -> Mask<i64, 8> {
        let v = Simd::<f32, 8>::from_array(*values);
        let z = v * Simd::splat(0.0);
        z.simd_eq(z).cast()
    }
}

macro_rules! count_lanes_int {
    ($($ty:ty as $stored:ty: $null:expr;)*) => {$(
        impl CountLanes for $ty {
            const HAS_LANES: bool = true;

            #[inline(always)]
            fn present_mask<S: IsaSimd>(_simd: S, values: &[Self; 8]) -> Mask<i64, 8> {
                // SAFETY: transparent wrapper or primitive integer of identical layout.
                let raw: [$stored; 8] = unsafe { std::mem::transmute_copy(values) };
                Simd::<$stored, 8>::from_array(raw)
                    .simd_ne(Simd::splat($null))
                    .cast()
            }
        }
    )*};
}

count_lanes_int! {
    i8 as i8: i8::MIN;
    i16 as i16: i16::MIN;
    i32 as i32: i32::MIN;
    i64 as i64: i64::MIN;
    Char as u16: 0;
    Ipv4 as u32: 0;
    GeoByte as i8: -1;
    GeoShort as i16: -1;
    GeoInt as i32: -1;
    GeoLong as i64: -1;
}

impl CountLanes for Bool {}
impl CountLanes for Byte {}
impl CountLanes for Short {}
impl CountLanes for Uuid {}
impl CountLanes for Decimal128 {}
impl CountLanes for Long256 {}
impl CountLanes for Decimal256 {}
impl CountLanes for View {}

impl<T: CountLanes> WindowFold for Count<T> {
    type Front = PlainFront<Self::State>;

    const HAS_UNDO: bool = true;
    const SLIDES_BY_PIECE: bool = true;

    #[inline(always)]
    fn undo(self, count: i64, value: T) -> i64 {
        count - !value.is_null() as i64
    }

    #[inline(always)]
    fn unmerge(self, state: i64, sub: i64) -> i64 {
        state - sub
    }

    #[inline(always)]
    unsafe fn running<S: IsaSimd>(
        self,
        simd: S,
        mut state: i64,
        columns: &Column<T>,
        first: usize,
        out: &mut [i64],
    ) -> i64 {
        if !T::HAS_LANES {
            // SAFETY: forwarded to the caller.
            return unsafe { one_by_one(self, state, columns, first, out) };
        }
        let values = columns
            .dense()
            .and_then(|values| values.get(first..first + out.len()))
            .unwrap_or(&[]);
        let (chunks, _) = values.as_chunks::<8>();
        let done = 8 * chunks.len();
        let mut kept = Simd::<i64, 8>::splat(state);
        for (chunk, dst) in chunks.iter().zip(out.as_chunks_mut::<8>().0) {
            let present = -T::present_mask(simd, chunk).to_simd();
            let counts = after(present, 0) + kept;
            kept = Simd::splat(counts[7]);
            *dst = counts.to_array();
        }
        state = kept[0];
        // SAFETY: forwarded to the caller.
        unsafe { one_by_one(self, state, columns, first + done, &mut out[done..]) }
    }

    #[inline(always)]
    unsafe fn undo_steady<S: IsaSimd>(
        self,
        simd: S,
        mut state: i64,
        leaving: &Column<T>,
        leave_first: usize,
        joining: &Column<T>,
        join_first: usize,
        out: &mut [i64],
    ) -> i64 {
        if T::HAS_LANES {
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
                let mut kept = Simd::<i64, 8>::splat(state);
                for ((old_c, new_c), dst) in o_chunks.iter().zip(n_chunks).zip(dst_chunks) {
                    // `to_simd()` yields -1 for present and 0 for null, so `old - new = new_pres - old_pres`.
                    let delta = T::present_mask(simd, old_c).to_simd()
                        - T::present_mask(simd, new_c).to_simd();
                    let counts = after(delta, 0) + kept;
                    kept = Simd::splat(counts[7]);
                    *dst = counts.to_array();
                }
                state = kept[0];
                for (offset, dst) in dst_tail.iter_mut().enumerate() {
                    let old_v = old_vals[done + offset];
                    let new_v = new_vals[done + offset];
                    state = self.undo(self.add(state, new_v), old_v);
                    *dst = state;
                }
                return state;
            }
        }
        for (offset, dst) in out.iter_mut().enumerate() {
            // SAFETY: forwarded to the caller.
            let (old_v, new_v) = unsafe {
                (
                    T::get(leaving, leave_first + offset),
                    T::get(joining, join_first + offset),
                )
            };
            state = self.undo(self.add(state, new_v), old_v);
            *dst = state;
        }
        state
    }

    #[inline(always)]
    unsafe fn undo_steady_states<S: IsaSimd>(
        self,
        simd: S,
        state: i64,
        leaving: &Column<T>,
        leave_first: usize,
        joining: &Column<T>,
        join_first: usize,
        out: &mut [i64],
    ) -> i64 {
        // SAFETY: forwarded to the caller (`State == Out == i64`, `finish(s) == s`).
        unsafe { self.undo_steady(simd, state, leaving, leave_first, joining, join_first, out) }
    }
}

impl WindowFold for SumCompensated<Kahan> {
    type Front = PlainFront<Self::State>;
}
impl WindowFold for SumCompensated<WindowKahan> {
    type Front = PlainFront<Self::State>;
}
impl<F: Moments<N, M>, const N: usize, const M: usize> WindowFold for Statistic<F, N, M> {
    type Front = PlainFront<Self::State>;
}

/// What [`Powers`] adds up of a row of `M` values.
pub trait Products<const N: usize, const M: usize>: Copy + Send + Sync + 'static {
    fn of(self, row: [f64; M]) -> [f64; N];

    fn of_lanes(self, row: [Simd<f64, 8>; M]) -> [Simd<f64, 8>; N];
}

/// The sums of `[x, x * x]`.
#[derive(Copy, Clone)]
pub struct OfSquares;

impl Products<2, 1> for OfSquares {
    #[inline(always)]
    fn of(self, [x]: [f64; 1]) -> [f64; 2] {
        [x, x * x]
    }

    #[inline(always)]
    fn of_lanes(self, [x]: [Simd<f64, 8>; 1]) -> [Simd<f64, 8>; 2] {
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

    #[inline(always)]
    fn of_lanes(self, [y, x]: [Simd<f64, 8>; 2]) -> [Simd<f64, 8>; 3] {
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

    #[inline(always)]
    fn of_lanes(self, [y, x]: [Simd<f64, 8>; 2]) -> [Simd<f64, 8>; 5] {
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

/// A statistic of `N` sums and the number of rows, with scalar and 8-lane SIMD finalization.
pub trait ResultOf<const N: usize>: Copy + Send + Sync + 'static {
    fn of(self, sums: [f64; N], count: f64) -> f64;

    #[inline(always)]
    fn of_lanes<S: IsaSimd>(
        self,
        _simd: S,
        sums: [Simd<f64, 8>; N],
        counts: Simd<f64, 8>,
    ) -> Simd<f64, 8> {
        let mut out = [0.0f64; 8];
        for i in 0..8 {
            let s = std::array::from_fn(
                #[inline(always)]
                |k| sums[k][i],
            );
            out[i] = canonical(self.of(s, counts[i]));
        }
        Simd::from_array(out)
    }

    #[inline(always)]
    fn of_lanes_const<S: IsaSimd>(
        self,
        simd: S,
        sums: [Simd<f64, 8>; N],
        count: f64,
        _inv_c: f64,
        _inv_c1: f64,
    ) -> Simd<f64, 8> {
        self.of_lanes(simd, sums, Simd::splat(count))
    }
}

impl<const N: usize> ResultOf<N> for fn([f64; N], f64) -> f64 {
    #[inline(always)]
    fn of(self, sums: [f64; N], count: f64) -> f64 {
        self(sums, count)
    }
}

/// Initial value for power sum `k`: `-0.0` at index 0 preserves bit-for-bit addition parity
/// with [`FiniteSum`](crate::kernel::window::sums::FiniteSum) when sharing `PowerSums` state.
#[inline(always)]
fn empty_power_sums<const N: usize>() -> [f64; N] {
    let mut sums = [0.0; N];
    if N > 0 {
        sums[0] = -0.0;
    }
    sums
}

#[derive(Copy, Clone)]
#[repr(C)]
pub struct PowerState<const N: usize> {
    pub(crate) sums: [f64; N],
    pub(crate) count: i64,
}

impl<const N: usize> Default for PowerState<N> {
    fn default() -> Self {
        Self { sums: empty_power_sums(), count: 0 }
    }
}

// SAFETY: `PowerState<N>` is a `#[repr(C)]` struct of `[f64; N]` and `i64` with no padding or
// invalid bit patterns.
unsafe impl<const N: usize> Value for PowerState<N> {}

/// Structure-of-arrays front stack for [`Powers`], enabling contiguous 8-lane SIMD prefix sums.
pub struct PowersFront<const N: usize> {
    sums: [AcVec<f64>; N],
    counts: AcVec<i64>,
}

impl<const N: usize> FrontStates<PowerState<N>> for PowersFront<N> {
    fn new_in(allocator: QdbAllocator) -> Self {
        Self {
            sums: std::array::from_fn(|_| AcVec::new_in(allocator.clone())),
            counts: AcVec::new_in(allocator),
        }
    }

    #[inline(always)]
    fn resize_to(&mut self, len: usize, empty: PowerState<N>) -> KernelResult<()> {
        let prev = self.counts.len();
        if prev < len {
            for k in 0..N {
                if let Err(err) = self.sums[k].resize(len, empty.sums[k]) {
                    for s in &mut self.sums[..k] {
                        s.truncate(prev);
                    }
                    return Err(err.into());
                }
            }
            if let Err(err) = self.counts.resize(len, empty.count) {
                for s in &mut self.sums {
                    s.truncate(prev);
                }
                return Err(err.into());
            }
        }
        Ok(())
    }

    #[inline(always)]
    fn get(&self, index: usize) -> PowerState<N> {
        PowerState {
            sums: std::array::from_fn(
                #[inline(always)]
                |k| self.sums[k][index],
            ),
            count: self.counts[index],
        }
    }

    #[inline(always)]
    fn set(&mut self, index: usize, value: PowerState<N>) {
        for k in 0..N {
            self.sums[k][index] = value.sums[k];
        }
        self.counts[index] = value.count;
    }
}

/// Structure-of-arrays front stack for [`PowerSums`].
pub struct PowerSumsFront<const N: usize> {
    sums: [AcVec<f64>; N],
}

impl<const N: usize> FrontStates<Totals<N>> for PowerSumsFront<N> {
    fn new_in(allocator: QdbAllocator) -> Self {
        Self {
            sums: std::array::from_fn(|_| AcVec::new_in(allocator.clone())),
        }
    }

    #[inline(always)]
    fn resize_to(&mut self, len: usize, empty: Totals<N>) -> KernelResult<()> {
        let prev = self.sums.first().map_or(0, AcVec::len);
        if prev < len {
            for k in 0..N {
                if let Err(err) = self.sums[k].resize(len, empty.0[k]) {
                    for s in &mut self.sums[..k] {
                        s.truncate(prev);
                    }
                    return Err(err.into());
                }
            }
        }
        Ok(())
    }

    #[inline(always)]
    fn get(&self, index: usize) -> Totals<N> {
        Totals(std::array::from_fn(
            #[inline(always)]
            |k| self.sums[k][index],
        ))
    }

    #[inline(always)]
    fn set(&mut self, index: usize, value: Totals<N>) {
        for k in 0..N {
            self.sums[k][index] = value.0[k];
        }
    }
}

/// Extracts `M` dense slices covering `first..first + len`, or `None` if any column is non-dense.
#[inline(always)]
fn dense_doubles<'a, const M: usize>(
    columns: &[Column<'a, f64>; M],
    first: usize,
    len: usize,
) -> Option<[&'a [f64]; M]> {
    let mut slices = [&[][..]; M];
    for m in 0..M {
        slices[m] = columns[m].dense()?.get(first..first + len)?;
    }
    Some(slices)
}

impl<P: Products<N, M>, R: ResultOf<N>, const N: usize, const M: usize> Fold
    for Powers<P, R, N, M>
{
    type State = PowerState<N>;
    type Row = Doubles<M>;
    type Out = f64;

    fn empty(self) -> PowerState<N> {
        PowerState { sums: empty_power_sums(), count: 0 }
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
    fn add_rows<S: IsaSimd>(
        self,
        simd: S,
        mut state: PowerState<N>,
        columns: &[Column<'_, f64>; M],
        sel: Sel,
    ) -> PowerState<N> {
        if let Sel::All(len) = sel {
            if let Some(slices) = dense_doubles(columns, 0, len) {
                let zero = Simd::<f64, LANES>::splat(0.0);
                let neg_zero = Simd::<f64, LANES>::splat(-0.0);
                let mut start_sums = [zero; N];
                if N > 0 {
                    start_sums[0] = neg_zero;
                }
                let (acc_sums, acc_count) = reduce_columns(
                    simd,
                    slices,
                    [f64::NAN; M],
                    (start_sums, Simd::<i64, LANES>::splat(0)),
                    #[inline(always)]
                    |(mut sums, count), mut row_v: [Simd<f64, LANES>; M]| {
                        let mut valid = Mask::<i64, LANES>::splat(true);
                        for v in &row_v {
                            valid &= simd.is_finite_f64(*v);
                        }
                        if M > 1 {
                            for v in &mut row_v {
                                *v = valid.select(*v, zero);
                            }
                        }
                        let prods = self.products.of_lanes(row_v);
                        for k in 0..N {
                            if k == 0 {
                                sums[0] = simd.mask_add_f64(sums[0], valid, prods[0]);
                            } else {
                                sums[k] += valid.select(prods[k], zero);
                            }
                        }
                        (sums, simd.add_mask(count, valid))
                    },
                    #[inline(always)]
                    |a, b| {
                        let mut sums = [zero; N];
                        for k in 0..N {
                            sums[k] = a.0[k] + b.0[k];
                        }
                        (sums, a.1 + b.1)
                    },
                );
                for k in 0..N {
                    state.sums[k] += acc_sums[k].reduce_sum();
                }
                state.count += acc_count.reduce_sum();
                return state;
            }
        }
        for i in 0..sel.len() {
            state = self.add(state, Doubles::at(columns, sel.row(i)));
        }
        state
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
        canonical(self.result.of(state.sums, state.count as f64))
    }
}

impl<P: Products<N, M>, R: ResultOf<N>, const N: usize, const M: usize> WindowFold
    for Powers<P, R, N, M>
{
    type Front = PowersFront<N>;

    const SLIDES_BY_PIECE: bool = true;

    #[inline(always)]
    unsafe fn sliding<S: IsaSimd>(
        self,
        simd: S,
        state: PowerState<N>,
        columns: &[Column<'_, f64>; M],
        first: usize,
        front: &PowersFront<N>,
        front_start: usize,
        out: &mut [f64],
    ) -> PowerState<N> {
        let Some(slices) = dense_doubles(columns, first, out.len()) else {
            // SAFETY: forwarded to the caller.
            return unsafe {
                one_by_one_after(self, state, columns, first, front, front_start, out)
            };
        };
        let chunks = out.len() / 8;
        let done = chunks * 8;
        let zero = Simd::<f64, 8>::splat(0.0);
        let neg_zero = Simd::<f64, 8>::splat(-0.0);
        let mut kept_sums = [zero; N];
        for k in 0..N {
            kept_sums[k] = Simd::splat(state.sums[k]);
        }
        let mut kept_count = Simd::<i64, 8>::splat(state.count);
        for (c, dst) in out.as_chunks_mut::<8>().0.iter_mut().enumerate() {
            let base = c * 8;
            let mut valid = Mask::<i64, 8>::splat(true);
            let mut row_v = [zero; M];
            for m in 0..M {
                let v = Simd::<f64, 8>::from_slice(&slices[m][base..base + 8]);
                valid &= simd.is_finite_f64(v);
                row_v[m] = v;
            }
            for v in &mut row_v {
                *v = valid.select(*v, zero);
            }
            let prods = self.products.of_lanes(row_v);
            let mut total_sums = [zero; N];
            for k in 0..N {
                let none_val = if k == 0 { -0.0 } else { 0.0 };
                let masked = valid.select(prods[k], if k == 0 { neg_zero } else { zero });
                let back_s = after(masked, none_val) + kept_sums[k];
                kept_sums[k] = Simd::splat(back_s[7]);
                let f_s =
                    Simd::from_slice(&front.sums[k][front_start + base..front_start + base + 8]);
                total_sums[k] = f_s + back_s;
            }
            let back_c = after(-valid.to_simd(), 0) + kept_count;
            kept_count = Simd::splat(back_c[7]);
            let f_c = Simd::from_slice(&front.counts[front_start + base..front_start + base + 8]);
            let total_c = f_c + back_c;
            *dst = self
                .result
                .of_lanes(simd, total_sums, total_c.cast())
                .to_array();
        }
        let mut next_sums = [0.0f64; N];
        for k in 0..N {
            next_sums[k] = kept_sums[k][0];
        }
        let next_state = PowerState { sums: next_sums, count: kept_count[0] };
        // SAFETY: forwarded to the caller.
        unsafe {
            one_by_one_after(
                self,
                next_state,
                columns,
                first + done,
                front,
                front_start + done,
                &mut out[done..],
            )
        }
    }

    #[inline(always)]
    unsafe fn back<S: IsaSimd>(
        self,
        simd: S,
        state: PowerState<N>,
        columns: &[Column<'_, f64>; M],
        first: usize,
        states: &mut PowersFront<N>,
        len: usize,
    ) {
        let Some(slices) = dense_doubles(columns, first, len) else {
            // SAFETY: forwarded to the caller.
            unsafe { one_by_one_back(self, state, columns, first, states, len) };
            return;
        };
        let chunks = len / 8;
        let left_len = len - 8 * chunks;
        let zero = Simd::<f64, 8>::splat(0.0);
        let neg_zero = Simd::<f64, 8>::splat(-0.0);
        let mut kept_sums = [zero; N];
        for k in 0..N {
            kept_sums[k] = Simd::splat(state.sums[k]);
        }
        let mut kept_count = Simd::<i64, 8>::splat(state.count);
        for c in (0..chunks).rev() {
            let base = left_len + c * 8;
            let mut valid = Mask::<i64, 8>::splat(true);
            let mut row_v = [zero; M];
            for m in 0..M {
                let v = Simd::<f64, 8>::from_slice(&slices[m][base..base + 8]);
                valid &= simd.is_finite_f64(v);
                row_v[m] = v;
            }
            for v in &mut row_v {
                *v = valid.select(*v, zero);
            }
            let prods = self.products.of_lanes(row_v);
            for k in 0..N {
                let none_val = if k == 0 { -0.0 } else { 0.0 };
                let masked = valid.select(prods[k], if k == 0 { neg_zero } else { zero });
                let s = before(masked, none_val) + kept_sums[k];
                kept_sums[k] = Simd::splat(s[0]);
                states.sums[k][base..base + 8].copy_from_slice(&s.to_array());
            }
            let cnt = before(-valid.to_simd(), 0) + kept_count;
            kept_count = Simd::splat(cnt[0]);
            states.counts[base..base + 8].copy_from_slice(&cnt.to_array());
        }
        let mut next_sums = [0.0f64; N];
        for k in 0..N {
            next_sums[k] = kept_sums[k][0];
        }
        let next_state = PowerState { sums: next_sums, count: kept_count[0] };
        // SAFETY: forwarded to the caller.
        unsafe { one_by_one_back(self, next_state, columns, first, states, left_len) };
    }
}

/// Unfinished power-sum + count fold over a single DOUBLE argument (`[sum(x), sum(x^2)]`, `count`)
/// used when multiple `sum`/`avg`/`var`/`stddev` calls share one sliding pass.
#[derive(Copy, Clone)]
pub(crate) struct RawSquares;

impl Fold for RawSquares {
    type State = PowerState<2>;
    type Row = Doubles<1>;
    type Out = PowerState<2>;

    fn empty(self) -> PowerState<2> {
        Powers::new(OfSquares, VarPop).empty()
    }

    #[inline(always)]
    fn add(self, state: PowerState<2>, row: Doubles<1>) -> PowerState<2> {
        Powers::new(OfSquares, VarPop).add(state, row)
    }

    #[inline(always)]
    fn add_rows<S: IsaSimd>(
        self,
        simd: S,
        state: PowerState<2>,
        columns: &[Column<'_, f64>; 1],
        sel: Sel,
    ) -> PowerState<2> {
        Powers::new(OfSquares, VarPop).add_rows(simd, state, columns, sel)
    }

    #[inline(always)]
    fn merge(self, into: PowerState<2>, from: PowerState<2>) -> PowerState<2> {
        Powers::new(OfSquares, VarPop).merge(into, from)
    }

    #[inline(always)]
    fn finish(self, state: PowerState<2>) -> PowerState<2> {
        state
    }
}

impl WindowFold for RawSquares {
    type Front = PowersFront<2>;

    const SLIDES_BY_PIECE: bool = true;

    #[inline(always)]
    unsafe fn sliding<S: IsaSimd>(
        self,
        simd: S,
        state: PowerState<2>,
        columns: &[Column<'_, f64>; 1],
        first: usize,
        front: &PowersFront<2>,
        front_start: usize,
        out: &mut [PowerState<2>],
    ) -> PowerState<2> {
        let Some(slices) = dense_doubles(columns, first, out.len()) else {
            // SAFETY: forwarded to the caller.
            return unsafe {
                one_by_one_after(self, state, columns, first, front, front_start, out)
            };
        };
        let chunks = out.len() / 8;
        let done = chunks * 8;
        let zero = Simd::<f64, 8>::splat(0.0);
        let neg_zero = Simd::<f64, 8>::splat(-0.0);
        let mut kept_s0 = Simd::<f64, 8>::splat(state.sums[0]);
        let mut kept_s1 = Simd::<f64, 8>::splat(state.sums[1]);
        let mut kept_c = Simd::<i64, 8>::splat(state.count);
        for (c, dst) in out.as_chunks_mut::<8>().0.iter_mut().enumerate() {
            let base = c * 8;
            let v = Simd::<f64, 8>::from_slice(&slices[0][base..base + 8]);
            let valid = simd.is_finite_f64(v);
            let x = valid.select(v, zero);
            let back_s0 = after(valid.select(x, neg_zero), -0.0) + kept_s0;
            let back_s1 = after(valid.select(x * x, zero), 0.0) + kept_s1;
            let back_c = after(-valid.to_simd(), 0) + kept_c;
            kept_s0 = Simd::splat(back_s0[7]);
            kept_s1 = Simd::splat(back_s1[7]);
            kept_c = Simd::splat(back_c[7]);
            let f_s0 = Simd::from_slice(&front.sums[0][front_start + base..front_start + base + 8]);
            let f_s1 = Simd::from_slice(&front.sums[1][front_start + base..front_start + base + 8]);
            let f_c = Simd::from_slice(&front.counts[front_start + base..front_start + base + 8]);
            let s0 = (f_s0 + back_s0).to_array();
            let s1 = (f_s1 + back_s1).to_array();
            let cnt = (f_c + back_c).to_array();
            for lane in 0..8 {
                dst[lane] = PowerState { sums: [s0[lane], s1[lane]], count: cnt[lane] };
            }
        }
        let next_state = PowerState { sums: [kept_s0[0], kept_s1[0]], count: kept_c[0] };
        // SAFETY: forwarded to the caller.
        unsafe {
            one_by_one_after(
                self,
                next_state,
                columns,
                first + done,
                front,
                front_start + done,
                &mut out[done..],
            )
        }
    }

    #[inline(always)]
    unsafe fn back<S: IsaSimd>(
        self,
        simd: S,
        state: PowerState<2>,
        columns: &[Column<'_, f64>; 1],
        first: usize,
        states: &mut PowersFront<2>,
        len: usize,
    ) {
        // SAFETY: forwarded to the caller.
        unsafe { Powers::new(OfSquares, VarPop).back(simd, state, columns, first, states, len) };
    }
}

/// Finishes a slice of [`PowerState<2>`] using vectorized 8-lane `R`.
#[inline(always)]
pub(crate) fn finish_power_states<S: IsaSimd, R: ResultOf<2>>(
    simd: S,
    result: R,
    states: &[PowerState<2>],
    out: &mut [f64],
) {
    let (s_chunks, s_tail) = states.as_chunks::<8>();
    let (o_chunks, o_tail) = out.as_chunks_mut::<8>();
    for (sc, oc) in s_chunks.iter().zip(o_chunks) {
        let s0 = Simd::from_array(std::array::from_fn(
            #[inline(always)]
            |i| sc[i].sums[0],
        ));
        let s1 = Simd::from_array(std::array::from_fn(
            #[inline(always)]
            |i| sc[i].sums[1],
        ));
        let cnt = Simd::<i64, 8>::from_array(std::array::from_fn(
            #[inline(always)]
            |i| sc[i].count,
        ));
        *oc = result.of_lanes(simd, [s0, s1], cnt.cast()).to_array();
    }
    for (s, o) in s_tail.iter().zip(o_tail) {
        *o = canonical(result.of(s.sums, s.count as f64));
    }
}

/// Finishes a slice of [`Totals`] using vectorized 8-lane `R`, reusing reciprocals when frame
/// counts are constant.
#[inline(always)]
pub(crate) fn finish_power_totals<S: IsaSimd, R: ResultOf<N>, const N: usize>(
    simd: S,
    result: R,
    sums: &[Totals<N>],
    (from, to): (&[usize], &[usize]),
    is_constant_count: bool,
    out: &mut [f64],
) {
    if out.is_empty() {
        return;
    }
    let (s_chunks, s_tail) = sums.as_chunks::<8>();
    let (f_chunks, f_tail) = from.as_chunks::<8>();
    let (t_chunks, t_tail) = to.as_chunks::<8>();
    let (o_chunks, o_tail) = out.as_chunks_mut::<8>();
    if is_constant_count {
        let c0 = to[0] - from[0];
        let c_f64 = c0 as f64;
        let inv_c = if c0 > 0 { 1.0 / c_f64 } else { 0.0 };
        let inv_c1 = if c0 > 1 { 1.0 / (c_f64 - 1.0) } else { 0.0 };
        for (sc, oc) in s_chunks.iter().zip(o_chunks) {
            let mut v = [Simd::<f64, 8>::splat(0.0); N];
            for k in 0..N {
                let mut lane_vals = [0.0f64; 8];
                for i in 0..8 {
                    lane_vals[i] = sc[i].0[k];
                }
                v[k] = Simd::from_array(lane_vals);
            }
            *oc = result
                .of_lanes_const(simd, v, c_f64, inv_c, inv_c1)
                .to_array();
        }
        for (s, o) in s_tail.iter().zip(o_tail) {
            *o = canonical(result.of(s.0, c_f64));
        }
        return;
    }
    let mut cached_c = usize::MAX;
    let mut cached_cf = 0.0f64;
    let mut cached_inv_c = 0.0f64;
    let mut cached_inv_c1 = 0.0f64;
    for (((sc, fc), tc), oc) in s_chunks.iter().zip(f_chunks).zip(t_chunks).zip(o_chunks) {
        let mut v = [Simd::<f64, 8>::splat(0.0); N];
        for k in 0..N {
            let mut lane_vals = [0.0f64; 8];
            for i in 0..8 {
                lane_vals[i] = sc[i].0[k];
            }
            v[k] = Simd::from_array(lane_vals);
        }
        let cnt = Simd::<usize, 8>::from_array(*tc) - Simd::<usize, 8>::from_array(*fc);
        let c0 = cnt[0];
        if cnt.simd_eq(Simd::splat(c0)).all() {
            if c0 != cached_c {
                cached_c = c0;
                cached_cf = c0 as f64;
                cached_inv_c = if c0 > 0 { 1.0 / cached_cf } else { 0.0 };
                cached_inv_c1 = if c0 > 1 { 1.0 / (cached_cf - 1.0) } else { 0.0 };
            }
            *oc = result
                .of_lanes_const(simd, v, cached_cf, cached_inv_c, cached_inv_c1)
                .to_array();
        } else {
            *oc = result.of_lanes(simd, v, cnt.cast()).to_array();
        }
    }
    for (((s, &f), &t), o) in s_tail.iter().zip(f_tail).zip(t_tail).zip(o_tail) {
        *o = canonical(result.of(s.0, (t - f) as f64));
    }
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
    unsafe fn has_values_slice<S: IsaSimd>(
        simd: S,
        columns: &[Column<'_, f64>; M],
        range: std::ops::Range<usize>,
    ) -> bool {
        if let Some(slices) = dense_doubles(columns, range.start, range.len()) {
            let chunks = range.len() / 8;
            let done = chunks * 8;
            let mut ok = Mask::<i64, 8>::splat(true);
            for c in 0..chunks {
                let base = c * 8;
                for slice in &slices {
                    let v = Simd::<f64, 8>::from_slice(&slice[base..base + 8]);
                    ok &= simd.is_finite_f64(v);
                }
            }
            if !ok.all() {
                return false;
            }
            for slice in &slices {
                if !slice[done..range.len()].iter().all(|v| v.is_finite()) {
                    return false;
                }
            }
            return true;
        }
        range.fold(
            true,
            #[inline(always)]
            |all, position| {
                // SAFETY: forwarded to the caller.
                all & Self::has_value(unsafe { Doubles::<M>::get(columns, position) })
            },
        )
    }

    #[inline(always)]
    fn nothing() -> Doubles<M> {
        Doubles([0.0; M])
    }

    #[inline(always)]
    fn finish_sums(self, Totals(sums): Totals<N>, count: f64, _is_first: bool) -> f64 {
        canonical(self.result.of(sums, count))
    }

    #[inline(always)]
    fn finish_sums_slice<S: IsaSimd>(
        self,
        simd: S,
        sums: &[Totals<N>],
        _partition_start: usize,
        bounds: (&[usize], &[usize]),
        is_constant_count: bool,
        out: &mut [f64],
    ) {
        finish_power_totals(simd, self.result, sums, bounds, is_constant_count, out);
    }
}

/// The sums of [`Powers`] of rows whose values are all finite.
#[derive(Copy, Clone)]
pub struct PowerSums<P, const N: usize, const M: usize>(pub(crate) P);

#[derive(Copy, Clone)]
#[repr(transparent)]
pub struct Totals<const N: usize>(pub(crate) [f64; N]);

impl<const N: usize> Default for Totals<N> {
    fn default() -> Self {
        Self(empty_power_sums())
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
    fn add_rows<S: IsaSimd>(
        self,
        simd: S,
        mut state: Totals<N>,
        columns: &[Column<'_, f64>; M],
        sel: Sel,
    ) -> Totals<N> {
        if let Sel::All(len) = sel {
            if let Some(slices) = dense_doubles(columns, 0, len) {
                let zero = Simd::<f64, LANES>::splat(0.0);
                let neg_zero = Simd::<f64, LANES>::splat(-0.0);
                let mut start = [zero; N];
                if N > 0 {
                    start[0] = neg_zero;
                }
                let acc = reduce_columns(
                    simd,
                    slices,
                    [-0.0; M],
                    start,
                    #[inline(always)]
                    |mut acc, row_v: [Simd<f64, LANES>; M]| {
                        let prods = self.0.of_lanes(row_v);
                        for k in 0..N {
                            acc[k] += prods[k];
                        }
                        acc
                    },
                    #[inline(always)]
                    |a, b| {
                        let mut sum = [zero; N];
                        for k in 0..N {
                            sum[k] = a[k] + b[k];
                        }
                        sum
                    },
                );
                for k in 0..N {
                    state.0[k] += acc[k].reduce_sum();
                }
                return state;
            }
        }
        for i in 0..sel.len() {
            state = self.add(state, Doubles::at(columns, sel.row(i)));
        }
        state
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
    type Front = PowerSumsFront<N>;

    const SLIDES_BY_PIECE: bool = true;

    #[inline(always)]
    unsafe fn sliding<S: IsaSimd>(
        self,
        _simd: S,
        state: Totals<N>,
        columns: &[Column<'_, f64>; M],
        first: usize,
        front: &PowerSumsFront<N>,
        front_start: usize,
        out: &mut [Totals<N>],
    ) -> Totals<N> {
        let Some(slices) = dense_doubles(columns, first, out.len()) else {
            // SAFETY: forwarded to the caller.
            return unsafe {
                one_by_one_after(self, state, columns, first, front, front_start, out)
            };
        };
        let chunks = out.len() / 8;
        let done = chunks * 8;
        let zero = Simd::<f64, 8>::splat(0.0);
        let mut kept = [zero; N];
        for k in 0..N {
            kept[k] = Simd::splat(state.0[k]);
        }
        for (c, dst) in out.as_chunks_mut::<8>().0.iter_mut().enumerate() {
            let base = c * 8;
            let mut row_v = [zero; M];
            for m in 0..M {
                row_v[m] = Simd::from_slice(&slices[m][base..base + 8]);
            }
            let prods = self.0.of_lanes(row_v);
            let mut total = [zero; N];
            for k in 0..N {
                let none_val = if k == 0 { -0.0 } else { 0.0 };
                let back_s = after(prods[k], none_val) + kept[k];
                kept[k] = Simd::splat(back_s[7]);
                let f_s =
                    Simd::from_slice(&front.sums[k][front_start + base..front_start + base + 8]);
                total[k] = f_s + back_s;
            }
            for i in 0..8 {
                let mut vals = [0.0f64; N];
                for k in 0..N {
                    vals[k] = total[k][i];
                }
                dst[i] = Totals(vals);
            }
        }
        let mut next_vals = [0.0f64; N];
        for k in 0..N {
            next_vals[k] = kept[k][0];
        }
        let next_state = Totals(next_vals);
        // SAFETY: forwarded to the caller.
        unsafe {
            one_by_one_after(
                self,
                next_state,
                columns,
                first + done,
                front,
                front_start + done,
                &mut out[done..],
            )
        }
    }

    #[inline(always)]
    unsafe fn back<S: IsaSimd>(
        self,
        _simd: S,
        state: Totals<N>,
        columns: &[Column<'_, f64>; M],
        first: usize,
        states: &mut PowerSumsFront<N>,
        len: usize,
    ) {
        let Some(slices) = dense_doubles(columns, first, len) else {
            // SAFETY: forwarded to the caller.
            unsafe { one_by_one_back(self, state, columns, first, states, len) };
            return;
        };
        let chunks = len / 8;
        let left_len = len - 8 * chunks;
        let zero = Simd::<f64, 8>::splat(0.0);
        let mut kept = [zero; N];
        for k in 0..N {
            kept[k] = Simd::splat(state.0[k]);
        }
        for c in (0..chunks).rev() {
            let base = left_len + c * 8;
            let mut row_v = [zero; M];
            for m in 0..M {
                row_v[m] = Simd::from_slice(&slices[m][base..base + 8]);
            }
            let prods = self.0.of_lanes(row_v);
            for k in 0..N {
                let none_val = if k == 0 { -0.0 } else { 0.0 };
                let s = before(prods[k], none_val) + kept[k];
                kept[k] = Simd::splat(s[0]);
                states.sums[k][base..base + 8].copy_from_slice(&s.to_array());
            }
        }
        let mut next_vals = [0.0f64; N];
        for k in 0..N {
            next_vals[k] = kept[k][0];
        }
        let next_state = Totals(next_vals);
        // SAFETY: forwarded to the caller.
        unsafe { one_by_one_back(self, next_state, columns, first, states, left_len) };
    }
}

#[inline(always)]
fn plus<const N: usize>(a: [f64; N], b: [f64; N]) -> [f64; N] {
    std::array::from_fn(
        #[inline(always)]
        |index| a[index] + b[index],
    )
}

#[inline(always)]
fn canonical_lanes(v: Simd<f64, 8>) -> Simd<f64, 8> {
    v.is_nan().select(Simd::splat(f64::NAN), v)
}

#[inline(always)]
fn centred_squares_lanes(
    squares: Simd<f64, 8>,
    sum: Simd<f64, 8>,
    count: Simd<f64, 8>,
) -> Simd<f64, 8> {
    let q = squares - sum * sum / count;
    let zero = Simd::splat(0.0);
    // Preserve NaN (do not use `simd_max(0.0)`, which turns NaN into 0.0).
    q.simd_lt(zero).select(zero, q)
}

#[inline(always)]
fn centred_squares_const_lanes<S: IsaSimd>(
    squares: Simd<f64, 8>,
    sum: Simd<f64, 8>,
    count: f64,
    inv_c: f64,
) -> Simd<f64, 8> {
    let q = squares - div_const_exact::<S>(sum * sum, count, inv_c);
    let zero = Simd::splat(0.0);
    // Preserve NaN (do not use `simd_max(0.0)`, which turns NaN into 0.0).
    q.simd_lt(zero).select(zero, q)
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

#[derive(Copy, Clone)]
pub struct VarPop;

impl ResultOf<2> for VarPop {
    #[inline(always)]
    fn of(self, sums: [f64; 2], count: f64) -> f64 {
        OfSquares::var_pop(sums, count)
    }

    #[inline(always)]
    fn of_lanes<S: IsaSimd>(
        self,
        _simd: S,
        [sum, squares]: [Simd<f64, 8>; 2],
        counts: Simd<f64, 8>,
    ) -> Simd<f64, 8> {
        let q = centred_squares_lanes(squares, sum, counts) / counts;
        let ok = counts.simd_gt(Simd::splat(0.0));
        canonical_lanes(ok.select(q, Simd::splat(f64::NAN)))
    }

    #[inline(always)]
    fn of_lanes_const<S: IsaSimd>(
        self,
        _simd: S,
        [sum, squares]: [Simd<f64, 8>; 2],
        count: f64,
        inv_c: f64,
        _inv_c1: f64,
    ) -> Simd<f64, 8> {
        if count <= 0.0 {
            return Simd::splat(f64::NAN);
        }
        let q = centred_squares_const_lanes::<S>(squares, sum, count, inv_c);
        canonical_lanes(div_const_exact::<S>(q, count, inv_c))
    }
}

#[derive(Copy, Clone)]
pub struct VarSamp;

impl ResultOf<2> for VarSamp {
    #[inline(always)]
    fn of(self, sums: [f64; 2], count: f64) -> f64 {
        OfSquares::var_samp(sums, count)
    }

    #[inline(always)]
    fn of_lanes<S: IsaSimd>(
        self,
        _simd: S,
        [sum, squares]: [Simd<f64, 8>; 2],
        counts: Simd<f64, 8>,
    ) -> Simd<f64, 8> {
        let one = Simd::splat(1.0);
        let q = centred_squares_lanes(squares, sum, counts) / (counts - one);
        let ok = counts.simd_gt(one);
        canonical_lanes(ok.select(q, Simd::splat(f64::NAN)))
    }

    #[inline(always)]
    fn of_lanes_const<S: IsaSimd>(
        self,
        _simd: S,
        [sum, squares]: [Simd<f64, 8>; 2],
        count: f64,
        inv_c: f64,
        inv_c1: f64,
    ) -> Simd<f64, 8> {
        if count <= 1.0 {
            return Simd::splat(f64::NAN);
        }
        let q = centred_squares_const_lanes::<S>(squares, sum, count, inv_c);
        canonical_lanes(div_const_exact::<S>(q, count - 1.0, inv_c1))
    }
}

#[derive(Copy, Clone)]
pub struct StddevPop;

impl ResultOf<2> for StddevPop {
    #[inline(always)]
    fn of(self, sums: [f64; 2], count: f64) -> f64 {
        OfSquares::stddev_pop(sums, count)
    }

    #[inline(always)]
    fn of_lanes<S: IsaSimd>(
        self,
        simd: S,
        sums: [Simd<f64, 8>; 2],
        counts: Simd<f64, 8>,
    ) -> Simd<f64, 8> {
        canonical_lanes(StdFloat::sqrt(VarPop.of_lanes(simd, sums, counts)))
    }

    #[inline(always)]
    fn of_lanes_const<S: IsaSimd>(
        self,
        simd: S,
        sums: [Simd<f64, 8>; 2],
        count: f64,
        inv_c: f64,
        inv_c1: f64,
    ) -> Simd<f64, 8> {
        if count <= 0.0 {
            return Simd::splat(f64::NAN);
        }
        canonical_lanes(StdFloat::sqrt(
            VarPop.of_lanes_const(simd, sums, count, inv_c, inv_c1),
        ))
    }
}

#[derive(Copy, Clone)]
pub struct StddevSamp;

impl ResultOf<2> for StddevSamp {
    #[inline(always)]
    fn of(self, sums: [f64; 2], count: f64) -> f64 {
        OfSquares::stddev_samp(sums, count)
    }

    #[inline(always)]
    fn of_lanes<S: IsaSimd>(
        self,
        simd: S,
        sums: [Simd<f64, 8>; 2],
        counts: Simd<f64, 8>,
    ) -> Simd<f64, 8> {
        canonical_lanes(StdFloat::sqrt(VarSamp.of_lanes(simd, sums, counts)))
    }

    #[inline(always)]
    fn of_lanes_const<S: IsaSimd>(
        self,
        simd: S,
        sums: [Simd<f64, 8>; 2],
        count: f64,
        inv_c: f64,
        inv_c1: f64,
    ) -> Simd<f64, 8> {
        if count <= 1.0 {
            return Simd::splat(f64::NAN);
        }
        canonical_lanes(StdFloat::sqrt(
            VarSamp.of_lanes_const(simd, sums, count, inv_c, inv_c1),
        ))
    }
}

#[derive(Copy, Clone)]
pub struct CovarPop;

impl ResultOf<3> for CovarPop {
    #[inline(always)]
    fn of(self, sums: [f64; 3], count: f64) -> f64 {
        OfPairs::covar_pop(sums, count)
    }

    #[inline(always)]
    fn of_lanes<S: IsaSimd>(
        self,
        _simd: S,
        [sum_y, sum_x, sum_xy]: [Simd<f64, 8>; 3],
        counts: Simd<f64, 8>,
    ) -> Simd<f64, 8> {
        let q = (sum_xy - sum_y * sum_x / counts) / counts;
        let ok = counts.simd_gt(Simd::splat(0.0));
        canonical_lanes(ok.select(q, Simd::splat(f64::NAN)))
    }

    #[inline(always)]
    fn of_lanes_const<S: IsaSimd>(
        self,
        _simd: S,
        [sum_y, sum_x, sum_xy]: [Simd<f64, 8>; 3],
        count: f64,
        inv_c: f64,
        _inv_c1: f64,
    ) -> Simd<f64, 8> {
        if count <= 0.0 {
            return Simd::splat(f64::NAN);
        }
        let q = sum_xy - div_const_exact::<S>(sum_y * sum_x, count, inv_c);
        canonical_lanes(div_const_exact::<S>(q, count, inv_c))
    }
}

#[derive(Copy, Clone)]
pub struct CovarSamp;

impl ResultOf<3> for CovarSamp {
    #[inline(always)]
    fn of(self, sums: [f64; 3], count: f64) -> f64 {
        OfPairs::covar_samp(sums, count)
    }

    #[inline(always)]
    fn of_lanes<S: IsaSimd>(
        self,
        _simd: S,
        [sum_y, sum_x, sum_xy]: [Simd<f64, 8>; 3],
        counts: Simd<f64, 8>,
    ) -> Simd<f64, 8> {
        let one = Simd::splat(1.0);
        let q = (sum_xy - sum_y * sum_x / counts) / (counts - one);
        let ok = counts.simd_gt(one);
        canonical_lanes(ok.select(q, Simd::splat(f64::NAN)))
    }

    #[inline(always)]
    fn of_lanes_const<S: IsaSimd>(
        self,
        _simd: S,
        [sum_y, sum_x, sum_xy]: [Simd<f64, 8>; 3],
        count: f64,
        inv_c: f64,
        inv_c1: f64,
    ) -> Simd<f64, 8> {
        if count <= 1.0 {
            return Simd::splat(f64::NAN);
        }
        let q = sum_xy - div_const_exact::<S>(sum_y * sum_x, count, inv_c);
        canonical_lanes(div_const_exact::<S>(q, count - 1.0, inv_c1))
    }
}

#[derive(Copy, Clone)]
pub struct Corr;

impl Corr {
    #[inline(always)]
    fn finalize<S: IsaSimd>(
        simd: S,
        sy: Simd<f64, 8>,
        sx: Simd<f64, 8>,
        sxy: Simd<f64, 8>,
        ok_count: Mask<i64, 8>,
    ) -> Simd<f64, 8> {
        let zero = Simd::splat(0.0);
        let one = Simd::splat(1.0);
        let neg_one = Simd::splat(-1.0);
        let product = sy * sx;
        let is_split = !simd.is_finite_f64(product)
            | (product.simd_eq(zero) & sy.simd_ne(zero) & sx.simd_ne(zero));
        let divisor = if is_split.any() {
            is_split.select(
                StdFloat::sqrt(sy) * StdFloat::sqrt(sx),
                StdFloat::sqrt(product),
            )
        } else {
            StdFloat::sqrt(product)
        };
        let ratio = sxy / divisor;
        // Clamp to [-1.0, 1.0] while preserving NaN.
        let clamped = ratio
            .simd_lt(neg_one)
            .select(neg_one, ratio.simd_gt(one).select(one, ratio));
        let valid = ok_count & divisor.simd_ne(zero);
        canonical_lanes(valid.select(clamped, Simd::splat(f64::NAN)))
    }
}

impl ResultOf<5> for Corr {
    #[inline(always)]
    fn of(self, sums: [f64; 5], count: f64) -> f64 {
        OfAll::corr(sums, count)
    }

    #[inline(always)]
    fn of_lanes<S: IsaSimd>(
        self,
        simd: S,
        [sum_y, sum_yy, sum_x, sum_xx, sum_xy]: [Simd<f64, 8>; 5],
        counts: Simd<f64, 8>,
    ) -> Simd<f64, 8> {
        let sy = centred_squares_lanes(sum_yy, sum_y, counts);
        let sx = centred_squares_lanes(sum_xx, sum_x, counts);
        let sxy = sum_xy - sum_y * sum_x / counts;
        Self::finalize(simd, sy, sx, sxy, counts.simd_gt(Simd::splat(1.0)))
    }

    #[inline(always)]
    fn of_lanes_const<S: IsaSimd>(
        self,
        simd: S,
        [sum_y, sum_yy, sum_x, sum_xx, sum_xy]: [Simd<f64, 8>; 5],
        count: f64,
        inv_c: f64,
        _inv_c1: f64,
    ) -> Simd<f64, 8> {
        if count <= 1.0 {
            return Simd::splat(f64::NAN);
        }
        let sy = centred_squares_const_lanes::<S>(sum_yy, sum_y, count, inv_c);
        let sx = centred_squares_const_lanes::<S>(sum_xx, sum_x, count, inv_c);
        let sxy = sum_xy - div_const_exact::<S>(sum_y * sum_x, count, inv_c);
        Self::finalize(simd, sy, sx, sxy, Mask::splat(true))
    }
}
