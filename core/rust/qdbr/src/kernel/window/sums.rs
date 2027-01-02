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

//! The sum of DOUBLEs, and their mean.
//!
//! A window leaves out infinities where GROUP BY adds them up, so it has a sum of its own.
//!
//! The last digits of a sum depend on the order of its additions. A running sum adds the rows
//! in their order. A frame that slides has no such order, see
//! [`aggregate`](crate::kernel::window::aggregate), so it adds 8 rows at once: each to the one
//! before it, the pairs to those before them, and the halves. The order is the same on every
//! CPU. On an ARM core that takes 1.6 to 1.7 nanoseconds per row, the bounds of the frame
//! included, against 1.5 to 2.3 row by row. By the estimate of llvm-mca x86 takes 16
//! instructions with AVX2 and 11 with AVX-512, against 39 row by row.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::fold::{Column, Fold, Row};
use crate::kernel::agg::runs::{reduce, LANES};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::vector::Value;
use crate::kernel::simd::Simd as IsaSimd;
use crate::kernel::window::aggregate::{Counted, FrontStates, PlainFront, WindowFold};
use crate::kernel::window::running::{one_by_one_after, one_by_one_back};
use std::ops::{Add, Range};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{simd_swizzle, Select, Simd, SimdElement, StdFloat};

/// The sum of the finite values of a frame, and their number.
#[derive(Copy, Clone, Default)]
#[repr(C)]
pub struct SumState {
    pub(crate) sum: f64,
    pub(crate) count: i64,
}

// SAFETY: `SumState` is a `#[repr(C)]` pair of `f64` and `i64` with no padding or invalid bit patterns.
unsafe impl Value for SumState {}

/// Structure-of-arrays front stack for [`FiniteSum`], allowing contiguous 8-lane SIMD loads and
/// stores in [`FiniteSum::sliding`] and [`FiniteSum::back`] without AoS deinterleave shuffles.
pub struct SumsFront {
    sums: AcVec<f64>,
    counts: AcVec<i64>,
}

impl FrontStates<SumState> for SumsFront {
    fn new_in(allocator: QdbAllocator) -> Self {
        Self {
            sums: AcVec::new_in(allocator.clone()),
            counts: AcVec::new_in(allocator),
        }
    }

    #[inline(always)]
    fn resize_to(&mut self, len: usize, empty: SumState) -> KernelResult<()> {
        let prev = self.sums.len();
        if prev < len {
            self.sums.resize(len, empty.sum)?;
            if let Err(err) = self.counts.resize(len, empty.count) {
                self.sums.truncate(prev);
                return Err(err.into());
            }
        }
        Ok(())
    }

    #[inline(always)]
    fn get(&self, index: usize) -> SumState {
        SumState { sum: self.sums[index], count: self.counts[index] }
    }

    #[inline(always)]
    fn set(&mut self, index: usize, value: SumState) {
        self.sums[index] = value.sum;
        self.counts[index] = value.count;
    }
}

/// `sum(DOUBLE)`, or `avg(DOUBLE)`.
#[derive(Copy, Clone)]
pub struct FiniteSum<const IS_MEAN: bool>;

impl<const IS_MEAN: bool> Fold for FiniteSum<IS_MEAN> {
    type State = SumState;
    type Row = f64;
    type Out = f64;

    const HAS_RUNS: bool = true;

    fn empty(self) -> SumState {
        SumState { sum: -0.0, count: 0 }
    }

    #[inline(always)]
    fn add(self, state: SumState, value: f64) -> SumState {
        let is_value = value.is_finite();
        SumState {
            sum: state.sum + if is_value { value } else { -0.0 },
            count: state.count + is_value as i64,
        }
    }

    #[inline(always)]
    fn add_run<S: IsaSimd>(self, simd: S, state: SumState, values: &[f64]) -> SumState {
        type Lanes = Simd<f64, LANES>;
        let (none, zero) = (Lanes::splat(-0.0), Simd::<i64, LANES>::splat(0));
        let (sum, count) = reduce(
            simd,
            values,
            f64::NAN,
            (none, zero),
            #[inline(always)]
            |(sum, count), values: Lanes| {
                let is_value = simd.is_finite_f64(values);
                (
                    simd.mask_add_f64(sum, is_value, values),
                    simd.add_mask(count, is_value),
                )
            },
            #[inline(always)]
            |a, b| (a.0 + b.0, a.1 + b.1),
        );
        SumState {
            sum: state.sum + sum.reduce_sum(),
            count: state.count + count.reduce_sum(),
        }
    }

    #[inline(always)]
    fn merge(self, into: SumState, from: SumState) -> SumState {
        SumState {
            sum: into.sum + from.sum,
            count: into.count + from.count,
        }
    }

    #[inline(always)]
    fn finish(self, state: SumState) -> f64 {
        match state.count {
            0 => f64::NAN,
            count if IS_MEAN => state.sum / count as f64,
            _ => state.sum,
        }
    }
}

/// A `WindowFold<Out = f64>` that fuses an additive zero-sign bias (`+ 0.0` vs `+ -0.0`)
/// directly into its SIMD `running` and `sliding` loops, eliminating extra scalar passes in
/// [`StartingAt`].
pub trait BiasedWindowFold: WindowFold<Out = f64> {
    /// As [`WindowFold::running`], fusing `+ bias` into each finished output lane.
    ///
    /// # Safety
    /// As for [`WindowFold::running`].
    #[inline(always)]
    unsafe fn running_biased<S: IsaSimd>(
        self,
        simd: S,
        state: Self::State,
        columns: &<Self::Row as Row>::Columns<'_>,
        first: usize,
        bias: f64,
        out: &mut [f64],
    ) -> Self::State {
        // SAFETY: forwarded to the caller.
        let state = unsafe { self.running(simd, state, columns, first, out) };
        if bias.to_bits() != (-0.0f64).to_bits() {
            for slot in out {
                *slot += bias;
            }
        }
        state
    }

    /// As [`WindowFold::sliding`], fusing `+ bias` into each finished output lane.
    ///
    /// # Safety
    /// As for [`WindowFold::sliding`].
    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    unsafe fn sliding_biased<S: IsaSimd>(
        self,
        simd: S,
        state: Self::State,
        columns: &<Self::Row as Row>::Columns<'_>,
        first: usize,
        front: &Self::Front,
        front_start: usize,
        bias: f64,
        out: &mut [f64],
    ) -> Self::State {
        // SAFETY: forwarded to the caller.
        let state = unsafe { self.sliding(simd, state, columns, first, front, front_start, out) };
        if bias.to_bits() != (-0.0f64).to_bits() {
            for slot in out {
                *slot += bias;
            }
        }
        state
    }
}

impl<const IS_MEAN: bool> BiasedWindowFold for FiniteSum<IS_MEAN> {
    #[inline(always)]
    unsafe fn running_biased<S: IsaSimd>(
        self,
        simd: S,
        state: SumState,
        columns: &Column<f64>,
        first: usize,
        bias: f64,
        out: &mut [f64],
    ) -> SumState {
        let values = neighbours(columns, first..first + out.len())
            .as_chunks::<8>()
            .0;
        let done = 8 * values.len();
        let is_neg_zero = bias.to_bits() == (-0.0f64).to_bits();
        let mut kept = Sums::splat(state);
        const ONE_TO_EIGHT: Simd<i64, 8> = Simd::from_array([1, 2, 3, 4, 5, 6, 7, 8]);
        for (chunk, dst) in values.iter().zip(out.as_chunks_mut::<8>().0) {
            let v = Simd::from_array(*chunk);
            let is_value = simd.is_finite_f64(v);
            let sums = if is_value.all() {
                Sums {
                    sum: after(v, -0.0) + kept.sum,
                    count: kept.count + ONE_TO_EIGHT,
                }
            } else {
                Sums {
                    sum: after(is_value.select(v, Simd::splat(-0.0)), -0.0) + kept.sum,
                    count: after(-is_value.to_simd(), 0) + kept.count,
                }
            };
            if simd.is_finite_f64(sums.sum).all() {
                kept = Sums {
                    sum: Simd::splat(sums.sum[7]),
                    count: Simd::splat(sums.count[7]),
                };
                *dst = sums.finish::<IS_MEAN>(bias);
            } else {
                // Overflow or non-finite running sum: fall back to exact serial order so
                // cancellation / infinity propagation matches scalar evaluation bit-for-bit.
                let mut s = kept.first();
                for (&val, slot) in chunk.iter().zip(dst.iter_mut()) {
                    s = self.add(s, val);
                    let res = self.finish(s);
                    *slot = if is_neg_zero { res } else { res + bias };
                }
                kept = Sums::splat(s);
            }
        }
        let mut s = kept.first();
        for (offset, dst) in out[done..].iter_mut().enumerate() {
            // SAFETY: forwarded to the caller.
            s = self.add(s, unsafe { f64::get(columns, first + done + offset) });
            let res = self.finish(s);
            *dst = if is_neg_zero { res } else { res + bias };
        }
        s
    }

    #[inline(always)]
    unsafe fn sliding_biased<S: IsaSimd>(
        self,
        simd: S,
        state: SumState,
        columns: &Column<f64>,
        first: usize,
        front: &SumsFront,
        front_start: usize,
        bias: f64,
        out: &mut [f64],
    ) -> SumState {
        let values = neighbours(columns, first..first + out.len()).as_chunks().0;
        let done = 8 * values.len();
        let is_neg_zero = bias.to_bits() == (-0.0f64).to_bits();
        let front_sums = &front.sums[front_start..front_start + out.len()];
        let front_counts = &front.counts[front_start..front_start + out.len()];
        let mut kept = Sums::splat(state);
        let fronts = front_sums
            .as_chunks()
            .0
            .iter()
            .zip(front_counts.as_chunks().0);
        for ((values, (front_sum, front_count)), out) in
            values.iter().zip(fronts).zip(out.as_chunks_mut().0)
        {
            let Sums { sum, count } = Sums::of_values(simd, values);
            let sums = Sums { sum: after(sum, -0.0), count: after(count, 0) }.plus(kept);
            kept = Sums {
                sum: Simd::splat(sums.sum[7]),
                count: Simd::splat(sums.count[7]),
            };
            let front_v = Sums {
                sum: Simd::from_array(*front_sum),
                count: Simd::from_array(*front_count),
            };
            *out = front_v.plus(sums).finish::<IS_MEAN>(bias);
        }
        let mut tail_state = kept.first();
        for (offset, dst) in out[done..].iter_mut().enumerate() {
            // SAFETY: forwarded to the caller.
            tail_state = self.add(tail_state, unsafe {
                f64::get(columns, first + done + offset)
            });
            let res = self.finish(self.merge(front.get(front_start + done + offset), tail_state));
            *dst = if is_neg_zero { res } else { res + bias };
        }
        tail_state
    }
}

impl<const IS_MEAN: bool> WindowFold for FiniteSum<IS_MEAN> {
    type Front = SumsFront;

    const SLIDES_BY_PIECE: bool = true;

    #[inline(always)]
    unsafe fn running<S: IsaSimd>(
        self,
        simd: S,
        state: SumState,
        columns: &Column<f64>,
        first: usize,
        out: &mut [f64],
    ) -> SumState {
        // SAFETY: forwarded to the caller.
        unsafe { self.running_biased(simd, state, columns, first, -0.0, out) }
    }

    #[inline(always)]
    unsafe fn sliding<S: IsaSimd>(
        self,
        simd: S,
        state: SumState,
        columns: &Column<f64>,
        first: usize,
        front: &SumsFront,
        front_start: usize,
        out: &mut [f64],
    ) -> SumState {
        // SAFETY: forwarded to the caller.
        unsafe { self.sliding_biased(simd, state, columns, first, front, front_start, -0.0, out) }
    }

    #[inline(always)]
    unsafe fn sliding_states<S: IsaSimd>(
        self,
        simd: S,
        state: SumState,
        columns: &Column<f64>,
        first: usize,
        front: &SumsFront,
        front_start: usize,
        out: &mut [SumState],
    ) -> SumState {
        // SAFETY: forwarded to the caller.
        unsafe { RawFiniteSum.sliding(simd, state, columns, first, front, front_start, out) }
    }

    #[inline(always)]
    unsafe fn back<S: IsaSimd>(
        self,
        simd: S,
        state: SumState,
        columns: &Column<f64>,
        first: usize,
        states: &mut SumsFront,
        len: usize,
    ) {
        let values = neighbours(columns, first..first + len).as_rchunks().1;
        let left_len = len - 8 * values.len();
        let sums_last = &mut states.sums[left_len..len];
        let counts_last = &mut states.counts[left_len..len];
        let mut kept = Sums::splat(state);
        let dsts = sums_last
            .as_chunks_mut()
            .0
            .iter_mut()
            .zip(counts_last.as_chunks_mut().0);
        for (values, (to_sum, to_count)) in values.iter().zip(dsts).rev() {
            let Sums { sum, count } = Sums::of_values(simd, values);
            let sums = Sums { sum: before(sum, -0.0), count: before(count, 0) }.plus(kept);
            kept = Sums {
                sum: Simd::splat(sums.sum[0]),
                count: Simd::splat(sums.count[0]),
            };
            *to_sum = sums.sum.to_array();
            *to_count = sums.count.to_array();
        }
        // SAFETY: forwarded to the caller.
        unsafe { one_by_one_back(self, kept.first(), columns, first, states, left_len) }
    }
}

impl<const IS_MEAN: bool> Counted for FiniteSum<IS_MEAN> {
    type Sums = PlainSum;

    #[inline(always)]
    fn sums(self) -> PlainSum {
        PlainSum
    }

    #[inline(always)]
    fn has_value(value: f64) -> bool {
        value.is_finite()
    }

    #[inline(always)]
    unsafe fn has_values_slice<S: IsaSimd>(
        simd: S,
        columns: &Column<f64>,
        range: Range<usize>,
    ) -> bool {
        if let Some(slice) = columns.dense().and_then(|v| v.get(range.clone())) {
            let (chunks, tail) = slice.as_chunks::<8>();
            let mut ok = std::simd::Mask::<i64, 8>::splat(true);
            for c in chunks {
                ok &= simd.is_finite_f64(Simd::from_array(*c));
            }
            if !ok.all() {
                return false;
            }
            return tail.iter().fold(true, |all, &v| all & v.is_finite());
        }
        range.fold(
            true,
            #[inline(always)]
            |all, position| {
                // SAFETY: forwarded to the caller.
                all & unsafe { f64::get(columns, position) }.is_finite()
            },
        )
    }

    #[inline(always)]
    fn nothing() -> f64 {
        -0.0
    }

    #[inline(always)]
    fn finish_sums(self, sum: f64, count: f64, _is_first: bool) -> f64 {
        let result = if IS_MEAN { sum / count } else { sum };
        if count == 0.0 {
            f64::NAN
        } else {
            result
        }
    }

    #[inline(always)]
    fn finish_sums_slice<S: IsaSimd>(
        self,
        simd: S,
        sums: &[f64],
        partition_start: usize,
        bounds: (&[usize], &[usize]),
        is_constant_count: bool,
        out: &mut [f64],
    ) {
        finish_finite_sums::<S, IS_MEAN>(
            simd,
            sums,
            partition_start,
            bounds,
            is_constant_count,
            -0.0,
            -0.0,
            out,
        );
    }
}

/// Largest constant frame count for which the single-FMA reciprocal refinement is proven
/// IEEE-754 bit-exact across `[MIN_SAFE_SUM, MAX_SAFE_SUM]`.
pub(crate) const MAX_FMA_COUNT: usize = 1 << 40;
/// `2^-850`: ensures `q0`, `q0 * c`, `rem = x - q0 * c`, and `rem * r` stay strictly normal
/// for all `c <= MAX_FMA_COUNT`.
const MIN_SAFE_SUM: f64 = f64::from_bits(0x0AD0_0000_0000_0000);
/// `2^1000`: ensures `q0 * c` never overflows `f64::MAX`.
const MAX_SAFE_SUM: f64 = f64::from_bits(0x7E70_0000_0000_0000);

/// Divides 8 sums by constant `c_f64` (with `inv = 1.0 / c_f64`) and adds `zero`, using
/// IEEE-754 exact single-FMA reciprocal refinement when `S::HAS_FMA` and all lanes lie in range.
#[inline(always)]
fn div_const_lanes<S: IsaSimd>(
    sums: Simd<f64, 8>,
    c_f64: f64,
    inv: f64,
    zero: f64,
    is_preserving_neg_zero: bool,
) -> Simd<f64, 8> {
    let is_zero_bias = zero == 0.0;
    if S::HAS_FMA && is_zero_bias {
        let abs = sums.abs();
        let in_range =
            abs.simd_ge(Simd::splat(MIN_SAFE_SUM)) & abs.simd_le(Simd::splat(MAX_SAFE_SUM));
        let zero_ok = if is_preserving_neg_zero {
            sums.to_bits().simd_eq(Simd::splat(0))
        } else {
            abs.simd_eq(Simd::splat(0.0))
        };
        if (in_range | zero_ok).all() {
            let c_v = Simd::splat(c_f64);
            let inv_v = Simd::splat(inv);
            let q0 = sums * inv_v;
            let rem = (-q0).mul_add(c_v, sums);
            return rem.mul_add(inv_v, q0);
        }
    }
    let q = sums / Simd::splat(c_f64);
    if is_preserving_neg_zero {
        q
    } else {
        q + Simd::splat(zero)
    }
}

/// Divides 8 lanes by positive constant `c_f64` (with `inv = 1.0 / c_f64`), matching IEEE-754
/// `x / c_f64` bit-for-bit using single-FMA reciprocal refinement when `S::HAS_FMA`,
/// `1.0 <= c_f64 <= MAX_FMA_COUNT as f64`, and all lanes lie in `[MIN_SAFE_SUM, MAX_SAFE_SUM]` or
/// are `+0.0`.
#[inline(always)]
pub(crate) fn div_const_exact<S: IsaSimd>(x: Simd<f64, 8>, c_f64: f64, inv: f64) -> Simd<f64, 8> {
    if S::HAS_FMA && c_f64 >= 1.0 && c_f64 <= MAX_FMA_COUNT as f64 {
        div_const_lanes::<S>(x, c_f64, inv, -0.0, true)
    } else {
        x / Simd::splat(c_f64)
    }
}

/// Finishes a slice of finite sums with a single uniform zero bias (`zero`), for `sum` or `avg`.
#[inline(always)]
fn finish_uniform<S: IsaSimd, const IS_MEAN: bool>(
    _simd: S,
    sums: &[f64],
    (from, to): (&[usize], &[usize]),
    is_constant_count: bool,
    zero: f64,
    out: &mut [f64],
) {
    if out.is_empty() {
        return;
    }
    let is_neg_zero = zero.to_bits() == (-0.0f64).to_bits();
    let zero_v = Simd::<f64, 8>::splat(zero);
    let nan_v = Simd::<f64, 8>::splat(f64::NAN);

    if !IS_MEAN {
        if is_constant_count {
            if to[0] == from[0] {
                out.fill(f64::NAN);
                return;
            }
            if is_neg_zero {
                out.copy_from_slice(sums);
                return;
            }
            let (s_chunks, s_tail) = sums.as_chunks::<8>();
            let (o_chunks, o_tail) = out.as_chunks_mut::<8>();
            for (s, o) in s_chunks.iter().zip(o_chunks) {
                *o = (Simd::from_array(*s) + zero_v).to_array();
            }
            for (&s, o) in s_tail.iter().zip(o_tail) {
                *o = s + zero;
            }
            return;
        }
        let (s_chunks, s_tail) = sums.as_chunks::<8>();
        let (f_chunks, f_tail) = from.as_chunks::<8>();
        let (t_chunks, t_tail) = to.as_chunks::<8>();
        let (o_chunks, o_tail) = out.as_chunks_mut::<8>();
        for (((s, f), t), o) in s_chunks.iter().zip(f_chunks).zip(t_chunks).zip(o_chunks) {
            let sv = Simd::from_array(*s);
            let val = if is_neg_zero { sv } else { sv + zero_v };
            let is_empty = Simd::from_array(*f).simd_eq(Simd::from_array(*t));
            *o = is_empty.select(nan_v, val).to_array();
        }
        for (((&s, &f), &t), o) in s_tail.iter().zip(f_tail).zip(t_tail).zip(o_tail) {
            *o = if t == f { f64::NAN } else { s + zero };
        }
        return;
    }

    // IS_MEAN == true (`avg`).
    if is_constant_count {
        let c0 = to[0] - from[0];
        if c0 == 0 {
            out.fill(f64::NAN);
            return;
        }
        let c_f64 = c0 as f64;
        let inv = 1.0 / c_f64;
        let is_fma_ready = S::HAS_FMA && c0 <= MAX_FMA_COUNT;
        let (s_chunks, s_tail) = sums.as_chunks::<8>();
        let (o_chunks, o_tail) = out.as_chunks_mut::<8>();
        if is_fma_ready {
            for (s, o) in s_chunks.iter().zip(o_chunks) {
                *o = div_const_lanes::<S>(Simd::from_array(*s), c_f64, inv, zero, is_neg_zero)
                    .to_array();
            }
        } else {
            let c_v = Simd::splat(c_f64);
            for (s, o) in s_chunks.iter().zip(o_chunks) {
                let q = Simd::from_array(*s) / c_v;
                *o = if is_neg_zero { q } else { q + zero_v }.to_array();
            }
        }
        for (&s, o) in s_tail.iter().zip(o_tail) {
            *o = s / c_f64 + zero;
        }
        return;
    }

    let (s_chunks, s_tail) = sums.as_chunks::<8>();
    let (f_chunks, f_tail) = from.as_chunks::<8>();
    let (t_chunks, t_tail) = to.as_chunks::<8>();
    let (o_chunks, o_tail) = out.as_chunks_mut::<8>();
    let mut cached_c = 0usize;
    let mut cached_cf = 0.0f64;
    let mut cached_inv = 0.0f64;
    for (((s, f), t), o) in s_chunks.iter().zip(f_chunks).zip(t_chunks).zip(o_chunks) {
        let sv = Simd::from_array(*s);
        let cnt = Simd::<usize, 8>::from_array(*t) - Simd::<usize, 8>::from_array(*f);
        let c0 = cnt[0];
        if S::HAS_FMA && c0 > 0 && c0 <= MAX_FMA_COUNT && cnt.simd_eq(Simd::splat(c0)).all() {
            if c0 != cached_c {
                cached_c = c0;
                cached_cf = c0 as f64;
                cached_inv = 1.0 / cached_cf;
            }
            *o = div_const_lanes::<S>(sv, cached_cf, cached_inv, zero, is_neg_zero).to_array();
        } else {
            let cf: Simd<f64, 8> = cnt.cast();
            let q = sv / cf;
            let q = if is_neg_zero { q } else { q + zero_v };
            let is_empty = cnt.simd_eq(Simd::splat(0));
            *o = is_empty.select(nan_v, q).to_array();
        }
    }
    for (((&s, &f), &t), o) in s_tail.iter().zip(f_tail).zip(t_tail).zip(o_tail) {
        *o = if t == f {
            f64::NAN
        } else {
            s / (t - f) as f64 + zero
        };
    }
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn finish_finite_sums<S: IsaSimd, const IS_MEAN: bool>(
    simd: S,
    sums: &[f64],
    partition_start: usize,
    (from, to): (&[usize], &[usize]),
    is_constant_count: bool,
    start_zero: f64,
    later_zero: f64,
    out: &mut [f64],
) {
    if out.is_empty() {
        return;
    }
    if start_zero.to_bits() == later_zero.to_bits() {
        finish_uniform::<S, IS_MEAN>(simd, sums, (from, to), is_constant_count, later_zero, out);
        return;
    }
    let first_later = if from[from.len() - 1] == partition_start {
        out.len()
    } else if from[0] == partition_start {
        from.partition_point(|&f| f == partition_start)
    } else {
        0
    };
    if first_later > 0 {
        finish_uniform::<S, IS_MEAN>(
            simd,
            &sums[..first_later],
            (&from[..first_later], &to[..first_later]),
            is_constant_count,
            start_zero,
            &mut out[..first_later],
        );
    }
    if first_later < out.len() {
        finish_uniform::<S, IS_MEAN>(
            simd,
            &sums[first_later..],
            (&from[first_later..], &to[first_later..]),
            is_constant_count,
            later_zero,
            &mut out[first_later..],
        );
    }
}

/// The sum of values that are all finite.
#[derive(Copy, Clone)]
pub struct PlainSum;

/// Unfinished finite sum + count fold used when multiple `sum`/`avg` calls share one sliding pass.
#[derive(Copy, Clone)]
pub(crate) struct RawFiniteSum;

impl Fold for RawFiniteSum {
    type State = SumState;
    type Row = f64;
    type Out = SumState;

    const HAS_RUNS: bool = true;

    fn empty(self) -> SumState {
        FiniteSum::<false>.empty()
    }

    #[inline(always)]
    fn add(self, state: SumState, value: f64) -> SumState {
        FiniteSum::<false>.add(state, value)
    }

    #[inline(always)]
    fn add_run<S: IsaSimd>(self, simd: S, state: SumState, values: &[f64]) -> SumState {
        FiniteSum::<false>.add_run(simd, state, values)
    }

    #[inline(always)]
    fn merge(self, into: SumState, from: SumState) -> SumState {
        FiniteSum::<false>.merge(into, from)
    }

    #[inline(always)]
    fn finish(self, state: SumState) -> SumState {
        state
    }
}

impl WindowFold for RawFiniteSum {
    type Front = SumsFront;

    const SLIDES_BY_PIECE: bool = true;

    #[inline(always)]
    unsafe fn sliding<S: IsaSimd>(
        self,
        simd: S,
        state: SumState,
        columns: &Column<f64>,
        first: usize,
        front: &SumsFront,
        front_start: usize,
        out: &mut [SumState],
    ) -> SumState {
        let values = neighbours(columns, first..first + out.len()).as_chunks().0;
        let done = 8 * values.len();
        let front_sums = &front.sums[front_start..front_start + out.len()];
        let front_counts = &front.counts[front_start..front_start + out.len()];
        let mut kept = Sums::splat(state);
        for (i, (values, out)) in values.iter().zip(out.as_chunks_mut::<8>().0).enumerate() {
            let base = i * 8;
            let front_chunk = Sums {
                sum: Simd::from_slice(&front_sums[base..base + 8]),
                count: Simd::from_slice(&front_counts[base..base + 8]),
            };
            let chunk = Sums::of_values(simd, values);
            let sums = Sums {
                sum: after(chunk.sum, -0.0) + kept.sum,
                count: after(chunk.count, 0) + kept.count,
            };
            kept = Sums {
                sum: Simd::splat(sums.sum[7]),
                count: Simd::splat(sums.count[7]),
            };
            let total = front_chunk.plus(sums);
            let s = total.sum.to_array();
            let c = total.count.to_array();
            for lane in 0..8 {
                out[lane] = SumState { sum: s[lane], count: c[lane] };
            }
        }
        let next = kept.first();
        // SAFETY: forwarded to the caller.
        unsafe {
            one_by_one_after(
                self,
                next,
                columns,
                first + done,
                front,
                front_start + done,
                &mut out[done..],
            )
        }
    }

    #[inline(always)]
    unsafe fn sliding_states<S: IsaSimd>(
        self,
        simd: S,
        state: SumState,
        columns: &Column<f64>,
        first: usize,
        front: &SumsFront,
        front_start: usize,
        out: &mut [SumState],
    ) -> SumState {
        // SAFETY: forwarded to the caller.
        unsafe { self.sliding(simd, state, columns, first, front, front_start, out) }
    }

    #[inline(always)]
    unsafe fn back<S: IsaSimd>(
        self,
        simd: S,
        state: SumState,
        columns: &Column<f64>,
        first: usize,
        states: &mut SumsFront,
        len: usize,
    ) {
        // SAFETY: forwarded to the caller.
        unsafe { FiniteSum::<false>.back(simd, state, columns, first, states, len) };
    }
}

impl Fold for PlainSum {
    type State = f64;
    type Row = f64;
    type Out = f64;

    const HAS_RUNS: bool = true;

    fn empty(self) -> f64 {
        -0.0
    }

    #[inline(always)]
    fn add(self, state: f64, value: f64) -> f64 {
        state + value
    }

    #[inline(always)]
    fn add_run<S: IsaSimd>(self, simd: S, state: f64, values: &[f64]) -> f64 {
        let sum = reduce(
            simd,
            values,
            -0.0,
            Simd::<f64, LANES>::splat(-0.0),
            #[inline(always)]
            |sum, values| sum + values,
            #[inline(always)]
            |a, b| a + b,
        );
        state + sum.reduce_sum()
    }

    #[inline(always)]
    fn merge(self, into: f64, from: f64) -> f64 {
        into + from
    }

    #[inline(always)]
    fn finish(self, state: f64) -> f64 {
        state
    }
}

impl BiasedWindowFold for PlainSum {
    #[inline(always)]
    unsafe fn running_biased<S: IsaSimd>(
        self,
        simd: S,
        state: f64,
        columns: &Column<f64>,
        first: usize,
        bias: f64,
        out: &mut [f64],
    ) -> f64 {
        let values = neighbours(columns, first..first + out.len())
            .as_chunks::<8>()
            .0;
        let done = 8 * values.len();
        let is_neg_zero = bias.to_bits() == (-0.0f64).to_bits();
        let bias_v = Simd::<f64, 8>::splat(bias);
        let mut kept = Simd::splat(state);
        for (&chunk, dst) in values.iter().zip(out.as_chunks_mut::<8>().0) {
            let sums = after(Simd::from_array(chunk), -0.0) + kept;
            if simd.is_finite_f64(sums).all() {
                kept = Simd::splat(sums[7]);
                *dst = if is_neg_zero { sums } else { sums + bias_v }.to_array();
            } else {
                let mut s = kept[0];
                for (val, slot) in chunk.into_iter().zip(dst.iter_mut()) {
                    s += val;
                    *slot = if is_neg_zero { s } else { s + bias };
                }
                kept = Simd::splat(s);
            }
        }
        let mut s = kept[0];
        for (offset, dst) in out[done..].iter_mut().enumerate() {
            // SAFETY: forwarded to the caller.
            s += unsafe { f64::get(columns, first + done + offset) };
            *dst = if is_neg_zero { s } else { s + bias };
        }
        s
    }

    #[inline(always)]
    unsafe fn sliding_biased<S: IsaSimd>(
        self,
        _simd: S,
        state: f64,
        columns: &Column<f64>,
        first: usize,
        front: &PlainFront<f64>,
        front_start: usize,
        bias: f64,
        out: &mut [f64],
    ) -> f64 {
        let values = neighbours(columns, first..first + out.len()).as_chunks().0;
        let done = 8 * values.len();
        let is_neg_zero = bias.to_bits() == (-0.0f64).to_bits();
        let bias_v = Simd::<f64, 8>::splat(bias);
        let front_slice = &front.as_slice()[front_start..front_start + out.len()];
        let mut kept = Simd::splat(state);
        let frames = values.iter().zip(front_slice.as_chunks().0);
        for ((&values, &front), out) in frames.zip(out.as_chunks_mut().0) {
            let sums = after(Simd::from_array(values), -0.0) + kept;
            kept = Simd::splat(sums[7]);
            let total = Simd::from_array(front) + sums;
            *out = if is_neg_zero { total } else { total + bias_v }.to_array();
        }
        let mut tail_state = kept[0];
        for (offset, dst) in out[done..].iter_mut().enumerate() {
            // SAFETY: forwarded to the caller.
            tail_state += unsafe { f64::get(columns, first + done + offset) };
            let total = front.get(front_start + done + offset) + tail_state;
            *dst = if is_neg_zero { total } else { total + bias };
        }
        tail_state
    }
}

impl WindowFold for PlainSum {
    type Front = PlainFront<f64>;

    const SLIDES_BY_PIECE: bool = true;

    #[inline(always)]
    unsafe fn running<S: IsaSimd>(
        self,
        simd: S,
        state: f64,
        columns: &Column<f64>,
        first: usize,
        out: &mut [f64],
    ) -> f64 {
        // SAFETY: forwarded to the caller.
        unsafe { self.running_biased(simd, state, columns, first, -0.0, out) }
    }

    #[inline(always)]
    unsafe fn sliding<S: IsaSimd>(
        self,
        simd: S,
        state: f64,
        columns: &Column<f64>,
        first: usize,
        front: &PlainFront<f64>,
        front_start: usize,
        out: &mut [f64],
    ) -> f64 {
        // SAFETY: forwarded to the caller.
        unsafe { self.sliding_biased(simd, state, columns, first, front, front_start, -0.0, out) }
    }

    #[inline(always)]
    unsafe fn sliding_states<S: IsaSimd>(
        self,
        simd: S,
        state: f64,
        columns: &Column<f64>,
        first: usize,
        front: &PlainFront<f64>,
        front_start: usize,
        out: &mut [f64],
    ) -> f64 {
        // SAFETY: forwarded to the caller.
        unsafe { self.sliding(simd, state, columns, first, front, front_start, out) }
    }

    #[inline(always)]
    unsafe fn back<S: IsaSimd>(
        self,
        _simd: S,
        state: f64,
        columns: &Column<f64>,
        first: usize,
        states: &mut PlainFront<f64>,
        len: usize,
    ) {
        let values = neighbours(columns, first..first + len).as_rchunks().1;
        let left_len = len - 8 * values.len();
        let last = &mut states.as_mut_slice()[left_len..len];
        let mut kept = Simd::splat(state);
        for (&values, to) in values.iter().zip(last.as_chunks_mut().0).rev() {
            let sums = before(Simd::from_array(values), -0.0) + kept;
            kept = Simd::splat(sums[0]);
            *to = sums.to_array();
        }
        // SAFETY: forwarded to the caller.
        unsafe { one_by_one_back(self, kept[0], columns, first, states, left_len) }
    }
}

/// Each lane with those before it added. `none` leaves a sum as it is.
#[inline(always)]
pub(crate) fn after<T: SimdElement>(lanes: Simd<T, 8>, none: T) -> Simd<T, 8>
where
    Simd<T, 8>: Add<Output = Simd<T, 8>>,
{
    let none = Simd::splat(none);
    let sums = lanes + simd_swizzle!(lanes, none, [8, 0, 8, 2, 8, 4, 8, 6]);
    let sums = sums + simd_swizzle!(sums, none, [8, 8, 1, 1, 8, 8, 5, 5]);
    sums + simd_swizzle!(sums, none, [8, 8, 8, 8, 3, 3, 3, 3])
}

/// Each lane with those behind it added, as [`after`].
#[inline(always)]
pub(crate) fn before<T: SimdElement>(lanes: Simd<T, 8>, none: T) -> Simd<T, 8>
where
    Simd<T, 8>: Add<Output = Simd<T, 8>>,
{
    let none = Simd::splat(none);
    let sums = lanes + simd_swizzle!(lanes, none, [1, 8, 3, 8, 5, 8, 7, 8]);
    let sums = sums + simd_swizzle!(sums, none, [2, 2, 8, 8, 6, 6, 8, 8]);
    sums + simd_swizzle!(sums, none, [4, 4, 4, 4, 8, 8, 8, 8])
}

/// The values at `rows`, where they are neighbours.
#[inline(always)]
fn neighbours<'a>(columns: &Column<'a, f64>, rows: Range<usize>) -> &'a [f64] {
    let values = columns.dense().and_then(|values| values.get(rows));
    values.unwrap_or(&[])
}

/// 8 states.
#[derive(Copy, Clone)]
struct Sums {
    sum: Simd<f64, 8>,
    count: Simd<i64, 8>,
}

impl Sums {
    #[inline(always)]
    fn splat(state: SumState) -> Self {
        Self {
            sum: Simd::splat(state.sum),
            count: Simd::splat(state.count),
        }
    }

    /// The states of one value each.
    #[inline(always)]
    fn of_values<S: IsaSimd>(simd: S, values: &[f64; 8]) -> Self {
        let values = Simd::from_array(*values);
        let is_value = simd.is_finite_f64(values);
        Self {
            sum: is_value.select(values, Simd::splat(-0.0)),
            count: -is_value.to_simd(),
        }
    }

    #[inline(always)]
    fn first(self) -> SumState {
        SumState { sum: self.sum[0], count: self.count[0] }
    }

    #[inline(always)]
    fn plus(self, other: Self) -> Self {
        Self {
            sum: self.sum + other.sum,
            count: self.count + other.count,
        }
    }

    #[inline(always)]
    fn finish<const IS_MEAN: bool>(self, zero: f64) -> [f64; 8] {
        let result = match IS_MEAN {
            true => self.sum / self.count.cast(),
            false => self.sum,
        };
        let result = if zero.to_bits() == (-0.0f64).to_bits() {
            result
        } else {
            result + Simd::splat(zero)
        };
        let is_empty = self.count.simd_eq(Simd::splat(0));
        is_empty.select(Simd::splat(f64::NAN), result).to_array()
    }
}

/// `sum` with a zero before its first value, which only the sign of a zero shows: -0.0 leaves
/// every sum as it is, and 0.0 makes the sum of nothing but -0.0 positive.
#[derive(Copy, Clone)]
pub struct StartingAt<F> {
    pub start: f64,
    /// The zero of a frame that has left the first row of its partition.
    pub later: f64,
    pub sum: F,
}

impl<F: Fold<Out = f64>> Fold for StartingAt<F> {
    type State = F::State;
    type Row = F::Row;
    type Out = f64;

    const HAS_RUNS: bool = F::HAS_RUNS;

    fn empty(self) -> F::State {
        self.sum.empty()
    }

    #[inline(always)]
    fn add(self, state: F::State, row: F::Row) -> F::State {
        self.sum.add(state, row)
    }

    #[inline(always)]
    fn add_run<S: IsaSimd>(self, simd: S, state: F::State, rows: &[F::Row]) -> F::State {
        self.sum.add_run(simd, state, rows)
    }

    #[inline(always)]
    fn merge(self, into: F::State, from: F::State) -> F::State {
        self.sum.merge(into, from)
    }

    #[inline(always)]
    fn finish(self, state: F::State) -> f64 {
        self.sum.finish(state) + self.start
    }
}

impl BiasedWindowFold for crate::kernel::agg::sum::SumCompensated<crate::kernel::agg::sum::Kahan> {}

impl BiasedWindowFold
    for crate::kernel::agg::sum::SumCompensated<crate::kernel::agg::sum::WindowKahan>
{
}

impl<F: BiasedWindowFold> WindowFold for StartingAt<F> {
    type Front = F::Front;

    const SLIDES_BY_PIECE: bool = F::SLIDES_BY_PIECE;

    #[inline(always)]
    fn finish_later(self, state: F::State) -> f64 {
        self.sum.finish(state) + self.later
    }

    #[inline(always)]
    unsafe fn running<S: IsaSimd>(
        self,
        simd: S,
        state: F::State,
        columns: &<F::Row as Row>::Columns<'_>,
        first: usize,
        out: &mut [f64],
    ) -> F::State {
        // SAFETY: forwarded to the caller.
        unsafe {
            self.sum
                .running_biased(simd, state, columns, first, self.start, out)
        }
    }

    #[inline(always)]
    unsafe fn sliding<S: IsaSimd>(
        self,
        simd: S,
        state: F::State,
        columns: &<F::Row as Row>::Columns<'_>,
        first: usize,
        front: &F::Front,
        front_start: usize,
        out: &mut [f64],
    ) -> F::State {
        // SAFETY: forwarded to the caller.
        unsafe {
            self.sum.sliding_biased(
                simd,
                state,
                columns,
                first,
                front,
                front_start,
                self.later,
                out,
            )
        }
    }

    #[inline(always)]
    unsafe fn sliding_states<S: IsaSimd>(
        self,
        simd: S,
        state: F::State,
        columns: &<F::Row as Row>::Columns<'_>,
        first: usize,
        front: &F::Front,
        front_start: usize,
        out: &mut [F::State],
    ) -> F::State {
        // SAFETY: forwarded to the caller.
        unsafe {
            self.sum
                .sliding_states(simd, state, columns, first, front, front_start, out)
        }
    }

    #[inline(always)]
    unsafe fn back<S: IsaSimd>(
        self,
        simd: S,
        state: F::State,
        columns: &<F::Row as Row>::Columns<'_>,
        first: usize,
        states: &mut F::Front,
        len: usize,
    ) {
        // SAFETY: forwarded to the caller.
        unsafe { self.sum.back(simd, state, columns, first, states, len) }
    }
}

impl<const IS_MEAN: bool> Counted for StartingAt<FiniteSum<IS_MEAN>> {
    type Sums = PlainSum;

    #[inline(always)]
    fn sums(self) -> PlainSum {
        self.sum.sums()
    }

    #[inline(always)]
    fn has_value(row: f64) -> bool {
        FiniteSum::<IS_MEAN>::has_value(row)
    }

    #[inline(always)]
    unsafe fn has_values_slice<S: IsaSimd>(
        simd: S,
        columns: &Column<f64>,
        range: Range<usize>,
    ) -> bool {
        // SAFETY: forwarded to the caller.
        unsafe { FiniteSum::<IS_MEAN>::has_values_slice(simd, columns, range) }
    }

    #[inline(always)]
    fn nothing() -> f64 {
        FiniteSum::<IS_MEAN>::nothing()
    }

    #[inline(always)]
    fn finish_sums(self, sums: f64, count: f64, is_first: bool) -> f64 {
        let zero = if is_first { self.start } else { self.later };
        self.sum.finish_sums(sums, count, is_first) + zero
    }

    #[inline(always)]
    fn finish_sums_slice<S: IsaSimd>(
        self,
        simd: S,
        sums: &[f64],
        partition_start: usize,
        bounds: (&[usize], &[usize]),
        is_constant_count: bool,
        out: &mut [f64],
    ) {
        finish_finite_sums::<S, IS_MEAN>(
            simd,
            sums,
            partition_start,
            bounds,
            is_constant_count,
            self.start,
            self.later,
            out,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::vector::{OwnedVector, Sel};
    use crate::kernel::simd::{dispatch, Isa, SimdTask, Tier};

    struct SlideTest<'a, F: WindowFold<Row = f64, Out = f64>> {
        fold: F,
        col: &'a Column<'a, f64>,
        split: usize,
        front_start: usize,
        front: &'a mut F::Front,
        out: &'a mut [f64],
    }

    impl<F: WindowFold<Row = f64, Out = f64>> SimdTask for SlideTest<'_, F> {
        type Output = ();

        #[inline(always)]
        fn run<S: IsaSimd>(self, simd: S) {
            let Self { fold, col, split, front_start, front, out } = self;
            // SAFETY: `col` has `split + out.len()` dense rows; `front` holds `front_start + out.len()` slots.
            unsafe {
                let back_len = front_start + out.len();
                fold.back(simd, fold.empty(), col, 0, front, back_len);
                let _ = fold.sliding(simd, fold.empty(), col, split, front, front_start, out);
            }
        }
    }

    #[test]
    fn sums_front_resize_to_rolls_back_on_partial_oom() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut front = SumsFront::new_in(alloc);
        let empty = SumState { sum: -0.0, count: 0 };

        // Start with 8 valid entries holding distinguishable sentinel values.
        front.resize_to(8, empty).unwrap();
        for i in 0..8 {
            front.set(
                i,
                SumState {
                    sum: (i as f64) * 2.5 + 1.0,
                    count: (i + 10) as i64,
                },
            );
        }
        assert_eq!(front.sums.len(), 8);
        assert_eq!(front.counts.len(), 8);

        // Allow `sums` (1024 * 8 = 8192 bytes) to grow, while denying the second allocation
        // for `counts` (another 8192 bytes), triggering rollback on partial OOM.
        let used = tas.rss_mem_used();
        tas.set_mem_rss_limit(used + 10_000);
        assert!(front.resize_to(1024, empty).is_err());
        assert_eq!(front.sums.len(), 8);
        assert_eq!(front.counts.len(), 8);
        for i in 0..8 {
            let s = front.get(i);
            assert_eq!(s.sum.to_bits(), ((i as f64) * 2.5 + 1.0).to_bits());
            assert_eq!(s.count, (i + 10) as i64);
        }

        // Lift the limit and verify subsequent growth, reads, writes, and leak-free drop.
        tas.set_mem_rss_limit(usize::MAX);
        front.resize_to(1024, empty).unwrap();
        assert_eq!(front.sums.len(), 1024);
        assert_eq!(front.counts.len(), 1024);
        for i in 0..8 {
            let s = front.get(i);
            assert_eq!(s.sum.to_bits(), ((i as f64) * 2.5 + 1.0).to_bits());
            assert_eq!(s.count, (i + 10) as i64);
        }
        for i in 8..1024 {
            let s = front.get(i);
            assert_eq!(s.sum.to_bits(), (-0.0f64).to_bits());
            assert_eq!(s.count, 0);
        }
        front.set(1023, SumState { sum: 99.5, count: 7 });
        assert_eq!(front.get(1023).sum, 99.5);
        assert_eq!(front.get(1023).count, 7);
        drop(front);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn finite_sum_soa_sliding_and_back_match_scalar_across_tiers() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        // Exact binary-representable pattern: Hillis-Steele tree matches `one_by_one` bit-for-bit!
        let exact_pattern = [
            f64::NAN,
            -0.0,
            0.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            8.0,
            1.5,
            -4.25,
            -2.25,
            f64::NAN,
            32.0,
            -0.0,
        ];
        // Cancellation + all-null patterns: verify bit-exact parity across all SIMD tiers vs Scalar.
        let cancel_pattern = [
            f64::NAN,
            1e16,
            1.5,
            -1e16,
            f64::INFINITY,
            f64::NEG_INFINITY,
            -0.0,
            0.0,
        ];
        let all_null_pattern = [f64::NAN, -f64::NAN, f64::INFINITY, f64::NEG_INFINITY];

        for &(pattern, is_exact) in &[
            (&exact_pattern[..], true),
            (&cancel_pattern[..], false),
            (&all_null_pattern[..], true),
        ] {
            for front_start in [0usize, 1, 3, 7, 8, 13] {
                for width in [1usize, 2, 7, 8, 9, 15, 16, 17, 32, 37] {
                    let back_len = front_start + width;
                    let total = back_len + width;
                    let mut vec = OwnedVector::new(8, alloc.clone());
                    for (i, slot) in vec.dense::<f64>(total).unwrap().iter_mut().enumerate() {
                        *slot = pattern[i % pattern.len()];
                    }
                    let col = Column::<f64>::of(&vec, Sel::All(total)).unwrap();

                    fn check_fold<F: WindowFold<Row = f64, Out = f64>>(
                        fold: F,
                        col: &Column<f64>,
                        front_start: usize,
                        width: usize,
                        is_exact: bool,
                        alloc: &QdbAllocator,
                    ) {
                        let back_len = front_start + width;
                        let mut ref_front = F::Front::new_in(alloc.clone());
                        ref_front.resize_to(back_len, fold.empty()).unwrap();
                        let mut expected = vec![0.0f64; width];
                        // SAFETY: `col` has `back_len + width` dense rows; `ref_front` holds `back_len` slots.
                        unsafe {
                            one_by_one_back(fold, fold.empty(), col, 0, &mut ref_front, back_len);
                            one_by_one_after(
                                fold,
                                fold.empty(),
                                col,
                                back_len,
                                &ref_front,
                                front_start,
                                &mut expected,
                            );
                        }

                        let mut scalar_front = F::Front::new_in(alloc.clone());
                        scalar_front.resize_to(back_len, fold.empty()).unwrap();
                        let mut scalar_out = vec![0.0f64; width];
                        dispatch(
                            Tier::new(Isa::Scalar).unwrap(),
                            SlideTest {
                                fold,
                                col,
                                split: back_len,
                                front_start,
                                front: &mut scalar_front,
                                out: &mut scalar_out,
                            },
                        );

                        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                            let mut front = F::Front::new_in(alloc.clone());
                            front.resize_to(back_len, fold.empty()).unwrap();
                            let mut actual = vec![0.0f64; width];
                            dispatch(
                                tier,
                                SlideTest {
                                    fold,
                                    col,
                                    split: back_len,
                                    front_start,
                                    front: &mut front,
                                    out: &mut actual,
                                },
                            );
                            for i in 0..width {
                                if is_exact {
                                    assert_eq!(
                                        actual[i].to_bits(),
                                        expected[i].to_bits(),
                                        "{}: exact front_start={front_start} width={width} i={i} actual={} expected={}",
                                        tier.isa().name(),
                                        actual[i],
                                        expected[i]
                                    );
                                }
                                assert_eq!(
                                    actual[i].to_bits(),
                                    scalar_out[i].to_bits(),
                                    "{}: bit parity vs Scalar front_start={front_start} width={width} i={i}",
                                    tier.isa().name()
                                );
                            }
                        }
                    }

                    check_fold(
                        FiniteSum::<false>,
                        &col,
                        front_start,
                        width,
                        is_exact,
                        &alloc,
                    );
                    check_fold(
                        FiniteSum::<true>,
                        &col,
                        front_start,
                        width,
                        is_exact,
                        &alloc,
                    );
                    check_fold(
                        StartingAt { start: 0.0, later: -0.0, sum: FiniteSum::<false> },
                        &col,
                        front_start,
                        width,
                        is_exact,
                        &alloc,
                    );
                    check_fold(
                        StartingAt { start: -0.0, later: 0.0, sum: FiniteSum::<false> },
                        &col,
                        front_start,
                        width,
                        is_exact,
                        &alloc,
                    );
                    check_fold(
                        StartingAt { start: -0.0, later: 0.0, sum: FiniteSum::<true> },
                        &col,
                        front_start,
                        width,
                        is_exact,
                        &alloc,
                    );
                }
            }
        }
    }

    struct RunTest<'a, F: WindowFold<Row = f64, Out = f64>> {
        fold: F,
        col: &'a Column<'a, f64>,
        state: F::State,
        out: &'a mut [f64],
    }

    impl<F: WindowFold<Row = f64, Out = f64>> SimdTask for RunTest<'_, F> {
        type Output = F::State;

        #[inline(always)]
        fn run<S: IsaSimd>(self, simd: S) -> F::State {
            // SAFETY: `col` has `out.len()` dense rows.
            unsafe { self.fold.running(simd, self.state, self.col, 0, self.out) }
        }
    }

    struct HasValuesTest<'a> {
        col: &'a Column<'a, f64>,
        range: Range<usize>,
    }

    impl SimdTask for HasValuesTest<'_> {
        type Output = (bool, bool);

        #[inline(always)]
        fn run<S: IsaSimd>(self, simd: S) -> (bool, bool) {
            // SAFETY: `range` lies inside `self.col`.
            unsafe {
                (
                    StartingAt::<FiniteSum<false>>::has_values_slice(
                        simd,
                        self.col,
                        self.range.clone(),
                    ),
                    FiniteSum::<false>::has_values_slice(simd, self.col, self.range),
                )
            }
        }
    }

    #[test]
    fn running_simd_and_starting_at_has_values_slice_match_scalar() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let patterns: &[&[f64]] = &[
            &[1.0, 2.5, -0.5, 4.0, -0.0, 0.0, 8.25, -3.75, 0.5],
            &[-0.0, -0.0, -0.0, -0.0, -0.0, -0.0, -0.0, -0.0, -0.0],
            &[
                f64::NAN,
                f64::INFINITY,
                f64::NEG_INFINITY,
                -0.0,
                1.5,
                f64::NAN,
                2.5,
                -4.0,
                0.0,
            ],
            &[
                f64::MAX * 0.75,
                f64::MAX * 0.75,
                -f64::MAX * 0.75,
                1.0,
                2.0,
                3.0,
                4.0,
                5.0,
                6.0,
            ],
        ];
        for (p_idx, pattern) in patterns.iter().enumerate() {
            for len in [0usize, 1, 7, 8, 9, 16, 25] {
                let mut vec = OwnedVector::new(8, alloc.clone());
                let dst = vec.dense::<f64>(len).unwrap();
                for (i, slot) in dst.iter_mut().enumerate() {
                    *slot = pattern[i % pattern.len()];
                }
                let col = Column::<f64>::of(&vec, Sel::All(len)).unwrap();

                for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                    let (a, b) = dispatch(tier, HasValuesTest { col: &col, range: 0..len });
                    let expected = (0..len).all(|i| pattern[i % pattern.len()].is_finite());
                    assert_eq!(a, expected);
                    assert_eq!(b, expected);
                }

                fn check_running<F: WindowFold<Row = f64, Out = f64>>(
                    fold: F,
                    col: &Column<f64>,
                    len: usize,
                    p_idx: usize,
                ) {
                    let mut expected = vec![0.0f64; len];
                    // SAFETY: `col` has `len` dense rows.
                    unsafe {
                        crate::kernel::window::running::one_by_one(
                            fold,
                            fold.empty(),
                            col,
                            0,
                            &mut expected,
                        );
                    }
                    for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                        let mut actual = vec![0.0f64; len];
                        dispatch(
                            tier,
                            RunTest { fold, col, state: fold.empty(), out: &mut actual },
                        );
                        for i in 0..len {
                            assert_eq!(
                                actual[i].to_bits(),
                                expected[i].to_bits(),
                                "tier={} p_idx={p_idx} len={len} i={i}: got={} exp={}",
                                tier.isa().name(),
                                actual[i],
                                expected[i]
                            );
                        }
                    }
                }

                check_running(FiniteSum::<false>, &col, len, p_idx);
                check_running(FiniteSum::<true>, &col, len, p_idx);
                check_running(
                    StartingAt { start: 0.0, later: 0.0, sum: FiniteSum::<false> },
                    &col,
                    len,
                    p_idx,
                );
                check_running(
                    StartingAt { start: -0.0, later: 0.0, sum: FiniteSum::<false> },
                    &col,
                    len,
                    p_idx,
                );
                check_running(
                    StartingAt { start: 0.0, later: 0.0, sum: FiniteSum::<true> },
                    &col,
                    len,
                    p_idx,
                );
            }
        }
    }
}
