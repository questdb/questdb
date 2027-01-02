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

//! `min(DOUBLE)`, for which values that lie within [`TOLERANCE`] of each other are equal,
//! and the first of equal values stays.
//!
//! So a value replaces the one that a frame *keeps* when it is lower by more than the
//! tolerance. Being equal is not transitive, so what a frame keeps depends on the order of
//! its rows, and on where it starts:
//!
//! - A frame that starts with its partition keeps a value and replaces it by one that is
//!   lower than it.
//! - A frame that slides keeps the last value that is lower than *all* the rows of the
//!   frame before it. That is what a deque has at its front, which a value only reaches by
//!   being lower than every entry behind it.
//!
//! The second kind merges without a loss: the last such value of two ranges is that of the
//! later one if it is lower than all of the earlier one, and else that of the earlier one,
//! since the later range has no lower value of the kind. The first kind merges a range
//! whose lowest value does not replace the kept one, and a range whose lowest value is
//! lower than all before it, which then replaces whatever is kept; see [`Least::merges`].
//! The rows of any other range are added one by one. Only values that fall by less than the
//! tolerance from row to row have many of these.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::extreme::{Extremal, Largest};
use crate::kernel::agg::fold::{Column, Fold, RUN};
use crate::kernel::error::KernelResult;
use crate::kernel::simd::Simd as IsaSimd;
use crate::kernel::window::aggregate::{FrontStates, WindowFold};
use crate::kernel::window::memory::{Cells, Order};
use crate::kernel::window::running::{one_by_one, one_by_one_after, one_by_one_back};
use crate::kernel::window::{task_positions, Function, Pass, Rows};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::SimdFloat;
use std::simd::{simd_swizzle, Select, Simd};

/// The vector registers of the tier without AVX2.
const SSE2_BYTES: usize = 16 * 16;

/// Doubles that differ by no more are equal.
pub const TOLERANCE: f64 = 1e-10;

/// Whether `value` is lower than `than`, which is NaN for no value.
#[inline(always)]
#[allow(clippy::neg_cmp_op_on_partial_ord)] // one comparison, which NaN passes
fn is_lower(value: f64, than: f64) -> bool {
    value.is_finite() && !(than - value <= TOLERANCE)
}

#[inline(always)]
fn lower(value: f64, than: f64) -> f64 {
    if is_lower(value, than) {
        value
    } else {
        than
    }
}

/// Structure-of-arrays front stack for [`Least`], allowing contiguous 8-lane SIMD loads and
/// stores in [`Least::sliding`] and [`Least::back`].
pub struct LeastFront {
    leasts: AcVec<f64>,
    lasts: AcVec<f64>,
}

impl FrontStates<LeastState> for LeastFront {
    fn new_in(allocator: QdbAllocator) -> Self {
        Self {
            leasts: AcVec::new_in(allocator.clone()),
            lasts: AcVec::new_in(allocator),
        }
    }

    #[inline(always)]
    fn resize_to(&mut self, len: usize, empty: LeastState) -> KernelResult<()> {
        let prev = self.leasts.len();
        if prev < len {
            self.leasts.resize(len, empty.least)?;
            if let Err(err) = self.lasts.resize(len, empty.last) {
                self.leasts.truncate(prev);
                return Err(err.into());
            }
        }
        Ok(())
    }

    #[inline(always)]
    fn get(&self, index: usize) -> LeastState {
        LeastState {
            least: self.leasts[index],
            last: self.lasts[index],
            kept: f64::NAN,
        }
    }

    #[inline(always)]
    fn set(&mut self, index: usize, value: LeastState) {
        self.leasts[index] = value.least;
        self.lasts[index] = value.last;
    }
}

/// The smaller finite lane of `a` and `b`, treating `f64::NONE` (all 1-bits NaN) as absent.
#[inline(always)]
fn smaller_lanes(a: Simd<f64, 8>, b: Simd<f64, 8>) -> Simd<f64, 8> {
    if cfg!(target_arch = "aarch64") {
        // FMINNM ignores quiet NaN (including f64::NONE) and orders zeros.
        return a.simd_min(b);
    }
    // On x86, VMINPD returns its second operand on NaN or equal zeros.
    // With f64::NONE = !0 (all 1-bits), bitwise AND recovers the finite lane.
    let first = a.simd_lt(b).select(a, b);
    let second = b.simd_lt(a).select(b, a);
    Simd::from_bits(first.to_bits() & second.to_bits())
}

/// Normalizes any NaN or infinity to `f64::NONE` (all 1-bits) for [`smaller_lanes`].
#[inline(always)]
fn keep_none(value: f64) -> f64 {
    if value.is_finite() {
        value
    } else {
        f64::NONE
    }
}

/// Normalizes any NaN back to canonical `f64::NAN`.
#[inline(always)]
fn canonical_nan(value: f64) -> f64 {
    if value.is_nan() {
        f64::NAN
    } else {
        value
    }
}
/// The least value of frames that slide, or of frames that start with their partition.
#[derive(Copy, Clone)]
pub struct Least<const IS_SLIDING: bool>;

/// What a range of rows has, NaN for none.
#[derive(Copy, Clone)]
pub struct LeastState {
    least: f64,
    /// The last value that is lower than all before it.
    last: f64,
    /// The value that a frame which starts with its partition keeps.
    kept: f64,
}

impl<const IS_SLIDING: bool> Fold for Least<IS_SLIDING> {
    type State = LeastState;
    type Row = f64;
    type Out = f64;

    const HAS_RUNS: bool = true;

    fn empty(self) -> LeastState {
        LeastState { least: f64::NAN, last: f64::NAN, kept: f64::NAN }
    }

    #[inline(always)]
    fn add(self, state: LeastState, value: f64) -> LeastState {
        LeastState {
            least: if value.is_finite() {
                state.least.min(value)
            } else {
                state.least
            },
            last: if is_lower(value, state.least) {
                value
            } else {
                state.last
            },
            kept: if IS_SLIDING {
                state.kept
            } else {
                lower(value, state.kept)
            },
        }
    }

    /// Skips the values that replace nothing.
    #[inline(always)]
    fn add_run<S: IsaSimd>(self, simd: S, mut state: LeastState, values: &[f64]) -> LeastState {
        for values in values.chunks(RUN) {
            let least = f64::out::<false>(f64::best::<false, _>(simd, values));
            // a value that is lower than the least one is lower than the kept one
            let than = if IS_SLIDING { state.least } else { state.kept };
            if is_lower(least, than) {
                state = values
                    .iter()
                    .fold(state, |state, &value| self.add(state, value));
            } else {
                state.least = state.least.min(least);
            }
        }
        state
    }

    #[inline(always)]
    fn merge(self, into: LeastState, from: LeastState) -> LeastState {
        LeastState {
            least: into.least.min(from.least),
            last: if is_lower(from.last, into.least) {
                from.last
            } else {
                into.last
            },
            kept: if IS_SLIDING {
                into.kept
            } else {
                lower(from.last, into.kept)
            },
        }
    }

    #[inline(always)]
    fn finish(self, state: LeastState) -> f64 {
        canonical_nan(if IS_SLIDING { state.last } else { state.kept })
    }
}

impl<const IS_SLIDING: bool> WindowFold for Least<IS_SLIDING> {
    type Front = LeastFront;

    const SLIDES_BY_PIECE: bool = IS_SLIDING;

    #[inline(always)]
    fn merges(self, into: LeastState, from: LeastState) -> bool {
        IS_SLIDING || !is_lower(from.least, into.kept) || from.last == from.least
    }

    #[inline(always)]
    fn add_before(self, state: LeastState, value: f64) -> LeastState {
        self.merge(self.add(self.empty(), value), state)
    }

    #[inline(always)]
    unsafe fn running<S: IsaSimd>(
        self,
        simd: S,
        mut state: LeastState,
        columns: &Column<f64>,
        first: usize,
        out: &mut [f64],
    ) -> LeastState {
        if IS_SLIDING {
            // SAFETY: forwarded to the caller.
            return unsafe { one_by_one(self, state, columns, first, out) };
        }
        let values = columns
            .dense()
            .and_then(|values| values.get(first..first + out.len()))
            .unwrap_or(&[]);
        let (chunks, _) = values.as_chunks::<8>();
        let done = 8 * chunks.len();
        let tol = Simd::splat(TOLERANCE);
        let mut kept = state.kept;
        for (chunk, dst) in chunks.iter().zip(out.as_chunks_mut::<8>().0) {
            let w = Simd::from_array(*chunk);
            let k = Simd::splat(kept);
            if (simd.is_finite_f64(w) & !(k - w).simd_le(tol)).any() {
                for i in 0..8 {
                    kept = lower(chunk[i], kept);
                    dst[i] = kept;
                }
            } else {
                *dst = k.to_array();
            }
        }
        state.kept = kept;
        // SAFETY: forwarded to the caller.
        unsafe { one_by_one(self, state, columns, first + done, &mut out[done..]) }
    }

    #[inline(always)]
    unsafe fn sliding<S: IsaSimd>(
        self,
        simd: S,
        state: LeastState,
        columns: &Column<f64>,
        first: usize,
        front: &LeastFront,
        front_start: usize,
        out: &mut [f64],
    ) -> LeastState {
        if !IS_SLIDING || S::REGISTER_BYTES <= SSE2_BYTES {
            // SAFETY: forwarded to the caller.
            return unsafe {
                one_by_one_after(self, state, columns, first, front, front_start, out)
            };
        }
        let values = columns
            .dense()
            .and_then(|values| values.get(first..first + out.len()))
            .unwrap_or(&[])
            .as_chunks::<8>()
            .0;
        let done = 8 * values.len();
        let f_leasts = &front.leasts[front_start..front_start + out.len()];
        let f_lasts = &front.lasts[front_start..front_start + out.len()];
        let fronts = f_leasts
            .as_chunks::<8>()
            .0
            .iter()
            .zip(f_lasts.as_chunks::<8>().0);
        let tol = Simd::splat(TOLERANCE);
        let nan = Simd::splat(f64::NAN);
        let mut kept_least = keep_none(state.least);
        let mut kept_last = keep_none(state.last);
        for ((v, (fl, fa)), dst) in values.iter().zip(fronts).zip(out.as_chunks_mut::<8>().0) {
            let w = f64::finite_lanes(Simd::from_array(*v));
            let b = smaller_lanes(w, simd_swizzle!(w, [0, 0, 2, 2, 4, 4, 6, 6]));
            let b = smaller_lanes(b, simd_swizzle!(b, [0, 1, 1, 1, 4, 5, 5, 5]));
            let b = smaller_lanes(b, simd_swizzle!(b, [0, 1, 2, 3, 3, 3, 3, 3]));
            let kl_v = Simd::splat(kept_least);
            let b_min = smaller_lanes(b, kl_v);
            let prev = simd_swizzle!(kl_v, b_min, [0, 8, 9, 10, 11, 12, 13, 14]);
            let is_kept_same = kept_last.to_bits() == kept_least.to_bits();
            let is_plain = is_kept_same
                && (b_min.to_bits().simd_eq(prev.to_bits()) | !(prev - w).simd_le(tol)).all();
            let b_last = if is_plain {
                kept_least = b_min[7];
                kept_last = b_min[7];
                b_min
            } else {
                let mut s = LeastState {
                    least: canonical_nan(kept_least),
                    last: canonical_nan(kept_last),
                    kept: f64::NAN,
                };
                let mut bl = [f64::NAN; 8];
                for i in 0..8 {
                    s = self.add(s, v[i]);
                    bl[i] = s.last;
                }
                kept_least = keep_none(s.least);
                kept_last = keep_none(s.last);
                Simd::from_array(bl)
            };
            let f_least = Simd::from_array(*fl);
            let f_last = Simd::from_array(*fa);
            let take_back = simd.is_finite_f64(b_last) & !(f_least - b_last).simd_le(tol);
            let res = take_back.select(b_last, f_last);
            *dst = res.is_nan().select(nan, res).to_array();
        }
        let next_state = LeastState {
            least: canonical_nan(kept_least),
            last: canonical_nan(kept_last),
            kept: f64::NAN,
        };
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
        state: LeastState,
        columns: &Column<f64>,
        first: usize,
        states: &mut LeastFront,
        len: usize,
    ) {
        if !IS_SLIDING || S::REGISTER_BYTES <= SSE2_BYTES {
            // SAFETY: forwarded to the caller.
            unsafe { one_by_one_back(self, state, columns, first, states, len) };
            return;
        }
        let values = columns
            .dense()
            .and_then(|values| values.get(first..first + len))
            .unwrap_or(&[])
            .as_rchunks::<8>()
            .1;
        let left_len = len - 8 * values.len();
        let leasts_last = &mut states.leasts[left_len..len];
        let lasts_last = &mut states.lasts[left_len..len];
        let dsts = leasts_last
            .as_chunks_mut::<8>()
            .0
            .iter_mut()
            .zip(lasts_last.as_chunks_mut::<8>().0);
        let tol = Simd::splat(TOLERANCE);
        let mut kept_least = keep_none(state.least);
        let mut kept_last = keep_none(state.last);
        for (v, (dst_least, dst_last)) in values.iter().zip(dsts).rev() {
            let w = f64::finite_lanes(Simd::from_array(*v));
            let m = smaller_lanes(w, simd_swizzle!(w, [1, 1, 3, 3, 5, 5, 7, 7]));
            let m = smaller_lanes(m, simd_swizzle!(m, [2, 2, 2, 3, 6, 6, 6, 7]));
            let m = smaller_lanes(m, simd_swizzle!(m, [4, 4, 4, 4, 4, 5, 6, 7]));
            let m = smaller_lanes(m, Simd::splat(kept_least));
            let is_kept_same = kept_last.to_bits() == kept_least.to_bits();
            let is_plain = is_kept_same
                && (w.is_nan() | w.to_bits().simd_eq(m.to_bits()) | !(w - m).simd_le(tol)).all();
            if is_plain {
                let arr = m.to_array();
                *dst_least = arr;
                *dst_last = arr;
                kept_least = arr[0];
                kept_last = arr[0];
            } else {
                let mut s = LeastState {
                    least: canonical_nan(kept_least),
                    last: canonical_nan(kept_last),
                    kept: f64::NAN,
                };
                for i in (0..8).rev() {
                    s = self.add_before(s, v[i]);
                    dst_least[i] = keep_none(s.least);
                    dst_last[i] = keep_none(s.last);
                }
                kept_least = dst_least[0];
                kept_last = dst_last[0];
            }
        }
        let next_state = LeastState {
            least: canonical_nan(kept_least),
            last: canonical_nan(kept_last),
            kept: f64::NAN,
        };
        // SAFETY: forwarded to the caller.
        unsafe { one_by_one_back(self, next_state, columns, first, states, left_len) };
    }
}

/// The least value of a partition without the current row: of what the rows before it keep,
/// and what those after it keep from the last one back.
///
/// The task in which a partition starts writes its results, so one thread does a partition.
pub struct LeastOfOthers {
    values: Cells,
    results: Cells,
    allocator: QdbAllocator,
}

impl LeastOfOthers {
    /// # Safety
    /// The function runs over rows with a readable `f64` in `values` and a cell for one in
    /// `results`.
    pub unsafe fn new(values: Cells, results: Cells, allocator: &QdbAllocator) -> Self {
        Self { values, results, allocator: allocator.clone() }
    }

    fn partition(
        &self,
        read_order: Order,
        write_order: Order,
        positions: std::ops::Range<usize>,
        before: &mut AcVec<f64>,
    ) -> KernelResult<()> {
        // SAFETY: `new` asked for the values, here and below.
        let value = |position| unsafe { self.values.read::<f64>(read_order.row(position)) };
        before.clear();
        before.reserve(positions.len())?;
        let mut kept = f64::NAN;
        for position in positions.clone() {
            before.push(kept)?;
            kept = lower(value(position), kept);
        }
        kept = f64::NAN;
        for (position, &before) in positions.zip(before.iter()).rev() {
            let result = lower(kept, before);
            // SAFETY: as above, for the results; a partition is in one task.
            unsafe { self.results.write(write_order.row(position), result) };
            kept = lower(value(position), kept);
        }
        Ok(())
    }
}

impl Function for LeastOfOthers {
    fn evaluate<'a>(&'a self, rows: &'a Rows<'a>, task: usize) -> KernelResult<Option<Pass<'a>>> {
        let positions = task_positions(task, rows.len());
        let mut before = AcVec::new_in(self.allocator.clone());
        let mut start = rows.partitions.next(positions.start);
        while start < positions.end {
            let end = rows.partitions.next(start + 1).min(rows.len());
            self.partition(rows.order, rows.output_order(), start..end, &mut before)?;
            start = end;
        }
        Ok(None)
    }
}
