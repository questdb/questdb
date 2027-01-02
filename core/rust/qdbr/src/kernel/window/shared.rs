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

//! Shared sliding state across multiple DOUBLE window functions over the same frame and argument.
//!
//! When two or more sliding `sum`, `avg`, `var_pop`, `var_samp`, `stddev_pop`, or `stddev_samp`
//! calls read the same `DOUBLE` argument over the same bounded frame, a single sliding stack
//! (`PlainSum`/`RawFiniteSum` for `sum`+`avg`, or `PowerSums<OfSquares>`/`RawSquares` whenever a
//! variance or deviation is present) computes the shared sums once and finalizes every member.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::fold::Row;
use crate::kernel::agg::statistics::Doubles;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::types::tag;
use crate::kernel::expr::vector::Sel;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::window::aggregate::{Slide, Source, WindowFold};
use crate::kernel::window::arguments::{Argument, Loaded};
use crate::kernel::window::create::{Call, Family};
use crate::kernel::window::folds::{
    finish_power_states, finish_power_totals, OfSquares, PowerState, PowerSums, RawSquares,
    StddevPop, StddevSamp, Totals, VarPop, VarSamp,
};
use crate::kernel::window::frame::{count_rows, ArgCache, BoundKind, Exclusion, Frame, FrameMode};
use crate::kernel::window::memory::{Buffer, Cells, Order};
use crate::kernel::window::stream::single::Tail;
use crate::kernel::window::sums::{finish_finite_sums, PlainSum, RawFiniteSum, SumState};
use crate::kernel::window::tree::{Tree, BLOCK};
use crate::kernel::window::{pieces, Function, Pass, Rows, Run, PIECE};
use alloc_checked::claim::Claim;
use std::ops::Range;
use std::slice;

/// A single-argument DOUBLE sliding aggregate eligible to share state with sibling calls.
#[derive(Copy, Clone, Debug, PartialEq)]
pub(crate) enum DoubleOp {
    Sum { start: f64, later: f64 },
    Avg { start: f64, later: f64 },
    VarPop,
    VarSamp,
    StddevPop,
    StddevSamp,
}

impl Claim for DoubleOp {}

impl DoubleOp {
    /// Returns the shared op for `call` if it is a bounded sliding DOUBLE `sum`/`avg`/`var`/`stddev`.
    pub(crate) fn from_call(call: &Call) -> Option<Self> {
        let frame = call.frame;
        if frame.is_running()
            || frame.is_whole()
            || frame.is_current_row()
            || frame.is_statically_empty()
            || frame.exclusion != Exclusion::NoOthers
        {
            return None;
        }
        if call.args.len() != 1
            || call.args[0].tag() != tag::DOUBLE
            || call.result.tag() != tag::DOUBLE
        {
            return None;
        }
        let starting_zero = || {
            let is_sliding_to_0 = !frame.lo.is_unbounded_preceding() && frame.hi.is_current_row();
            let start = if call.is_partitioned && is_sliding_to_0 {
                -0.0
            } else {
                0.0
            };
            (start, 0.0)
        };
        match call.family {
            Family::Sum => {
                let (start, later) = starting_zero();
                Some(Self::Sum { start, later })
            }
            Family::Avg => {
                let (start, later) = starting_zero();
                Some(Self::Avg { start, later })
            }
            Family::VarPop => Some(Self::VarPop),
            Family::VarSamp => Some(Self::VarSamp),
            Family::StddevPop => Some(Self::StddevPop),
            Family::StddevSamp => Some(Self::StddevSamp),
            _ => None,
        }
    }

    #[inline(always)]
    pub(crate) fn has_squares(self) -> bool {
        matches!(
            self,
            Self::VarPop | Self::VarSamp | Self::StddevPop | Self::StddevSamp
        )
    }
}

/// Output target of one member in a stored-window shared group.
#[derive(Copy, Clone)]
pub(crate) struct SharedMember {
    pub op: DoubleOp,
    pub results: Cells,
}

impl Claim for SharedMember {}

/// Output target of one member in an unpartitioned streaming shared group.
#[derive(Copy, Clone)]
pub(crate) struct StreamMember {
    pub call_index: usize,
    pub op: DoubleOp,
}

impl Claim for StreamMember {}

enum SharedTree {
    Sums(Tree<RawFiniteSum>),
    Squares(Tree<RawSquares>),
}

/// Per-task or per-stream sliding state shared by all members of a DOUBLE group.
enum SharedScan {
    Sums {
        fast: Slide<PlainSum>,
        slow: Slide<RawFiniteSum>,
        sums: AcVec<f64>,
        states: AcVec<SumState>,
        tested: Range<usize>,
    },
    Squares {
        fast: Slide<PowerSums<OfSquares, 2, 1>>,
        slow: Slide<RawSquares>,
        totals: AcVec<Totals<2>>,
        sum0: AcVec<f64>,
        states: AcVec<PowerState<2>>,
        tested: Range<usize>,
    },
}

impl SharedScan {
    fn new(
        has_squares: bool,
        frame: Frame,
        arguments: &AcVec<Argument>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if has_squares {
            Ok(Self::Squares {
                fast: Slide::new(PowerSums(OfSquares), frame, arguments)?,
                slow: Slide::new(RawSquares, frame, arguments)?,
                totals: AcVec::new_in(allocator.clone()),
                sum0: AcVec::new_in(allocator.clone()),
                states: AcVec::new_in(allocator.clone()),
                tested: 0..0,
            })
        } else {
            Ok(Self::Sums {
                fast: Slide::new(PlainSum, frame, arguments)?,
                slow: Slide::new(RawFiniteSum, frame, arguments)?,
                sums: AcVec::new_in(allocator.clone()),
                states: AcVec::new_in(allocator.clone()),
                tested: 0..0,
            })
        }
    }

    fn set_columns(&mut self, columns: &[Cells]) -> KernelResult<()> {
        match self {
            Self::Sums { fast, slow, .. } => {
                fast.set_columns(columns)?;
                slow.set_columns(columns)
            }
            Self::Squares { fast, slow, .. } => {
                fast.set_columns(columns)?;
                slow.set_columns(columns)
            }
        }
    }

    fn first(&self) -> usize {
        match self {
            Self::Sums { fast, slow, .. } => {
                if fast.after == 0 {
                    slow.first()
                } else {
                    fast.first()
                }
            }
            Self::Squares { fast, slow, .. } => {
                if fast.after == 0 {
                    slow.first()
                } else {
                    fast.first()
                }
            }
        }
    }

    fn clear(&mut self) {
        match self {
            Self::Sums { fast, slow, tested, .. } => {
                fast.clear();
                slow.clear();
                *tested = 0..0;
            }
            Self::Squares { fast, slow, tested, .. } => {
                fast.clear();
                slow.clear();
                *tested = 0..0;
            }
        }
    }

    fn end_piece(&mut self) {
        match self {
            Self::Sums { fast, slow, .. } => {
                fast.end_piece();
                slow.end_piece();
            }
            Self::Squares { fast, slow, .. } => {
                fast.end_piece();
                slow.end_piece();
            }
        }
    }

    /// Evaluates one partition run `run` into per-member output slices `outs`.
    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    fn eval_run<S: Simd>(
        &mut self,
        simd: S,
        order: Order,
        tree: Option<&SharedTree>,
        run: Run,
        bounds: (&[usize], &[usize]),
        cache: Option<&mut ArgCache>,
        ops: &[DoubleOp],
        outs: &mut [&mut [f64]],
    ) -> KernelResult<()> {
        let len = run.hi - run.lo;
        if len == 0 {
            return Ok(());
        }
        match self {
            Self::Sums { fast, slow, sums, states, tested } => {
                // SAFETY: caller ensured argument column is readable for `order`.
                let fast_src = unsafe { Source::new(PlainSum, order, None) };
                let slow_tree = match tree {
                    Some(SharedTree::Sums(t)) => Some(t),
                    _ => None,
                };
                // SAFETY: as above.
                let slow_src = unsafe { Source::new(RawFiniteSum, order, slow_tree) };
                if run.lo == run.start {
                    fast.begin();
                    slow.begin();
                }
                let is_finite = check_all_finite_f64(simd, fast, fast_src, bounds, cache, tested)?;
                if is_finite {
                    slow.begin();
                    if sums.len() < len {
                        sums.resize(len, 0.0)?;
                    }
                    let sums = &mut sums[..len];
                    fast.run_cached(simd, fast_src, run.start, bounds, None, sums)?;
                    let is_constant = is_constant_bounds(fast.is_uneven, bounds, len);
                    for (&op, out) in ops.iter().zip(outs.iter_mut()) {
                        finish_op_from_sum0(simd, op, sums, run.start, bounds, is_constant, out);
                    }
                } else {
                    fast.begin();
                    if states.len() < len {
                        states.resize_with(len, Default::default)?;
                    }
                    let states = &mut states[..len];
                    slow.run_cached(simd, slow_src, run.start, bounds, None, states)?;
                    for (&op, out) in ops.iter().zip(outs.iter_mut()) {
                        finish_op_from_sum_states(simd, op, states, run.start, bounds.0, out);
                    }
                }
            }
            Self::Squares { fast, slow, totals, sum0, states, tested } => {
                // SAFETY: caller ensured argument column is readable for `order`.
                let fast_src = unsafe { Source::new(PowerSums(OfSquares), order, None) };
                let slow_tree = match tree {
                    Some(SharedTree::Squares(t)) => Some(t),
                    _ => None,
                };
                // SAFETY: as above.
                let slow_src = unsafe { Source::new(RawSquares, order, slow_tree) };
                if run.lo == run.start {
                    fast.begin();
                    slow.begin();
                }
                let is_finite =
                    check_all_finite_doubles(simd, fast, fast_src, bounds, cache, tested)?;
                if is_finite {
                    slow.begin();
                    if totals.len() < len {
                        totals.resize_with(len, Default::default)?;
                    }
                    let totals = &mut totals[..len];
                    fast.run_cached(simd, fast_src, run.start, bounds, None, totals)?;
                    let is_constant = is_constant_bounds(fast.is_uneven, bounds, len);
                    let has_sum_or_avg = ops
                        .iter()
                        .any(|op| matches!(op, DoubleOp::Sum { .. } | DoubleOp::Avg { .. }));
                    if has_sum_or_avg {
                        if sum0.len() < len {
                            sum0.resize(len, 0.0)?;
                        }
                        extract_sum0(totals, &mut sum0[..len]);
                    }
                    for (&op, out) in ops.iter().zip(outs.iter_mut()) {
                        match op {
                            DoubleOp::Sum { .. } | DoubleOp::Avg { .. } => {
                                finish_op_from_sum0(
                                    simd,
                                    op,
                                    &sum0[..len],
                                    run.start,
                                    bounds,
                                    is_constant,
                                    out,
                                );
                            }
                            DoubleOp::VarPop => {
                                finish_power_totals(simd, VarPop, totals, bounds, is_constant, out);
                            }
                            DoubleOp::VarSamp => {
                                finish_power_totals(
                                    simd,
                                    VarSamp,
                                    totals,
                                    bounds,
                                    is_constant,
                                    out,
                                );
                            }
                            DoubleOp::StddevPop => {
                                finish_power_totals(
                                    simd,
                                    StddevPop,
                                    totals,
                                    bounds,
                                    is_constant,
                                    out,
                                );
                            }
                            DoubleOp::StddevSamp => {
                                finish_power_totals(
                                    simd,
                                    StddevSamp,
                                    totals,
                                    bounds,
                                    is_constant,
                                    out,
                                );
                            }
                        }
                    }
                } else {
                    fast.begin();
                    if states.len() < len {
                        states.resize_with(len, Default::default)?;
                    }
                    let states = &mut states[..len];
                    slow.run_cached(simd, slow_src, run.start, bounds, None, states)?;
                    for (&op, out) in ops.iter().zip(outs.iter_mut()) {
                        match op {
                            DoubleOp::Sum { start, later } => {
                                finish_power_sum_or_avg::<false>(
                                    states, run.start, bounds.0, start, later, out,
                                );
                            }
                            DoubleOp::Avg { start, later } => {
                                finish_power_sum_or_avg::<true>(
                                    states, run.start, bounds.0, start, later, out,
                                );
                            }
                            DoubleOp::VarPop => finish_power_states(simd, VarPop, states, out),
                            DoubleOp::VarSamp => finish_power_states(simd, VarSamp, states, out),
                            DoubleOp::StddevPop => {
                                finish_power_states(simd, StddevPop, states, out)
                            }
                            DoubleOp::StddevSamp => {
                                finish_power_states(simd, StddevSamp, states, out)
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

#[inline(always)]
fn is_constant_bounds(is_uneven: bool, (from, to): (&[usize], &[usize]), len: usize) -> bool {
    !is_uneven && len > 0 && from[len - 1] - from[0] == len - 1 && to[len - 1] - to[0] == len - 1
}

#[inline(always)]
fn check_all_finite_f64<S: Simd>(
    simd: S,
    slide: &mut Slide<PlainSum>,
    source: Source<PlainSum>,
    (from, to): (&[usize], &[usize]),
    cache: Option<&mut ArgCache>,
    tested: &mut Range<usize>,
) -> KernelResult<bool> {
    if !slide.load_short_cached(source, from, to, cache)? {
        return Ok(false);
    }
    let (first, last) = (from[0], to[to.len() - 1]);
    if !tested.contains(&first) {
        *tested = first..first;
    }
    let columns = slide.joining.columns::<f64>()?;
    let start = slide.joining.positions.start;
    while tested.end < last {
        let end = last.min(tested.end + 64);
        let rel = tested.end - start..end - start;
        let ok = if let Some(slice) = columns.dense().and_then(|v| v.get(rel.clone())) {
            let (chunks, tail) = slice.as_chunks::<8>();
            let mut m = std::simd::Mask::<i64, 8>::splat(true);
            for c in chunks {
                m &= simd.is_finite_f64(std::simd::Simd::from_array(*c));
            }
            m.all() && tail.iter().fold(true, |all, &v| all & v.is_finite())
        } else {
            rel.fold(
                true,
                #[inline(always)]
                |all, pos| {
                    // SAFETY: `load_short_cached` loaded `first..last`.
                    all & unsafe { f64::get(&columns, pos) }.is_finite()
                },
            )
        };
        if !ok {
            return Ok(false);
        }
        tested.end = end;
    }
    Ok(true)
}

#[inline(always)]
fn check_all_finite_doubles<S: Simd>(
    simd: S,
    slide: &mut Slide<PowerSums<OfSquares, 2, 1>>,
    source: Source<PowerSums<OfSquares, 2, 1>>,
    (from, to): (&[usize], &[usize]),
    cache: Option<&mut ArgCache>,
    tested: &mut Range<usize>,
) -> KernelResult<bool> {
    if !slide.load_short_cached(source, from, to, cache)? {
        return Ok(false);
    }
    let (first, last) = (from[0], to[to.len() - 1]);
    if !tested.contains(&first) {
        *tested = first..first;
    }
    let columns = slide.joining.columns::<Doubles<1>>()?;
    let start = slide.joining.positions.start;
    while tested.end < last {
        let end = last.min(tested.end + 64);
        let rel = tested.end - start..end - start;
        let ok = if let Some(slice) = columns[0].dense().and_then(|v| v.get(rel.clone())) {
            let (chunks, tail) = slice.as_chunks::<8>();
            let mut m = std::simd::Mask::<i64, 8>::splat(true);
            for c in chunks {
                m &= simd.is_finite_f64(std::simd::Simd::from_array(*c));
            }
            m.all() && tail.iter().fold(true, |all, &v| all & v.is_finite())
        } else {
            rel.fold(
                true,
                #[inline(always)]
                |all, pos| {
                    // SAFETY: `load_short_cached` loaded `first..last`.
                    all & unsafe { Doubles::<1>::get(&columns, pos) }.0[0].is_finite()
                },
            )
        };
        if !ok {
            return Ok(false);
        }
        tested.end = end;
    }
    Ok(true)
}

#[inline(always)]
fn extract_sum0(totals: &[Totals<2>], dst: &mut [f64]) {
    let (t_chunks, t_tail) = totals.as_chunks::<8>();
    let (d_chunks, d_tail) = dst.as_chunks_mut::<8>();
    for (tc, dc) in t_chunks.iter().zip(d_chunks) {
        *dc = std::array::from_fn(
            #[inline(always)]
            |i| tc[i].0[0],
        );
    }
    for (t, d) in t_tail.iter().zip(d_tail) {
        *d = t.0[0];
    }
}

#[inline(always)]
fn finish_states_lanes<const IS_MEAN: bool>(
    sums: std::simd::Simd<f64, 8>,
    counts: std::simd::Simd<i64, 8>,
    zero: std::simd::Simd<f64, 8>,
) -> [f64; 8] {
    use std::simd::cmp::SimdPartialEq;
    use std::simd::num::SimdInt;
    use std::simd::{Select, Simd as StdSimd};
    let val = if IS_MEAN {
        (sums / counts.cast::<f64>()) + zero
    } else {
        sums + zero
    };
    counts
        .simd_eq(StdSimd::splat(0))
        .select(StdSimd::splat(f64::NAN), val)
        .to_array()
}

#[inline(always)]
fn finish_power_part<const IS_MEAN: bool>(states: &[PowerState<2>], z: f64, out: &mut [f64]) {
    let zv = std::simd::Simd::<f64, 8>::splat(z);
    let (sc, st) = states.as_chunks::<8>();
    let (oc, ot) = out.as_chunks_mut::<8>();
    for (s, o) in sc.iter().zip(oc) {
        let sums = std::simd::Simd::from_array(std::array::from_fn(
            #[inline(always)]
            |i| s[i].sums[0],
        ));
        let counts = std::simd::Simd::from_array(std::array::from_fn(
            #[inline(always)]
            |i| s[i].count,
        ));
        *o = finish_states_lanes::<IS_MEAN>(sums, counts, zv);
    }
    for (s, o) in st.iter().zip(ot) {
        *o = if s.count == 0 {
            f64::NAN
        } else if IS_MEAN {
            (s.sums[0] / s.count as f64) + z
        } else {
            s.sums[0] + z
        };
    }
}

#[inline(always)]
fn finish_power_sum_or_avg<const IS_MEAN: bool>(
    states: &[PowerState<2>],
    partition_start: usize,
    from: &[usize],
    start: f64,
    later: f64,
    out: &mut [f64],
) {
    let first_later = if start.to_bits() == later.to_bits() || from.is_empty() {
        0
    } else if from[from.len() - 1] == partition_start {
        out.len()
    } else if from[0] == partition_start {
        from.partition_point(|&f| f == partition_start)
    } else {
        0
    };
    if first_later > 0 {
        finish_power_part::<IS_MEAN>(&states[..first_later], start, &mut out[..first_later]);
    }
    if first_later < out.len() {
        finish_power_part::<IS_MEAN>(&states[first_later..], later, &mut out[first_later..]);
    }
}

#[inline(always)]
fn finish_op_from_sum0<S: Simd>(
    simd: S,
    op: DoubleOp,
    sums: &[f64],
    partition_start: usize,
    bounds: (&[usize], &[usize]),
    is_constant_count: bool,
    out: &mut [f64],
) {
    match op {
        DoubleOp::Sum { start, later } => finish_finite_sums::<S, false>(
            simd,
            sums,
            partition_start,
            bounds,
            is_constant_count,
            start,
            later,
            out,
        ),
        DoubleOp::Avg { start, later } => finish_finite_sums::<S, true>(
            simd,
            sums,
            partition_start,
            bounds,
            is_constant_count,
            start,
            later,
            out,
        ),
        _ => {}
    }
}

#[inline(always)]
fn finish_sum_states_part<const IS_MEAN: bool>(states: &[SumState], z: f64, out: &mut [f64]) {
    let zv = std::simd::Simd::<f64, 8>::splat(z);
    let (sc, st) = states.as_chunks::<8>();
    let (oc, ot) = out.as_chunks_mut::<8>();
    for (s, o) in sc.iter().zip(oc) {
        let sums = std::simd::Simd::from_array(std::array::from_fn(
            #[inline(always)]
            |i| s[i].sum,
        ));
        let counts = std::simd::Simd::from_array(std::array::from_fn(
            #[inline(always)]
            |i| s[i].count,
        ));
        *o = finish_states_lanes::<IS_MEAN>(sums, counts, zv);
    }
    for (s, o) in st.iter().zip(ot) {
        *o = if s.count == 0 {
            f64::NAN
        } else if IS_MEAN {
            (s.sum / s.count as f64) + z
        } else {
            s.sum + z
        };
    }
}

#[inline(always)]
fn finish_op_from_sum_states<S: Simd>(
    _simd: S,
    op: DoubleOp,
    states: &[SumState],
    partition_start: usize,
    from: &[usize],
    out: &mut [f64],
) {
    let (is_mean, start, later) = match op {
        DoubleOp::Sum { start, later } => (false, start, later),
        DoubleOp::Avg { start, later } => (true, start, later),
        _ => return,
    };
    let first_later = if start.to_bits() == later.to_bits() || from.is_empty() {
        0
    } else if from[from.len() - 1] == partition_start {
        out.len()
    } else if from[0] == partition_start {
        from.partition_point(|&f| f == partition_start)
    } else {
        0
    };
    if first_later > 0 {
        if is_mean {
            finish_sum_states_part::<true>(&states[..first_later], start, &mut out[..first_later]);
        } else {
            finish_sum_states_part::<false>(&states[..first_later], start, &mut out[..first_later]);
        }
    }
    if first_later < out.len() {
        if is_mean {
            finish_sum_states_part::<true>(&states[first_later..], later, &mut out[first_later..]);
        } else {
            finish_sum_states_part::<false>(&states[first_later..], later, &mut out[first_later..]);
        }
    }
}

/// Stored-window [`Function`] evaluating multiple sliding DOUBLE aggregates over the same frame
/// and argument in one pass.
pub(crate) struct SharedSlidingDoubles {
    frame: Frame,
    argument: AcVec<Argument>,
    ops: AcVec<DoubleOp>,
    results: AcVec<Cells>,
    has_squares: bool,
    tree: Option<SharedTree>,
    tier: Tier,
}

impl SharedSlidingDoubles {
    /// # Safety
    /// The function runs over `rows` alone; `arg_cells` holds readable `f64` values and every
    /// member's `results` has a writable `f64` cell per row.
    pub(crate) unsafe fn new(
        frame: Frame,
        arg_cells: Cells,
        members: &[SharedMember],
        rows: &Rows,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut argument = AcVec::with_capacity_in(1, allocator.clone())?;
        argument.push(Argument { cells: arg_cells, width: size_of::<f64>() })?;
        let mut ops = AcVec::with_capacity_in(members.len(), allocator.clone())?;
        let mut results = AcVec::with_capacity_in(members.len(), allocator.clone())?;
        let mut has_squares = false;
        for &m in members {
            has_squares |= m.op.has_squares();
            ops.push(m.op)?;
            results.push(m.results)?;
        }
        let has_tree = rows.partitions.has_gap(BLOCK) && frame.needs_tree((2 * BLOCK) as u64 + 1);
        let tree = if has_tree {
            if has_squares {
                Some(SharedTree::Squares(Tree::new(
                    RawSquares,
                    rows.len(),
                    allocator,
                )?))
            } else {
                Some(SharedTree::Sums(Tree::new(
                    RawFiniteSum,
                    rows.len(),
                    allocator,
                )?))
            }
        } else {
            None
        };
        Ok(Self {
            frame,
            argument,
            ops,
            results,
            has_squares,
            tree,
            tier,
        })
    }
}

struct SharedPrepare<'a, F: WindowFold> {
    source: Source<'a, F>,
    tree: &'a Tree<F>,
    loaded: Loaded,
    task: usize,
}

impl<F: WindowFold> SimdTask for SharedPrepare<'_, F> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self { source, tree, mut loaded, task } = self;
        // SAFETY: `Function::prepare` runs once per task.
        unsafe {
            tree.build(
                task,
                source.order.len(),
                #[inline(always)]
                |block| {
                    let mut state = source.fold.empty();
                    for piece in pieces(block) {
                        if !loaded.has(&piece) {
                            loaded.load(source.order, piece.clone())?;
                        }
                        let columns = loaded.part::<F::Row>(&piece)?;
                        state = crate::kernel::agg::fold::add_rows_out_of_line(
                            source.fold,
                            simd,
                            state,
                            &columns,
                            Sel::All(piece.len()),
                        );
                    }
                    Ok(state)
                },
            )
        }
    }
}

struct SharedNext<'a> {
    function: &'a SharedSlidingDoubles,
    rows: &'a Rows<'a>,
    scan: &'a mut SharedScan,
    piece: &'a Range<usize>,
    bounds: (&'a [usize], &'a [usize]),
    cache: &'a mut ArgCache,
    buffers: &'a mut AcVec<Buffer>,
    ptrs: &'a mut AcVec<*mut f64>,
    is_direct: &'a mut AcVec<bool>,
}

impl SimdTask for SharedNext<'_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self {
            function,
            rows,
            scan,
            piece,
            bounds: (from, to),
            cache,
            buffers,
            ptrs,
            is_direct,
        } = self;
        let len = piece.len();
        if len == 0 {
            return Ok(());
        }
        let out_order = rows.output_order();
        ptrs.clear();
        is_direct.clear();
        for (&cells, buf) in function.results.iter().zip(buffers.iter_mut()) {
            if let Some(ptr) = cells.run::<f64>(out_order, piece) {
                ptrs.push(ptr)?;
                is_direct.push(true)?;
            } else {
                let slice = buf.of::<f64>(len)?;
                ptrs.push(slice.as_mut_ptr())?;
                is_direct.push(false)?;
            }
        }
        let mut stack_slices: [&mut [f64]; 8] = Default::default();
        let mut heap_slices = AcVec::new_in(buffers.allocator().clone());
        let res = rows.partitions.for_each_run(
            piece.clone(),
            #[inline(always)]
            |run| {
                let at = run.lo - piece.start..run.hi - piece.start;
                let outs: &mut [&mut [f64]] = if ptrs.len() <= stack_slices.len() {
                    for (dst, &ptr) in stack_slices.iter_mut().zip(ptrs.iter()) {
                        // SAFETY: each member owns a disjoint slice of length `len`, and `at` lies
                        // within `0..len`.
                        *dst = unsafe { slice::from_raw_parts_mut(ptr.add(at.start), at.len()) };
                    }
                    &mut stack_slices[..ptrs.len()]
                } else {
                    heap_slices.clear();
                    for &ptr in ptrs.iter() {
                        // SAFETY: as above.
                        heap_slices.push(unsafe {
                            slice::from_raw_parts_mut(ptr.add(at.start), at.len())
                        })?;
                    }
                    &mut heap_slices[..]
                };
                scan.eval_run(
                    simd,
                    rows.order,
                    function.tree.as_ref(),
                    run,
                    (&from[at.clone()], &to[at]),
                    Some(&mut *cache),
                    &function.ops,
                    outs,
                )
            },
        );
        scan.end_piece();
        res?;
        for ((&cells, &direct), buf) in function
            .results
            .iter()
            .zip(is_direct.iter())
            .zip(buffers.iter())
        {
            if !direct {
                // SAFETY: `SharedSlidingDoubles::new` asked for a cell per result, and a position
                // belongs to one task.
                unsafe { cells.scatter(out_order, piece.clone(), buf.read::<f64>(len)) };
            }
        }
        Ok(())
    }
}

impl Function for SharedSlidingDoubles {
    fn is_prepared(&self) -> bool {
        self.tree.is_some()
    }

    fn prepare(&self, rows: &Rows, task: usize) -> KernelResult<()> {
        let Some(tree) = &self.tree else {
            return Ok(());
        };
        let loaded = Loaded::new(&self.argument, self.argument.allocator())?;
        match tree {
            SharedTree::Sums(tree) => {
                // SAFETY: `new` asked for the argument.
                let source = unsafe { Source::new(RawFiniteSum, rows.order, None) };
                dispatch(self.tier, SharedPrepare { source, tree, loaded, task })
            }
            SharedTree::Squares(tree) => {
                // SAFETY: `new` asked for the argument.
                let source = unsafe { Source::new(RawSquares, rows.order, None) };
                dispatch(self.tier, SharedPrepare { source, tree, loaded, task })
            }
        }
    }

    fn link(&mut self, _rows: &Rows) -> KernelResult<()> {
        match &mut self.tree {
            Some(SharedTree::Sums(tree)) => tree.link(),
            Some(SharedTree::Squares(tree)) => tree.link(),
            None => Ok(()),
        }
    }

    fn evaluate<'a>(&'a self, rows: &'a Rows<'a>, _task: usize) -> KernelResult<Option<Pass<'a>>> {
        let allocator = self.argument.allocator();
        let mut scan = SharedScan::new(self.has_squares, self.frame, &self.argument, allocator)?;
        let mut buffers = AcVec::with_capacity_in(self.results.len(), allocator.clone())?;
        for _ in 0..self.results.len() {
            buffers.push(Buffer::new(allocator.clone()))?;
        }
        let mut ptrs = AcVec::with_capacity_in(self.results.len(), allocator.clone())?;
        let mut is_direct = AcVec::with_capacity_in(self.results.len(), allocator.clone())?;
        Ok(Some(Box::new(move |piece, frames| {
            // SAFETY: `new` asked for timestamps if `self.frame.is_range`.
            let (bounds, cache) = unsafe { frames.of_with_args(Some(self.frame), piece) }?;
            let (scan, buffers, ptrs, is_direct) =
                (&mut scan, &mut buffers, &mut ptrs, &mut is_direct);
            dispatch(
                self.tier,
                SharedNext {
                    function: self,
                    rows,
                    scan,
                    piece,
                    bounds,
                    cache,
                    buffers,
                    ptrs,
                    is_direct,
                },
            )
        })))
    }
}

/// Unpartitioned streaming runner sharing one `Tail`, one bounds calculation, and one sliding
/// stack across multiple DOUBLE `Single`-eligible calls on the same `(frame, argument)`.
pub(crate) struct SharedSingleDoubles {
    frame: Frame,
    arg_column: u32,
    members: AcVec<StreamMember>,
    ops: AcVec<DoubleOp>,
    tail: Tail,
    scan: SharedScan,
    from: AcVec<usize>,
    to: AcVec<usize>,
    buffers: AcVec<Buffer>,
    ptrs: AcVec<*mut f64>,
    is_direct: AcVec<bool>,
    rows: usize,
    tier: Tier,
}

// SAFETY: `ptrs` is transient per-batch scratch cleared on every `run` call; all other buffers
// are exclusively owned by `SharedSingleDoubles`.
unsafe impl Send for SharedSingleDoubles {}

impl SharedSingleDoubles {
    pub(crate) fn is_eligible(frame: Frame) -> bool {
        frame.mode == FrameMode::Rows
            && frame.exclusion == Exclusion::NoOthers
            && !frame.is_statically_empty()
            && frame.lo.is_preceding()
            && matches!(frame.hi.kind, BoundKind::Preceding | BoundKind::CurrentRow)
            && (16..=2 * PIECE as u64).contains(&frame.lo.offset.as_u64())
    }

    pub(crate) fn new(
        frame: Frame,
        arg_column: u32,
        members: &[StreamMember],
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut argument = AcVec::with_capacity_in(1, allocator.clone())?;
        argument.push(Argument { cells: Cells::NONE, width: size_of::<f64>() })?;
        let mut own_members = AcVec::with_capacity_in(members.len(), allocator.clone())?;
        let mut ops = AcVec::with_capacity_in(members.len(), allocator.clone())?;
        let mut buffers = AcVec::with_capacity_in(members.len(), allocator.clone())?;
        let mut has_squares = false;
        for &m in members {
            has_squares |= m.op.has_squares();
            own_members.push(m)?;
            ops.push(m.op)?;
            buffers.push(Buffer::new(allocator.clone()))?;
        }
        let scan = SharedScan::new(has_squares, frame, &argument, allocator)?;
        Ok(Self {
            frame,
            arg_column,
            members: own_members,
            ops,
            tail: Tail::new(size_of::<f64>(), allocator),
            scan,
            from: AcVec::new_in(allocator.clone()),
            to: AcVec::new_in(allocator.clone()),
            buffers,
            ptrs: AcVec::with_capacity_in(members.len(), allocator.clone())?,
            is_direct: AcVec::with_capacity_in(members.len(), allocator.clone())?,
            rows: 0,
            tier,
        })
    }

    pub(crate) fn arg_column(&self) -> u32 {
        self.arg_column
    }

    pub(crate) fn members(&self) -> &[StreamMember] {
        &self.members
    }

    pub(crate) fn clear(&mut self) {
        self.rows = 0;
        self.tail.clear();
        self.scan.clear();
    }

    /// Evaluates `rows` rows from `arg_cells` into `result_cells` (one per member).
    ///
    /// # Safety
    /// `arg_cells` holds `rows` readable `f64` values, and each entry of `result_cells` holds
    /// `rows` writable `f64` cells disjoint from all other columns.
    pub(crate) unsafe fn run(
        &mut self,
        rows: usize,
        arg_cells: Cells,
        result_cells: &[Cells],
    ) -> KernelResult<()> {
        if rows == 0 {
            return Ok(());
        }
        dispatch(
            self.tier,
            SharedSingleBatch { runner: self, rows, arg_cells, result_cells },
        )
    }
}

struct SharedSingleBatch<'a> {
    runner: &'a mut SharedSingleDoubles,
    rows: usize,
    arg_cells: Cells,
    result_cells: &'a [Cells],
}

impl SimdTask for SharedSingleBatch<'_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let SharedSingleDoubles {
            frame,
            ops,
            tail,
            scan,
            from,
            to,
            buffers,
            ptrs,
            is_direct,
            rows: total_rows,
            ..
        } = self.runner;
        let batch_rows = self.rows;
        let start = *total_rows;
        let end = start + batch_rows;
        // SAFETY: caller ensured `arg_cells` has `batch_rows` readable values.
        unsafe { tail.add(self.arg_cells, batch_rows, scan.first(), start) }?;
        *total_rows = end;
        scan.set_columns(&[tail.cells()])?;

        let order = Order::Same(batch_rows);
        let range = 0..batch_rows;
        ptrs.clear();
        is_direct.clear();
        for (&cells, buf) in self.result_cells.iter().zip(buffers.iter_mut()) {
            if let Some(ptr) = cells.run::<f64>(order, &range) {
                ptrs.push(ptr)?;
                is_direct.push(true)?;
            } else {
                let slice = buf.of::<f64>(batch_rows)?;
                ptrs.push(slice.as_mut_ptr())?;
                is_direct.push(false)?;
            }
        }
        let mut stack_slices: [&mut [f64]; 8] = Default::default();
        let mut heap_slices = AcVec::new_in(buffers.allocator().clone());
        for piece in pieces(start..end) {
            let run = Run { start: 0, end, lo: piece.start, hi: piece.end };
            from.resize(piece.len(), 0)?;
            to.resize(piece.len(), 0)?;
            count_rows(*frame, run, from, to);
            let offset = piece.start - start;
            let outs: &mut [&mut [f64]] = if ptrs.len() <= stack_slices.len() {
                for (dst, &ptr) in stack_slices.iter_mut().zip(ptrs.iter()) {
                    // SAFETY: each member owns `batch_rows` disjoint `f64` cells.
                    *dst = unsafe { slice::from_raw_parts_mut(ptr.add(offset), piece.len()) };
                }
                &mut stack_slices[..ptrs.len()]
            } else {
                heap_slices.clear();
                for &ptr in ptrs.iter() {
                    // SAFETY: as above.
                    heap_slices
                        .push(unsafe { slice::from_raw_parts_mut(ptr.add(offset), piece.len()) })?;
                }
                &mut heap_slices[..]
            };
            scan.eval_run(
                simd,
                Order::Same(end),
                None,
                run,
                (from, to),
                None,
                ops,
                outs,
            )?;
        }
        for ((&cells, &direct), buf) in self
            .result_cells
            .iter()
            .zip(is_direct.iter())
            .zip(buffers.iter())
        {
            if !direct {
                // SAFETY: caller ensured writable result cells.
                unsafe { cells.scatter(order, range.clone(), buf.read::<f64>(batch_rows)) };
            }
        }
        Ok(())
    }
}
