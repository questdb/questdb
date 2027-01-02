/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

//! ASOF and LT JOIN over a collected right side: each left row with the latest right row
//! of its key that is not after it, or before it, or with NULLs.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::lists::{renew_all, room_for, Excess, Renew};
use crate::kernel::row_store::RowBatch;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::time::clocks::{Clocks, NULL_TIME};
use crate::kernel::time::lookup::{first_error, Latest, Lookup, RowTimes};
use crate::kernel::time::reach::{Reach, ReachValues, RowReach};
use crate::kernel::time::right::{Right, RightSpec};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{i64x8, mask64x8, u64x8, Select};

/// Which right row a left row takes.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Nearest {
    /// The latest one that is not after it: ASOF.
    NotAfter,
    /// The latest one before it: LT.
    Before,
}

/// What a join takes from its left side. Every driver has the same.
pub struct AsofParts {
    pub nearest: Nearest,
    /// The column of the times of the left side, and its type.
    pub time: (u32, SqlType),
    /// How far before the time of a left row its match is looked for.
    pub before: Reach,
    /// The oldest a match may be, in the finer unit of the two sides.
    pub tolerance: Option<i64>,
    /// A BOOLEAN column of the left side without which a row has no match.
    pub check: Option<u32>,
}

/// Computes the times that the match of each row of a left batch lies between.
pub struct Bounds {
    nearest: Nearest,
    before: RowReach,
    tolerance: Option<i64>,
    clocks: Clocks,
    times: RowTimes,
    tier: Tier,
}

impl Renew for Bounds {
    fn renew(&mut self, excess: &mut Excess) {
        renew_all(&mut [&mut self.before, &mut self.times], excess);
    }
}

impl Bounds {
    /// The bounds of a join with right rows whose times have the type `right`.
    pub fn new(parts: &AsofParts, right: SqlType, allocator: &QdbAllocator) -> KernelResult<Self> {
        if parts.tolerance.is_some_and(|tolerance| tolerance < 0) {
            return Err(KernelError::invalid("a negative tolerance"));
        }
        Ok(Self {
            nearest: parts.nearest,
            before: RowReach::new(parts.before, allocator)?,
            tolerance: parts.tolerance,
            clocks: Clocks::new(parts.time.1, right)?,
            times: RowTimes::new(parts.time, allocator)?,
            tier: Tier::detect(),
        })
    }

    /// Reads the times of a left batch, and returns the error of the first one that failed.
    /// Writes the last time of a match for each row, in the unit of the right side, to `through`,
    /// and the time that it is after to `after`, which stays empty without a TOLERANCE.
    ///
    /// # Safety
    /// As for [`RowTimes::read`].
    pub unsafe fn read(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
        through: &mut AcVec<i64>,
        after: &mut AcVec<i64>,
    ) -> KernelResult<Option<CellError>> {
        // SAFETY: forwarded to the caller, here and below.
        let failure = unsafe { self.times.read(columns, rows) }?;
        let failed = unsafe { self.before.read(columns, rows) }?;
        let failure = first_error(failure, failed.as_slice());
        let Self { nearest, before, tolerance, clocks, times, tier } = self;
        let times = times.values()?;
        if let Some(length) = before.constant() {
            if length == NULL_TIME {
                through.clear();
                through.resize(times.len(), NULL_TIME)?;
                after.clear();
                if tolerance.is_some() {
                    after.resize(times.len(), NULL_TIME)?;
                }
                return Ok(failure);
            }
            if clocks.is_same() {
                let through_delta = length as i128 + i128::from(*nearest == Nearest::Before);
                fill_same_clock_bounds(*tier, times, through, through_delta)?;
                after.clear();
                if let Some(tolerance) = *tolerance {
                    let after_delta = length as i128 + tolerance as i128 + 1;
                    fill_same_clock_bounds(*tier, times, after, after_delta)?;
                }
            } else {
                fill_scaled_const_bounds(*tier, *clocks, *nearest, length, None, times, through)?;
                after.clear();
                if let Some(tolerance) = *tolerance {
                    fill_scaled_const_bounds(
                        *tier,
                        *clocks,
                        Nearest::Before,
                        length,
                        Some(tolerance),
                        times,
                        after,
                    )?;
                }
            }
        } else {
            let reach = before.values()?;
            through.resize(times.len(), 0)?;
            dispatch(
                *tier,
                DynamicReachBounds {
                    clocks: *clocks,
                    nearest: *nearest,
                    reach,
                    tolerance: None,
                    times,
                    dst: through,
                },
            );
            after.clear();
            if let Some(tolerance) = *tolerance {
                after.resize(times.len(), 0)?;
                dispatch(
                    *tier,
                    DynamicReachBounds {
                        clocks: *clocks,
                        nearest: Nearest::Before,
                        reach,
                        tolerance: Some(tolerance),
                        times,
                        dst: after,
                    },
                );
            }
        }
        Ok(failure)
    }
}

/// Computes `bounds` when left and right have different timestamp precisions and constant reach.
pub(super) fn fill_scaled_const_bounds(
    tier: Tier,
    clocks: Clocks,
    nearest: Nearest,
    length: i64,
    tolerance: Option<i64>,
    times: &[i64],
    bounds: &mut AcVec<i64>,
) -> KernelResult<()> {
    bounds.resize(times.len(), 0)?;
    dispatch(
        tier,
        ScaledConstBounds {
            clocks,
            nearest,
            length,
            tolerance,
            times,
            dst: bounds,
        },
    );
    Ok(())
}

/// Computes `if t == NULL_TIME { NULL_TIME } else { clamp(t - delta, i64::MIN, i64::MAX) }`
/// when both sides share the same time unit: memcpy when `delta == 0`, straight-line wrapping
/// `i64x8` arithmetic when every element in the batch is proven non-NULL and non-overflowing,
/// and exact `i64x8` saturating (or `i128` for extreme deltas) fallback otherwise.
pub(super) fn fill_same_clock_bounds(
    tier: Tier,
    times: &[i64],
    bounds: &mut AcVec<i64>,
    delta: i128,
) -> KernelResult<()> {
    if delta == 0 {
        bounds.clear();
        bounds.extend_from_slice(times)?;
        return Ok(());
    }
    bounds.resize(times.len(), 0)?;
    let dst = &mut bounds[..];
    if delta > 0 && delta <= i64::MAX as i128 {
        dispatch(tier, SubSatBounds { times, delta: delta as i64, dst });
    } else if delta < 0 && delta >= -(i64::MAX as i128) {
        dispatch(tier, AddSatBounds { times, add: (-delta) as i64, dst });
    } else {
        dispatch(tier, ClampDeltaI128Bounds { times, delta, dst });
    }
    Ok(())
}

#[inline(always)]
fn all_ge_i64(times: &[i64], lo: i64) -> bool {
    let lo_v = i64x8::splat(lo);
    let mut bad = mask64x8::splat(false);
    let (chunks, tail) = times.as_chunks::<8>();
    for c in chunks {
        bad |= i64x8::from_array(*c).simd_lt(lo_v);
    }
    if bad.any() {
        return false;
    }
    for &t in tail {
        if t < lo {
            return false;
        }
    }
    true
}

#[inline(always)]
fn all_in_range_i64(times: &[i64], lo: i64, hi: i64) -> bool {
    let lo_v = i64x8::splat(lo);
    let hi_v = i64x8::splat(hi);
    let mut bad = mask64x8::splat(false);
    let (chunks, tail) = times.as_chunks::<8>();
    for c in chunks {
        let v = i64x8::from_array(*c);
        bad |= v.simd_lt(lo_v) | v.simd_gt(hi_v);
    }
    if bad.any() {
        return false;
    }
    for &t in tail {
        if t < lo || t > hi {
            return false;
        }
    }
    true
}

struct SubSatBounds<'a> {
    times: &'a [i64],
    delta: i64,
    dst: &'a mut [i64],
}

impl SimdTask for SubSatBounds<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { times, delta, dst } = self;
        let delta_v = i64x8::splat(delta);
        let (t_chunks, t_tail) = times.as_chunks::<8>();
        let (d_chunks, d_tail) = dst.as_chunks_mut::<8>();
        // When every t >= i64::MIN + delta (which also excludes NULL_TIME == i64::MIN),
        // wrapping subtraction equals exact clamped subtraction without saturating emulation.
        let safe_lo = NULL_TIME.wrapping_add(delta);
        if all_ge_i64(times, safe_lo) {
            for (src, out) in t_chunks.iter().zip(d_chunks) {
                *out = (i64x8::from_array(*src) - delta_v).to_array();
            }
            for (&t, out) in t_tail.iter().zip(d_tail) {
                *out = t.wrapping_sub(delta);
            }
            return;
        }
        for (src, out) in t_chunks.iter().zip(d_chunks) {
            *out = i64x8::from_array(*src).saturating_sub(delta_v).to_array();
        }
        for (&t, out) in t_tail.iter().zip(d_tail) {
            *out = t.saturating_sub(delta);
        }
    }
}

struct AddSatBounds<'a> {
    times: &'a [i64],
    add: i64,
    dst: &'a mut [i64],
}

impl SimdTask for AddSatBounds<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { times, add, dst } = self;
        let add_v = i64x8::splat(add);
        let (t_chunks, t_tail) = times.as_chunks::<8>();
        let (d_chunks, d_tail) = dst.as_chunks_mut::<8>();
        let safe_lo = NULL_TIME + 1;
        let safe_hi = i64::MAX - add;
        if safe_lo <= safe_hi && all_in_range_i64(times, safe_lo, safe_hi) {
            for (src, out) in t_chunks.iter().zip(d_chunks) {
                *out = (i64x8::from_array(*src) + add_v).to_array();
            }
            for (&t, out) in t_tail.iter().zip(d_tail) {
                *out = t.wrapping_add(add);
            }
            return;
        }
        let null_v = i64x8::splat(NULL_TIME);
        for (src, out) in t_chunks.iter().zip(d_chunks) {
            let v = i64x8::from_array(*src);
            let res = v.simd_eq(null_v).select(null_v, v.saturating_add(add_v));
            *out = res.to_array();
        }
        for (&t, out) in t_tail.iter().zip(d_tail) {
            *out = if t == NULL_TIME {
                NULL_TIME
            } else {
                t.saturating_add(add)
            };
        }
    }
}

struct ClampDeltaI128Bounds<'a> {
    times: &'a [i64],
    delta: i128,
    dst: &'a mut [i64],
}

impl SimdTask for ClampDeltaI128Bounds<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { times, delta, dst } = self;
        for (&time, out) in times.iter().zip(dst) {
            *out = if time == NULL_TIME {
                NULL_TIME
            } else {
                (time as i128 - delta).clamp(NULL_TIME as i128, i64::MAX as i128) as i64
            };
        }
    }
}

#[inline(always)]
fn scaled_const_scalar(
    clocks: Clocks,
    nearest: Nearest,
    length: i64,
    tol: Option<i128>,
    time: i64,
) -> i64 {
    let fine = if time == NULL_TIME {
        None
    } else {
        let scaled = clocks.scale_left(time as i128 - length as i128);
        Some(match tol {
            Some(t) => scaled - t,
            None => scaled,
        })
    };
    match nearest {
        Nearest::NotAfter => clocks.through(fine),
        Nearest::Before => clocks.before(fine),
    }
}

/// Exact unsigned division by `1_000` for all `u <= 18_446_744_073_709_550_807` using pure
/// 32x32->64 SIMD multiplies, shifts, and adds (no division or `u128` needed).
///
/// Must only be called from inside a [`SimdTask::run`].
#[inline(always)]
fn div_u64x8_by_1000(u: u64x8) -> u64x8 {
    // 1_000 = 8 * 125; `a = u >> 3 < 2^61`.
    let a = u >> u64x8::splat(3);
    // Split `a = hi * 2^30 + lo`, with `2^30 = 8_589_934 * 125 + 74`.
    let hi = a >> u64x8::splat(30);
    let lo = a & u64x8::splat((1u64 << 30) - 1);
    let q0 = hi * u64x8::splat(8_589_934);
    let r0 = lo + hi * u64x8::splat(74);
    // `r0 < 1.6e11`: split `r0 = h1 * 2^20 + l1`, with `2^20 = 8_388 * 125 + 76`.
    let h1 = r0 >> u64x8::splat(20);
    let l1 = r0 & u64x8::splat((1u64 << 20) - 1);
    let q1 = h1 * u64x8::splat(8_388);
    let r1 = l1 + h1 * u64x8::splat(76);
    // `r1 <= 12_644_275`: `34_359_739 * 125 = 2^32 + 79`, max error term `< 2^32`.
    let q2 = (r1 * u64x8::splat(34_359_739)) >> u64x8::splat(32);
    q0 + q1 + q2
}

struct ScaledConstBounds<'a> {
    clocks: Clocks,
    nearest: Nearest,
    length: i64,
    tolerance: Option<i64>,
    times: &'a [i64],
    dst: &'a mut [i64],
}

impl SimdTask for ScaledConstBounds<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { clocks, nearest, length, tolerance, times, dst } = self;
        let tol = tolerance.map(|t| t as i128);
        let before_sub = i128::from(matches!(nearest, Nearest::Before));

        if clocks.is_left_coarse() {
            // Micro -> Nano: `fine = (time - length) * 1_000 - tol - before_sub`.
            let const_off = -(length as i128) * 1_000 - tol.unwrap_or(0) - before_sub;
            if const_off >= (i64::MIN as i128 + 1) && const_off <= i64::MAX as i128 {
                let min_prod = ((i64::MIN as i128 + 1) - const_off).max(i64::MIN as i128 + 1);
                let max_prod = (i64::MAX as i128 - const_off).min(i64::MAX as i128);
                let lo_safe =
                    min_prod.div_euclid(1_000) + i128::from(min_prod.rem_euclid(1_000) != 0);
                let hi_safe = max_prod.div_euclid(1_000);
                if lo_safe <= hi_safe {
                    let lo_v = i64x8::splat(lo_safe as i64);
                    let hi_v = i64x8::splat(hi_safe as i64);
                    let null_v = i64x8::splat(NULL_TIME);
                    let k1000 = i64x8::splat(1_000);
                    let off_v = i64x8::splat(const_off as i64);
                    let (t_chunks, t_tail) = times.as_chunks::<8>();
                    let (d_chunks, d_tail) = dst.as_chunks_mut::<8>();
                    for (src, out) in t_chunks.iter().zip(d_chunks) {
                        let v = i64x8::from_array(*src);
                        let is_null = v.simd_eq(null_v);
                        let ok = (v.simd_ge(lo_v) & v.simd_le(hi_v)) | is_null;
                        if ok.all() {
                            let res = v * k1000 + off_v;
                            *out = is_null.select(null_v, res).to_array();
                        } else {
                            for (&t, o) in src.iter().zip(out.iter_mut()) {
                                *o = scaled_const_scalar(clocks, nearest, length, tol, t);
                            }
                        }
                    }
                    for (&t, out) in t_tail.iter().zip(d_tail) {
                        *out = scaled_const_scalar(clocks, nearest, length, tol, t);
                    }
                    return;
                }
            }
        } else if clocks.is_right_coarse() {
            // Nano -> Micro: `right = (time - length - tol - before_sub).div_euclid(1_000)`.
            const BIAS_Q: i64 = 9_223_372_036_854_775;
            const BIAS: u64 = 9_223_372_036_854_775_000;
            let const_off = -(length as i128) - tol.unwrap_or(0) - before_sub;
            if const_off >= (i64::MIN as i128 + 1) && const_off <= i64::MAX as i128 {
                let lo_safe = (-(BIAS as i128) - const_off).max(i64::MIN as i128 + 1);
                let hi_safe = (i64::MAX as i128 - const_off).min(i64::MAX as i128);
                if lo_safe <= hi_safe {
                    let lo_v = i64x8::splat(lo_safe as i64);
                    let hi_v = i64x8::splat(hi_safe as i64);
                    let null_v = i64x8::splat(NULL_TIME);
                    let off_v = i64x8::splat(const_off as i64);
                    let bias_v = u64x8::splat(BIAS);
                    let bias_q_v = i64x8::splat(BIAS_Q);
                    let (t_chunks, t_tail) = times.as_chunks::<8>();
                    let (d_chunks, d_tail) = dst.as_chunks_mut::<8>();
                    for (src, out) in t_chunks.iter().zip(d_chunks) {
                        let v = i64x8::from_array(*src);
                        let is_null = v.simd_eq(null_v);
                        let ok = (v.simd_ge(lo_v) & v.simd_le(hi_v)) | is_null;
                        if ok.all() {
                            let fine = v + off_v;
                            let u = fine.cast::<u64>() + bias_v;
                            let q = div_u64x8_by_1000(u);
                            let res = q.cast::<i64>() - bias_q_v;
                            *out = is_null.select(null_v, res).to_array();
                        } else {
                            for (&t, o) in src.iter().zip(out.iter_mut()) {
                                *o = scaled_const_scalar(clocks, nearest, length, tol, t);
                            }
                        }
                    }
                    for (&t, out) in t_tail.iter().zip(d_tail) {
                        *out = scaled_const_scalar(clocks, nearest, length, tol, t);
                    }
                    return;
                }
            }
        }

        for (&time, out) in times.iter().zip(dst) {
            *out = scaled_const_scalar(clocks, nearest, length, tol, time);
        }
    }
}

struct DynamicReachBounds<'a> {
    clocks: Clocks,
    nearest: Nearest,
    reach: ReachValues<'a>,
    tolerance: Option<i64>,
    times: &'a [i64],
    dst: &'a mut [i64],
}

impl SimdTask for DynamicReachBounds<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { clocks, nearest, reach, tolerance, times, dst } = self;
        let tol = tolerance.map(|t| t as i128);
        for ((row, &time), out) in times.iter().enumerate().zip(dst) {
            let length = reach.get(row);
            let fine = if time == NULL_TIME || length == NULL_TIME {
                None
            } else {
                let scaled = clocks.scale_left(time as i128 - length as i128);
                Some(match tol {
                    Some(t) => scaled - t,
                    None => scaled,
                })
            };
            *out = match nearest {
                Nearest::NotAfter => clocks.through(fine),
                Nearest::Before => clocks.before(fine),
            };
        }
    }
}

/// The state of one driver of the join. Any number of them read one right side.
pub struct AsofDriver {
    bounds: Bounds,
    /// What they are for the rows of the left batch, see [`Bounds::read`].
    through: AcVec<i64>,
    after: AcVec<i64>,
    lookup: Lookup,
    latest: Latest,
    found: AcVec<u64>,
}

impl Renew for AsofDriver {
    fn renew(&mut self, excess: &mut Excess) {
        let Self { bounds, through, after, lookup, latest, found } = self;
        renew_all(&mut [bounds, through, after, lookup, latest, found], excess);
    }
}

impl AsofDriver {
    pub fn new(
        right: &RightSpec,
        parts: &AsofParts,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Ok(Self {
            bounds: Bounds::new(parts, right.time_type(), allocator)?,
            through: AcVec::new_in(allocator.clone()),
            after: AcVec::new_in(allocator.clone()),
            lookup: Lookup::new(right, parts.check, allocator)?,
            latest: Latest::new(allocator),
            found: AcVec::new_in(allocator.clone()),
        })
    }

    /// Finds the right row of each of `rows` left rows, at most [`BATCH_ROWS`], and writes
    /// the left columns as they are and the output columns of the right side to `batch`. It
    /// ends before the first row whose time, key or check failed, with the error. The left
    /// rows may have any order; rows in time order are the fastest.
    ///
    /// # Safety
    /// As for [`Lookup::begin`], for as long as the output is read. The texts and
    /// dictionaries of the right side are still there.
    pub unsafe fn join(
        &mut self,
        right: &Right,
        columns: &[ColumnDesc],
        rows: usize,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        let right = right.rows()?;
        let Self { bounds, through, after, .. } = self;
        // SAFETY: forwarded to the caller, here and below.
        let failure = unsafe { bounds.read(columns, rows, through, after) }?;
        let failed = unsafe { self.lookup.begin(&right, columns, rows) }?;
        let failure = first_error(failure, failed.as_slice());
        let rows = failure.map_or(rows, |error| error.row as usize);
        // the bounds may have rows behind the one that failed
        let through = self.through.get(..rows).unwrap_or_default();
        let after = Some(&self.after[..]).filter(|after| !after.is_empty());
        let found = room_for(rows, &mut self.found)?;
        batch.clear();
        for column in columns {
            batch.add(*column)?;
        }
        // SAFETY: the lookup began with this batch and side, whose rows no one writes.
        unsafe {
            self.latest
                .find(&self.lookup, &right, 0, 1, through, after, found)?;
            right.gather(found, batch)?;
        }
        batch.end(rows, failure.as_ref())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::simd::Isa;

    #[test]
    fn fill_same_clock_bounds_all_deltas_and_edge_values() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let pattern = [
            NULL_TIME,
            i64::MIN + 1,
            i64::MIN + 2,
            -1_000_000,
            -1,
            0,
            1,
            1_000_000,
            i64::MAX - 1,
            i64::MAX,
        ];
        let deltas: [i128; 10] = [
            0,
            1,
            -1,
            1_000,
            -1_000,
            i64::MAX as i128,
            i64::MAX as i128 + 1,
            i64::MAX as i128 + 100,
            -(i64::MAX as i128),
            -(i64::MAX as i128) - 1,
        ];
        let oracle = |t: i64, delta: i128| -> i64 {
            if t == NULL_TIME {
                NULL_TIME
            } else {
                (t as i128 - delta).clamp(NULL_TIME as i128, i64::MAX as i128) as i64
            }
        };

        let mut bounds = AcVec::new_in(alloc);
        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            // Also test shrinking after a larger batch (ensures no stale tail elements remain).
            for len in [65usize, 17, 9, 8, 7, 1, 0] {
                let times: Vec<i64> = (0..len).map(|i| pattern[i % pattern.len()]).collect();
                for delta in deltas {
                    fill_same_clock_bounds(tier, &times, &mut bounds, delta).unwrap();
                    let expected: Vec<i64> = times.iter().map(|&t| oracle(t, delta)).collect();
                    assert_eq!(
                        &bounds[..],
                        &expected[..],
                        "tier={} len={len} delta={delta}",
                        tier.isa().name()
                    );
                }
            }
        }
        drop(bounds);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn fill_same_clock_bounds_wrapping_fast_path_and_boundaries() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let oracle = |t: i64, delta: i128| -> i64 {
            if t == NULL_TIME {
                NULL_TIME
            } else {
                (t as i128 - delta).clamp(NULL_TIME as i128, i64::MAX as i128) as i64
            }
        };
        let deltas: [i128; 8] = [
            0,
            1,
            -1,
            1_000,
            -1_000,
            1_000_000_000,
            -1_000_000_000,
            i64::MAX as i128,
        ];
        let mut bounds = AcVec::new_in(alloc);
        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            // 1. Pure in-range non-NULL batches hitting the wrapping i64x8 fast path.
            for len in [0usize, 1, 7, 8, 9, 15, 16, 17, 65] {
                for base in [-5_000_000_000i64, 0, 1_700_000_000_000_000] {
                    let times: Vec<i64> = (0..len).map(|i| base + i as i64 * 17).collect();
                    for delta in deltas {
                        if delta == i64::MAX as i128 && base < 0 {
                            continue;
                        }
                        fill_same_clock_bounds(tier, &times, &mut bounds, delta).unwrap();
                        let expected: Vec<i64> = times.iter().map(|&t| oracle(t, delta)).collect();
                        assert_eq!(
                            &bounds[..],
                            &expected[..],
                            "fast path mismatch tier={} base={base} len={len} delta={delta}",
                            tier.isa().name()
                        );
                    }
                }
            }
            // 2. Single boundary / out-of-range element placed in SIMD chunk 0, chunk 1, or scalar tail.
            for &delta in &[1_000i128, -1_000i128] {
                let len = 19usize;
                let base_times: Vec<i64> = (0..len).map(|i| 10_000 + i as i64).collect();
                let probes = if delta > 0 {
                    let safe_lo = NULL_TIME.wrapping_add(delta as i64);
                    vec![safe_lo, safe_lo - 1, NULL_TIME, i64::MAX]
                } else {
                    let add = (-delta) as i64;
                    let safe_hi = i64::MAX - add;
                    vec![NULL_TIME + 1, NULL_TIME, safe_hi, safe_hi + 1, i64::MAX]
                };
                for &pos in &[0usize, 7, 8, 15, 16, 18] {
                    for &probe in &probes {
                        let mut times = base_times.clone();
                        times[pos] = probe;
                        fill_same_clock_bounds(tier, &times, &mut bounds, delta).unwrap();
                        let expected: Vec<i64> = times.iter().map(|&t| oracle(t, delta)).collect();
                        assert_eq!(
                            &bounds[..],
                            &expected[..],
                            "boundary mismatch tier={} delta={delta} pos={pos} probe={probe}",
                            tier.isa().name()
                        );
                    }
                }
            }
        }
        drop(bounds);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn scaled_const_bounds_simd_matches_i128_oracle_across_clocks_and_tiers() {
        let micro_to_nano = Clocks::new(SqlType::TIMESTAMP_MICRO, SqlType::TIMESTAMP_NANO).unwrap();
        let nano_to_micro = Clocks::new(SqlType::TIMESTAMP_NANO, SqlType::TIMESTAMP_MICRO).unwrap();
        let max_safe_us = i64::MAX / 1_000;
        let edge_times = [
            NULL_TIME,
            i64::MIN + 1,
            i64::MIN + 807,
            i64::MIN + 808,
            i64::MIN + 809,
            -max_safe_us - 1,
            -max_safe_us,
            -max_safe_us + 1,
            -1_700_000_000_000_000,
            -1_001,
            -1_000,
            -999,
            -1,
            0,
            1,
            999,
            1_000,
            1_001,
            1_700_000_000_000_000,
            max_safe_us - 1,
            max_safe_us,
            max_safe_us + 1,
            i64::MAX - 1_000,
            i64::MAX - 1,
            i64::MAX,
        ];
        // Also a pure in-range batch (including NULL_TIME) guaranteed to hit the SIMD fast path.
        let fast_times: Vec<i64> = (0..35)
            .map(|i| match i {
                5 | 16 => NULL_TIME,
                _ => (i as i64 - 17) * 1_000_000_003 - 501,
            })
            .collect();

        let lengths = [
            0i64,
            1,
            -1,
            1_000,
            -1_000,
            1_000_000,
            i64::MAX / 2,
            -(i64::MAX / 2),
        ];
        let tolerances = [
            None,
            Some(0i64),
            Some(1),
            Some(999),
            Some(1_000),
            Some(1_000_000_000),
        ];

        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            for clocks in [micro_to_nano, nano_to_micro] {
                for nearest in [Nearest::NotAfter, Nearest::Before] {
                    for &length in &lengths {
                        for &tolerance in &tolerances {
                            let tol = tolerance.map(|t| t as i128);
                            for times in [&edge_times[..], &fast_times[..]] {
                                let mut actual = vec![0i64; times.len()];
                                dispatch(
                                    tier,
                                    ScaledConstBounds {
                                        clocks,
                                        nearest,
                                        length,
                                        tolerance,
                                        times,
                                        dst: &mut actual,
                                    },
                                );
                                let expected: Vec<i64> = times
                                    .iter()
                                    .map(|&t| scaled_const_scalar(clocks, nearest, length, tol, t))
                                    .collect();
                                assert_eq!(
                                    actual,
                                    expected,
                                    "tier={} clocks={clocks:?} nearest={nearest:?} len={length} tol={tolerance:?}",
                                    tier.isa().name()
                                );
                            }
                        }
                    }
                }
            }
        }
    }
}
