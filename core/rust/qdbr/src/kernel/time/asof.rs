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
use crate::kernel::time::reach::{Reach, RowReach};
use crate::kernel::time::right::{Right, RightSpec};
use std::simd::cmp::SimdPartialEq;
use std::simd::num::SimdInt;
use std::simd::{i64x8, Select};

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
        let bound_of = #[inline(always)]
        |fine: Option<i128>| match nearest {
            Nearest::NotAfter => clocks.through(fine),
            Nearest::Before => clocks.before(fine),
        };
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
                let effective = #[inline(always)]
                |time: i64| {
                    (time != NULL_TIME).then(|| clocks.scale_left(time as i128 - length as i128))
                };
                compute_each(
                    *tier,
                    times,
                    through,
                    #[inline(always)]
                    |time| bound_of(effective(time)),
                )?;
                after.clear();
                if let Some(tolerance) = *tolerance {
                    compute_each(
                        *tier,
                        times,
                        after,
                        #[inline(always)]
                        |time| clocks.before(effective(time).map(|fine| fine - tolerance as i128)),
                    )?;
                }
            }
        } else {
            let length_of = before.lengths()?;
            let effective = #[inline(always)]
            |row: usize, time: i64| {
                let length = length_of(row);
                (time != NULL_TIME && length != NULL_TIME)
                    .then(|| clocks.scale_left(time as i128 - length as i128))
            };
            through.resize(times.len(), 0)?;
            dispatch(
                *tier,
                ComputeIndexed {
                    times,
                    dst: through,
                    bound_of: #[inline(always)]
                    |row, time| bound_of(effective(row, time)),
                },
            );
            after.clear();
            if let Some(tolerance) = *tolerance {
                after.resize(times.len(), 0)?;
                dispatch(
                    *tier,
                    ComputeIndexed {
                        times,
                        dst: after,
                        bound_of: #[inline(always)]
                        |row, time| {
                            clocks.before(effective(row, time).map(|fine| fine - tolerance as i128))
                        },
                    },
                );
            }
        }
        Ok(failure)
    }
}

struct ComputeEach<'a, F> {
    times: &'a [i64],
    dst: &'a mut [i64],
    bound_of: F,
}

impl<F: Fn(i64) -> i64> SimdTask for ComputeEach<'_, F> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        for (dst, &time) in self.dst.iter_mut().zip(self.times) {
            *dst = (self.bound_of)(time);
        }
    }
}

/// Writes `bound_of` each of `times` to `bounds`.
pub(super) fn compute_each(
    tier: Tier,
    times: &[i64],
    bounds: &mut AcVec<i64>,
    bound_of: impl Fn(i64) -> i64,
) -> KernelResult<()> {
    bounds.resize(times.len(), 0)?;
    dispatch(tier, ComputeEach { times, dst: bounds, bound_of });
    Ok(())
}

/// Computes `if t == NULL_TIME { NULL_TIME } else { clamp(t - delta, i64::MIN, i64::MAX) }`
/// when both sides share the same time unit, using memcpy when `delta == 0` and SIMD `i64x8`
/// saturating arithmetic whenever `delta` fits in `[-i64::MAX, i64::MAX]`.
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
        dispatch(
            tier,
            ComputeEach {
                times,
                dst,
                bound_of: |time| {
                    if time == NULL_TIME {
                        NULL_TIME
                    } else {
                        (time as i128 - delta).clamp(NULL_TIME as i128, i64::MAX as i128) as i64
                    }
                },
            },
        );
    }
    Ok(())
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
        let null_v = i64x8::splat(NULL_TIME);
        let (t_chunks, t_tail) = times.as_chunks::<8>();
        let (d_chunks, d_tail) = dst.as_chunks_mut::<8>();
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

struct ComputeIndexed<'a, F> {
    times: &'a [i64],
    dst: &'a mut [i64],
    bound_of: F,
}

impl<F: Fn(usize, i64) -> i64> SimdTask for ComputeIndexed<'_, F> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { times, dst, bound_of } = self;
        for ((row, &t), out) in times.iter().enumerate().zip(dst) {
            *out = bound_of(row, t);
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
}
