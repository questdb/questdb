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
use crate::kernel::sort::run::Loop;
use crate::kernel::time::clocks::{Clocks, NULL_TIME};
use crate::kernel::time::lookup::{first_error, Latest, Lookup, RowTimes};
use crate::kernel::time::reach::{Reach, RowReach};
use crate::kernel::time::right::{Right, RightSpec};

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
        } else {
            let length_of = before.lengths()?;
            let effective = #[inline(always)]
            |row: usize, time: i64| {
                let length = length_of(row);
                (time != NULL_TIME && length != NULL_TIME)
                    .then(|| clocks.scale_left(time as i128 - length as i128))
            };
            through.clear();
            through.resize(times.len(), 0)?;
            dispatch(
                *tier,
                Loop(
                    #[inline(always)]
                    || {
                        for (row, (dst, &time)) in through.iter_mut().zip(times).enumerate() {
                            *dst = bound_of(effective(row, time));
                        }
                    },
                ),
            );
            after.clear();
            if let Some(tolerance) = *tolerance {
                after.resize(times.len(), 0)?;
                dispatch(
                    *tier,
                    Loop(
                        #[inline(always)]
                        || {
                            for (row, (dst, &time)) in after.iter_mut().zip(times).enumerate() {
                                *dst = clocks.before(
                                    effective(row, time).map(|fine| fine - tolerance as i128),
                                );
                            }
                        },
                    ),
                );
            }
        }
        Ok(failure)
    }
}

struct ComputeEach<'a, F> {
    times: &'a [i64],
    bounds: &'a mut [i64],
    bound_of: F,
}

impl<F: Fn(i64) -> i64> SimdTask for ComputeEach<'_, F> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        for (dst, &time) in self.bounds.iter_mut().zip(self.times) {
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
    bounds.clear();
    bounds.resize(times.len(), 0)?;
    dispatch(tier, ComputeEach { times, bounds, bound_of });
    Ok(())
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
