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

//! The buckets of the rows of a SAMPLE BY that no expression computes, as the first row may
//! start the grid, or the rows may arrive in another order than that of their timestamps.
//!
//! A [`Sampler`] belongs to one driver, or to one stage of a serial pipeline. Java lays its
//! [grid](GridSpec) once it knows the first row that has a timestamp, which
//! [`Sampler::first_instant`] finds. The rows before that one have the bucket NULL.
//!
//! - Over rows that are proven to arrive in the order of their timestamps, the
//!   [GROUP BY](crate::kernel::group) has the bucket for its ordered key. It asks for the buckets
//!   of few rows, see [`Sampler::read`].
//! - Over others a stage writes the bucket of each row, see [`Sampler::push`].
//!
//! The cursors of the row engine take their input row by row in either case.

#[cfg(feature = "jni-exports")]
pub(super) mod ffi;
#[cfg(test)]
mod tests;

use crate::allocator::QdbAllocator;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::ops::time::buckets::{Buckets, FixedBuckets, GridSpec};
use crate::kernel::expr::types::{nulls, SqlType};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::ColumnReader;
use crate::kernel::simd::Tier;

/// The buckets of rows on a grid, which one thread computes.
pub struct Sampler {
    tier: Tier,
    timestamps: ColumnReader,
    /// None before the first row with a timestamp.
    grid: Option<Buckets>,
    /// Whether a row fails the query when its bucket lies before that of an earlier row. It
    /// falls into the bucket of that row otherwise.
    is_strict: bool,
    /// Whether a FILL follows this SAMPLE BY, so leading NULL timestamps and timestamps whose
    /// floored bucket starts below the representable timestamp range fail the query.
    is_filled: bool,
    /// The bucket of the last row observed by [`Sampler::push`] or [`Sampler::read_ordered`].
    last: i64,
}

impl Renew for Sampler {
    fn renew(&mut self, excess: &mut Excess) {
        self.timestamps.renew(excess);
        self.grid = None;
        self.last = nulls::LONG;
    }
}

impl Sampler {
    /// One for timestamps of the type `ty`.
    pub fn new(
        ty: SqlType,
        is_strict: bool,
        is_filled: bool,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if !ty.is_timestamp() {
            return Err(KernelError::invalid(format!("no bucket of a {ty}")));
        }
        Ok(Self {
            tier: Tier::detect(),
            timestamps: ColumnReader::new(ty, allocator)?,
            grid: None,
            is_strict,
            is_filled,
            last: nulls::LONG,
        })
    }

    /// Lays the grid for the rows that follow, which has a first bucket only where no row of an
    /// earlier one may come.
    pub fn lay(&mut self, grid: &GridSpec) -> KernelResult<()> {
        self.grid = Some(Buckets::new(grid)?);
        Ok(())
    }

    /// Whether a row whose bucket lies before an earlier row's bucket fails the query.
    #[inline(always)]
    pub fn is_strict(&self) -> bool {
        self.is_strict
    }

    /// The bucket of the last row observed by this sampler.
    #[inline(always)]
    pub fn last(&self) -> i64 {
        self.last
    }

    /// Restores the last observed bucket (used when a caller rolls back and replays a batch).
    #[inline(always)]
    pub fn set_last(&mut self, last: i64) {
        self.last = last;
    }

    /// The buckets of the timestamps `first` and `last`, if the grid has none of another width
    /// between them.
    pub fn fixed_buckets(&self, first: i64, last: i64) -> Option<FixedBuckets> {
        let grid = self.grid.as_ref()?;
        let mut buckets = [first, last];
        grid.floor(self.tier, &mut buckets);
        let [first, last] = buckets;
        FixedBuckets::new(
            first,
            last,
            grid.fixed_width(first.min(last), first.max(last))?,
        )
    }

    /// The first timestamp of the `rows` rows of `column` that is not NULL.
    ///
    /// # Safety
    /// As for [`input::load`](crate::kernel::expr::input::load).
    pub unsafe fn first_instant(
        &mut self,
        column: &ColumnDesc,
        rows: usize,
    ) -> KernelResult<Option<i64>> {
        if rows == 0 {
            return Ok(None);
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.timestamps.load(column, 0, rows, self.tier) }?;
        let instants = self.timestamps.vector().values::<i64>()?;
        Ok(instants.iter().copied().find(|&at| at != nulls::LONG))
    }

    /// Loads `rows` timestamps from `column` and floors them to bucket starts in `self.timestamps`.
    ///
    /// # Safety
    /// As for [`input::load`](crate::kernel::expr::input::load).
    unsafe fn load_buckets(&mut self, column: &ColumnDesc, rows: usize) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.timestamps.load(column, 0, rows, self.tier) }?;
        let instants = self.timestamps.values_mut::<i64>()?;
        let first_raw = instants.first().copied();
        match &self.grid {
            Some(grid) => grid.floor(self.tier, instants),
            None if instants.iter().all(|&at| at == nulls::LONG) => {}
            None => return Err(KernelError::invalid("a timestamp without a grid")),
        }
        let first_bucket = instants.first().copied();
        if self.is_filled
            && self.last == nulls::LONG
            && self
                .timestamps
                .errors()
                .first()
                .is_none_or(|error| error.row > 0)
        {
            if let (Some(raw), Some(bucket)) = (first_raw, first_bucket) {
                if bucket == nulls::LONG {
                    return Err(KernelError::query(if raw == nulls::LONG {
                        "SAMPLE BY designated timestamp cannot be NULL"
                    } else {
                        "SAMPLE BY FILL bucket starts below the smallest timestamp"
                    }));
                }
            }
        }
        Ok(())
    }

    /// The buckets of the `rows` rows of `column`, or one for all of them, and the cells that
    /// failed, by row. They last until the next call.
    ///
    /// # Safety
    /// As for [`input::load`](crate::kernel::expr::input::load).
    pub unsafe fn read(
        &mut self,
        column: &ColumnDesc,
        rows: usize,
    ) -> KernelResult<(&[i64], &[CellError])> {
        if rows == 0 {
            return Ok((&[], &[]));
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.load_buckets(column, rows) }?;
        let buckets = self.timestamps.vector().values::<i64>()?;
        Ok((buckets, self.timestamps.errors()))
    }

    /// Like [`Sampler::read`], updating [`Sampler::last`] when the batch has no cell errors: when
    /// [`Sampler::is_strict`] is set, checks that buckets never decrease within the batch or
    /// relative to earlier batches; when only `is_filled` is set, records the first valid batch's
    /// bucket so subsequent batches know a non-NULL leading bucket has already been seen.
    ///
    /// # Safety
    /// As for [`Sampler::read`].
    pub unsafe fn read_ordered(
        &mut self,
        column: &ColumnDesc,
        rows: usize,
    ) -> KernelResult<(&[i64], &[CellError])> {
        if rows == 0 {
            return Ok((&[], &[]));
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.load_buckets(column, rows) }?;
        let buckets = self.timestamps.vector().values::<i64>()?;
        let errors = self.timestamps.errors();
        if self.is_strict && errors.is_empty() && !buckets.is_empty() {
            let mut last = self.last;
            let mut is_ordered = true;
            for &bucket in buckets {
                is_ordered &= bucket >= last;
                last = last.max(bucket);
            }
            self.last = last;
            if !is_ordered {
                return Err(KernelError::query(
                    "SAMPLE BY FILL(LINEAR) requires ascending designated timestamp order",
                ));
            }
        } else if self.is_filled && self.last == nulls::LONG && errors.is_empty() {
            if let Some(&first) = buckets.first() {
                self.last = buckets[buckets.len() - 1].max(first);
            }
        }
        Ok((buckets, errors))
    }

    /// Writes the bucket of each row of `column` to `buckets`, or returns the first cell of the
    /// column that failed. The rows are the next ones, in any order.
    ///
    /// # Safety
    /// As for [`Sampler::read`]. The cell lasts until the next call.
    pub unsafe fn push(
        &mut self,
        column: &ColumnDesc,
        buckets: &mut [i64],
    ) -> KernelResult<Option<&CellError>> {
        let (mut last, mut is_ordered) = (self.last, true);
        // SAFETY: forwarded to the caller.
        let (own, errors) = unsafe { self.read(column, buckets.len()) }?;
        if !errors.is_empty() {
            return Ok(self.timestamps.errors().first());
        }
        match own {
            &[one] => buckets.fill(one),
            own => buckets.copy_from_slice(own.get(..buckets.len()).unwrap_or_default()),
        }
        for bucket in buckets {
            is_ordered &= *bucket >= last;
            last = last.max(*bucket);
            *bucket = last;
        }
        self.last = last;
        if self.is_strict && !is_ordered {
            return Err(KernelError::query(
                "SAMPLE BY FILL(LINEAR) requires ascending designated timestamp order",
            ));
        }
        Ok(None)
    }
}
