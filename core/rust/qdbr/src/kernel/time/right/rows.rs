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

//! The rows of a right side that is ready: its keys, and the times and values of each in
//! time order.

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::join::ordered::ByKey;
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::{FailedCells, RowBatch};
use crate::kernel::time::positions::Positions;
use crate::kernel::time::right::spec::{RightSpec, SHORT_ROWS};
use crate::kernel::time::right::InOrder;
use crate::kernel::time::search::count_through;
use std::ops::Range;

/// The rows of a right side, ready to be searched.
#[derive(Copy, Clone)]
pub struct Rows<'a> {
    pub spec: &'a RightSpec,
    pub table: ByKey<'a>,
    pub(super) result: &'a InOrder,
}

impl<'a> Rows<'a> {
    /// The head of the only key of a right side without one, or 0 without a row.
    pub fn only_head(&self) -> u64 {
        let mut partitions = self.table.partitions();
        partitions.next().map_or(0, |(start, _)| start)
    }

    /// The number of rows of the key at `head`.
    ///
    /// # Safety
    /// `head` is that of a key of this side.
    #[inline(always)]
    pub unsafe fn count(&self, head: u64) -> usize {
        // SAFETY: forwarded to the caller.
        unsafe { self.spec.head(head).1 }
    }

    /// The key at `head`.
    ///
    /// # Safety
    /// As for [`Rows::count`].
    #[inline(always)]
    pub unsafe fn key(&self, head: u64) -> Key<'a> {
        let spec = self.spec;
        // SAFETY: a head tells its positions, for which the array has the times. With more
        // than a few rows the third one has the address of the order, which lasts as long
        // as the side.
        unsafe {
            let (first, count) = spec.head(head);
            let (times, order) = if count > SHORT_ROWS {
                let times = (self.result.arrays.times.ptr() as *const i64).add(first);
                let order = spec.token_of(head + 2 * spec.layout().stride() as u64);
                (
                    Some(std::slice::from_raw_parts(times, count)),
                    order as *const u32,
                )
            } else {
                (None, std::ptr::null())
            };
            Key { spec, head, count, times, order }
        }
    }

    /// Adds the output columns of the rows at `rows` to `batch`.
    ///
    /// # Safety
    /// The rows are those of this side, or its row without a value. What they point at is
    /// still there.
    pub unsafe fn gather(&self, rows: &[u64], batch: &mut RowBatch) -> KernelResult<()> {
        let (spec, table) = (self.spec, &self.table);
        let (fields, symbols) = (spec.output(), table.symbols());
        // SAFETY: forwarded to the caller.
        unsafe {
            batch.gather(
                spec.layout(),
                fields,
                rows,
                symbols,
                self.failed(),
                table.is_large(),
            )
        }
    }

    /// The values that failed, by row.
    pub fn failed(&self) -> &'a FailedCells {
        &self.result.failed
    }

    /// The rows by position, for a join whose specification keeps all timestamps.
    pub fn positions(&self) -> KernelResult<Positions<'a>> {
        if !self.spec.has_all_times() {
            return Err(KernelError::invalid(
                "positions require a right side that keeps all timestamps",
            ));
        }
        let InOrder { arrays, columns, failed_dense, most_rows, .. } = self.result;
        let times = arrays.times.ptr() as *const i64;
        Ok(Positions {
            // SAFETY: `has_all_times` guarantees every row's timestamp was written into `times`.
            times: unsafe { std::slice::from_raw_parts(times, self.table.rows()) },
            columns,
            failed: failed_dense,
            most_rows: *most_rows,
        })
    }

    /// Adds the positions of the rows of the key at each of `heads` to `positions`, none for a
    /// head of 0.
    ///
    /// # Safety
    /// Each other head is that of a key of this side.
    pub unsafe fn positions_of(
        &self,
        heads: &[u64],
        positions: &mut AcVec<Range<usize>>,
    ) -> KernelResult<()> {
        let times = self.result.arrays.times.ptr() as *const i64;
        let of_key = |&head: &u64| {
            if head == 0 {
                return 0..0;
            }
            // SAFETY: forwarded to the caller.
            let (first, count) = unsafe { self.spec.head(head) };
            // a search of the times comes next
            prefetch_read(times.wrapping_add(first));
            first..first + count
        };
        Ok(positions.extend(heads.iter().map(of_key))?)
    }
}

/// The rows of one key, in time order.
#[derive(Copy, Clone)]
pub struct Key<'a> {
    spec: &'a RightSpec,
    head: u64,
    count: usize,
    /// The times of a key with more than [`SHORT_ROWS`] rows.
    times: Option<&'a [i64]>,
    /// The places of the rows in time order, or null when they lie in it.
    order: *const u32,
}

impl<'a> Key<'a> {
    /// The number of rows.
    pub fn count(&self) -> usize {
        self.count
    }

    /// The times of a key with more than [`SHORT_ROWS`] rows.
    pub fn times(&self) -> Option<&'a [i64]> {
        self.times
    }

    /// The number of rows whose time is at most `target`, see [`count_through`].
    #[inline(always)]
    pub fn count_through(&self, target: i64, near: usize) -> usize {
        match self.times {
            Some(times) => count_through(times, target, near),
            None => {
                let stride = self.spec.layout().stride();
                let mut row = self.head;
                let mut through = 0;
                for _ in 0..self.count {
                    // SAFETY: the row is one of the key.
                    through += (unsafe { self.spec.time_of(row) } <= target) as usize;
                    row += stride as u64;
                }
                through
            }
        }
    }

    /// The time of the row at `place` in time order.
    ///
    /// # Safety
    /// The key has more rows than `place`.
    #[inline(always)]
    pub unsafe fn time(&self, place: usize) -> i64 {
        // SAFETY: forwarded to the caller, in both arms.
        match self.times {
            Some(times) => unsafe { *times.get_unchecked(place) },
            None => unsafe { self.spec.time_of(self.row(place)) },
        }
    }

    /// The row at `place` in time order.
    ///
    /// # Safety
    /// As for [`Key::time`].
    #[inline(always)]
    pub unsafe fn row(&self, place: usize) -> u64 {
        let place = if self.order.is_null() {
            place
        } else {
            // SAFETY: the order has a place for each row (caller).
            unsafe { self.order.add(place).read() as usize }
        };
        self.head + (place * self.spec.layout().stride()) as u64
    }
}
