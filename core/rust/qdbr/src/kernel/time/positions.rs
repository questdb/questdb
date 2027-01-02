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

//! The rows of a right side by position: each column is an array with a value per row, in which
//! the rows of a key are neighbours and in time order. A window is then a range of positions,
//! whether the side was collected or is a slice of a table.

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::row_store::{with_value, Failed};
use std::ops::Range;

/// The values of a column by position.
#[derive(Copy, Clone, Debug)]
pub struct Column {
    pub values: *const u8,
    /// The address of its dictionary, 0 for one that is no SYMBOL.
    pub symbols: u64,
}

// SAFETY: nobody writes the values while anyone reads them.
unsafe impl Send for Column {}
unsafe impl Sync for Column {}

/// Values that aggregates read, an array per column. A row is a position in all of them.
pub trait Arrays {
    fn column(&self, column: usize) -> KernelResult<Column>;

    /// Why the value at `position` failed, if it did.
    fn error(&self, column: usize, position: usize) -> Option<CellError>;

    /// What tells the order of the rows of a window.
    fn token(&self, position: usize) -> i64;
}

/// The rows of a right side, ready to be read.
#[derive(Copy, Clone)]
pub struct Positions<'a> {
    pub times: &'a [i64],
    /// Each has a value for each of the times.
    pub columns: &'a [Column],
    /// The values that failed, by position and column, which `row` and `field` are.
    pub failed: &'a [Failed],
    /// The most rows that a key has.
    pub most_rows: usize,
}

impl Positions<'_> {
    /// Copies the values of a column at the positions of `ranges`, one range after the other, to
    /// `target`, and adds their errors to `errors`.
    ///
    /// # Safety
    /// The positions are those of rows, `width` is that of the values, and `target` has room for
    /// all of them.
    pub unsafe fn gather(
        &self,
        column: usize,
        width: usize,
        ranges: &[Range<usize>],
        target: *mut u8,
        errors: &mut CellErrors,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { gather(self.column(column)?.values, width, ranges, target) }?;
        if self.failed.is_empty() {
            return Ok(());
        }
        let mut first = 0;
        for range in ranges {
            for cell in self.failed_in(range) {
                if cell.field as usize == column {
                    let row = (first + cell.row as usize - range.start) as u32;
                    // SAFETY: the data of the error lasts as long as the rows.
                    unsafe { errors.push(CellError { row, ..cell.error }) }?;
                }
            }
            first += range.len();
        }
        Ok(())
    }

    /// The values that failed at `positions`.
    pub fn failed_in(&self, positions: &Range<usize>) -> &[Failed] {
        let place = |end: usize| self.failed.partition_point(|cell| cell.row < end as u64);
        let own = self
            .failed
            .get(place(positions.start)..place(positions.end));
        own.unwrap_or_default()
    }
}

impl Arrays for Positions<'_> {
    fn column(&self, column: usize) -> KernelResult<Column> {
        self.columns.get(column).copied().ok_or_else(no_column)
    }

    fn error(&self, column: usize, position: usize) -> Option<CellError> {
        let own = self.failed_in(&(position..position + 1));
        let cell = own.iter().find(|cell| cell.field as usize == column);
        cell.map(|cell| cell.error)
    }

    fn token(&self, position: usize) -> i64 {
        position as i64
    }
}

impl Column {
    /// The dictionary of a SYMBOL.
    ///
    /// # Safety
    /// It is still there, and stays as long as anyone reads what this returns.
    pub unsafe fn dictionary(&self) -> KernelResult<Option<Symbols>> {
        // SAFETY: forwarded to the caller.
        unsafe { Symbols::at(self.symbols) }
    }
}

#[cold]
fn no_column() -> KernelError {
    KernelError::invalid("a right side without a column that the join reads")
}

/// Copies the values of `width` bytes at the positions of `ranges`, one range after the other, to
/// `target`.
///
/// # Safety
/// `values` has a value for each of the positions, and `target` room for all of them.
pub unsafe fn gather(
    values: *const u8,
    width: usize,
    ranges: &[Range<usize>],
    target: *mut u8,
) -> KernelResult<()> {
    /// # Safety
    /// As for [`gather`].
    unsafe fn each<T: Copy>(ranges: &[Range<usize>], values: *const u8, target: *mut u8) {
        let (values, mut target) = (values as *const T, target as *mut T);
        for range in ranges {
            // SAFETY: forwarded to the caller.
            unsafe {
                std::ptr::copy_nonoverlapping(values.add(range.start), target, range.len());
                target = target.add(range.len());
            }
        }
    }
    with_value!(width, T => {
        // SAFETY: forwarded to the caller.
        unsafe { each::<T>(ranges, values, target) };
        Ok(())
    })
}
