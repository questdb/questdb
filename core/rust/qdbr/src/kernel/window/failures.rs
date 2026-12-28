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

//! The results of a function that failed, by row.

use crate::allocator::QdbAllocator;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::row_store::{Failed, FailedCells};
use std::ops::Range;
use std::sync::{Mutex, PoisonError};

/// The errors of the results of one function, which its tasks add to. Few functions can
/// fail, and few rows do, so the tasks share a lock. Results that fail for one reason share its
/// error, as all rows of a table may.
pub struct Failures(Mutex<Kept>);

struct Kept {
    /// By the reference of the row, and all of field 0.
    cells: FailedCells,
    /// Keeps the data of the errors.
    errors: CellErrors,
}

// SAFETY: the errors point at memory that they own.
unsafe impl Send for Kept {}

impl Failures {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self(Mutex::new(Kept {
            cells: FailedCells::new(allocator),
            errors: CellErrors::new(allocator.clone()),
        }))
    }

    /// Adds `error` as that of the results of the rows with the references `rows`.
    ///
    /// # Safety
    /// The data of `error` is readable for the call.
    pub unsafe fn push(
        &self,
        rows: impl IntoIterator<Item = usize>,
        error: CellError,
    ) -> KernelResult<()> {
        let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let Kept { cells, errors } = &mut *kept;
        // the row is that of the cell
        let error = CellError { row: 0, ..error };
        // SAFETY: forwarded to the caller, here and below. The errors have their data.
        let is_known = errors
            .records()
            .last()
            .is_some_and(|last| unsafe { is_same(last, &error) });
        if !is_known {
            unsafe { errors.push(error) }?;
        }
        let error = errors.records().last().copied();
        let error = error.ok_or_else(|| KernelError::invalid("an error got lost"))?;
        for row in rows {
            cells.push(Failed { row: row as u64, field: 0, error })?;
        }
        Ok(())
    }

    /// Moves the results that failed to `failed`, as those of `field`, once all tasks ended, and
    /// returns whether there are any. The data of their errors lasts as long as the failures.
    pub fn move_to(&mut self, field: u32, failed: &mut FailedCells) -> KernelResult<bool> {
        let kept = self.0.get_mut().unwrap_or_else(PoisonError::into_inner);
        let cells = std::mem::replace(&mut kept.cells, FailedCells::new(failed.allocator()));
        for cell in cells.iter() {
            failed.push(Failed { field, ..cell })?;
        }
        Ok(!cells.is_empty())
    }

    /// The first of the rows `rows` whose result failed, once all tasks ended.
    pub fn first(&mut self, rows: Range<usize>) -> Option<Failed> {
        let kept = self.0.get_mut().unwrap_or_else(PoisonError::into_inner);
        let cells = kept
            .cells
            .iter()
            .filter(|cell| rows.contains(&(cell.row as usize)));
        cells.min_by_key(|cell| cell.row)
    }
}

/// Whether two errors only differ in where their data lies.
///
/// # Safety
/// The data of both is readable.
unsafe fn is_same(a: &CellError, b: &CellError) -> bool {
    // SAFETY: forwarded to the caller.
    *a == CellError { data: a.data, ..*b } && unsafe { a.data() == b.data() }
}
