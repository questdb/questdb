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

//! The cells of a batch that failed, and why.
//!
//! A kernel that fails on a row records a [`CellError`] and leaves the row's
//! value as anything; the evaluator then writes the type's NULL into the
//! root's output at that row. Java reads the records after the evaluation
//! and builds, for each, the exception its own kernel throws for that row,
//! from the record's kind and arguments, so the messages match.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;

/// Why a cell failed, and how Java builds its exception from a
/// [`CellError`]'s arguments.
#[repr(u16)]
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum ErrorKind {
    /// The cell reads a cell of an input column that holds an error: `a` is
    /// the input column, `b` the physical row. Java rethrows that cell's
    /// own exception.
    Input = 1,
    /// `ImplicitCastException.inconvertibleValue(char a, int b, int c)`: a
    /// CHAR that is no digit, or no BOOLEAN letter.
    InconvertibleChar = 2,
    /// `ImplicitCastException.inconvertibleValue(long a, int b, int c)`: a
    /// DATE or a timestamp out of the range of a nanosecond timestamp.
    InconvertibleLong = 3,
}

/// One failed cell, as Java reads it.
#[repr(C)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct CellError {
    /// The row of the batch.
    pub row: u32,
    /// The root whose output the cell belongs to.
    pub root: u16,
    /// The [`ErrorKind`].
    pub kind: u16,
    pub a: i64,
    pub b: i64,
    pub c: i64,
}

/// The failures of an evaluation: the records of every root, and the rows of
/// the current root that failed, which no other instruction of the root
/// evaluates.
pub struct Failures {
    records: AcVec<CellError>,
    failed: AcVec<u64>,
    /// Whether `failed` holds a set bit, which the next root clears.
    is_dirty: bool,
    root: u16,
    root_start: usize,
}

impl Failures {
    pub fn new(allocator: QdbAllocator) -> Self {
        Self {
            records: AcVec::new_in(allocator.clone()),
            failed: AcVec::new_in(allocator),
            is_dirty: false,
            root: 0,
            root_start: 0,
        }
    }

    /// Forgets the records of the previous evaluation.
    pub fn clear(&mut self) {
        self.records.clear();
        self.root_start = 0;
    }

    /// Starts the root `root` of a batch of `rows` rows.
    pub fn begin_root(&mut self, root: u16, rows: usize) -> KernelResult<()> {
        if self.is_dirty {
            self.failed.iter_mut().for_each(|word| *word = 0);
            self.is_dirty = false;
        }
        let words = rows.div_ceil(64);
        if self.failed.len() < words {
            self.failed.resize(words, 0)?;
        }
        self.root = root;
        self.root_start = self.records.len();
        Ok(())
    }

    /// Whether a row of the current root failed.
    pub fn has_root_failures(&self) -> bool {
        self.records.len() > self.root_start
    }

    /// Whether `row` of the current root failed.
    #[inline(always)]
    pub fn is_failed(&self, row: usize) -> bool {
        self.is_dirty
            && self
                .failed
                .get(row / 64)
                .is_some_and(|word| word & (1u64 << (row % 64)) != 0)
    }

    /// Records the failure of `row` of the current root.
    #[cold]
    pub fn fail(
        &mut self,
        row: usize,
        kind: ErrorKind,
        a: i64,
        b: i64,
        c: i64,
    ) -> KernelResult<()> {
        if let Some(word) = self.failed.get_mut(row / 64) {
            *word |= 1u64 << (row % 64);
            self.is_dirty = true;
        }
        self.records.push(CellError {
            row: row as u32,
            root: self.root,
            kind: kind as u16,
            a,
            b,
            c,
        })?;
        Ok(())
    }

    /// The rows of the current root that failed, ascending.
    pub fn root_rows(&mut self) -> impl Iterator<Item = usize> + '_ {
        let records = &mut self.records[self.root_start..];
        // A row fails at most once: an instruction never evaluates a failed
        // row. Kernels record in row order, but one instruction after
        // another, so the rows of a root need sorting; they are distinct, so
        // an unstable sort, which allocates nothing, keeps their order.
        records.sort_unstable_by_key(|record| record.row);
        records.iter().map(|record| record.row as usize)
    }

    /// Every record of the evaluation, by root, and within a root by row.
    pub fn records(&self) -> &[CellError] {
        &self.records
    }
}
