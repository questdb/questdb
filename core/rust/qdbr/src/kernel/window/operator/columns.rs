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

//! Values that stay in columns: those that the windows without a PARTITION BY read, which
//! nothing has to bring together, and their results.
//!
//! A row goes by its number in the order of the input. Functions over that order read the
//! columns as they lie and write next to them, and a sort only moves the numbers of the rows.
//! The values of a column whose batches follow one another in memory, such as those of a table
//! with one partition, stay where they are. Else threads copy them together.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::types::SqlType;
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::{FailedCells, RowBatch};
use crate::kernel::window::memory::{with_width, Cells, Shared};
use crate::kernel::window::operator::batches::Batches;
use crate::kernel::window::operator::spec::WindowSpec;
use crate::kernel::window::{task_positions, tasks_of};
use alloc_checked::claim::Claim;
use std::cell::UnsafeCell;
use std::ops::Range;
use std::ptr::copy_nonoverlapping;

/// Byte threshold above which `Table::read_gathered` prefetches ahead to hide cache misses.
const GATHER_FAR_BYTES: usize = 1 << 21;

/// The values of a kept column or of the results of a call.
#[derive(Copy, Clone)]
pub(super) struct Column {
    pub address: u64,
    pub width: usize,
}

/// A kept column whose values the threads copy together.
#[derive(Copy, Clone)]
pub(super) struct Scattered {
    pub kept: usize,
    pub column: Column,
}

impl Claim for Column {}
impl Claim for Scattered {}

pub(super) struct Table {
    rows: usize,
    /// The columns that the calls read, and after them the results: by field, from the first
    /// one of a call on.
    columns: AcVec<Column>,
    /// The memory of the columns that the table has itself.
    memory: AcVec<UnsafeCell<Shared<u64>>>,
    scattered: AcVec<Scattered>,
}

// SAFETY: the addresses are those of memory that the table owns, which its calls write as
// `copy` and the functions of the window ask their callers to, and of batches, which nobody
// writes.
unsafe impl Send for Table {}
// SAFETY: as above.
unsafe impl Sync for Table {}

impl Table {
    /// The columns of the rows of `batches`, which have the fields of `spec`.
    pub fn new(spec: &WindowSpec, batches: &Batches) -> KernelResult<Self> {
        let allocator = batches.allocator();
        let new_list = || AcVec::new_in(allocator.clone());
        let mut table = Self {
            rows: batches.rows(),
            columns: new_list(),
            memory: AcVec::new_in(allocator.clone()),
            scattered: AcVec::new_in(allocator.clone()),
        };
        for (at, kept) in spec.kept.iter().enumerate() {
            if kept.field.is_none() {
                continue;
            }
            let width = spec.layout.field(spec.field_of_kept(at)?)?.width;
            // SAFETY: a driver copies the values of a column that a call reads, or left them in
            // place where they do not vary in size.
            if let Some(address) = unsafe { batches.run(at, width) } {
                table.columns.push(Column { address, width })?;
                continue;
            }
            let column = table.add_column(width, allocator)?;
            table.scattered.push(Scattered { kept: at, column })?;
        }
        for call in 0..spec.calls.len() {
            let field = spec.layout.field(spec.field_of_result(call))?;
            table.add_column(field.width, allocator)?;
        }
        Ok(table)
    }

    /// Allocates dense columns for every read kept column and every result in counted mode, where
    /// [`Counted::scatter`](super::counted::Counted::scatter) permutes input rows by partition.
    pub fn new_counted(spec: &WindowSpec, batches: &Batches) -> KernelResult<Self> {
        let allocator = batches.allocator();
        let mut table = Self {
            rows: batches.rows(),
            columns: AcVec::new_in(allocator.clone()),
            memory: AcVec::new_in(allocator.clone()),
            scattered: AcVec::new_in(allocator.clone()),
        };
        for (at, kept) in spec.kept.iter().enumerate() {
            if kept.field.is_none() {
                continue;
            }
            let width = spec.layout.field(spec.field_of_kept(at)?)?.width;
            let column = table.add_column(width, allocator)?;
            table.scattered.push(Scattered { kept: at, column })?;
        }
        for call in 0..spec.calls.len() {
            let field = spec.layout.field(spec.field_of_result(call))?;
            table.add_column(field.width, allocator)?;
        }
        Ok(table)
    }

    pub fn scattered(&self) -> &[Scattered] {
        &self.scattered
    }

    /// Room for the values of a column.
    fn add_column(&mut self, width: usize, allocator: &QdbAllocator) -> KernelResult<Column> {
        let memory = Shared::new((self.rows * width).div_ceil(8), allocator)?;
        let column = Column { address: memory.address(), width };
        self.memory.push(UnsafeCell::new(memory))?;
        self.columns.push(column)?;
        Ok(column)
    }

    /// Number of independently freeable owned column allocations.
    pub fn column_count(&self) -> usize {
        self.memory.len()
    }

    /// Total bytes currently held across owned column allocations.
    pub fn allocated_bytes(&self) -> usize {
        // SAFETY: `memory` is not mutated concurrently with `allocated_bytes`.
        self.memory
            .iter()
            .map(|m| unsafe { (*m.get()).allocated_bytes() })
            .sum()
    }

    /// Frees owned column allocation `index` once no readers use this table.
    ///
    /// # Safety
    /// No reader reads the table, and no two threads free the same `index` concurrently.
    pub unsafe fn free_column(&self, index: usize) {
        if let Some(cell) = self.memory.get(index) {
            // SAFETY: caller guarantees exclusive access to this slot during teardown.
            unsafe { *cell.get() = Shared::empty(self.memory.allocator()) };
        }
    }

    /// The tasks that copy values together, or 0 if all are where the calls read them.
    pub fn copies(&self) -> usize {
        match self.scattered.is_empty() {
            true => 0,
            false => tasks_of(self.rows),
        }
    }

    /// Copies the values of the rows of a task.
    ///
    /// # Safety
    /// No other call has the task, and nobody reads the columns yet. The batches are those of
    /// the table.
    pub unsafe fn copy(&self, batches: &Batches, task: usize) -> KernelResult<()> {
        for &Scattered { kept, column: Column { address, width } } in self.scattered.iter() {
            for (placed, own) in batches.of(task_positions(task, self.rows)) {
                // SAFETY: the batch has a value for each of its rows, and the column has room
                // for all rows, those of the task for this call alone.
                unsafe {
                    let from = placed.batch.address(kept, width);
                    let from =
                        from.ok_or_else(|| KernelError::invalid("a batch without values"))?;
                    copy_nonoverlapping(
                        (from as *const u8).add(own.start * width),
                        (address as *mut u8).add((placed.first + own.start) * width),
                        own.len() * width,
                    );
                }
            }
        }
        Ok(())
    }

    fn column(&self, index: usize) -> KernelResult<&Column> {
        let column = self.columns.get(index);
        column.ok_or_else(|| KernelError::invalid("a window without the column"))
    }

    /// The cells of a column, by the number of a row.
    pub fn cells(&self, index: usize) -> KernelResult<Cells> {
        let Column { address, width } = *self.column(index)?;
        Ok(Cells::column(address, width))
    }

    /// Adds the values of a column of the rows `rows` to `batch`, as those of the type `ty`, and
    /// the errors that `failed` has of the field `field`.
    ///
    /// # Safety
    /// The values are written, and stay as long as the batch.
    pub unsafe fn read(
        &self,
        index: usize,
        rows: Range<usize>,
        (ty, symbols): (SqlType, u64),
        (failed, field): (&FailedCells, u32),
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        let Column { address, width } = *self.column(index)?;
        batch.compute(ty, symbols, |values, errors| {
            let first = address + (rows.start * width) as u64;
            // SAFETY: the column has the rows; the rest is forwarded to the caller.
            unsafe {
                values
                    .vector_mut()
                    .borrow(first as *const u8, rows.len(), false)
            };
            if failed.is_empty() {
                return Ok(());
            }
            for (at, row) in rows.enumerate() {
                if let Some(error) = failed.find(row as u64, field) {
                    // SAFETY: the data of an error lasts as long as the rows.
                    unsafe { errors.push(CellError { row: at as u32, ..*error }) }?;
                }
            }
            Ok(())
        })
    }

    /// Gathers values of column `index` at sorted positions `places` into `batch`, propagating
    /// any cell errors recorded in `failed` at those sorted positions.
    ///
    /// # Safety
    /// Every entry in `places` is `< self.rows`; the column values are written and stay live as
    /// long as `batch`.
    pub unsafe fn read_gathered(
        &self,
        index: usize,
        places: &[u32],
        (ty, symbols): (SqlType, u64),
        (failed, field): (&FailedCells, u32),
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        let Column { address, width } = *self.column(index)?;
        let rows = places.len();
        let is_far = self.rows * width > GATHER_FAR_BYTES;
        batch.compute(ty, symbols, |values, errors| {
            with_width!(width, V => {
                let out = values.dense::<V>(rows)?;
                let src = address as *const V;
                if is_far {
                    const PREFETCH: usize = 8;
                    for (i, dst) in out.iter_mut().enumerate() {
                        if let Some(&ahead) = places.get(i + PREFETCH) {
                            prefetch_read(src.wrapping_add(ahead as usize) as *const u8);
                        }
                        let pos = places[i] as usize;
                        // SAFETY: `pos < self.rows` and `address` holds `self.rows` values of `V`.
                        *dst = unsafe { src.add(pos).read_unaligned() };
                    }
                } else {
                    for (dst, &pos) in out.iter_mut().zip(places) {
                        // SAFETY: `pos < self.rows` and `address` holds `self.rows` values of `V`.
                        *dst = unsafe { src.add(pos as usize).read_unaligned() };
                    }
                }
            });
            if !failed.is_empty() {
                for (at, &pos) in places.iter().enumerate() {
                    if let Some(error) = failed.find(pos as u64, field) {
                        // SAFETY: the data of an error lasts as long as the rows.
                        unsafe { errors.push(CellError { row: at as u32, ..*error }) }?;
                    }
                }
            }
            Ok(())
        })
    }
}
