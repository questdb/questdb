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

//! Columns to rows and rows to columns.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::{CellError, CellErrors, Failures};
use crate::kernel::expr::input::{self, ColumnDesc};
use crate::kernel::expr::registry::Cx;
use crate::kernel::expr::services::Services;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{OwnedVector, Sel, Value, Vector};
use crate::kernel::expr::view::View;
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::row_store::layout::Field;
#[cfg(doc)]
use crate::kernel::row_store::layout::RowLayout;
use crate::kernel::simd::Tier;
use alloc_checked::claim::Claim;
use std::ops::Range;

/// One column of the current batch, dense: a value for each row, and the errors of
/// the cells that failed.
pub struct ColumnReader {
    ty: SqlType,
    is_null_only: bool,
    vector: OwnedVector,
    failures: Failures,
}

/// The type of the values of [`ColumnReader::of_nulls`]: a GEOHASH, 0 or NULL.
pub const NULL_FLAG: SqlType = SqlType::geohash(1);

impl Renew for ColumnReader {
    fn renew(&mut self, excess: &mut Excess) {
        self.vector.renew(excess);
        self.failures.renew(excess);
    }
}

impl ColumnReader {
    pub fn new(ty: SqlType, allocator: &QdbAllocator) -> KernelResult<Self> {
        let width = ty
            .vector_width()
            .ok_or_else(|| KernelError::invalid(format!("no column holds a {ty}")))?;
        Ok(Self {
            ty,
            is_null_only: false,
            vector: OwnedVector::new(width, allocator.clone()),
            failures: Failures::new(allocator.clone()),
        })
    }

    /// Reads values of `ty`, keeping compact 64-bit decimals when the column stores them compact.
    pub fn compactable(ty: SqlType, allocator: &QdbAllocator) -> KernelResult<Self> {
        let width = ty
            .vector_width()
            .ok_or_else(|| KernelError::invalid(format!("no column holds a {ty}")))?;
        Ok(Self {
            ty,
            is_null_only: false,
            vector: OwnedVector::compactable(width, allocator.clone()),
            failures: Failures::new(allocator.clone()),
        })
    }

    /// Reads which values are NULL, a [`NULL_FLAG`] for each, of columns of the type `ty`,
    /// whose values vary in size.
    pub fn of_nulls(ty: SqlType, allocator: &QdbAllocator) -> Self {
        Self {
            ty,
            is_null_only: true,
            vector: OwnedVector::new(1, allocator.clone()),
            failures: Failures::new(allocator.clone()),
        }
    }

    /// Reads `rows` rows of the column `column` of a batch, which `desc` describes, a value
    /// for each.
    ///
    /// # Safety
    /// As for [`input::load`], until the next read.
    pub unsafe fn read(
        &mut self,
        desc: &ColumnDesc,
        column: u32,
        rows: usize,
        tier: Tier,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.load(desc, column, rows, tier) }?;
        if self.vector.is_scalar() {
            self.vector.materialize(rows)?;
        }
        Ok(())
    }

    /// Reads a column as [`ColumnReader::read`] does, but one value for all rows of a
    /// constant.
    ///
    /// # Safety
    /// As for [`input::load`], until the next read.
    pub unsafe fn load(
        &mut self,
        desc: &ColumnDesc,
        column: u32,
        rows: usize,
        tier: Tier,
    ) -> KernelResult<()> {
        self.vector.begin();
        self.failures.clear();
        self.failures.begin_root(0)?;
        let mut cx = Cx {
            tier,
            rows,
            sel: Sel::All(rows),
            failures: &mut self.failures,
            ty: self.ty,
            imms: &[],
            services: Services::NONE,
            texts: None,
        };
        // SAFETY: forwarded to the caller, in both arms.
        unsafe {
            match self.is_null_only {
                true => {
                    let out = self.vector.with_room(rows.max(1))?;
                    input::load_nulls(desc, column, &mut cx, out)
                }
                false => input::load(desc, column, &mut cx, &mut self.vector),
            }
        }
    }

    /// Reads a `VARCHAR` [`layout::DICT`](crate::kernel::expr::input::layout::DICT) column with
    /// zero errors in a single pass, populating both dense [`View`]s in `self.vector` and dense
    /// `i32` codes in `codes_out`.
    ///
    /// # Safety
    /// As for [`ColumnReader::read`].
    pub(crate) unsafe fn read_dict_varchar_with_codes(
        &mut self,
        desc: &ColumnDesc,
        column: u32,
        rows: usize,
        codes_out: &mut crate::allocator::AcVec<i32>,
    ) -> KernelResult<(u64, u32)> {
        debug_assert_eq!(self.ty, SqlType::VARCHAR);
        debug_assert!(!self.is_null_only);
        self.vector.begin();
        self.failures.clear();
        self.failures.begin_root(0)?;
        let out = self.vector.with_room(rows.max(1))?;
        // SAFETY: forwarded to the caller.
        unsafe { input::read_dict_varchar_with_codes(desc, column, rows, out, codes_out) }
    }

    pub fn ty(&self) -> SqlType {
        self.ty
    }

    /// Re-targets this reader for a column of type `ty`, reusing its vector and failure buffers.
    pub fn set_type(&mut self, ty: SqlType) -> KernelResult<()> {
        if self.ty != ty || self.is_null_only {
            let width = ty
                .vector_width()
                .ok_or_else(|| KernelError::invalid(format!("no column holds a {ty}")))?;
            self.ty = ty;
            self.is_null_only = false;
            self.vector.reuse(width);
        }
        Ok(())
    }

    /// The values of the last read, one per row.
    pub fn vector(&self) -> &Vector {
        &self.vector
    }

    /// The same, to change in place.
    pub fn values_mut<T: Value>(&mut self) -> KernelResult<&mut [T]> {
        self.vector.own()?;
        // the values of a vector stay when its length does
        self.vector.dense(self.vector.rows())
    }

    /// The bytes of the texts of the last read.
    pub fn text_bytes(&self) -> KernelResult<usize> {
        if !self.ty.is_variable() {
            return Ok(0);
        }
        let texts: &[View] = self.vector.values()?;
        Ok(texts.iter().map(|text| text.size(self.ty)).sum())
    }

    /// The bytes of the reader's memory.
    pub fn size(&self) -> usize {
        self.vector.capacity() + self.vector.allocated()
    }

    /// Whether the values point at texts of the reader, which last until the next read, and not
    /// only at those of the batch.
    pub fn has_own_texts(&self) -> bool {
        self.vector.arena_bytes() > 0
    }

    /// The cells that failed, by row.
    pub fn errors(&self) -> &[CellError] {
        self.failures.records()
    }
}

/// Runs `$body` with `$T` as the plain type of a value of `$width` bytes.
macro_rules! with_value {
    ($width:expr, $T:ident => $body:expr) => {
        match $width {
            1 => {
                type $T = u8;
                $body
            }
            2 => {
                type $T = u16;
                $body
            }
            4 => {
                type $T = u32;
                $body
            }
            8 => {
                type $T = u64;
                $body
            }
            16 => {
                type $T = [u64; 2];
                $body
            }
            32 => {
                type $T = [u64; 4];
                $body
            }
            width => Err($crate::kernel::error::KernelError::invalid(format!(
                "no value is {width} bytes wide"
            ))),
        }
    };
}
pub(crate) use with_value;

/// Writes value `i` of `vector` as the value `field` of the row `rows[i]`.
///
/// # Safety
/// Each address is that of a row with the layout of `field` that no one else reads
/// or writes.
pub(crate) unsafe fn scatter(vector: &Vector, field: &Field, rows: &[u64]) -> KernelResult<()> {
    /// # Safety
    /// As for [`scatter`].
    unsafe fn each<T: Value>(values: &[T], offset: usize, rows: &[u64]) {
        for (value, &row) in values.iter().zip(rows) {
            // SAFETY: the value lies in the row (caller).
            unsafe { ((row as usize + offset) as *mut T).write_unaligned(*value) };
        }
    }
    with_value!(field.width, T => {
        // SAFETY: forwarded to the caller.
        unsafe { each::<T>(vector.values()?, field.offset, rows) };
        Ok(())
    })
}

/// Reads the value `field` of the rows `chunk` of `rows` into their places in `vector`,
/// which is dense over all of `rows`.
///
/// # Safety
/// Each address is that of a row with the layout of `field` that no one writes.
pub(crate) unsafe fn gather(
    field: &Field,
    rows: &[u64],
    chunk: Range<usize>,
    vector: &mut OwnedVector,
) -> KernelResult<()> {
    /// # Safety
    /// As for [`gather`].
    unsafe fn each<T: Value>(offset: usize, rows: &[u64], values: &mut [T]) {
        for (value, &row) in values.iter_mut().zip(rows) {
            // SAFETY: the value lies in the row (caller).
            *value = unsafe { ((row as usize + offset) as *const T).read_unaligned() };
        }
    }
    with_value!(field.width, T => {
        let values = vector.dense(rows.len())?.get_mut(chunk.clone());
        let rows = rows.get(chunk).unwrap_or_default();
        // SAFETY: forwarded to the caller.
        unsafe { each::<T>(field.offset, rows, values.unwrap_or_default()) };
        Ok(())
    })
}

/// The error of a value of a row.
#[derive(Copy, Clone, Debug)]
pub struct Failed {
    /// The address of the row.
    pub row: u64,
    /// The index of the value in the [`RowLayout`].
    pub field: u32,
    /// The error, whose data lasts as long as the rows.
    pub error: CellError,
}

impl Claim for Failed {}

/// The values of a table's rows that failed. Most tables have none. Where all of a column do, they
/// do for one reason, so neighbours with the same error share it.
pub struct FailedCells {
    cells: AcVec<FailedCell>,
    errors: AcVec<CellError>,
}

/// A [`Failed`] with the place of its error.
#[derive(Copy, Clone)]
struct FailedCell {
    row: u64,
    field: u32,
    error: u32,
}

impl Claim for FailedCell {}

impl Renew for FailedCells {
    fn renew(&mut self, excess: &mut Excess) {
        let Self { cells, errors } = self;
        renew_all(&mut [cells, errors], excess);
    }
}

impl FailedCells {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            cells: AcVec::new_in(allocator.clone()),
            errors: AcVec::new_in(allocator.clone()),
        }
    }

    pub fn allocator(&self) -> &QdbAllocator {
        self.cells.allocator()
    }

    pub fn is_empty(&self) -> bool {
        self.cells.is_empty()
    }

    pub fn clear(&mut self) {
        self.cells.clear();
        self.errors.clear();
    }

    pub fn push(&mut self, cell: Failed) -> KernelResult<()> {
        let Failed { row, field, error } = cell;
        if self.errors.last() != Some(&error) {
            self.errors.push(error)?;
        }
        let error = self.errors.len() as u32 - 1;
        Ok(self.cells.push(FailedCell { row, field, error })?)
    }

    /// Copies `error` into `errors` and records `(row, field)` in `self`.
    ///
    /// # Safety
    /// The data of `error` is readable.
    #[cold]
    pub unsafe fn keep(
        &mut self,
        errors: &mut CellErrors,
        row: u64,
        field: u32,
        error: CellError,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        let error = unsafe { keep_error(errors, error) }?;
        self.push(Failed { row, field, error })
    }

    pub fn append(&mut self, other: &Self) -> KernelResult<()> {
        let first = self.errors.len() as u32;
        self.errors.extend(other.errors.iter().copied())?;
        let cells = other.cells.iter();
        Ok(self
            .cells
            .extend(cells.map(|cell| FailedCell { error: first + cell.error, ..*cell }))?)
    }

    pub fn errors_mut(&mut self) -> impl Iterator<Item = &mut CellError> {
        self.errors.iter_mut()
    }

    /// Orders the cells, after the last of them and before [`FailedCells::find`].
    pub fn sort(&mut self) {
        self.cells
            .sort_unstable_by_key(|cell| (cell.row, cell.field));
    }

    /// Gives each row between `from` and `to` the address `place` tells, which lies between
    /// them too, or behind them and before the next row with a cell. The cells are sorted,
    /// and stay so.
    pub fn move_rows(&mut self, from: u64, to: u64, place: impl Fn(u64) -> u64) {
        let first = self.cells.partition_point(|cell| cell.row < from);
        let end = self.cells.partition_point(|cell| cell.row < to);
        let moved = self.cells.get_mut(first..end).unwrap_or_default();
        moved.iter_mut().for_each(|cell| cell.row = place(cell.row));
        moved.sort_unstable_by_key(|cell| (cell.row, cell.field));
    }

    /// Gives each row the number or the address that `place` tells, in any order, and drops
    /// the cells of a row without one.
    pub fn renumber(&mut self, place: impl Fn(u64) -> Option<u64>) -> KernelResult<()> {
        // the errors of the cells that go take their memory along
        let mut kept = Self::new(self.allocator());
        for cell in self.iter() {
            if let Some(row) = place(cell.row) {
                kept.push(Failed { row, ..cell })?;
            }
        }
        *self = kept;
        Ok(())
    }

    /// The cells of `rows`, each of which has an address, which they then go by, and the name
    /// that they go by here. The cells are sorted.
    pub fn renamed(&self, rows: impl Iterator<Item = (u64, u64)>) -> KernelResult<Self> {
        let mut cells = Self::new(self.allocator());
        for (row, name) in rows {
            for cell in self.of_row(name) {
                cells.push(Failed { row, ..cell })?;
            }
        }
        Ok(cells)
    }

    /// The error of the value `field` of the row at `row`.
    pub fn find(&self, row: u64, field: u32) -> Option<&CellError> {
        let at = self
            .cells
            .binary_search_by_key(&(row, field), |cell| (cell.row, cell.field));
        self.errors.get(self.cells.get(at.ok()?)?.error as usize)
    }

    /// The failed values of the row at `row`.
    pub fn of_row(&self, row: u64) -> impl Iterator<Item = Failed> + '_ {
        let from = self.cells.partition_point(|cell| cell.row < row);
        let cells = self.cells.get(from..).unwrap_or_default().iter();
        self.failed(cells.take_while(move |cell| cell.row == row))
    }

    /// The failed values of the rows `rows`, in their order.
    pub fn of_rows(&self, rows: Range<u64>) -> impl Iterator<Item = Failed> + '_ {
        let from = self.cells.partition_point(|cell| cell.row < rows.start);
        let to = self.cells.partition_point(|cell| cell.row < rows.end);
        self.failed(self.cells.get(from..to).unwrap_or_default().iter())
    }

    /// All failed values, in the order in which they came.
    pub fn iter(&self) -> impl Iterator<Item = Failed> + '_ {
        self.failed(self.cells.iter())
    }

    fn failed<'a>(
        &'a self,
        cells: impl Iterator<Item = &'a FailedCell> + 'a,
    ) -> impl Iterator<Item = Failed> + 'a {
        cells.map(|&FailedCell { row, field, error }| Failed {
            row,
            field,
            error: self.errors[error as usize],
        })
    }
}

/// Copies `error` into `errors` and returns the copy whose data lasts as long as `errors` lives.
///
/// # Safety
/// The data of `error` is readable.
#[cold]
pub unsafe fn keep_error(errors: &mut CellErrors, error: CellError) -> KernelResult<CellError> {
    // SAFETY: forwarded to the caller.
    unsafe { errors.push(error) }?;
    Ok(errors.records().last().copied().unwrap_or(error))
}

impl ColumnReader {
    /// Copies the texts of the column into `arena`, where they outlast the batch.
    ///
    /// # Safety
    /// The batch of the last read is still there.
    pub unsafe fn keep_texts(&mut self, arena: &mut Arena) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.replace_texts(|_| View::NULL, arena) }.map(|_| ())
    }

    /// Copies the texts of the column over those that `old` tells for its rows, and into
    /// `arena` where they do not fit. Returns the bytes of the old ones that this leaves unused.
    ///
    /// # Safety
    /// The batch of the last read is still there. The old texts lie in `arena`, and nothing
    /// else points at them.
    pub unsafe fn replace_texts(
        &mut self,
        old: impl Fn(usize) -> View,
        arena: &mut Arena,
    ) -> KernelResult<usize> {
        let rows = self.vector.rows();
        self.vector.own()?;
        let (views, _) = self.vector.views(rows)?;
        let mut garbage = 0;
        for (row, view) in views.iter_mut().enumerate() {
            let old = old(row);
            // SAFETY: forwarded to the caller.
            *view = unsafe { view.copy_over(self.ty, old, arena) }?;
            garbage += view.garbage_over(self.ty, old);
        }
        Ok(garbage)
    }
}
