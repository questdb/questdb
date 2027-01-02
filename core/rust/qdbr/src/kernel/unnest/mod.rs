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

//! UNNEST: the rows of an input with the elements of their lists, a row for each element.
//!
//! A row has several lists: arrays, and JSON arrays, whose elements have a column for each field.
//! It goes out once for each element of the longest one, and a shorter one is NULL behind its
//! last element. A row without an element goes out never.
//!
//! The operator reads the lengths of the arrays of a batch at once, and writes its output column
//! by column: it first cuts the rows into [`Piece`]s, up to a batch of output, and each list then
//! copies its elements piece after piece. A document is parsed when its row is next, and once: the
//! parser returns all fields of all its elements, see [`json`]. The columns of the input map
//! their rows, so none of their values moves.
//!
//! What it must do per output row is to write the row number, 4 bytes, and the element, 8 for a
//! DOUBLE, which it copies by the run.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::array::{derive, to_int, Array, Extent};
use crate::kernel::expr::errors::{CellError, Fault};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::view::View;
use crate::kernel::lists::{renew_swapped, room_for, Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::{ColumnReader, RowBatch};
use crate::kernel::simd::Tier;
use crate::kernel::BATCH_ROWS;
use alloc_checked::claim::Claim;
use json::Elements;
use std::simd::Simd;

#[cfg(feature = "jni-exports")]
pub mod ffi;
mod json;
#[cfg(test)]
mod tests;

/// The bytes for documents that a driver may keep whatever the memory limit of the query is, and
/// the part of the limit that it may keep.
const KEPT_BYTES: usize = 1 << 16;
const LIMIT_PER_KEPT: usize = 256;

/// The bytes of documents after which a cut ends: a few milliseconds of work, so that a query
/// which was cancelled ends soon.
const CUT_BYTES: usize = 4 << 20;

/// The rows that one store writes of a piece, see [`repeat`].
const LANES: usize = 16;

/// A list of the rows of the input: the column that has it, and its elements.
#[derive(Copy, Clone)]
pub enum ListSpec<'a> {
    /// The elements of an array of one dimension, or its arrays of one dimension less.
    Array { column: u32, ty: SqlType },
    /// The values of `fields` of the objects of an array, a VARCHAR, or its elements when there is
    /// one field and they are no objects. A text of more than `max_size` bytes is an error.
    Json {
        column: u32,
        fields: &'a [Field<'a>],
        max_size: usize,
    },
}

/// A field of the elements of a JSON array.
#[derive(Copy, Clone)]
pub struct Field<'a> {
    pub name: &'a [u8],
    pub ty: SqlType,
}

struct List {
    column: u32,
    values: ColumnReader,
    /// None for an array.
    json: Option<Elements>,
}

/// Elements of a row that lie behind each other in the output.
#[derive(Copy, Clone)]
struct Piece {
    /// Of the input.
    row: usize,
    /// The first element, and how many there are.
    first: usize,
    count: usize,
    /// The row of the output with the first element.
    at: usize,
}

impl Claim for Piece {}

/// The operator of one driver.
pub struct Unnest {
    /// The columns of the input that the output has: the first ones.
    passed: usize,
    lists: AcVec<List>,
    /// Whether the output has the number of each element, from 1 on.
    has_ordinality: bool,
    tier: Tier,
    /// The `passed` columns of the batch.
    input: AcVec<ColumnDesc>,
    /// The longest array of each row.
    lengths: AcVec<u32>,
    /// The rows of the batch.
    rows: usize,
    /// The next row, which the output has up to `element`, and the end of those to read.
    row: usize,
    end: usize,
    element: usize,
    /// The elements of the next row, once the output has one of them.
    length: usize,
    /// The error of a row that has no list, and whether it is one before `row`.
    failure: Option<CellError>,
    is_failure_first: bool,
    pieces: AcVec<Piece>,
    /// The rows of the pieces.
    picked: AcVec<u32>,
}

impl Unnest {
    pub fn new(
        passed: usize,
        lists: &[ListSpec],
        has_ordinality: bool,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut own = AcVec::with_capacity_in(lists.len(), allocator.clone())?;
        for list in lists {
            own.push(match *list {
                ListSpec::Array { column, ty } => {
                    if ty.tag() != tag::ARRAY || ty.array_dims() == 0 {
                        return Err(KernelError::invalid(format!("no elements of a {ty}")));
                    }
                    let values = ColumnReader::new(ty, allocator)?;
                    List { column, values, json: None }
                }
                ListSpec::Json { column, fields, max_size } => List {
                    column,
                    values: ColumnReader::new(SqlType::VARCHAR, allocator)?,
                    json: Some(Elements::new(fields, max_size, allocator)?),
                },
            })?;
        }
        Ok(Self {
            passed,
            lists: own,
            has_ordinality,
            tier: Tier::detect(),
            input: AcVec::new_in(allocator.clone()),
            lengths: AcVec::new_in(allocator.clone()),
            rows: 0,
            row: 0,
            end: 0,
            element: 0,
            length: 0,
            failure: None,
            is_failure_first: false,
            pieces: AcVec::new_in(allocator.clone()),
            picked: AcVec::new_in(allocator.clone()),
        })
    }

    /// Begins the batch of `rows` rows with `columns`, once the output of the last one is out. A
    /// list may have failed. The rows up to the first one with such a list go out then, and its
    /// error follows. With `is_from_tail`, for a reader of the last rows, the error of the last
    /// one comes first, and the rows behind it follow.
    ///
    /// # Safety
    /// As for [`load`](crate::kernel::expr::input::load), and the columns stay as they are until
    /// the next batch begins.
    pub unsafe fn begin(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
        is_from_tail: bool,
    ) -> KernelResult<()> {
        (self.rows, self.row, self.end, self.element, self.length) = (0, 0, 0, 0, 0);
        (self.failure, self.is_failure_first) = (None, false);
        let missing = || KernelError::invalid("no such column");
        self.input.clear();
        self.input
            .extend_from_slice(columns.get(..self.passed).ok_or_else(missing)?)?;
        let mut failure = None;
        for list in self.lists.iter_mut() {
            let desc = columns.get(list.column as usize).ok_or_else(missing)?;
            // SAFETY: forwarded to the caller.
            unsafe { list.values.load(desc, list.column, rows, self.tier) }?;
            let errors = list.values.errors();
            let error = if is_from_tail {
                errors.last()
            } else {
                errors.first()
            };
            let is_next = |error: &&CellError| {
                failure.is_none_or(|next: CellError| {
                    if is_from_tail {
                        error.row > next.row
                    } else {
                        error.row < next.row
                    }
                })
            };
            if let Some(&error) = error.filter(is_next) {
                failure = Some(error);
            }
        }
        let (row, end) = match failure {
            Some(failure) if is_from_tail => (failure.row as usize + 1, rows),
            Some(failure) => (0, failure.row as usize),
            None => (0, rows),
        };
        self.measure(rows, row, end)?;
        self.rows = rows;
        self.row = row;
        self.end = end;
        self.failure = failure;
        self.is_failure_first = is_from_tail && failure.is_some();
        Ok(())
    }

    /// Reads the lengths of the arrays.
    fn measure(&mut self, rows: usize, first: usize, end: usize) -> KernelResult<()> {
        let lengths = room_for(end, &mut self.lengths)?;
        lengths.fill(0);
        for list in self.lists.iter().filter(|list| list.json.is_none()) {
            let (views, ty) = (list.values.vector(), list.values.ty());
            let views = views.per_row::<View>(rows)?;
            for (row, longest) in lengths.iter_mut().enumerate().skip(first) {
                // SAFETY: the caller of `begin` keeps the values.
                let array = unsafe { Array::read(views.at(row), ty) }?;
                // Match Java LEGACY `ArrayUnnestSource.init()`: an array with any zero-length
                // dimension (e.g., shape `[N, 0]`) has `is_empty() == true` and yields 0 rows.
                let length = array.filter(|array| !array.is_empty());
                let length = length.map_or(0, |array| array.length(0));
                *longest = length.max(*longest as usize) as u32;
            }
        }
        Ok(())
    }

    /// Forgets the batch for the next execution, and frees memory while there is `excess`. That for
    /// documents goes, as it is charged to the execution.
    pub fn renew(&mut self, excess: &mut Excess) {
        (self.rows, self.row, self.end, self.element) = (0, 0, 0, 0);
        (self.failure, self.is_failure_first) = (None, false);
        self.input.renew(excess);
        self.lengths.renew(excess);
        self.pieces.renew(excess);
        // the batches of the output take the list, and give one back for it
        renew_swapped(&mut self.picked, self.lists.allocator(), excess);
        for list in self.lists.iter_mut() {
            list.values.renew(excess);
            list.json.iter_mut().for_each(Elements::free);
        }
    }

    /// Frees the memory for documents, if it is much, for others between two calls, and returns
    /// whether it did. A row that is not all out needs the memory: it stays unless `is_forced`, and
    /// else the next call parses the documents again.
    pub fn free_documents(&mut self, is_forced: bool) -> bool {
        let is_free = is_forced || self.element == 0;
        let mut large = self.documents().filter(|json| json.bytes() > KEPT_BYTES);
        if !is_free {
            return large.next().is_none();
        }
        large.for_each(Elements::free);
        true
    }

    fn documents(&mut self) -> impl Iterator<Item = &mut Elements> {
        self.lists.iter_mut().filter_map(|list| list.json.as_mut())
    }

    /// Writes the next rows of the output to `batch`, at most `limit` of them, or none of rows that
    /// lack an element. A call that fails for want of memory leaves the operator as it was, and can
    /// be made again.
    pub fn next(&mut self, batch: &mut RowBatch, limit: usize) -> KernelResult<Progress> {
        let place = (self.row, self.element, self.length);
        let failure = (self.failure, self.is_failure_first);
        let done = self.write_next(batch, limit);
        if done.is_err() {
            (self.row, self.element, self.length) = place;
            (self.failure, self.is_failure_first) = failure;
            self.documents().for_each(Elements::forget);
        } else if self.element == 0 {
            // the next documents do not need much of a small limit until they are there
            if let Some(limit) = self.lists.allocator().query_limit() {
                let kept = KEPT_BYTES.max(limit / LIMIT_PER_KEPT);
                let large = self.documents().filter(|json| json.bytes() > kept);
                large.for_each(Elements::free);
            }
        }
        done
    }

    fn write_next(&mut self, batch: &mut RowBatch, limit: usize) -> KernelResult<Progress> {
        batch.clear();
        let rows = if self.is_failure_first {
            0
        } else {
            self.cut(limit.clamp(1, BATCH_ROWS))?
        };
        let is_next = rows == 0 && (self.is_failure_first || self.row == self.end);
        if let Some(failure) = self.failure.take_if(|_| is_next) {
            self.is_failure_first = false;
            batch.end(0, Some(&failure))?;
            return Ok(Progress::Failed);
        }
        if rows > 0 {
            self.write(batch, rows)?;
        }
        batch.end(rows, None)?;
        Ok(if self.row < self.end || self.failure.is_some() {
            Progress::HasOutput
        } else {
            Progress::NeedsInput
        })
    }

    /// Cuts the next rows into pieces, up to `limit` rows of output or [`CUT_BYTES`] of documents,
    /// and returns the number of the rows.
    fn cut(&mut self, limit: usize) -> KernelResult<usize> {
        self.pieces.clear();
        let is_continued = self.element > 0;
        for list in self.lists.iter_mut() {
            let Some(json) = &mut list.json else {
                continue;
            };
            if !json.begin(self.row, is_continued)? && is_continued {
                let texts = list.values.vector().per_row::<View>(self.rows)?;
                // SAFETY: the caller of `begin` keeps the values.
                unsafe { json.read(texts.at(self.row)) }?;
            }
        }
        let (mut rows, mut bytes) = (0, 0);
        while self.row < self.end && rows < limit && bytes < CUT_BYTES {
            if self.element == 0 {
                self.length = self
                    .lengths
                    .get(self.row)
                    .map_or(0, |&length| length as usize);
                for list in self.lists.iter_mut() {
                    if let Some(json) = &mut list.json {
                        let texts = list.values.vector().per_row::<View>(self.rows)?;
                        let text = texts.at(self.row);
                        // SAFETY: the caller of `begin` keeps the values.
                        let length = unsafe { json.read(text) }?;
                        self.length = self.length.max(length);
                        bytes += if text.is_null() { 0 } else { text.len() };
                    }
                }
            }
            let count = (self.length - self.element).min(limit - rows);
            if count > 0 {
                self.pieces.push(Piece {
                    row: self.row,
                    first: self.element,
                    count,
                    at: rows,
                })?;
                let picked = room_for(rows + count + LANES, &mut self.picked)?;
                repeat(
                    self.row as u32,
                    count,
                    picked.get_mut(rows..).unwrap_or_default(),
                );
            }
            rows += count;
            self.element += count;
            if self.element == self.length {
                self.row += 1;
                self.element = 0;
            }
        }
        Ok(rows)
    }

    /// Writes the pieces, which have `rows` rows, to `batch`.
    fn write(&mut self, batch: &mut RowBatch, rows: usize) -> KernelResult<()> {
        if !self.input.is_empty() {
            batch.take_rows(&mut self.picked, rows)?;
            for column in self.input.iter() {
                // SAFETY: the pieces have rows of the batch, whose columns the caller of
                // `begin` keeps.
                unsafe { batch.select(column) }?;
            }
        }
        for list in self.lists.iter_mut() {
            match &mut list.json {
                Some(json) => json.write(&self.pieces, rows, batch)?,
                None => write_arrays(&list.values, self.rows, &self.pieces, rows, batch)?,
            }
        }
        if self.has_ordinality {
            batch.compute(SqlType::LONG, 0, |vector, _| {
                let numbers = vector.dense::<i64>(rows)?;
                for piece in self.pieces.iter() {
                    let numbers = numbers.get_mut(piece.at..piece.at + piece.count);
                    let numbers = numbers.unwrap_or_default().iter_mut();
                    for (number, element) in numbers.zip(piece.first as i64 + 1..) {
                        *number = element;
                    }
                }
                Ok(())
            })?;
        }
        Ok(())
    }
}

/// Writes `row` to the first `count` of `rows`, and to as many behind them as fill the last store.
#[inline(always)]
fn repeat(row: u32, count: usize, rows: &mut [u32]) {
    let stores = rows.as_chunks_mut::<LANES>().0.iter_mut();
    for store in stores.take(count.div_ceil(LANES)) {
        *store = Simd::splat(row).to_array();
    }
}

/// Adds the column of the elements of `values`, one array for each of `input_rows` rows, which
/// the `pieces` name, `rows` in all.
fn write_arrays(
    values: &ColumnReader,
    input_rows: usize,
    pieces: &[Piece],
    rows: usize,
    batch: &mut RowBatch,
) -> KernelResult<()> {
    let ty = values.ty();
    let views = values.vector().per_row::<View>(input_rows)?;
    let array_of = |piece: &Piece| {
        // SAFETY: the caller of `Unnest::begin` keeps the values.
        let array = unsafe { Array::read(views.at(piece.row), ty) }?;
        // Match Java LEGACY `ArrayUnnestSource.init()`: arrays with any zero-length dimension
        // (e.g., `[N, 0]`) are empty and pad with NULL when zipped with a longer list.
        Ok::<_, KernelError>(array.filter(|array| !array.is_empty()))
    };
    if ty.array_dims() > 1 {
        let ty = ty.with_array_dims(ty.array_dims() - 1);
        return batch.compute(ty, 0, |vector, _| {
            let (views, arena) = vector.views(rows)?;
            for piece in pieces {
                let array = array_of(piece)?;
                let length = array.map_or(0, |array| array.length(0));
                let views = views.get_mut(piece.at..piece.at + piece.count);
                for (view, element) in views.unwrap_or_default().iter_mut().zip(piece.first..) {
                    *view = match &array {
                        Some(array) if element < length => part(array, element, ty, arena)?,
                        _ => View::NULL,
                    };
                }
            }
            Ok(())
        });
    }
    batch.compute(SqlType::DOUBLE, 0, |vector, _| {
        let doubles = vector.dense::<f64>(rows)?;
        for piece in pieces {
            let doubles = doubles.get_mut(piece.at..piece.at + piece.count);
            let doubles = doubles.unwrap_or_default();
            let mut count = 0;
            if let Some(array) = array_of(piece)?.filter(|array| piece.first < array.length(0)) {
                let stride = array.stride(0);
                count = (array.length(0) - piece.first).min(piece.count);
                array
                    .run(piece.first * stride, stride, count)?
                    .copy_to(doubles);
            }
            let missing = doubles.get_mut(count..).unwrap_or_default();
            missing.fill(f64::from_bits(nulls::DOUBLE_BITS));
        }
        Ok(())
    })
}

/// The array of type `ty` at the place `element` of the first dimension of `array`.
fn part(array: &Array, element: usize, ty: SqlType, arena: &mut Arena) -> KernelResult<View> {
    let from = array.elements_from(element * array.stride(0))?;
    let part = derive(arena, ty, |lengths, strides| {
        for (dim, (length, stride)) in lengths.iter_mut().zip(strides).enumerate() {
            *length = to_int(array.length(dim + 1));
            *stride = to_int(array.stride(dim + 1));
        }
        let is_contiguous = array.contiguous().is_some();
        Ok(Some(Extent { elements: from, is_contiguous }))
    });
    part.map_err(|fault| match fault {
        Fault::Kernel(error) => error,
        Fault::Value(_) => KernelError::invalid("a part of an array failed"),
    })
}
