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

//! The rows of an input that a join by time still needs once their batch is gone, by number.
//!
//! The rows of a batch go behind the others, each with its time. Now and then the join drops
//! those that it no longer needs, such as every row of a key but the last one, and the rest
//! get the numbers from 0 on. [`KeptRows::forget`] waits until few of the rows are needed, so
//! that a row moves about once. A caller that knows which rows it no longer needs writes others
//! in their places, see [`KeptRows::put`], and no row moves. Most of these it needs for a short
//! time only, so their texts lie apart until it tells which ones stay.

use crate::allocator::{take_last_alloc_error, AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::view::View;
use crate::kernel::lists::{renew_all, room_for, Excess, Renew};
use crate::kernel::row_store::{
    keep_error, Block, Failed, FailedCells, HoldsTexts, LeftTexts, RowArray, RowBatch, RowLayout,
    RowWriter, SharedTexts,
};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::BATCH_ROWS;
use std::hint::select_unpredictable;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::SimdUint;
use std::simd::{u32x8, u64x8, Select};
use std::slice;

/// The rows that go at least when some do, unless the texts of all rows take
/// [`MIN_FORGOTTEN_TEXTS`] bytes.
const MIN_FORGOTTEN: usize = if cfg!(test) { 8 } else { 2 * BATCH_ROWS };
const MIN_FORGOTTEN_TEXTS: usize = 1 << 20;

/// The number of the row whose values are all NULL.
pub const NO_ROW: u32 = u32::MAX;

pub struct KeptRows {
    layout: RowLayout,
    /// The column of a batch that each value comes from.
    columns: AcVec<u32>,
    /// The values that [`KeptRows::gather`] returns: 0, 1 and so on.
    fields: AcVec<u32>,
    writer: RowWriter,
    rows: RowArray,
    times: AcVec<i64>,
    /// The row of [`NO_ROW`].
    null_row: Block,
    /// Lazily created on the first non-lasting variable-size write.
    texts: Option<SharedTexts>,
    /// The texts of the rows of [`KeptRows::put`] until [`KeptRows::keep_texts`].
    new_texts: Option<SharedTexts>,
    /// Whether no row has its texts in `new_texts` any more. The next one forgets them.
    are_texts_kept: bool,
    /// The memory of texts that an output still held when the rows had others.
    left_texts: LeftTexts,
    /// The dictionary of each column, 0 for one that is no SYMBOL.
    symbols: AcVec<u64>,
    failed: FailedCells,
    /// Holds the data of `failed`.
    errors: CellErrors,
    /// The addresses of the rows of the last batch.
    addresses: AcVec<u64>,
    /// Distinct rows before `from` that stay when [`KeptRows::forget`] compacts, and their
    /// lookup map when many rows stay.
    kept_rows: AcVec<u32>,
    places: AcVec<u32>,
    tier: Tier,
}

impl Renew for KeptRows {
    fn renew(&mut self, excess: &mut Excess) {
        let Self {
            layout: _,
            columns: _,
            fields: _,
            writer,
            rows,
            times,
            null_row: _,
            texts,
            new_texts,
            are_texts_kept,
            left_texts,
            symbols,
            failed,
            errors,
            addresses,
            kept_rows,
            places,
            tier: _,
        } = self;
        *are_texts_kept = true;
        symbols.fill(0);
        writer.renew(excess);
        renew_all(&mut [texts, new_texts, left_texts, failed, errors], excess);
        renew_all(&mut [rows, times, addresses, kept_rows, places], excess);
    }
}

impl KeptRows {
    /// The rows have a value for each of `output`, a column of the batches and its type, and
    /// one for each other column of `hidden`, which [`KeptRows::gather`] leaves out.
    pub fn new(
        output: &[(u32, SqlType)],
        hidden: &[(u32, SqlType)],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let count = output.len() + hidden.len();
        let mut columns = AcVec::with_capacity_in(count, allocator.clone())?;
        let mut stack_values = [(SqlType::INT, None); 16];
        let layout = if count <= stack_values.len() {
            let mut len = 0;
            for (at, &(column, ty)) in output.iter().chain(hidden).enumerate() {
                if at >= output.len() && columns.contains(&column) {
                    continue;
                }
                columns.push(column)?;
                stack_values[len] = (ty, None);
                len += 1;
            }
            RowLayout::new(0, stack_values.into_iter().take(len), allocator)?
        } else {
            let mut values = AcVec::with_capacity_in(count, allocator.clone())?;
            for (at, &(column, ty)) in output.iter().chain(hidden).enumerate() {
                if at >= output.len() && columns.contains(&column) {
                    continue;
                }
                columns.push(column)?;
                values.push((ty, None))?;
            }
            RowLayout::new(0, values.iter().copied(), allocator)?
        };
        let writer = RowWriter::new(&layout, allocator)?;
        let null_row = Block::new(layout.stride(), allocator)?;
        // SAFETY: the block has that many bytes, and nobody else knows it.
        layout
            .write_nulls(unsafe { slice::from_raw_parts_mut(null_row.ptr(), layout.stride()) })?;
        let mut symbols = AcVec::with_capacity_in(count, allocator.clone())?;
        symbols.resize(columns.len(), 0)?;
        let mut fields = AcVec::with_capacity_in(output.len(), allocator.clone())?;
        fields.extend(0..output.len() as u32)?;
        Ok(Self {
            columns,
            fields,
            writer,
            rows: RowArray::new(layout.stride(), allocator)?,
            layout,
            times: AcVec::new_in(allocator.clone()),
            null_row,
            texts: None,
            new_texts: None,
            left_texts: LeftTexts::new(allocator),
            are_texts_kept: false,
            symbols,
            failed: FailedCells::new(allocator),
            errors: CellErrors::new(allocator.clone()),
            addresses: AcVec::new_in(allocator.clone()),
            kept_rows: AcVec::new_in(allocator.clone()),
            places: AcVec::new_in(allocator.clone()),
            tier: Tier::detect(),
        })
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// The time of each row that [`KeptRows::push`] kept.
    #[inline(always)]
    pub fn times(&self) -> &[i64] {
        &self.times
    }

    /// Mutable access to the time of each row that [`KeptRows::push`] kept.
    #[inline(always)]
    pub fn times_mut(&mut self) -> &mut [i64] {
        &mut self.times
    }

    /// The dictionary address recorded for each column, or 0 for non-SYMBOL columns.
    #[inline(always)]
    pub fn symbols(&self) -> &[u64] {
        &self.symbols
    }

    /// The value of each row that comes from the column `column` of the batches, if any.
    pub fn field_of(&self, column: u32) -> Option<u32> {
        let place = self.columns.iter().position(|&own| own == column);
        place.map(|field| field as u32)
    }

    /// Keeps the first rows of a batch, at most [`BATCH_ROWS`], one for each of `times`. A
    /// byte of `lasting` that is not 0 promises that the texts of its column last as long as
    /// the rows. Rolls back `rows`, `times`, and `failed` cleanly on error so partial writes
    /// never leave torn state.
    ///
    /// # Safety
    /// As for [`ColumnReader::read`]. The dictionaries last as long as the rows.
    pub unsafe fn push(
        &mut self,
        columns: &[ColumnDesc],
        times: impl ExactSizeIterator<Item = i64>,
        lasting: &[u8],
    ) -> KernelResult<()> {
        let (first, rows) = (self.len(), times.len());
        let was_failed_empty = self.failed.is_empty();
        let res = (|| {
            let len = first + rows;
            if len > self.times.capacity() && self.times.allocator().query_limit().is_none() {
                let target = len.max(self.times.capacity().saturating_mul(2));
                self.times
                    .reserve(target.saturating_sub(self.times.len()))?;
            }
            self.times.extend(times)?;
            self.add(rows)?;
            let addresses = room_for(rows, &mut self.addresses)?;
            for (at, address) in addresses.iter_mut().enumerate() {
                *address = self.rows.row(first + at);
            }
            // SAFETY: forwarded to the caller.
            unsafe { self.write(rows, |column| column_of(columns, column), lasting, false) }
        })();
        if res.is_err() {
            self.times.truncate(first);
            self.rows.truncate(first);
            if was_failed_empty {
                self.failed.clear();
                self.errors.clear();
            } else {
                self.rollback_failed_at(first);
            }
        }
        res
    }

    /// Truncates the tail back to `len` rows, preserving sorted `failed` metadata.
    #[cfg(test)]
    pub fn truncate_tail(&mut self, len: usize) {
        if len >= self.rows.len() && len >= self.times.len() {
            return;
        }
        self.times.truncate(len);
        self.rows.truncate(len);
        self.rollback_failed_at(len);
    }

    fn rollback_failed_at(&mut self, len: usize) {
        if self.failed.is_empty() || self.layout.stride() == 0 {
            return;
        }
        if len == 0 {
            self.failed.clear();
            self.errors.clear();
            return;
        }
        self.failed.sort();
        self.failed.truncate_from(self.rows.row(len));
        if self.failed.is_empty() {
            self.errors.clear();
        }
    }

    /// Writes the rows `rows` of a batch to the rows `places`, in the place of others that
    /// [`KeptRows::keep_errors`] dropped, and without their times. The store has at least `len` rows
    /// from then on. `selected` takes the columns. The texts stay until [`KeptRows::keep_texts`].
    ///
    /// # Safety
    /// As for [`KeptRows::push`], and the batch has the rows.
    pub unsafe fn put(
        &mut self,
        columns: &[ColumnDesc],
        rows: &[u32],
        selected: &mut Option<Box<RowBatch, QdbAllocator>>,
        (places, len): (&[u32], usize),
        lasting: &[u8],
    ) -> KernelResult<()> {
        if len > self.len() {
            self.add(len - self.len())?;
        }
        if self.are_texts_kept {
            if let Some(new_texts) = &mut self.new_texts {
                new_texts.clear(&mut self.left_texts)?;
            }
            self.are_texts_kept = false;
        }
        let addresses = room_for(rows.len(), &mut self.addresses)?;
        self.rows.address_all(self.tier, places, addresses);
        if rows.is_empty() {
            return Ok(());
        }
        let max_row = rows.iter().copied().max().unwrap_or(0) as usize;
        let mut has_selected = false;
        let mut has_errors = false;
        let allocator = self.columns.allocator().clone();
        let addresses = self.addresses.get(..rows.len()).unwrap_or_default();
        for (at, &column) in self.columns.iter().enumerate() {
            let desc = column_of(columns, column)?;
            let field = self.layout.field(at)?;
            if let Some((src, step_bytes)) = dense_fixed_src(&desc, field.ty, field.width, max_row)
            {
                if field.ty == SqlType::SYMBOL && desc.symbols != 0 {
                    self.symbols[at] = desc.symbols;
                }
                // SAFETY: `dense_fixed_src` validated bounds, alignment, layout, and width,
                // and `addresses` holds the freshly allocated row slots for `places`.
                unsafe {
                    scatter_indexed(src, step_bytes, field.width, field.offset, rows, addresses);
                }
                continue;
            }
            let batch = match selected {
                Some(batch) => &mut **batch,
                None => &mut **selected.insert(Box::try_new_in(
                    RowBatch::new(&allocator),
                    allocator.clone(),
                )?),
            };
            if !has_selected {
                batch.clear();
                // SAFETY: forwarded to the caller, and `rows` outlives the loop.
                unsafe { batch.borrow_rows(rows) };
                has_selected = true;
            }
            // SAFETY: forwarded to the caller, here and below.
            unsafe { batch.select(&desc) }?;
            let sel_desc = column_of(batch.columns(), batch.columns().len() as u32 - 1)?;
            if field.ty == SqlType::SYMBOL && sel_desc.symbols != 0 {
                self.symbols[at] = sel_desc.symbols;
            }
            let is_lasting = lasting.get(column as usize).is_some_and(|&byte| byte != 0);
            let new_texts = &mut self.new_texts;
            let (_, column_errors) = unsafe {
                self.writer.write_column(
                    &sel_desc,
                    at as u32,
                    at as u32,
                    field,
                    addresses,
                    is_lasting,
                    || {
                        let texts = match new_texts {
                            Some(texts) => texts,
                            None => new_texts.insert(SharedTexts::new(&allocator)?),
                        };
                        Ok(texts.arena_mut())
                    },
                    |row| addresses.get(row as usize).copied(),
                    &mut self.failed,
                    &mut self.errors,
                )
            }?;
            has_errors |= column_errors;
        }
        if has_errors {
            self.failed.sort();
        }
        Ok(())
    }

    /// Adds rows, which the caller writes before it reads them.
    fn add(&mut self, rows: usize) -> KernelResult<()> {
        let first = self.len();
        if rows > NO_ROW as usize - first {
            return Err(KernelError::query("a join by time keeps too many rows"));
        }
        let old = self.rows.row(0);
        let len = first + rows;
        if len > self.rows.capacity() {
            let target = if self.columns.allocator().query_limit().is_none() {
                len.max(self.rows.capacity().saturating_mul(2))
            } else {
                // a quarter more at a time under a memory limit
                len + len / 4
            };
            self.rows.reserve(target)?;
        }
        self.rows.extend(rows)?;
        let start = self.rows.row(0);
        // the rows move together when their memory grows
        self.failed
            .move_rows(old, old + self.stride(first), |row| row - old + start);
        Ok(())
    }

    /// Writes the values of `rows` rows to those at `addresses`, from the columns that
    /// `column_of` returns. `is_new`: the texts go to the new ones.
    ///
    /// # Safety
    /// As for [`KeptRows::push`].
    unsafe fn write(
        &mut self,
        rows: usize,
        mut column_of: impl FnMut(u32) -> KernelResult<ColumnDesc>,
        lasting: &[u8],
        is_new: bool,
    ) -> KernelResult<()> {
        let allocator = self.columns.allocator().clone();
        let addresses = self.addresses.get(..rows).unwrap_or_default();
        let mut has_errors = false;
        for (at, &column) in self.columns.iter().enumerate() {
            let desc = column_of(column)?;
            let field = self.layout.field(at)?;
            // a batch of NULLs may come without the dictionary
            if field.ty == SqlType::SYMBOL && desc.symbols != 0 {
                self.symbols[at] = desc.symbols;
            }
            let is_lasting = lasting.get(column as usize).is_some_and(|&byte| byte != 0);
            let target = if is_new {
                &mut self.new_texts
            } else {
                &mut self.texts
            };
            // SAFETY: forwarded to the caller, and nobody else knows the new rows.
            let (_, column_errors) = unsafe {
                self.writer.write_column(
                    &desc,
                    at as u32,
                    at as u32,
                    field,
                    addresses,
                    is_lasting,
                    || {
                        let texts = match target {
                            Some(texts) => texts,
                            None => target.insert(SharedTexts::new(&allocator)?),
                        };
                        Ok(texts.arena_mut())
                    },
                    |row| addresses.get(row as usize).copied(),
                    &mut self.failed,
                    &mut self.errors,
                )
            }?;
            has_errors |= column_errors;
        }
        if has_errors {
            self.failed.sort();
        }
        Ok(())
    }

    fn stride(&self, rows: usize) -> u64 {
        (rows * self.layout.stride()) as u64
    }

    /// Drops the rows before `from`, unless they are few beside the `needed` ones that stay,
    /// and returns how many went. `visit` calls its argument for the number of each needed row,
    /// and does so twice: the second time they get their new numbers. A number that no row has,
    /// such as [`NO_ROW`], stays.
    pub fn forget(
        &mut self,
        from: usize,
        needed: usize,
        mut visit: impl FnMut(&mut dyn FnMut(&mut u32)),
    ) -> KernelResult<usize> {
        let is_few = from < MIN_FORGOTTEN && self.text_bytes() < MIN_FORGOTTEN_TEXTS;
        if is_few || from <= 2 * needed {
            return Ok(0);
        }
        let rows = self.rows.len();
        let from = from.min(rows);
        let from_u32 = from as u32;
        self.kept_rows.clear();
        let reserve = needed.min(from);
        if reserve > self.kept_rows.capacity() && self.kept_rows.reserve(reserve).is_err() {
            let _ = take_last_alloc_error();
        }
        let mut collect_err: Option<KernelError> = None;
        visit(&mut |row| {
            let r = *row;
            if r < from_u32 && collect_err.is_none() {
                if let Err(err) = self.kept_rows.push(r) {
                    collect_err = Some(err.into());
                }
            }
        });
        if let Some(err) = collect_err {
            return Err(err);
        }
        self.kept_rows.sort_unstable();
        let mut unique = 0usize;
        for i in 0..self.kept_rows.len() {
            let r = self.kept_rows[i];
            if unique == 0 || self.kept_rows[unique - 1] != r {
                self.kept_rows[unique] = r;
                unique += 1;
            }
        }
        self.kept_rows.truncate(unique);
        let kept_before = unique;
        let gone = from - kept_before;
        if gone == 0 {
            return Ok(0);
        }
        let tail = rows - from;
        let kept = kept_before + tail;
        // Update failed cells before mutating `times`/`rows` so OOM leaves no torn state.
        self.move_failed(from, kept_before)?;
        for (new_idx, &old_row) in self.kept_rows.iter().enumerate() {
            let old = old_row as usize;
            if new_idx < old {
                self.times[new_idx] = self.times[old];
                self.rows.copy_row(old, new_idx);
            }
        }
        if tail > 0 {
            self.times.copy_within(from..rows, kept_before);
            self.rows.copy_range(from..rows, kept_before);
        }
        self.times.truncate(kept);
        self.rows.truncate(kept);
        let gone_u32 = gone as u32;
        let rows_u32 = rows as u32;
        if kept_before == 0 {
            visit(&mut |row| {
                let r = *row;
                if r >= from_u32 && r < rows_u32 {
                    *row = r - gone_u32;
                }
            });
        } else {
            let has_direct_map = kept_before > 64
                && (self.places.len() >= from
                    || match self.places.resize(from, 0) {
                        Ok(()) => true,
                        Err(_) => {
                            let _ = take_last_alloc_error();
                            false
                        }
                    });
            if has_direct_map {
                for (new_idx, &old_row) in self.kept_rows.iter().enumerate() {
                    self.places[old_row as usize] = new_idx as u32;
                }
                let places = &self.places[..from];
                visit(&mut |row| {
                    let r = *row;
                    if r < from_u32 {
                        *row = places[r as usize];
                    } else if r < rows_u32 {
                        *row = r - gone_u32;
                    }
                });
            } else {
                let kept_list = &self.kept_rows[..kept_before];
                visit(&mut |row| {
                    let r = *row;
                    if r < from_u32 {
                        if let Ok(new_idx) = kept_list.binary_search(&r) {
                            *row = new_idx as u32;
                        }
                    } else if r < rows_u32 {
                        *row = r - gone_u32;
                    }
                });
            }
        }
        self.move_texts(|_| true)?;
        Ok(gone)
    }

    /// Drops all rows, and keeps the memory.
    pub fn clear(&mut self) -> KernelResult<()> {
        self.rows.clear();
        self.times.clear();
        if let Some(texts) = &mut self.texts {
            texts.clear(&mut self.left_texts)?;
        }
        self.are_texts_kept = true;
        self.failed.clear();
        self.errors.clear();
        Ok(())
    }

    pub fn layout(&self) -> &RowLayout {
        &self.layout
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// The pre-populated NULL row bytes, matching [`KeptRows::layout`].
    pub fn null_row(&self) -> *const u8 {
        self.null_row.ptr()
    }

    /// Makes all values of the rows of `errors` failed ones. No row comes twice.
    ///
    /// # Safety
    /// The data of the errors is readable.
    pub unsafe fn fail(&mut self, errors: &[CellError]) -> KernelResult<()> {
        let rows = errors.iter().map(|error| error.row as usize);
        self.addresses.clear();
        self.addresses.extend(rows.map(|row| self.rows.row(row)))?;
        self.addresses.sort_unstable();
        let addresses = &self.addresses;
        self.failed
            .renumber(|row| addresses.binary_search(&row).is_err().then_some(row))?;
        for error in errors {
            let row = self.rows.row(error.row as usize);
            // SAFETY: forwarded to the caller.
            let error = unsafe { keep_error(&mut self.errors, *error) }?;
            for field in 0..self.columns.len() as u32 {
                self.failed.push(Failed { row, field, error })?;
            }
        }
        self.failed.sort();
        Ok(())
    }

    /// The cells that failed, by the address of their row.
    pub fn failed(&self) -> &FailedCells {
        &self.failed
    }

    /// The texts that the rows do not leave where they were.
    pub fn texts(&self) -> Option<&SharedTexts> {
        self.texts.as_ref()
    }

    /// The bytes that the texts take, those of dropped rows included, but not the new ones.
    pub fn text_bytes(&self) -> usize {
        self.texts.as_ref().map_or(0, SharedTexts::taken)
    }

    /// Approximate bytes held by fixed rows, timestamps, and copied texts (both kept and new).
    pub(crate) fn approx_bytes(&self) -> usize {
        self.rows
            .len()
            .saturating_mul(self.layout.stride())
            .saturating_add(self.times.len().saturating_mul(std::mem::size_of::<i64>()))
            .saturating_add(self.text_bytes())
            .saturating_add(self.new_texts.as_ref().map_or(0, SharedTexts::taken))
    }

    /// Drops the new texts, but for those of `rows`, some of which may come again.
    pub fn keep_texts(&mut self, rows: impl Iterator<Item = u32> + Clone) -> KernelResult<()> {
        if !self.are_texts_kept {
            if let Some(new_texts) = &self.new_texts {
                if new_texts.arena().taken() > 0 {
                    let rows = rows.map(|row| row as usize);
                    let to = match &mut self.texts {
                        Some(texts) => texts,
                        None => self
                            .texts
                            .insert(SharedTexts::new(self.columns.allocator())?),
                    };
                    copy_texts(
                        &self.layout,
                        &self.rows,
                        rows,
                        new_texts.arena(),
                        to.arena_mut(),
                    )?;
                    self.are_texts_kept = true;
                }
            }
        }
        Ok(())
    }

    /// Drops the errors of the rows for which `is_needed` does not hold. Few rows have any.
    pub fn keep_errors(&mut self, is_needed: impl Fn(usize) -> bool) -> KernelResult<()> {
        let (first, stride) = (self.rows.row(0), self.stride(1));
        let is_kept = |row: u64| is_needed(((row - first) / stride) as usize);
        if self.failed.iter().all(|cell| is_kept(cell.row)) {
            return Ok(());
        }
        self.failed.renumber(|row| is_kept(row).then_some(row))?;
        // the data of the others goes with the memory
        let mut errors = CellErrors::new(self.errors.allocator().clone());
        for error in self.failed.errors_mut() {
            // SAFETY: the former errors still hold the data.
            *error = unsafe { keep_error(&mut errors, *error) }?;
        }
        self.errors = errors;
        Ok(())
    }

    /// Gives the failed cells of the rows that stay their new places, before the rows move.
    fn move_failed(&mut self, from: usize, kept_before: usize) -> KernelResult<()> {
        if self.failed.is_empty() {
            return Ok(());
        }
        let stride = self.layout.stride() as u64;
        if stride == 0 {
            return Ok(());
        }
        let base = self.rows.row(0);
        let kept_list = &self.kept_rows[..kept_before];
        let mut failed = FailedCells::new(self.failed.allocator());
        for cell in self.failed.iter() {
            let old = ((cell.row - base) / stride) as usize;
            let new_idx = if old < from {
                kept_list.binary_search(&(old as u32)).ok()
            } else {
                Some(kept_before + (old - from))
            };
            if let Some(new_idx) = new_idx {
                let place = self.rows.row(new_idx);
                failed.push(Failed { row: place, ..cell })?;
            }
        }
        self.failed = failed;
        Ok(())
    }

    /// Copies the texts of the rows for which `is_needed` holds together, so that those of the
    /// others make room for later ones. There are no new texts.
    pub fn move_texts(&mut self, is_needed: impl Fn(usize) -> bool) -> KernelResult<()> {
        let Self { layout, rows: store, texts, left_texts, .. } = self;
        let Some(texts) = texts.as_mut().filter(|texts| texts.taken() > 0) else {
            return Ok(());
        };
        let rows = (0..store.len()).filter(|&row| is_needed(row));
        texts.move_on(left_texts, |from, to| {
            copy_texts(layout, store, rows, from, to)
        })
    }

    /// The address of a row of the store, or of the one without a value for [`NO_ROW`].
    #[inline(always)]
    pub fn row(&self, number: u32) -> u64 {
        select_unpredictable(
            number == NO_ROW,
            self.null_row.ptr() as u64,
            self.rows.row(number as usize),
        )
    }

    /// Adds the output of the rows with these `numbers` to `batch`, which stays as it is when
    /// rows go. [`NO_ROW`] stands for a row of NULLs. The addresses of the rows go to
    /// `addresses`.
    ///
    /// # Safety
    /// The store has the rows, and the texts and dictionaries are still there.
    pub unsafe fn gather(
        &self,
        numbers: impl ExactSizeIterator<Item = u32>,
        addresses: &mut AcVec<u64>,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, here and below.
        unsafe { self.gather_fields(&self.fields, numbers, addresses, batch) }?;
        if self.text_bytes() > 0 {
            unsafe { batch.keep_texts() }?;
        }
        Ok(())
    }

    /// [`KeptRows::gather`] for some of the `count` rows that a search found. The batch holds the
    /// texts, which nobody copies, and has its share of the new ones.
    ///
    /// # Safety
    /// As for [`KeptRows::gather`].
    pub unsafe fn share(
        &self,
        numbers: impl ExactSizeIterator<Item = u32>,
        count: usize,
        addresses: &mut AcVec<u64>,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        let rows = numbers.len();
        // SAFETY: forwarded to the caller.
        unsafe { self.gather_fields(&self.fields, numbers, addresses, batch) }?;
        if let Some(texts) = &self.texts {
            if texts.taken() > 0 {
                batch.hold_texts(texts.hold(), 0, 0)?;
            }
        }
        if !self.are_texts_kept {
            if let Some(new_texts) = &self.new_texts {
                let taken = new_texts.arena().taken();
                if taken > 0 {
                    let bytes = taken * rows / count.max(1);
                    batch.hold_texts(new_texts.hold(), bytes, bytes)?;
                }
            }
        }
        Ok(())
    }

    /// The values `fields` of rows, see [`KeptRows::field_of`], for a batch that points at the
    /// texts.
    ///
    /// # Safety
    /// As for [`KeptRows::gather`].
    pub unsafe fn gather_fields(
        &self,
        fields: &[u32],
        numbers: impl ExactSizeIterator<Item = u32>,
        addresses: &mut AcVec<u64>,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        addresses.resize(numbers.len(), 0)?;
        dispatch(
            self.tier,
            FillRowAddresses {
                base: self.rows.row(0),
                stride: self.layout.stride() as u64,
                null_row: self.null_row.ptr() as u64,
                numbers,
                dst: addresses,
            },
        );
        let Self { layout, symbols, failed, .. } = self;
        // SAFETY: forwarded to the caller.
        unsafe { batch.gather(layout, fields, addresses, symbols, failed, false) }
    }

    /// [`KeptRows::gather`] for rows at addresses, some of which lie in other stores of the same
    /// layout: `others` has what these need.
    ///
    /// # Safety
    /// As for [`KeptRows::gather`], in all stores.
    pub unsafe fn gather_with(
        &self,
        rows: impl ExactSizeIterator<Item = u64>,
        others: &Others,
        addresses: &mut AcVec<u64>,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        addresses.clear();
        addresses.extend(rows)?;
        let (fields, symbols, failed) = (&self.fields, &others.symbols, &others.failed);
        // SAFETY: forwarded to the caller, here and below.
        unsafe { batch.gather(&self.layout, fields, addresses, symbols, failed, false) }?;
        if others.has_texts {
            unsafe { batch.keep_texts() }?;
        }
        Ok(())
    }
}

/// What rows of several stores need that go out together, see [`KeptRows::gather_with`].
pub struct Others {
    /// The dictionary of each column, 0 for one that no store has.
    symbols: AcVec<u64>,
    /// The cells of all stores that failed.
    pub failed: FailedCells,
    pub has_texts: bool,
}

impl Others {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            symbols: AcVec::new_in(allocator.clone()),
            failed: FailedCells::new(allocator),
            has_texts: false,
        }
    }

    /// Forgets the stores, but not their dictionaries.
    pub fn clear(&mut self) {
        self.failed.clear();
        self.has_texts = false;
    }

    /// Adds a store. All have the same columns.
    pub fn add(&mut self, rows: &KeptRows) -> KernelResult<()> {
        self.symbols.resize(rows.symbols.len(), 0)?;
        for (own, &symbols) in self.symbols.iter_mut().zip(rows.symbols.iter()) {
            *own = if symbols != 0 { symbols } else { *own };
        }
        self.has_texts |= rows.text_bytes() > 0;
        self.failed.append(&rows.failed)
    }

    /// Ends the list of stores.
    pub fn end(&mut self) {
        self.failed.sort();
    }
}

/// Copies the texts of `rows` that lie in `from` to `to`, and has the rows point there.
pub fn copy_texts(
    layout: &RowLayout,
    store: &RowArray,
    rows: impl Iterator<Item = usize> + Clone,
    from: &impl HoldsTexts,
    to: &mut Arena,
) -> KernelResult<()> {
    for field in layout
        .fields()
        .iter()
        .filter(|field| field.ty.is_variable())
    {
        let mut near = 0;
        for row in rows.clone() {
            let view = (store.row(row) as usize + field.offset) as *mut View;
            // SAFETY: the field of the row holds a view, into the texts of the store or into
            // memory that lasts as long as the rows.
            unsafe {
                let text = view.read_unaligned();
                if from.holds(text.address(), &mut near) {
                    view.write_unaligned(text.copy_to(field.ty, to)?);
                }
            }
        }
    }
    Ok(())
}

fn column_of(columns: &[ColumnDesc], column: u32) -> KernelResult<ColumnDesc> {
    let desc = columns.get(column as usize).copied();
    desc.ok_or_else(|| KernelError::invalid("a batch without a column that a join keeps"))
}

struct FillRowAddresses<'a, I> {
    base: u64,
    stride: u64,
    null_row: u64,
    numbers: I,
    dst: &'a mut [u64],
}

impl<I: ExactSizeIterator<Item = u32>> SimdTask for FillRowAddresses<'_, I> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { base, stride, null_row, numbers, dst } = self;
        let base_v = u64x8::splat(base);
        let stride_v = u64x8::splat(stride);
        let null_v = u64x8::splat(null_row);
        let no_row_v = u64x8::splat(NO_ROW as u64);
        let (dst_chunks, dst_tail) = dst.as_chunks_mut::<8>();
        let mut iter = numbers;
        for out in dst_chunks {
            let mut raw = [NO_ROW; 8];
            for slot in &mut raw {
                if let Some(n) = iter.next() {
                    *slot = n;
                }
            }
            let nums = u32x8::from_array(raw).cast::<u64>();
            let addrs = base_v + nums * stride_v;
            *out = nums.simd_eq(no_row_v).select(null_v, addrs).to_array();
        }
        for (out, number) in dst_tail.iter_mut().zip(iter) {
            let addr = base.wrapping_add((number as u64).wrapping_mul(stride));
            *out = select_unpredictable(number == NO_ROW, null_row, addr);
        }
    }
}

/// Returns `(base_ptr, row_step_bytes)` when `desc` is a dense fixed-width column matching `ty`
/// and `width` with zero errors and readable bounds covering `0..=max_row`.
#[inline(always)]
pub(crate) fn dense_fixed_src(
    desc: &ColumnDesc,
    ty: SqlType,
    width: usize,
    max_row: usize,
) -> Option<(*const u8, usize)> {
    if desc.layout != layout::FIXED
        || desc.ty != ty.code()
        || ty.is_variable()
        || ty.vector_width() != Some(width)
        || desc.error_count != 0
        || desc.index != 0
        || !(0..=1).contains(&desc.identity_step)
        || desc.identity_start < 0
        || desc.data == 0
    {
        return None;
    }
    let end_row = if desc.identity_step == 0 {
        1u64
    } else {
        (max_row as u64).checked_add(1)?
    };
    let start_bytes = (desc.identity_start as u64).checked_mul(width as u64)?;
    let need_bytes = end_row.checked_mul(width as u64)?;
    let total = start_bytes.checked_add(need_bytes)?;
    if total > desc.data_size || total > isize::MAX as u64 {
        return None;
    }
    let ptr = desc.data.checked_add(start_bytes)?;
    if !ptr.is_multiple_of(width.min(8) as u64) {
        return None;
    }
    Some((ptr as *const u8, (desc.identity_step as usize) * width))
}

/// Copies `rows[i]` from `src + rows[i] * step_bytes` straight into `addresses[i] + offset`.
///
/// # Safety
/// Every `row` in `rows` lies within the bounds checked by [`dense_fixed_src`], and every address
/// in `addresses` has at least `offset + width` writable bytes.
#[inline(always)]
unsafe fn scatter_indexed(
    src: *const u8,
    step_bytes: usize,
    width: usize,
    offset: usize,
    rows: &[u32],
    addresses: &[u64],
) {
    // SAFETY: forwarded to the caller across all fixed widths.
    unsafe {
        match width {
            1 => {
                for (&row, &addr) in rows.iter().zip(addresses) {
                    let val = *src.add(row as usize * step_bytes);
                    *((addr as usize + offset) as *mut u8) = val;
                }
            }
            2 => {
                for (&row, &addr) in rows.iter().zip(addresses) {
                    let val = (src.add(row as usize * step_bytes) as *const u16).read_unaligned();
                    ((addr as usize + offset) as *mut u16).write_unaligned(val);
                }
            }
            4 => {
                for (&row, &addr) in rows.iter().zip(addresses) {
                    let val = (src.add(row as usize * step_bytes) as *const u32).read_unaligned();
                    ((addr as usize + offset) as *mut u32).write_unaligned(val);
                }
            }
            8 => {
                for (&row, &addr) in rows.iter().zip(addresses) {
                    let val = (src.add(row as usize * step_bytes) as *const u64).read_unaligned();
                    ((addr as usize + offset) as *mut u64).write_unaligned(val);
                }
            }
            16 => {
                for (&row, &addr) in rows.iter().zip(addresses) {
                    let val =
                        (src.add(row as usize * step_bytes) as *const [u64; 2]).read_unaligned();
                    ((addr as usize + offset) as *mut [u64; 2]).write_unaligned(val);
                }
            }
            32 => {
                for (&row, &addr) in rows.iter().zip(addresses) {
                    let val =
                        (src.add(row as usize * step_bytes) as *const [u64; 4]).read_unaligned();
                    ((addr as usize + offset) as *mut [u64; 4]).write_unaligned(val);
                }
            }
            _ => {
                for (&row, &addr) in rows.iter().zip(addresses) {
                    std::ptr::copy_nonoverlapping(
                        src.add(row as usize * step_bytes),
                        (addr as usize + offset) as *mut u8,
                        width,
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::time::dense;

    #[test]
    fn kept_rows_forget_handles_zero_small_large_duplicates_tail_and_failed_cells() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // Exercise all three `forget` paths:
        // - 0 kept rows before `from` (tail shift only)
        // - <= 64 kept rows before `from` (binary-search renumber + duplicates + NO_ROW)
        // - > 64 kept rows before `from` (direct-map `places` path + tail + failed cells)
        for (total, from, kept_before_indices) in [
            (30usize, 20usize, vec![]),
            (40, 24, vec![2usize, 2, 7, 15, 23, 7]),
            (
                300,
                220,
                (0..80usize)
                    .map(|i| i * 2 + 1)
                    .chain([1usize, 3, 159])
                    .collect(),
            ),
        ] {
            let mut kept = KeptRows::new(&[(0, SqlType::LONG)], &[], &alloc).unwrap();
            let vals: Vec<i64> = (0..total as i64).map(|i| 10_000 + i).collect();
            let times: Vec<i64> = (0..total as i64).map(|i| 1_000 + i * 10).collect();
            let cols = [dense(SqlType::LONG, &vals)];
            unsafe {
                kept.push(&cols, times.iter().copied(), &[1]).unwrap();
            }
            // Mark a few rows as failed (one dropped before `from`, one kept before `from`, one in tail).
            let fail_rows: Vec<CellError> = [0usize, 1, from + 2]
                .into_iter()
                .filter(|&r| r < total)
                .map(|r| CellError { row: r as u32, ..CellError::default() })
                .collect();
            unsafe { kept.fail(&fail_rows) }.unwrap();

            let mut refs: Vec<u32> = kept_before_indices.iter().map(|&i| i as u32).collect();
            refs.push(NO_ROW);
            refs.push((from + 1) as u32);
            refs.push((from + 2) as u32);
            refs.push((total - 1) as u32);

            let orig_vals: Vec<Option<i64>> = refs
                .iter()
                .map(|&r| (r != NO_ROW).then(|| vals[r as usize]))
                .collect();
            let orig_times: Vec<Option<i64>> = refs
                .iter()
                .map(|&r| (r != NO_ROW).then(|| times[r as usize]))
                .collect();

            let mut unique_kept = kept_before_indices.clone();
            unique_kept.sort_unstable();
            unique_kept.dedup();
            let expected_gone = from - unique_kept.len();

            let gone = kept
                .forget(from, unique_kept.len(), |f| {
                    for r in &mut refs {
                        f(r);
                    }
                })
                .unwrap();
            assert_eq!(gone, expected_gone);
            assert_eq!(kept.len(), total - expected_gone);

            // Verify every surviving reference points to the exact original value and time.
            let mut addresses = AcVec::new_in(alloc.clone());
            let mut batch = RowBatch::new(&alloc);
            unsafe { kept.gather(refs.iter().copied(), &mut addresses, &mut batch) }.unwrap();
            batch.end(refs.len(), None).unwrap();
            let mut reader =
                crate::kernel::row_store::ColumnReader::new(SqlType::LONG, &alloc).unwrap();
            unsafe { reader.read(&batch.columns()[0], 0, refs.len(), Tier::detect()) }.unwrap();
            let out_slice: &[i64] = reader.vector().values().unwrap();
            for (idx, ((&r, &exp_val), &exp_time)) in
                refs.iter().zip(&orig_vals).zip(&orig_times).enumerate()
            {
                if let Some(v) = exp_val {
                    assert_eq!(out_slice[idx], v, "row value mismatch at ref {idx}");
                    assert_eq!(kept.times()[r as usize], exp_time.unwrap());
                } else {
                    assert_eq!(r, NO_ROW);
                    assert_eq!(out_slice[idx], i64::MIN);
                }
            }
            // Failed tail row (`from + 2` -> `unique_kept.len() + 2`) must still be recorded as failed.
            let failed_tail_addr = kept.row((unique_kept.len() + 2) as u32);
            assert!(
                kept.failed().iter().any(|c| c.row == failed_tail_addr),
                "tail failed cell lost after forget"
            );
            drop((reader, batch, addresses, kept));
        }

        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn fill_row_addresses_matches_oracle_across_all_tiers() {
        use crate::kernel::simd::Isa;

        let tiers: Vec<Tier> = Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
            .collect();
        assert!(!tiers.is_empty());

        let base = 0x1000_0000u64;
        let stride = 24u64;
        let null_row = 0xDEAD_0000u64;
        for &tier in &tiers {
            for len in [0usize, 1, 7, 8, 9, 15, 16, 17, 65] {
                let nums: Vec<u32> = (0..len)
                    .map(|i| if i % 5 == 0 { NO_ROW } else { (i * 7) as u32 })
                    .collect();
                let mut dst = vec![0u64; len];
                dispatch(
                    tier,
                    FillRowAddresses {
                        base,
                        stride,
                        null_row,
                        numbers: nums.iter().copied(),
                        dst: &mut dst,
                    },
                );
                let expected: Vec<u64> = nums
                    .iter()
                    .map(|&n| {
                        if n == NO_ROW {
                            null_row
                        } else {
                            base.wrapping_add((n as u64).wrapping_mul(stride))
                        }
                    })
                    .collect();
                assert_eq!(dst, expected, "tier={} len={len}", tier.isa().name());
            }
        }
    }

    #[test]
    fn kept_rows_push_oom_rollback_preserves_existing_failed_cells_without_poisoning() {
        use crate::kernel::expr::input::layout;

        let make_varchar = |rows: usize, payload_len: usize| -> (Vec<u8>, Vec<u8>, ColumnDesc) {
            let mut aux = Vec::with_capacity(rows * 16);
            let mut data = Vec::with_capacity(rows * payload_len);
            let text = vec![b'a'; payload_len];
            for _ in 0..rows {
                let offset = data.len() as u64;
                data.extend_from_slice(&text);
                // Non-inlined VARCHAR header (bit 0 = 0, bit 1 = ascii, bit 2 = not null, len << 4).
                let header = ((payload_len as u32) << 4) | 0b0010;
                aux.extend_from_slice(&header.to_le_bytes());
                aux.extend_from_slice(&text[..6]);
                aux.extend_from_slice(&offset.to_le_bytes()[..6]);
            }
            let desc = ColumnDesc {
                layout: layout::VARCHAR,
                ty: SqlType::VARCHAR.code(),
                data: data.as_ptr() as u64,
                data_size: data.len() as u64,
                aux: aux.as_ptr() as u64,
                aux_size: aux.len() as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            };
            (aux, data, desc)
        };

        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();
        let mut kept =
            KeptRows::new(&[(0, SqlType::LONG), (1, SqlType::VARCHAR)], &[], &alloc).unwrap();

        // Push 60 rows with lasting=1 (so SharedTexts is NOT allocated yet) and truncate to 40
        // so `times`, `rows`, `addresses`, and `writer` already hold capacity for 60 rows.
        let vals1: Vec<i64> = (0..60i64).collect();
        let times1: Vec<i64> = (0..60i64).map(|i| 1_000 + i * 10).collect();
        let (_aux1, _data1, vc1) = make_varchar(60, 16);
        let cols1 = [dense(SqlType::LONG, &vals1), vc1];
        unsafe { kept.push(&cols1, times1.iter().copied(), &[1, 1]) }.unwrap();
        kept.truncate_tail(40);
        assert_eq!(kept.len(), 40);

        // Pre-populate failed cells on rows 5, 15, and 35 (6 cells total; AcVec cap >= 8).
        let existing_errs = [
            CellError { row: 5, ..CellError::default() },
            CellError { row: 15, ..CellError::default() },
            CellError { row: 35, ..CellError::default() },
        ];
        unsafe { kept.fail(&existing_errs) }.unwrap();
        assert_eq!(kept.failed().iter().count(), 6);

        // Build a second batch of 10 rows where col 0 records a new failed cell on row 3 (row 43)
        // and col 1 (`lasting = 0`) triggers OOM allocating `SharedTexts` at 0 headroom!
        let vals2: Vec<i64> = (40..50i64).collect();
        let times2: Vec<i64> = (40..50i64).map(|i| 1_000 + i * 10).collect();
        let col0_err = [CellError { row: 3, ..CellError::default() }];
        let mut col0_desc = dense(SqlType::LONG, &vals2);
        col0_desc.errors = col0_err.as_ptr() as u64;
        col0_desc.error_count = col0_err.len() as u64;
        let (_aux2, _data2, vc2) = make_varchar(10, 4_096);
        let cols2 = [col0_desc, vc2];

        // Tighten limit to 0 bytes headroom so `SharedTexts::new` (and any allocating rollback) OOMs.
        tas.set_tracker_limit(tas.rss_mem_used());
        let err = unsafe { kept.push(&cols2, times2.iter().copied(), &[0, 0]) }
            .expect_err("second batch must hit OOM in SharedTexts");
        assert!(err.is_out_of_memory(), "expected OOM, got {err}");
        let _ = crate::allocator::take_last_alloc_error();
        tas.set_tracker_limit(usize::MAX);

        // Verify rollback left `kept` untorn with ZERO sentinel `u64::MAX` rows in `failed`.
        assert_eq!(kept.len(), 40);
        let cutoff = kept.rows.row(40);
        let surviving: Vec<_> = kept.failed().iter().collect();
        assert_eq!(surviving.len(), 6, "rolled-back row 43 must be truncated");
        assert!(
            surviving
                .iter()
                .all(|c| c.row < cutoff && c.row != u64::MAX),
            "poison or rolled-back row leaked into failed cells: {surviving:?}"
        );
        for r in [5u32, 15, 35] {
            let addr = kept.row(r);
            assert!(kept.failed().find(addr, 0).is_some());
            assert!(kept.failed().find(addr, 1).is_some());
        }

        // Subsequent `keep_errors` and `forget` MUST succeed without overflow/OOB panic.
        kept.keep_errors(|r| r != 15).unwrap();
        assert_eq!(kept.failed().iter().count(), 4);
        assert!(kept.failed().find(kept.row(15), 0).is_none());

        let mut keep_ref = 5u32;
        let gone = kept.forget(30, 1, |f| f(&mut keep_ref)).unwrap();
        assert_eq!(gone, 29);
        assert_eq!(keep_ref, 0);
        // Row 5 moved to 0; row 35 moved to 1 + (35 - 30) = 6.
        assert!(kept.failed().find(kept.row(0), 0).is_some());
        assert!(kept.failed().find(kept.row(6), 0).is_some());
        assert_eq!(kept.failed().iter().count(), 4);

        // Zero-stride `KeptRows` rollback must also be safe.
        let mut empty_layout = KeptRows::new(&[], &[], &alloc).unwrap();
        unsafe { empty_layout.push(&[], (0..10i32).map(i64::from), &[]) }.unwrap();
        empty_layout.truncate_tail(4);
        assert_eq!(empty_layout.len(), 4);

        drop((empty_layout, kept, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn kept_rows_move_texts_after_interrupted_compaction_migrates_retained_arenas() {
        let make_varchar_rows = |values: &[Option<&[u8]>]| -> (Vec<u8>, Vec<u8>, ColumnDesc) {
            let mut aux = Vec::with_capacity(values.len() * 16);
            let mut data = Vec::new();
            for val in values {
                match val {
                    None => {
                        // NULL VARCHAR aux entry: bit 2 set (0b0100), rest zero.
                        aux.push(0b0100);
                        aux.extend_from_slice(&[0u8; 15]);
                    }
                    Some(bytes) if bytes.len() <= 9 => {
                        // Inlined VARCHAR aux entry: bit 0 = inlined, bit 1 = ascii, len << 4.
                        aux.push(((bytes.len() as u8) << 4) | 0b0011);
                        aux.extend_from_slice(bytes);
                        aux.extend(std::iter::repeat_n(0u8, 15 - bytes.len()));
                    }
                    Some(bytes) => {
                        let offset = data.len() as u64;
                        data.extend_from_slice(bytes);
                        let header = ((bytes.len() as u32) << 4) | 0b0010;
                        aux.extend_from_slice(&header.to_le_bytes());
                        aux.extend_from_slice(&bytes[..6]);
                        aux.extend_from_slice(&offset.to_le_bytes()[..6]);
                    }
                }
            }
            let desc = ColumnDesc {
                layout: layout::VARCHAR,
                ty: SqlType::VARCHAR.code(),
                data: data.as_ptr() as u64,
                data_size: data.len() as u64,
                aux: aux.as_ptr() as u64,
                aux_size: aux.len() as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            };
            (aux, data, desc)
        };

        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();
        let mut kept = KeptRows::new(&[(0, SqlType::VARCHAR)], &[], &alloc).unwrap();

        let row0 = b"alpha-row0-payload-in-arena-0000".as_slice();
        let row1 = vec![b'B'; 65_536];
        let row2 = b"".as_slice();
        let row4 = b"external-lasting-payload-outside-arena".as_slice();

        let (_aux_a, _data_a, vc_a) =
            make_varchar_rows(&[Some(row0), Some(row1.as_slice()), Some(row2), None]);
        unsafe { kept.push(&[vc_a], [10i64, 20, 30, 40].into_iter(), &[0]) }.unwrap();

        // Row 4 stays lasting/external (not owned by `kept.texts`).
        let (_aux_ext, data_ext, vc_ext) = make_varchar_rows(&[Some(row4)]);
        unsafe { kept.push(&[vc_ext], [50i64].into_iter(), &[1]) }.unwrap();
        assert_eq!(kept.len(), 5);
        let initial_taken = kept.text_bytes();
        assert_eq!(initial_taken, row0.len() + row1.len());

        let view_of = |kept: &KeptRows, row: u32| -> View {
            // SAFETY: row is within bounds and field 0 is a VARCHAR View at offset 0.
            unsafe { *(kept.row(row) as *const View) }
        };
        let ext_addr_before = view_of(&kept, 4).address();
        assert_eq!(ext_addr_before, data_ext.as_ptr() as u64);

        // Allow room for `Texts` + first 256B chunk (so row 0 migrates to arena B) while forcing
        // OOM on row 1's 64 KiB allocation so arena A is retained inside B.
        tas.set_tracker_limit(tas.rss_mem_used() + 8_192);
        let err = kept
            .move_texts(|_| true)
            .expect_err("mid-compaction 64 KiB allocation must OOM");
        assert!(err.is_out_of_memory(), "expected OOM, got {err}");
        let _ = crate::allocator::take_last_alloc_error();
        tas.set_tracker_limit(usize::MAX);

        // Row 0 now lives in active arena B, row 1 stays in retained arena A, row 4 stays external.
        let v0_mid = view_of(&kept, 0);
        let v1_mid = view_of(&kept, 1);
        let v4_mid = view_of(&kept, 4);
        let shared = kept.texts().expect("texts present after interrupted move");
        assert_eq!(shared.taken(), initial_taken + row0.len());
        let mut near = 0;
        assert!(shared.arena().holds(v0_mid.address(), &mut near));
        assert!(!shared.arena().holds(v1_mid.address(), &mut near));
        assert!(shared.holds(v1_mid.address(), &mut near));
        assert!(!shared.holds(v4_mid.address(), &mut near));
        assert_eq!(v4_mid.address(), ext_addr_before);

        // Subsequent successful compaction must migrate both row 0 (active B) and row 1 (retained A)
        // into arena C, leaving empty/NULL/external rows intact.
        kept.move_texts(|_| true).unwrap();
        kept.left_texts.trim(&mut Excess::new(usize::MAX));
        assert_eq!(kept.text_bytes(), row0.len() + row1.len());

        let v0_after = view_of(&kept, 0);
        let v1_after = view_of(&kept, 1);
        let v4_after = view_of(&kept, 4);
        let active_after = kept
            .texts()
            .expect("texts present after compaction")
            .arena();
        near = 0;
        assert!(active_after.holds(v0_after.address(), &mut near));
        assert!(active_after.holds(v1_after.address(), &mut near));
        assert!(!active_after.holds(v4_after.address(), &mut near));
        assert_eq!(v4_after.address(), ext_addr_before);

        // Verify exact row payloads via `share`.
        let mut addresses = AcVec::new_in(alloc.clone());
        let mut batch = RowBatch::new(&alloc);
        unsafe { kept.share(0..5u32, 5, &mut addresses, &mut batch) }.unwrap();
        batch.end(5, None).unwrap();
        let mut reader =
            crate::kernel::row_store::ColumnReader::new(SqlType::VARCHAR, &alloc).unwrap();
        unsafe { reader.read(&batch.columns()[0], 0, 5, Tier::detect()) }.unwrap();
        let views: &[View] = reader.vector().values().unwrap();
        assert_eq!(views.len(), 5);
        assert_eq!(unsafe { views[0].bytes(SqlType::VARCHAR) }, row0);
        assert_eq!(unsafe { views[1].bytes(SqlType::VARCHAR) }, row1.as_slice());
        assert_eq!(unsafe { views[2].bytes(SqlType::VARCHAR) }, row2);
        assert!(views[3].is_null());
        assert_eq!(unsafe { views[4].bytes(SqlType::VARCHAR) }, row4);

        drop((reader, batch, addresses, kept, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
