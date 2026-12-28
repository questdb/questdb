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

//! The rows that an operator returns.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::boundary::assert_layout;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::{
    enter_active_mask, enter_index_cache, layout, ActiveMask, ColumnDesc,
};
use crate::kernel::expr::output::{HeldOutput, OutputBuffer, Values};
use crate::kernel::expr::rows::MAX_MASK_WORDS;
use crate::kernel::expr::state::{Options, State};
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::OwnedVector;
use crate::kernel::expr::view::View;
use crate::kernel::lists::{renew_room, renew_swapped, Excess, Renew};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::columns::{gather, FailedCells};
use crate::kernel::row_store::layout::RowLayout;
use crate::kernel::row_store::texts::HeldTexts;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use std::mem::{size_of, MaybeUninit};
use std::sync::Arc;

/// 64-row filter bitmask metadata attached to a [`RowBatch`] produced by a single-pass pipeline
/// filter step (`expr.md` #1 and #2).
#[derive(Copy, Clone)]
pub struct FilterMask {
    /// Address of the batch's primary selection index (`list.rows.as_ptr() as u64`).
    pub index_ptr: u64,
    /// Physical row index corresponding to bit 0 of `words[0]`.
    pub base_row: u32,
    /// Number of input rows tested (`<= BATCH_ROWS`).
    pub total_rows: usize,
    /// Number of rows kept (`== batch.rows()`).
    pub kept_rows: usize,
    /// 64-row bitmask words (bit `r` set iff row `r` in `0..total_rows` passed).
    pub words: [u64; MAX_MASK_WORDS],
}

/// The rows that [`RowBatch::gather`] takes through all columns at once when they lie far
/// apart: their lines fit in the first-level cache.
const FAR_ROWS: usize = 256;
/// The size of a row that never spans two lines when it lies at a multiple of its size.
const SHORT_ROW: usize = 16;

/// What Java reads of a [`RowBatch`], at the address of its handle.
#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct RowBatchDesc {
    pub rows: u64,
    /// The address of the [`ColumnDesc`] of each column.
    pub columns: u64,
    pub column_count: u64,
    /// The address of the [`CellError`] that ended the input, or 0.
    pub failure: u64,
    /// The bytes that the batch allocated.
    pub allocated: u64,
    /// The bytes that the rows take of them.
    pub written: u64,
    /// The number of batches and texts that the batch holds.
    pub held: u64,
}

// NativeRowBatch.java writes or reads it at these places.
assert_layout!(
    RowBatchDesc,
    56,
    rows = 0,
    columns = 8,
    column_count = 16,
    failure = 24,
    allocated = 32,
    written = 40,
    held = 48
);

/// A batch of output, which owns the memory that its columns lie in. So it stays as it is
/// while the driver that wrote it goes on with another one, and any thread may read it.
/// What it points at beyond that lasts longer: the columns of the operator's input that
/// only pass through, the texts of a table, the dictionaries, and the batches and the texts
/// that it holds, see [`RowBatch::hold`] and [`RowBatch::hold_texts`].
///
/// An operator writes a batch from front to back: [`RowBatch::clear`], one column after
/// the other, then [`RowBatch::end`]. Another one may then add columns to the same rows, and
/// end the batch again. The columns take the memory that they find, of whatever operator wrote
/// the batch before.
#[repr(C)]
pub struct RowBatch {
    desc: RowBatchDesc,
    columns: AcVec<ColumnDesc>,
    /// The columns whose values the batch holds are the first `used_buffers`. The last end
    /// described the first `described` of them.
    buffers: AcVec<ColumnBuffer>,
    used_buffers: usize,
    described: usize,
    /// The first `used_lists` hold rows, those from `first_list` on the ones that `rows`
    /// names in some column.
    lists: AcVec<RowList>,
    used_lists: usize,
    first_list: usize,
    /// The rows that [`RowBatch::select`] picks.
    rows: *const [u32],
    /// The number that `rows` has for the first row of the batch that they are of.
    rows_from: u32,
    /// What [`RowBatch::evaluate`] computed, if the batch has such columns.
    values: Values,
    has_values: bool,
    held: AcVec<Arc<RowBatch, QdbAllocator>>,
    texts: AcVec<HeldTexts>,
    /// Detached variable-width column buffers still referenced by the current batch's descriptors.
    shared: AcVec<HeldOutput>,
    /// The bytes of `texts` that count as those of the batch.
    text_bytes: usize,
    /// The bytes of the arenas of `texts` that count as those of the batch.
    arena_bytes: usize,
    /// The bytes that the batch keeps as it is cleared, once it ended.
    own_bytes: usize,
    failure: CellErrors,
    /// Optional 64-row filter bitmask captured alongside the primary selection list.
    filter_mask: Option<FilterMask>,
}

/// How the rows of a batch map onto a column, see [`ColumnDesc`]: the index, the start and
/// the step.
pub type Mapping = (u64, i32, i32);

/// The mapping of a column that has the rows of its batch.
const IDENTITY: Mapping = (0, 0, 1);

/// The copies that [`ColumnBuffer::keep_texts`] knows.
const COPIES: usize = 64;
/// The places among these that the copy of a text may have, from [`place_of_copy`] on.
const COPY_PLACES: usize = 4;

/// The rows of a batch, as those of its columns with this mapping.
struct RowList {
    mapping: Mapping,
    rows: AcVec<u32>,
}

/// The memory of a column of computed values.
pub struct ColumnBuffer {
    pub vector: OwnedVector,
    pub errors: CellErrors,
    buffer: OutputBuffer,
    ty: SqlType,
    /// The address of the dictionary of a SYMBOL, or 0.
    symbols: u64,
    /// The place of the column in its batch.
    column: usize,
    /// The number of values and the address of the list that picks one for each row, unless
    /// each row has its own.
    picked: Option<(usize, u64)>,
    /// The bytes of the values, once they are described.
    written: usize,
}

impl ColumnBuffer {
    pub fn new(ty: SqlType, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut buffer = Self {
            vector: OwnedVector::new(0, allocator.clone()),
            errors: CellErrors::new(allocator.clone()),
            buffer: OutputBuffer::new(allocator.clone()),
            ty,
            symbols: 0,
            column: 0,
            picked: None,
            written: 0,
        };
        buffer.begin(ty, 0, 0)?;
        Ok(buffer)
    }

    /// Forgets the values, before those of a column of type `ty`.
    fn begin(&mut self, ty: SqlType, symbols: u64, column: usize) -> KernelResult<()> {
        let width = ty
            .vector_width()
            .ok_or_else(|| KernelError::invalid(format!("no column holds a {ty}")))?;
        self.vector.reuse(width);
        self.errors.clear();
        (self.ty, self.symbols, self.column) = (ty, symbols, column);
        self.picked = None;
        Ok(())
    }

    /// Describes the values, of which there is one for each of `rows` rows, or one for all.
    pub fn describe(&mut self, rows: usize) -> KernelResult<ColumnDesc> {
        let output = self.buffer.describe(&self.vector, self.ty, rows)?;
        let bytes = self.vector.bytes();
        let is_in_place = output.data == bytes.as_ptr() as u64;
        self.written = self.buffer.written(&output)
            + if is_in_place { bytes.len() } else { 0 }
            + self.vector.arena_bytes();
        let errors = self.errors.records();
        Ok(ColumnDesc {
            errors: errors.as_ptr() as u64,
            error_count: errors.len() as u64,
            symbols: self.symbols,
            ..output.column(self.ty)
        })
    }

    /// Copies the texts that lie elsewhere into the arena of the vector. Rows often share a
    /// few texts, such as those of the last match of a key, so it knows some of its copies,
    /// for as long as rows share them.
    ///
    /// # Safety
    /// The texts are readable.
    unsafe fn keep_texts(&mut self) -> KernelResult<()> {
        if self.ty != SqlType::VARCHAR {
            // the description of a STRING or a BINARY copies the values
            return Ok(());
        }
        self.vector.own()?;
        let is_scalar = self.vector.is_scalar();
        let rows = self.vector.rows();
        let (views, arena) = self.vector.views(rows)?;
        let mut near = 0;
        let mut copies = [(View::NULL, View::NULL); COPIES];
        let mut is_shared = true;
        for views in views.chunks_mut(2 * COPIES) {
            let (mut copied, mut known) = (0, 0);
            for view in views {
                if view.is_null() || arena.holds(view.address(), &mut near) {
                    continue;
                }
                let place = is_shared.then(|| {
                    let home = place_of_copy(view.address());
                    let mut places = (home..home + COPY_PLACES).map(|place| place % COPIES);
                    // the texts that share their places with too many others take turns in the first
                    places
                        .find(|&place| copies[place].0 == *view || copies[place].0.is_null())
                        .unwrap_or(home)
                });
                if let Some(place) = place.filter(|&place| copies[place].0 == *view) {
                    *view = copies[place].1;
                    known += 1;
                    continue;
                }
                // SAFETY: forwarded to the caller.
                let own = unsafe { view.copy_to(self.ty, arena) }?;
                if let Some(place) = place {
                    copies[place] = (*view, own);
                }
                *view = own;
                copied += 1;
            }
            is_shared &= copied <= 8 * known;
        }
        if is_scalar {
            self.vector.vector_mut().share_first()?;
        }
        Ok(())
    }

    fn allocated(&self) -> usize {
        self.vector.capacity()
            + self.vector.allocated()
            + self.buffer.allocated()
            + self.errors.allocated()
    }
}

impl Renew for ColumnBuffer {
    fn renew(&mut self, excess: &mut Excess) {
        // an operator may have swapped its own for it, see `compute`
        self.vector.renew_swapped(self.errors.allocator(), excess);
        self.errors.renew(excess);
        self.buffer.renew(excess);
        self.written = 0;
    }
}

impl Renew for RowBatch {
    fn renew(&mut self, excess: &mut Excess) {
        self.clear();
        self.desc = RowBatchDesc::default();
        self.buffers.iter_mut().for_each(|own| own.renew(excess));
        renew_room(&mut self.buffers, excess);
        self.values.renew(excess);
        // see `take_rows` and `arrange`
        let allocator = self.values.allocator();
        renew_swapped(&mut self.columns, allocator, excess);
        for list in self.lists.iter_mut() {
            renew_swapped(&mut list.rows, allocator, excess);
        }
        self.held.renew(excess);
        self.texts.renew(excess);
        self.shared.renew(excess);
        self.failure.renew(excess);
    }
}

/// The first place that the copy of the text at `address` may have.
#[inline(always)]
fn place_of_copy(address: u64) -> usize {
    (address.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32) as usize % COPIES
}

impl RowBatch {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            desc: RowBatchDesc::default(),
            columns: AcVec::new_in(allocator.clone()),
            buffers: AcVec::new_in(allocator.clone()),
            used_buffers: 0,
            described: 0,
            lists: AcVec::new_in(allocator.clone()),
            used_lists: 0,
            first_list: 0,
            rows: &[],
            rows_from: 0,
            values: Values::new(allocator),
            has_values: false,
            held: AcVec::new_in(allocator.clone()),
            texts: AcVec::new_in(allocator.clone()),
            shared: AcVec::new_in(allocator.clone()),
            text_bytes: 0,
            arena_bytes: 0,
            own_bytes: 0,
            failure: CellErrors::new(allocator.clone()),
            filter_mask: None,
        }
    }

    pub fn allocator(&self) -> &QdbAllocator {
        self.values.allocator()
    }

    /// Reserves a row-index list slot and returns its index.
    pub fn reserve_list(&mut self) -> KernelResult<usize> {
        let index = self.used_lists;
        self.add_list(IDENTITY)?;
        Ok(index)
    }

    /// Mutable access to a reserved row-index list's storage.
    pub fn list_rows_mut(&mut self, list: usize) -> Option<&mut AcVec<u32>> {
        self.lists.get_mut(list).map(|entry| &mut entry.rows)
    }

    /// Address of a reserved row-index list's storage, or 0 when empty.
    pub fn list_ptr(&self, list: usize) -> u64 {
        self.lists
            .get(list)
            .filter(|entry| !entry.rows.is_empty())
            .map_or(0, |entry| entry.rows.as_ptr() as u64)
    }

    /// Reserves a column buffer slot and placeholder descriptor, returning its buffer index.
    pub fn reserve_column(&mut self, ty: SqlType, symbols: u64) -> KernelResult<usize> {
        let buf_index = self.used_buffers;
        let (buffers, col_index) = self.add_buffers(1)?;
        if let Some(buffer) = buffers.first_mut() {
            buffer.begin(ty, symbols, col_index)?;
        }
        Ok(buf_index)
    }

    /// Mutable access to a reserved column buffer's vector.
    pub fn buffer_vector_mut(&mut self, buf: usize) -> Option<&mut OwnedVector> {
        self.buffers.get_mut(buf).map(|buffer| &mut buffer.vector)
    }

    /// Mutable access to the batch's column descriptors before `end`.
    pub fn columns_mut(&mut self) -> &mut [ColumnDesc] {
        &mut self.columns
    }

    /// Total arena bytes held by currently used column buffers.
    pub fn buffer_arena_bytes(&self) -> usize {
        self.buffers
            .iter()
            .take(self.used_buffers)
            .map(|buffer| buffer.vector.arena_bytes())
            .sum()
    }

    /// Forgets the rows, and keeps the memory for the next ones.
    pub fn clear(&mut self) {
        self.desc = RowBatchDesc {
            allocated: self.own_bytes as u64,
            ..RowBatchDesc::default()
        };
        self.columns.clear();
        (self.used_buffers, self.described) = (0, 0);
        (self.used_lists, self.first_list) = (0, 0);
        (self.rows, self.rows_from) = (&[], 0);
        self.has_values = false;
        self.held.clear();
        self.texts.clear();
        self.shared.clear();
        self.values.clear_shared();
        (self.text_bytes, self.arena_bytes) = (0, 0);
        self.failure.clear();
        self.filter_mask = None;
    }

    /// Attaches a 64-row filter bitmask captured alongside this batch's selection index.
    pub fn set_filter_mask(&mut self, mask: FilterMask) {
        self.filter_mask = Some(mask);
    }

    /// Returns the attached 64-row filter bitmask, if any.
    pub fn filter_mask(&self) -> Option<&FilterMask> {
        self.filter_mask.as_ref()
    }

    /// Returns the address of the primary selection row list, or 0 when empty.
    pub fn rows_ptr(&self) -> u64 {
        // SAFETY: `self.rows` is valid while `self` is borrowed.
        if unsafe { (&*self.rows).is_empty() } {
            0
        } else {
            self.rows as *const u32 as u64
        }
    }

    /// Ends the batch, which has `rows` rows. `failure` is the error that ended the input
    /// behind them.
    pub fn end(&mut self, rows: usize, failure: Option<&CellError>) -> KernelResult<()> {
        let added = self.buffers.get_mut(self.described..self.used_buffers);
        for buffer in added.unwrap_or_default() {
            if let Some(column) = self.columns.get_mut(buffer.column) {
                let (count, index) = buffer.picked.unwrap_or((rows, 0));
                *column = ColumnDesc { index, ..buffer.describe(count)? };
            }
        }
        self.described = self.used_buffers;
        if let Some(&failure) = failure {
            // SAFETY: the data of an error lasts as long as the error.
            unsafe { self.failure.push(failure) }?;
        }
        let mut written = self.text_bytes;
        let mut allocated = self.failure.allocated();
        for (at, buffer) in self.buffers.iter().enumerate() {
            allocated += buffer.allocated();
            written += if at < self.used_buffers {
                buffer.written
            } else {
                0
            };
        }
        for (at, list) in self.lists.iter().enumerate() {
            allocated += list.rows.capacity() * size_of::<u32>();
            written += if at < self.used_lists {
                rows * size_of::<u32>()
            } else {
                0
            };
        }
        let values = self.values.desc();
        allocated += values.capacity as usize;
        if self.has_values {
            written += values.written as usize;
        }
        self.own_bytes = allocated;
        allocated += self.arena_bytes;
        for held in self.held.iter() {
            allocated += held.desc.allocated as usize;
            written += held.desc.written as usize;
        }
        self.desc = RowBatchDesc {
            rows: rows as u64,
            columns: self.columns.as_ptr() as u64,
            column_count: self.columns.len() as u64,
            failure: self
                .failure()
                .map_or(0, |failure| failure as *const _ as u64),
            allocated: allocated as u64,
            written: written as u64,
            held: (self.held.len() + self.texts.len() + self.shared.len()) as u64,
        };
        Ok(())
    }

    /// What Java reads, at an address that stays the same.
    pub fn desc(&self) -> *const RowBatchDesc {
        &self.desc
    }

    /// The rows of the batch, once it ended.
    pub fn rows(&self) -> usize {
        self.desc.rows as usize
    }

    /// The bytes that the rows take of what the batch allocated, once it ended.
    pub fn written(&self) -> usize {
        self.desc.written as usize
    }

    /// The columns of the batch, once it ended.
    pub fn columns(&self) -> &[ColumnDesc] {
        &self.columns
    }

    /// The error that ended the input.
    pub fn failure(&self) -> Option<&CellError> {
        self.failure.records().first()
    }

    /// Makes the first `count` of `rows` those that [`RowBatch::select`] picks. The batch
    /// takes the list, and gives one back that is at least as long and holds anything.
    pub fn take_rows(&mut self, rows: &mut AcVec<u32>, count: usize) -> KernelResult<()> {
        self.take_rows_from(rows, count, 0)
    }

    /// As [`RowBatch::take_rows`], of rows whose numbers count from `first`: a column that starts
    /// with its physical row `first` then needs no other list.
    pub fn take_rows_from(
        &mut self,
        rows: &mut AcVec<u32>,
        count: usize,
        first: u32,
    ) -> KernelResult<()> {
        let start = i32::try_from(first).map_err(|_| {
            KernelError::invalid(format!("first row exceeds i32::MAX [first={first}]"))
        })?;
        let first_list = self.used_lists;
        let list = self.add_list((0, start, 1))?;
        if list.rows.len() < rows.len() {
            if let Err(err) = list.rows.resize(rows.len(), 0) {
                self.used_lists = first_list;
                return Err(err.into());
            }
        }
        std::mem::swap(&mut list.rows, rows);
        let selected: *const [u32] = list.rows.get(..count).unwrap_or(&list.rows);
        self.rows_from = first;
        self.first_list = first_list;
        self.rows = selected;
        Ok(())
    }

    /// Makes `rows` those that [`RowBatch::select`] picks.
    pub fn list_rows(&mut self, rows: impl ExactSizeIterator<Item = u32>) -> KernelResult<()> {
        self.rows_from = 0;
        self.first_list = self.used_lists;
        let list = self.add_list(IDENTITY)?;
        list.rows.clear();
        list.rows.extend(rows)?;
        self.rows = &list.rows[..];
        Ok(())
    }

    /// Makes a copy of `rows` those that [`RowBatch::select`] picks.
    pub fn copy_rows(&mut self, rows: &[u32]) -> KernelResult<()> {
        self.list_rows(rows.iter().copied())
    }

    /// Makes `rows` those that [`RowBatch::select`] picks.
    ///
    /// # Safety
    /// The list stays as it is for as long as the batch is read.
    pub unsafe fn borrow_rows(&mut self, rows: &[u32]) {
        self.rows_from = 0;
        self.first_list = self.used_lists;
        self.rows = rows;
    }

    fn add_list(&mut self, mapping: Mapping) -> KernelResult<&mut RowList> {
        if self.used_lists == self.lists.len() {
            let rows = AcVec::new_in(self.lists.allocator().clone());
            self.lists.push(RowList { mapping, rows })?;
        }
        let list = self.lists.get_mut(self.used_lists);
        let list = list.ok_or_else(|| KernelError::invalid("no list of rows"))?;
        list.mapping = mapping;
        self.used_lists += 1;
        Ok(list)
    }

    /// Makes room for `count` more columns at once.
    pub fn reserve(&mut self, count: usize) -> KernelResult<()> {
        Ok(self.columns.reserve(count)?)
    }

    /// Adds `column` as it is.
    pub fn add(&mut self, column: ColumnDesc) -> KernelResult<()> {
        Ok(self.columns.push(column)?)
    }

    /// Evaluates the program of `state` over the `rows` rows of `input`, and adds a column
    /// for each of `columns`: the one of `input` with this index, or the values of the root
    /// `!column`. Returns how many rows it evaluated, as those after them take long, see
    /// [`State::evaluate_into`], and the error of the first row that
    /// [ends the input](CellError::ends_batch), whose columns end before it.
    ///
    /// # Safety
    /// As for [`State::evaluate_into`].
    pub unsafe fn evaluate(
        &mut self,
        state: &mut State,
        input: &[ColumnDesc],
        rows: usize,
        options: Options,
        columns: &[i32],
    ) -> KernelResult<(usize, Option<&CellError>)> {
        // SAFETY: forwarded to the caller.
        unsafe { self.evaluate_with_mask(state, input, rows, options, columns, None) }
    }

    /// As [`RowBatch::evaluate`], optionally activating a 64-row filter bitmask so fixed-width
    /// column reads use SIMD mask compression instead of scalar gather.
    ///
    /// # Safety
    /// As for [`RowBatch::evaluate`].
    pub unsafe fn evaluate_with_mask(
        &mut self,
        state: &mut State,
        input: &[ColumnDesc],
        rows: usize,
        options: Options,
        columns: &[i32],
        active_mask: Option<&FilterMask>,
    ) -> KernelResult<(usize, Option<&CellError>)> {
        self.has_values = true;
        let _index_cache = enter_index_cache();
        let _mask_guard = active_mask.map(|mask| {
            // SAFETY: `mask.words` stays alive for the duration of this call.
            unsafe {
                enter_active_mask(ActiveMask {
                    index_ptr: mask.index_ptr,
                    base_row: mask.base_row,
                    total_rows: mask.total_rows,
                    kept_rows: mask.kept_rows,
                    words: mask.words.as_ptr(),
                })
            }
        });
        // SAFETY: forwarded to the caller.
        let done = unsafe { state.evaluate_into(&mut self.values, input, rows, options) }?;
        for &column in columns {
            let column = if column < 0 {
                let root = !column as usize;
                let output = self.values.outputs().get(root);
                output
                    .zip(state.root_type(root))
                    .map(|(output, ty)| output.column(ty))
            } else {
                input.get(column as usize).copied()
            };
            let column = column.ok_or_else(|| KernelError::invalid("no such column"))?;
            self.add(column)?;
        }
        Ok((done, self.values.failure()))
    }

    /// Evaluates an infallible fixed-output projection densely on the pre-filter `dense_input`
    /// columns (borrowing them via `input::lend` with zero gathers), compacts each owned output
    /// buffer in-place using the 64-row filter `mask`, and passes through input columns from
    /// `filtered_input`. Returns `Ok(true)` on success or `Ok(false)` if any output could not be
    /// compacted in-place (caller falls back to [`Self::evaluate_with_mask`]).
    ///
    /// # Safety
    /// `dense_input` must describe valid memory for `mask.total_rows` rows matching `filtered_input`
    /// filtered by `mask`, and as for [`State::evaluate_into`].
    pub unsafe fn evaluate_dense_masked(
        &mut self,
        state: &mut State,
        dense_input: &[ColumnDesc],
        filtered_input: &[ColumnDesc],
        mask: &FilterMask,
        options: Options,
        columns: &[i32],
    ) -> KernelResult<bool> {
        self.has_values = true;
        let _index_cache = enter_index_cache();
        // SAFETY: forwarded to the caller.
        let done = unsafe {
            state.evaluate_into(&mut self.values, dense_input, mask.total_rows, options)
        }?;
        if done != mask.total_rows || self.values.failure().is_some() {
            return Ok(false);
        }
        let tier = Tier::detect();
        let root_count = self.values.outputs().len();
        for root in 0..root_count {
            let Some(ty) = state.root_type(root) else {
                return Ok(false);
            };
            let Some(width) = ty.vector_width() else {
                return Ok(false);
            };
            if !self.values.compact_fixed_in_place(
                root,
                width,
                &mask.words,
                mask.total_rows,
                mask.kept_rows,
                tier,
            ) {
                return Ok(false);
            }
        }
        for &column in columns {
            let col = if column < 0 {
                let root = !column as usize;
                self.values
                    .outputs()
                    .get(root)
                    .zip(state.root_type(root))
                    .map(|(output, ty)| output.column(ty))
            } else {
                filtered_input.get(column as usize).copied()
            };
            let col = col.ok_or_else(|| KernelError::invalid("no such column"))?;
            self.add(col)?;
        }
        Ok(true)
    }

    /// Keeps `batch`, at whose memory columns of this one point, until this one is cleared.
    pub fn hold(&mut self, batch: &Arc<RowBatch, QdbAllocator>) -> KernelResult<()> {
        self.held.push(Arc::clone(batch))?;
        self.desc.held += 1;
        self.count(batch);
        Ok(())
    }

    /// Counts the bytes of `batch`, at whose memory columns of this one point, as its own.
    pub fn count(&mut self, batch: &RowBatch) {
        self.desc.allocated += batch.desc.allocated;
        self.desc.written += batch.desc.written;
    }

    /// Keeps texts at which columns of the batch point until it is cleared. `written` bytes of
    /// them, and `allocated` bytes of their arena, count as its own.
    pub fn hold_texts(
        &mut self,
        texts: HeldTexts,
        written: usize,
        allocated: usize,
    ) -> KernelResult<()> {
        self.text_bytes += written;
        self.arena_bytes += allocated;
        Ok(self.texts.push(texts)?)
    }

    /// Picks the columns of the batch, once it ended: those with the indexes `places`, in this
    /// order, and for a negative one a column that no batch has: for -1 a BOOLEAN that is true
    /// in every row, and for any other an absent one.
    pub fn arrange(&mut self, places: &[i32], scratch: &mut AcVec<ColumnDesc>) -> KernelResult<()> {
        scratch.clear();
        for &place in places {
            let column = match place {
                -1 => Some(all_true()),
                ..-1 => Some(ColumnDesc { layout: layout::ABSENT, ..ColumnDesc::default() }),
                _ => self.columns.get(place as usize).copied(),
            };
            scratch.push(column.ok_or_else(|| KernelError::invalid("no such column"))?)?;
        }
        std::mem::swap(&mut self.columns, scratch);
        self.desc.columns = self.columns.as_ptr() as u64;
        self.desc.column_count = self.columns.len() as u64;
        Ok(())
    }

    /// Adds the rows of `column` that the last list names. It reads no value: the new
    /// column maps its rows onto the same memory.
    ///
    /// # Safety
    /// The list holds rows of the batch of `column`.
    pub unsafe fn select(&mut self, column: &ColumnDesc) -> KernelResult<()> {
        if column.layout == layout::ABSENT {
            return self.add(ColumnDesc {
                index: 0,
                identity_start: 0,
                identity_step: 0,
                ..*column
            });
        }
        let mapping = (column.index, column.identity_start, column.identity_step);
        // the same value in every row
        if mapping.0 == 0 && mapping.2 == 0 {
            return self.add(*column);
        }
        // SAFETY: `self.rows` is valid while `self` is borrowed.
        if unsafe { (&*self.rows).is_empty() } {
            return self.add(ColumnDesc {
                index: 0,
                identity_start: 0,
                identity_step: 1,
                ..*column
            });
        }
        let is_listed = mapping == (0, self.rows_from as i32, 1);
        let index = match is_listed {
            true => self.rows as *const u32,
            false => {
                let lists = self.lists.get(self.first_list..self.used_lists);
                let mut lists = lists.unwrap_or_default().iter();
                match lists.find(|list| list.mapping == mapping) {
                    Some(list) => list.rows.as_ptr(),
                    // SAFETY: forwarded to the caller.
                    None => unsafe { self.compose(mapping) }?,
                }
            }
        };
        self.add(ColumnDesc { index: index as u64, ..*column })
    }

    /// # Safety
    /// As for [`RowBatch::select`].
    unsafe fn compose(&mut self, mapping: Mapping) -> KernelResult<*const u32> {
        // Extract raw `(ptr, len)` before mutating `self.lists` so no `&[u32]` aliases
        // `&mut self` across `self.add_list`. Each list's `AcVec<u32>` heap buffer stays
        // pinned even if `self.lists` reallocates its outer vector.
        let rows_ptr = self.rows as *const u32;
        // SAFETY: the batch owns the list, or the caller of `borrow_rows` keeps it.
        let rows_len = unsafe { (&*self.rows).len() };
        if rows_len == 0 {
            return Ok(std::ptr::null());
        }
        let first = self.rows_from;
        let target_vec = &mut self.add_list(mapping)?.rows;
        target_vec.clear();
        target_vec.reserve(rows_len)?;
        // SAFETY: `target_vec` is empty with capacity >= `rows_len`, and `compose_from_uninit`
        // initializes every slot before `set_len(rows_len)`.
        let spare = unsafe {
            std::slice::from_raw_parts_mut(
                target_vec.as_mut_ptr().cast::<MaybeUninit<u32>>(),
                rows_len,
            )
        };
        // SAFETY: `rows_ptr` points to `rows_len` readable `u32` elements disjoint from `spare`.
        let rows = unsafe { std::slice::from_raw_parts(rows_ptr, rows_len) };
        // SAFETY: forwarded to the caller; `compose_from_uninit` initializes every slot in `spare`.
        unsafe {
            compose_from_uninit(mapping, first, rows, spare, Tier::detect());
            target_vec.set_len(rows_len);
        }
        Ok(target_vec.as_ptr())
    }

    /// The memory of `count` more columns, and the place of the first in the batch.
    fn add_buffers(&mut self, count: usize) -> KernelResult<(&mut [ColumnBuffer], usize)> {
        let (first, column) = (self.used_buffers, self.columns.len());
        self.used_buffers += count;
        if self.buffers.capacity() == 0 {
            // most batches are for one query, which adds its columns at once
            self.buffers = AcVec::with_capacity_in(count, self.buffers.allocator().clone())?;
        }
        while self.buffers.len() < self.used_buffers {
            let buffer = ColumnBuffer::new(SqlType::LONG, self.buffers.allocator())?;
            self.buffers.push(buffer)?;
        }
        if self.columns.capacity() == 0 {
            self.columns = AcVec::with_capacity_in(count, self.buffers.allocator().clone())?;
        }
        self.reserve(count)?;
        for _ in 0..count {
            // the end of the batch describes it
            self.add(ColumnDesc::default())?;
        }
        let buffers = self.buffers.get_mut(first..self.used_buffers);
        Ok((buffers.unwrap_or_default(), column))
    }

    /// Adds a column of each of `types`, whose values the caller writes to
    /// [`RowBatch::added_columns`] before the batch ends.
    pub fn add_columns(
        &mut self,
        types: impl ExactSizeIterator<Item = SqlType>,
    ) -> KernelResult<()> {
        let (buffers, first) = self.add_buffers(types.len())?;
        for ((at, buffer), ty) in (first..).zip(buffers).zip(types) {
            buffer.begin(ty, 0, at)?;
        }
        Ok(())
    }

    /// The types and the memory of the columns that the batch holds the values of, those since its
    /// last end.
    pub fn added_columns(&mut self) -> impl ExactSizeIterator<Item = (SqlType, &mut OwnedVector)> {
        let buffers = self.buffers.get_mut(self.described..self.used_buffers);
        let buffers = buffers.unwrap_or_default().iter_mut();
        buffers.map(|buffer| (buffer.ty, &mut buffer.vector))
    }

    /// Adds the column of type `ty` whose values, and the errors of the cells that failed,
    /// `write` computes: one for each row, or one for all.
    pub fn compute(
        &mut self,
        ty: SqlType,
        symbols: u64,
        write: impl FnOnce(&mut OwnedVector, &mut CellErrors) -> KernelResult<()>,
    ) -> KernelResult<()> {
        let (buffers, column) = self.add_buffers(1)?;
        let Some(buffer) = buffers.first_mut() else {
            return Ok(());
        };
        buffer.begin(ty, symbols, column)?;
        write(&mut buffer.vector, &mut buffer.errors)
    }

    /// As [`RowBatch::compute`], for `count` values, of which each row reads the one that the
    /// last list names: rows that repeat a value share it.
    ///
    /// # Safety
    /// The list holds numbers below `count`.
    pub unsafe fn compute_picked(
        &mut self,
        (ty, symbols): (SqlType, u64),
        count: usize,
        write: impl FnOnce(&mut OwnedVector, &mut CellErrors) -> KernelResult<()>,
    ) -> KernelResult<()> {
        if self.rows_from != 0 {
            return Err(KernelError::invalid(
                "rows that do not count from the first value",
            ));
        }
        // SAFETY: `self.rows` is valid while `self` is borrowed.
        let index = if unsafe { (&*self.rows).is_empty() } {
            0
        } else {
            self.rows as *const u32 as u64
        };
        self.compute(ty, symbols, write)?;
        if let Some(buffer) = self.buffers.get_mut(self.used_buffers - 1) {
            buffer.picked = Some((count, index));
        }
        Ok(())
    }

    /// Adds the values `fields` of the rows at `rows`. `symbols` has the address of the
    /// dictionary of each value of the layout, 0 for one that is no SYMBOL. With `is_far`
    /// the rows lie apart in memory larger than the caches: [`FAR_ROWS`] rows at a time go
    /// through all columns then, after their lines were asked for.
    ///
    /// # Safety
    /// Each address is that of a row of `layout` that no one writes, whose texts are
    /// readable.
    pub unsafe fn gather(
        &mut self,
        layout: &RowLayout,
        fields: &[u32],
        rows: &[u64],
        symbols: &[u64],
        failed: &FailedCells,
        is_far: bool,
    ) -> KernelResult<()> {
        let stride = layout.stride();
        let (buffers, first_column) = self.add_buffers(fields.len())?;
        for (at, (buffer, &index)) in buffers.iter_mut().zip(fields).enumerate() {
            let symbols = symbols.get(index as usize).copied().unwrap_or(0);
            let ty = layout.field(index as usize)?.ty;
            buffer.begin(ty, symbols, first_column + at)?;
        }
        // the kernel that found a row read its first bytes, and so all of a short row
        let is_far = is_far && stride > SHORT_ROW;
        let size = if is_far { FAR_ROWS } else { rows.len() };
        let mut first = 0;
        loop {
            let chunk = first..rows.len().min(first + size);
            if is_far {
                for &row in rows.get(chunk.clone()).unwrap_or_default() {
                    prefetch_read(row as *const u8);
                    prefetch_read((row as usize + stride - 8) as *const u8);
                }
            }
            for (buffer, &index) in buffers.iter_mut().zip(fields) {
                let field = layout.field(index as usize)?;
                // SAFETY: forwarded to the caller.
                unsafe { gather(field, rows, chunk.clone(), &mut buffer.vector) }?;
            }
            first = chunk.end;
            if first == rows.len() {
                break;
            }
        }
        if failed.is_empty() {
            return Ok(());
        }
        for (buffer, &index) in buffers.iter_mut().zip(fields) {
            for (at, &row) in rows.iter().enumerate() {
                if let Some(error) = failed.find(row, index) {
                    // SAFETY: the data of an error lasts as long as the rows.
                    unsafe { buffer.errors.push(CellError { row: at as u32, ..*error }) }?;
                }
            }
        }
        Ok(())
    }

    /// Copies the texts that computed columns point at into the batch, which then outlives
    /// them.
    ///
    /// # Safety
    /// The texts are readable.
    pub unsafe fn keep_texts(&mut self) -> KernelResult<()> {
        for buffer in self.buffers.iter_mut().take(self.used_buffers) {
            // SAFETY: forwarded to the caller.
            unsafe { buffer.keep_texts() }?;
        }
        Ok(())
    }

    /// Returns whether every non-empty VARCHAR view in `self.buffers` points inside its own arena.
    pub fn owns_all_varchar_texts(&self) -> bool {
        for buffer in self.buffers.iter().take(self.used_buffers) {
            if buffer.ty != SqlType::VARCHAR {
                continue;
            }
            let Ok(views) = buffer.vector.values::<View>() else {
                return false;
            };
            let arena = buffer.vector.arena();
            let mut near = 0;
            for view in views {
                if !view.is_null() && !view.is_empty() && !arena.holds(view.address(), &mut near) {
                    return false;
                }
            }
        }
        true
    }

    /// Shares the backing memory of the variable-width column described by `desc` when this
    /// [`RowBatch`] owns it and the live values for `rows` fill at least half of its buffer.
    ///
    /// # Safety
    /// `desc` describes readable memory for `rows` rows produced by this `RowBatch`, and no other
    /// thread reads or mutates `self` concurrently.
    pub unsafe fn share_column(
        &mut self,
        desc: &ColumnDesc,
        rows: usize,
        ty: SqlType,
    ) -> KernelResult<Option<HeldOutput>> {
        if rows == 0 || desc.error_count != 0 {
            return Ok(None);
        }
        if let Some(existing) = self.shared.iter().find(|s| s.matches(desc)) {
            // SAFETY: forwarded to the caller.
            return if unsafe { existing.validates(desc, rows) } {
                Ok(Some(Arc::clone(existing)))
            } else {
                Ok(None)
            };
        }
        self.shared.reserve(1)?;
        for buffer in self.buffers.iter_mut().take(self.used_buffers) {
            let ext = (desc.layout == layout::VARCHAR_SLICE).then(|| buffer.vector.arena_mut());
            // SAFETY: forwarded to the caller.
            if let Some((held, detached)) = unsafe { buffer.buffer.try_share(desc, rows, ty, ext) }?
            {
                self.own_bytes = self.own_bytes.saturating_sub(detached);
                self.desc.allocated = self.desc.allocated.saturating_sub(detached as u64);
                self.shared.push(Arc::clone(&held))?;
                self.desc.held += 1;
                return Ok(Some(held));
            }
        }
        if self.has_values {
            let before = self.values.desc().capacity;
            // SAFETY: forwarded to the caller.
            if let Some(held) = unsafe { self.values.share_column(desc, rows, ty) }? {
                let detached = before.saturating_sub(self.values.desc().capacity);
                self.own_bytes = self.own_bytes.saturating_sub(detached as usize);
                self.desc.allocated = self.desc.allocated.saturating_sub(detached);
                self.shared.push(Arc::clone(&held))?;
                self.desc.held += 1;
                return Ok(Some(held));
            }
        }
        Ok(None)
    }
}

/// The BOOLEAN column that is true in every row.
fn all_true() -> ColumnDesc {
    static TRUE: u8 = 1;
    ColumnDesc {
        layout: layout::FIXED,
        ty: SqlType::BOOLEAN.code(),
        data: &raw const TRUE as u64,
        data_size: 1,
        ..ColumnDesc::default()
    }
}

/// Writes the physical row that each of `rows` reads through `mapping`.
///
/// # Safety
/// The index of `mapping`, unless it is 0, holds an int for each of `rows`.
pub unsafe fn compose(mapping: Mapping, rows: &[u32], target: &mut [u32]) {
    let len = rows.len().min(target.len());
    // SAFETY: `u32` and `MaybeUninit<u32>` have identical layout; forwarded to the caller.
    let uninit = unsafe {
        std::slice::from_raw_parts_mut(target.as_mut_ptr().cast::<MaybeUninit<u32>>(), len)
    };
    // SAFETY: forwarded to the caller.
    unsafe { compose_from_uninit(mapping, 0, &rows[..len], uninit, Tier::detect()) };
}

/// As [`compose`], writing directly into uninitialized `target` slots without prior zeroing,
/// dispatched to the active SIMD tier (`expr.md` #2).
///
/// # Safety
/// The index of `mapping`, unless it is 0, holds an int for each of `rows`. `rows.len() == target.len()`.
#[inline]
unsafe fn compose_from_uninit(
    mapping: Mapping,
    first: u32,
    rows: &[u32],
    target: &mut [MaybeUninit<u32>],
    tier: Tier,
) {
    struct ComposeTask<'a> {
        mapping: Mapping,
        first: u32,
        rows: &'a [u32],
        target: &'a mut [MaybeUninit<u32>],
    }

    impl SimdTask for ComposeTask<'_> {
        type Output = ();

        #[inline(always)]
        fn run<S: Simd>(self, _: S) {
            let Self { mapping: (index, start, step), first, rows, target } = self;
            if index == 0 {
                if step == 1 {
                    let delta = start.wrapping_sub(first as i32) as u32;
                    for (dst, &row) in target.iter_mut().zip(rows) {
                        dst.write(row.wrapping_add(delta));
                    }
                    return;
                }
                if step == -1 {
                    let base = start.wrapping_add(first as i32) as u32;
                    for (dst, &row) in target.iter_mut().zip(rows) {
                        dst.write(base.wrapping_sub(row));
                    }
                    return;
                }
                let base = start.wrapping_sub(step.wrapping_mul(first as i32));
                for (dst, &row) in target.iter_mut().zip(rows) {
                    dst.write(base.wrapping_add(step.wrapping_mul(row as i32)) as u32);
                }
                return;
            }
            let index = (index as *const u32).wrapping_sub(first as usize);
            for (dst, &row) in target.iter_mut().zip(rows) {
                // SAFETY: forwarded to the caller.
                dst.write(unsafe { index.wrapping_add(row as usize).read_unaligned() });
            }
        }
    }

    dispatch(tier, ComposeTask { mapping, first, rows, target });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::tests::layouts::{utf16, Column};
    use crate::kernel::fixtures::{cell_error, long, null_of, read, Cell, Row};
    use crate::kernel::BATCH_ROWS;

    fn text(text: &str) -> Cell {
        Some(text.as_bytes().to_vec())
    }

    #[test]
    fn a_batch_maps_its_rows_onto_columns_of_every_mapping() {
        let tas = TestAllocatorState::new();
        let mut batch = RowBatch::new(&tas.allocator());
        let values = Column::fixed(SqlType::LONG, &(0..20).map(long).collect::<Vec<_>>());
        let index: Vec<i32> = (0..10).map(|row| (row * 7) % 20).collect();
        let index_address = index.as_ptr() as u64;
        // the index, the start and the step, and what they tell of a row
        type Physical<'a> = &'a dyn Fn(usize) -> usize;
        let columns: [(Mapping, Physical); 6] = [
            ((0, 0, 1), &|row| row),
            ((0, 9, -1), &|row| 9 - row),
            ((0, 5, 0), &|_| 5),
            ((index_address, 0, 0), &|row| (row * 7) % 20),
            ((0, 9, -1), &|row| 9 - row),
            ((index_address, 0, 0), &|row| (row * 7) % 20),
        ];
        let descs = columns.map(|((index, start, step), _)| ColumnDesc {
            index,
            identity_start: start,
            identity_step: step,
            ..values.desc()
        });
        let absent = ColumnDesc { ty: SqlType::LONG.code(), ..ColumnDesc::default() };
        let mut own = AcVec::new_in(tas.allocator());
        // two lists of rows, as a join picks those of either side
        let lists = [&[1u32, 1, 4, 9, 0][..], &[0, 2, 2, 8, 7][..]];
        for (is_borrowed, first) in [(false, 0), (true, 0), (false, 3)] {
            batch.clear();
            let mut expected: Vec<Row> = vec![vec![]; 5];
            for rows in lists {
                // SAFETY: the lists last, and hold rows of the columns.
                unsafe {
                    if is_borrowed {
                        batch.borrow_rows(rows);
                    } else {
                        own.clear();
                        own.extend(rows.iter().map(|row| row + first)).unwrap();
                        own.push(77).unwrap();
                        batch.take_rows_from(&mut own, rows.len(), first).unwrap();
                        assert!(
                            own.len() > rows.len(),
                            "a driver gets room for its next list"
                        );
                    }
                    for desc in &descs {
                        batch.select(desc).unwrap();
                    }
                    batch.select(&absent).unwrap();
                }
                for (expected, &row) in expected.iter_mut().zip(rows) {
                    let physical = columns.iter().map(|(_, physical)| physical(row as usize));
                    expected.extend(physical.map(|row| long(row as i64)));
                    expected.push(null_of(SqlType::LONG));
                }
            }
            batch.end(5, None).unwrap();
            assert_eq!(read(batch.columns(), batch.rows()), expected);
            let index = |column: usize| batch.columns()[column].index;
            assert_eq!(
                (index(1), index(3)),
                (index(4), index(5)),
                "one list per mapping"
            );
            assert_ne!(index(1), index(8), "each side has its own");
            assert_eq!(index(2), 0, "a constant column needs none");
        }
    }

    #[test]
    fn wave4a_compose_from_uninit_all_mappings_and_tiers() {
        use crate::kernel::simd::Isa;
        let idx_table: Vec<u32> = (0..128).map(|i| (i * 13 + 5) % 97).collect();
        let rows: Vec<u32> = (0..67).map(|i| (i + 10) as u32).collect();
        let mappings: [(Mapping, u32); 4] = [
            ((0, 20, 1), 10),
            ((0, 100, -1), 10),
            ((0, 7, 3), 10),
            ((idx_table.as_ptr() as u64, 0, 0), 10),
        ];
        for &isa in Isa::ALL {
            if !isa.is_supported() {
                continue;
            }
            let tier = Tier::new(isa).unwrap();
            for &(mapping, first) in &mappings {
                let mut uninit = vec![MaybeUninit::<u32>::uninit(); rows.len()];
                unsafe { compose_from_uninit(mapping, first, &rows, &mut uninit, tier) };
                let out: Vec<u32> = uninit
                    .into_iter()
                    .map(|v| unsafe { v.assume_init() })
                    .collect();
                let expected: Vec<u32> = rows
                    .iter()
                    .map(|&r| {
                        let local = (r - first) as usize;
                        if mapping.0 == 0 {
                            (mapping.1 + mapping.2 * local as i32) as u32
                        } else {
                            idx_table[local]
                        }
                    })
                    .collect();
                assert_eq!(out, expected, "isa={isa:?} mapping={mapping:?}");
            }
        }
    }

    #[test]
    fn picked_columns_may_be_true_or_absent_in_every_row() {
        let tas = TestAllocatorState::new();
        let mut batch = RowBatch::new(&tas.allocator());
        let mut scratch = AcVec::new_in(tas.allocator());
        let written = write(&mut batch, 0, 7);
        batch.arrange(&[-2, 1, -1, 0], &mut scratch).unwrap();
        assert_eq!(batch.columns()[0].layout, layout::ABSENT);
        let picked = |row: &Row| vec![row[1].clone(), Some(vec![1]), row[0].clone()];
        let expected: Vec<Row> = written.iter().map(picked).collect();
        assert_eq!(read(&batch.columns()[1..], 3), expected);
        let error = batch.arrange(&[4], &mut scratch);
        assert!(error.is_err(), "the batch has four columns");
    }

    /// Writes the batch as one of three operators does.
    fn write(batch: &mut RowBatch, shape: usize, row: i64) -> Vec<Row> {
        batch.clear();
        let words = |vector: &mut OwnedVector, rows: usize| {
            for (at, value) in vector.dense::<i64>(rows)?.iter_mut().enumerate() {
                *value = row + at as i64;
            }
            Ok(())
        };
        let strings = |at: i64| format!("the text {:06} of a row", row + at);
        let rows: Vec<Row> = match shape {
            0 => {
                batch
                    .compute(SqlType::LONG, 0, |vector, _| words(vector, 3))
                    .unwrap();
                let marks = |vector: &mut OwnedVector, _: &mut CellErrors| vector.set_scalar(1u8);
                batch.compute(SqlType::BOOLEAN, 0, marks).unwrap();
                let marked = |at| vec![long(row + at), Some(vec![1])];
                (0..3).map(marked).collect()
            }
            1 => {
                for ty in [SqlType::VARCHAR, SqlType::STRING] {
                    let write = |vector: &mut OwnedVector, _: &mut CellErrors| {
                        let (views, arena) = vector.views(4)?;
                        for (at, view) in views.iter_mut().enumerate() {
                            let mut text = strings(at as i64).into_bytes();
                            if ty == SqlType::STRING {
                                text = utf16(&strings(at as i64));
                            }
                            *view = View::of_bytes(ty, arena.store(&text, 2)?)?;
                        }
                        views[2] = View::NULL;
                        Ok(())
                    };
                    batch.compute(ty, 0, write).unwrap();
                }
                let mut rows: Vec<Row> = (0..4)
                    .map(|at| vec![text(&strings(at)), Some(utf16(&strings(at)))])
                    .collect();
                rows[2] = vec![None, None];
                rows
            }
            _ => vec![],
        };
        batch.end(rows.len(), None).unwrap();
        rows
    }

    #[test]
    fn operators_of_any_shape_write_a_batch_in_turn() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut batch = RowBatch::new(&allocator);
        let address = batch.desc();
        let mut used = vec![];
        for run in 0..12 {
            let rows = write(&mut batch, run % 3, 1_000 * run as i64);
            assert_eq!(read(batch.columns(), batch.rows()), rows);
            // SAFETY: the batch is live.
            let desc = unsafe { &*address };
            assert_eq!(desc.rows as usize, rows.len());
            assert_eq!(desc.columns, batch.columns().as_ptr() as u64);
            assert_eq!(desc.column_count as usize, batch.columns().len());
            assert_eq!(desc.failure, 0);
            assert!(desc.allocated as usize <= tas.rss_mem_used());
            assert!(desc.written <= desc.allocated);
            if run % 3 == 0 {
                assert_eq!(
                    desc.written,
                    3 * 8 + 1,
                    "three words and a mark for all rows"
                );
            }
            used.push(tas.rss_mem_used());
        }
        assert_eq!(used[2], used[11], "each shape finds the memory it needs");
    }

    #[test]
    fn a_renewed_batch_holds_nothing() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut other = RowBatch::new(&allocator);
        write(&mut other, 1, 0);
        let other = Arc::try_new_in(other, allocator.clone()).unwrap();
        let mut batch = RowBatch::new(&allocator);
        let rows = write(&mut batch, 0, 0);
        batch.hold(&other).unwrap();
        batch.renew(&mut Excess::new(0));
        assert_eq!((batch.rows(), batch.columns().len()), (0, 0));
        assert_eq!(Arc::strong_count(&other), 1);
        drop(other);
        let kept = tas.rss_mem_used();
        assert_eq!(write(&mut batch, 0, 0), rows);
        assert_eq!(
            tas.rss_mem_used(),
            kept,
            "the rows find the memory of the last ones"
        );
        // one byte too many frees one list, and the others stay
        let mut excess = Excess::new(1);
        batch.renew(&mut excess);
        assert!(!excess.takes(1));
        assert!((1..kept).contains(&tas.rss_mem_used()));
        assert_eq!(write(&mut batch, 0, 0), rows);
        // nothing stays when all of it is too much
        batch.renew(&mut Excess::new(kept));
        assert_eq!(tas.rss_mem_used(), 0);
        assert_eq!(write(&mut batch, 0, 0), rows);
    }

    #[test]
    fn a_renewed_batch_lets_go_of_the_vector_of_an_operator() {
        let tas = TestAllocatorState::new();
        let operator = TestAllocatorState::new();
        let mut batch = RowBatch::new(&tas.allocator());
        let mut own = OwnedVector::new(1, operator.allocator());
        own.dense::<u8>(3).unwrap().fill(1);
        batch
            .compute(SqlType::BOOLEAN, 0, |marks, _| {
                std::mem::swap(marks, &mut own);
                Ok(())
            })
            .unwrap();
        batch.end(3, None).unwrap();
        drop(own);
        assert!(operator.rss_mem_used() > 0);
        batch.renew(&mut Excess::new(0));
        assert_eq!(
            operator.rss_mem_used(),
            0,
            "the operator's memory ends first"
        );
        let rows = write(&mut batch, 0, 0);
        assert_eq!(read(batch.columns(), batch.rows()), rows);
    }

    #[test]
    fn another_operator_adds_columns_to_a_batch_that_ended() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut held = Arc::new_in(RowBatch::new(&allocator), allocator.clone());
        write(Arc::get_mut(&mut held).unwrap(), 0, 5);
        let mut batch = RowBatch::new(&allocator);
        let texts = write(&mut batch, 1, 70);
        batch.hold(&held).unwrap();
        let (first, written) = (batch.columns().to_vec(), batch.written());
        batch
            .compute(SqlType::LONG, 0, |vector, _| {
                vector.dense::<i64>(4)?.copy_from_slice(&[4, 3, 2, 1]);
                Ok(())
            })
            .unwrap();
        batch.end(4, None).unwrap();
        let with_longs = texts.into_iter().zip([4, 3, 2, 1]);
        let expected: Vec<_> = with_longs
            .map(|(texts, value)| [texts, vec![long(value)]].concat())
            .collect();
        assert_eq!(read(batch.columns(), 4), expected);
        let places = |columns: &[ColumnDesc]| -> Vec<_> {
            columns.iter().map(|desc| (desc.data, desc.aux)).collect()
        };
        assert_eq!(
            places(&batch.columns()[..2]),
            places(&first),
            "the second end leaves the columns of the first where they are"
        );
        assert_eq!(
            batch.written(),
            written + 4 * 8,
            "it counts what the batch holds"
        );
    }

    #[test]
    fn a_batch_that_keeps_its_texts_outlives_them() {
        let tas = TestAllocatorState::new();
        let mut batch = RowBatch::new(&tas.allocator());
        let mut source = b"a text that lies in a table, and another one".to_vec();
        let (one, other) = source.split_at(27);
        let view = |text: &[u8]| View::of_bytes(SqlType::VARCHAR, text).unwrap();
        batch
            .compute(SqlType::VARCHAR, 0, |vector, _| {
                let (views, arena) = vector.views(4)?;
                let own = View::of_bytes(SqlType::VARCHAR, arena.store(b"in the arena", 1)?)?;
                views.copy_from_slice(&[view(one), View::NULL, own, view(other)]);
                Ok(())
            })
            .unwrap();
        batch
            .compute(SqlType::VARCHAR, 0, |vector, _| {
                vector.set_scalar(view(other))
            })
            .unwrap();
        let borrowed = [view(other), view(one), View::NULL, view(one)];
        batch
            .compute(SqlType::VARCHAR, 0, |vector, _| {
                // SAFETY: the views last until the batch has copied them.
                unsafe {
                    vector
                        .vector_mut()
                        .borrow(borrowed.as_ptr() as *const u8, 4, false)
                };
                Ok(())
            })
            .unwrap();
        let (one, other) = (Some(one.to_vec()), Some(other.to_vec()));
        // SAFETY: the texts are there.
        unsafe { batch.keep_texts() }.unwrap();
        source.fill(0xEE);
        batch.end(4, None).unwrap();
        let expected = [
            vec![one.clone(), other.clone(), other.clone()],
            vec![None, other.clone(), one.clone()],
            vec![text("in the arena"), other.clone(), None],
            vec![other.clone(), other, one],
        ];
        assert_eq!(read(batch.columns(), 4), expected);
    }

    #[test]
    fn rows_that_share_their_texts_take_a_few_copies() {
        const SIZE: usize = 10_000;
        let bytes: Vec<u8> = (0..200 * SIZE).map(|at| (at % 251) as u8).collect();
        let address = bytes.as_ptr() as u64;
        // texts whose copies have the same first place
        let place = place_of_copy(address);
        let starts = (0..bytes.len() - SIZE).step_by(8);
        let starts = starts.filter(|&start| place_of_copy(address + start as u64) == place);
        let texts: Vec<_> = starts
            .take(COPY_PLACES)
            .map(|start| &bytes[start..start + SIZE])
            .collect();
        assert_eq!(texts.len(), COPY_PLACES);
        let tas = TestAllocatorState::new();
        let mut batch = RowBatch::new(&tas.allocator());
        batch
            .compute(SqlType::VARCHAR, 0, |vector, _| {
                let (views, _) = vector.views(BATCH_ROWS)?;
                for (view, text) in views.iter_mut().zip(texts.iter().cycle()) {
                    *view = View::of_bytes(SqlType::VARCHAR, text)?;
                }
                Ok(())
            })
            .unwrap();
        // SAFETY: the texts are there.
        unsafe { batch.keep_texts() }.unwrap();
        batch.end(BATCH_ROWS, None).unwrap();
        let rows = read(batch.columns(), BATCH_ROWS).into_iter();
        for (cells, text) in rows.zip(texts.iter().cycle()) {
            assert_eq!(cells, [Some(text.to_vec())]);
        }
        let texts = batch.buffers[0].vector.arena_bytes();
        assert_eq!(texts, COPY_PLACES * SIZE);
    }

    #[test]
    fn a_batch_keeps_the_error_that_ended_its_input() {
        let tas = TestAllocatorState::new();
        let mut batch = RowBatch::new(&tas.allocator());
        let mut data = b"what failed".to_vec();
        let error = CellError {
            data: data.as_ptr() as u64,
            data_size: data.len() as u32,
            ..cell_error(42)
        };
        batch.end(0, Some(&error)).unwrap();
        data.fill(0);
        // SAFETY: the batch is live.
        let failure = unsafe { &*((*batch.desc()).failure as *const CellError) };
        assert_eq!((failure.position, failure.kind), (42, error.kind));
        // SAFETY: as above.
        assert_eq!(unsafe { failure.data() }, b"what failed");
        batch.clear();
        batch.end(0, None).unwrap();
        // SAFETY: as above.
        assert_eq!(unsafe { (*batch.desc()).failure }, 0);
    }

    #[test]
    fn rows_pick_from_computed_values() {
        let tas = TestAllocatorState::new();
        let mut batch = RowBatch::new(&tas.allocator());
        let texts: Vec<Vec<u8>> = (0..3).map(|at| vec![b'a' + at; 20 * at as usize]).collect();
        for (is_first, ty) in [(true, SqlType::VARCHAR), (false, SqlType::STRING)] {
            batch.clear();
            batch.copy_rows(&[2, 0, 1, 1, 2]).unwrap();
            // SAFETY: there are three values.
            unsafe {
                batch.compute_picked((ty, 0), 3, |vector, errors| {
                    let (views, _) = vector.views(3)?;
                    for (view, text) in views.iter_mut().zip(&texts) {
                        *view = View::of_bytes(ty, text)?;
                    }
                    errors.push(CellError { row: 1, ..cell_error(7) })
                })
            }
            .unwrap();
            // the next column has a value for each row again
            let ascending = |vector: &mut OwnedVector, _: &mut CellErrors| {
                let values = vector.dense::<i64>(5)?;
                (0..).zip(values).for_each(|(at, value)| *value = at);
                Ok(())
            };
            batch.compute(SqlType::LONG, 0, ascending).unwrap();
            batch.end(5, None).unwrap();
            let [picked, own] = batch.columns() else {
                panic!("two columns")
            };
            assert_eq!(
                (picked.error_count, own.index),
                (1, 0),
                "errors go by value"
            );
            if is_first {
                let without_errors = [ColumnDesc { error_count: 0, ..*picked }, *own];
                let expected = [2, 0, 1, 1, 2].iter().zip(0..);
                let expected: Vec<Row> = expected
                    .map(|(&at, row)| vec![Some(texts[at as usize].clone()), long(row)])
                    .collect();
                assert_eq!(read(&without_errors, 5), expected);
            }
        }
    }

    #[test]
    fn no_column_holds_a_type_without_values() {
        let tas = TestAllocatorState::new();
        let mut batch = RowBatch::new(&tas.allocator());
        let error = batch.compute(SqlType::of(0), 0, |_, _| Ok(())).unwrap_err();
        assert!(error.message().starts_with("no column holds a"));
    }

    #[test]
    fn empty_select_emits_zero_identity_index_and_compose_handles_list_growth() {
        let tas = TestAllocatorState::new();
        let mut batch = RowBatch::new(&tas.allocator());
        let values = Column::fixed(SqlType::LONG, &(0..16).map(long).collect::<Vec<_>>());
        let identity_desc = values.desc();
        let strided_desc = ColumnDesc {
            identity_start: 10,
            identity_step: -1,
            ..identity_desc
        };

        // Empty selection must emit index == 0, identity_start == 0, identity_step == 1 (never 0x4).
        batch.copy_rows(&[]).unwrap();
        // SAFETY: empty selection references no rows.
        unsafe {
            batch.select(&identity_desc).unwrap();
            batch.select(&strided_desc).unwrap();
        }
        batch.end(0, None).unwrap();
        for col in batch.columns() {
            assert_eq!(col.index, 0);
            assert_eq!(col.identity_start, 0);
            assert_eq!(col.identity_step, 1);
        }

        // Compose across many distinct mappings to force `self.lists` reallocation while
        // `self.rows` points into `self.lists[0].rows`.
        batch.clear();
        batch.copy_rows(&[3, 1, 0, 2]).unwrap();
        let mut expected_cols = Vec::new();
        for start in 0..12i32 {
            let desc = ColumnDesc {
                identity_start: start,
                identity_step: 1,
                ..identity_desc
            };
            // SAFETY: `start + row < 16` for every selected row in `0..=3`.
            unsafe { batch.select(&desc).unwrap() };
            expected_cols.push([3, 1, 0, 2].map(|r| long((start + r) as i64)));
        }
        batch.end(4, None).unwrap();
        let rows = read(batch.columns(), 4);
        assert_eq!(rows.len(), 4);
        for (col_idx, expected_col) in expected_cols.iter().enumerate() {
            for (row_idx, expected_cell) in expected_col.iter().enumerate() {
                assert_eq!(&rows[row_idx][col_idx], expected_cell);
            }
        }
    }

    #[test]
    fn share_column_counts_held_for_buffers_and_values_and_clears_on_clear() {
        use crate::kernel::expr::program::Program;
        use crate::kernel::expr::state::State;
        use crate::kernel::expr::tests::Writer;
        use crate::kernel::simd::Tier;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut batch = RowBatch::new(&alloc);

        // 1. Buffer-backed VARCHAR column shared via `share_column`.
        let payload = "shared-varchar-payload-for-testing-held-count";
        batch
            .compute(SqlType::VARCHAR, 0, |vector, _| {
                let (views, arena) = vector.views(64)?;
                for view in views {
                    let stored = arena.store(payload.as_bytes(), 1)?;
                    *view = View::of_bytes(SqlType::VARCHAR, stored)?;
                }
                Ok(())
            })
            .unwrap();
        batch.end(64, None).unwrap();
        // SAFETY: desc points at `batch.desc`.
        assert_eq!(unsafe { (*batch.desc()).held }, 0);
        let col = batch.columns()[0];
        // SAFETY: `col` belongs to `batch` and describes 64 rows.
        let held = unsafe { batch.share_column(&col, 64, SqlType::VARCHAR) }
            .unwrap()
            .expect("buffer-backed VARCHAR should share");
        // SAFETY: desc points at `batch.desc`.
        assert_eq!(unsafe { (*batch.desc()).held }, 1);
        // Repeated share on the same column deduplicates without inflating `held`.
        // SAFETY: same column.
        let held_dup = unsafe { batch.share_column(&col, 64, SqlType::VARCHAR) }
            .unwrap()
            .expect("deduplicated share should succeed");
        assert_eq!(unsafe { (*batch.desc()).held }, 1);
        assert_eq!(Arc::strong_count(&held), 3);
        drop(held_dup);
        // A follow-up `end` preserves `desc.held`.
        batch.end(64, None).unwrap();
        assert_eq!(unsafe { (*batch.desc()).held }, 1);
        // Clearing drops `batch`'s clone and resets `desc.held` to 0.
        batch.clear();
        assert_eq!(unsafe { (*batch.desc()).held }, 0);
        assert_eq!(Arc::strong_count(&held), 1);
        drop(held);

        // 2. Values-backed STRING column produced by `batch.evaluate` and shared via `share_column`.
        let rows_in = (0..64)
            .map(|i| Some(utf16(&format!("row-{i:04}-payload-text"))))
            .collect::<Vec<_>>();
        let input_col = Column::strings(&rows_in);
        let input_descs = [input_col.desc(), input_col.desc()];
        let mut w = Writer::default();
        let a = w.column(0, SqlType::STRING);
        let b = w.column(1, SqlType::STRING);
        let cat = w.call("CONCAT", SqlType::STRING, &[a, b]);
        w.root(cat);
        let prog_bytes = w.bytes();
        let program = Arc::new_in(
            Program::parse(&prog_bytes, alloc.clone()).unwrap(),
            alloc.clone(),
        );
        let mut state = State::new(Arc::clone(&program), Tier::detect(), alloc.clone()).unwrap();
        // SAFETY: `input_descs` holds 64 valid STRING rows.
        unsafe {
            batch
                .evaluate(&mut state, &input_descs, 64, Options::default(), &[!0i32])
                .unwrap();
        }
        batch.end(64, None).unwrap();
        assert_eq!(unsafe { (*batch.desc()).held }, 0);
        let val_col = batch.columns()[0];
        // SAFETY: `val_col` belongs to `batch.values` and describes 64 rows.
        let val_held = unsafe { batch.share_column(&val_col, 64, SqlType::STRING) }
            .unwrap()
            .expect("values-backed STRING should share");
        assert_eq!(unsafe { (*batch.desc()).held }, 1);
        // Duplicate share on values-backed column also deduplicates.
        // SAFETY: same column.
        let val_held_dup = unsafe { batch.share_column(&val_col, 64, SqlType::STRING) }
            .unwrap()
            .expect("duplicate values share should succeed");
        assert_eq!(unsafe { (*batch.desc()).held }, 1);
        drop(val_held_dup);
        batch.end(64, None).unwrap();
        assert_eq!(unsafe { (*batch.desc()).held }, 1);
        batch.clear();
        assert_eq!(unsafe { (*batch.desc()).held }, 0);
        assert_eq!(Arc::strong_count(&val_held), 1);
        drop((val_held, state, program, batch));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn take_rows_from_validates_first_and_select_clears_absent_index() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut batch = RowBatch::new(&alloc);
        let values = Column::fixed(SqlType::LONG, &(0..16).map(long).collect::<Vec<_>>());
        let desc = values.desc();

        // Establish a valid prior selection.
        batch.copy_rows(&[2, 5, 7]).unwrap();

        // `first > i32::MAX as u32` must fail without mutating `rows` or batch state.
        let mut caller_rows = AcVec::new_in(alloc.clone());
        caller_rows.extend([10u32, 11]).unwrap();
        for bad_first in [i32::MAX as u32 + 1, u32::MAX] {
            let err = batch
                .take_rows_from(&mut caller_rows, 2, bad_first)
                .unwrap_err();
            assert!(
                err.message().contains("exceeds i32::MAX"),
                "{}",
                err.message()
            );
            assert_eq!(&caller_rows[..], &[10, 11]);
        }

        // Prior selection must still work intact, and `layout::ABSENT` must zero index/identity fields.
        let absent_with_stale = ColumnDesc {
            layout: layout::ABSENT,
            ty: SqlType::LONG.code(),
            index: 0x1000,
            identity_start: 42,
            identity_step: 3,
            ..ColumnDesc::default()
        };
        // SAFETY: `batch` holds `[2, 5, 7]`, all within `0..16`.
        unsafe {
            batch.select(&desc).unwrap();
            batch.select(&absent_with_stale).unwrap();
        }
        batch.end(3, None).unwrap();
        assert_eq!(
            read(&batch.columns()[..1], 3),
            vec![vec![long(2)], vec![long(5)], vec![long(7)]]
        );
        let absent_out = batch.columns()[1];
        assert_eq!(absent_out.layout, layout::ABSENT);
        assert_eq!(absent_out.index, 0);
        assert_eq!(absent_out.identity_start, 0);
        assert_eq!(absent_out.identity_step, 0);

        // OOM during `take_rows_from` (both `add_list` and `list.rows.resize`) must roll back
        // without mutating `caller_rows` or leaving a dangling list slot.
        for rss_limit in [1usize, 1024] {
            let limited = TestAllocatorState::new();
            limited.set_mem_rss_limit(rss_limit);
            let lim_alloc = limited.allocator();
            let mut lim_batch = RowBatch::new(&lim_alloc);
            let mut big = AcVec::new_in(alloc.clone());
            big.extend(0..1_024u32).unwrap();
            assert!(
                lim_batch.take_rows_from(&mut big, 1_024, 0).is_err(),
                "rss_limit={rss_limit}"
            );
            assert_eq!(lim_batch.used_lists, 0, "rss_limit={rss_limit}");
            assert_eq!(big.len(), 1_024);
            assert_eq!(big[0], 0);
            assert_eq!(big[1_023], 1_023);
            drop((lim_batch, big));
            assert_eq!(limited.rss_mem_used(), 0);
        }
        drop((batch, caller_rows));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
