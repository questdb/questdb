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

//! The rows of small batches, which wait behind a step until there are more of them,
//! and bounded single-batch column copying for window storage release at `BatchLease.accept`.
//!
//! A selective filter or join leaves a few rows of each batch that it reads. Every later step
//! spends about as long on two rows as on a hundred, so [`FewRows`] puts such batches together
//! directly inside a [`RowBatch`]. A column that lies in the input of the pipeline stays there:
//! only the numbers of its rows wait. The values of any other one move, as the steps before
//! write their next batch in the place of this one.

use crate::allocator::{take_last_alloc_error, AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelErrorKind, KernelResult};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::OwnedVector;
use crate::kernel::expr::view::View;
use crate::kernel::held::shared;
use crate::kernel::lists::{pop, renew_room, Excess, Renew};
use crate::kernel::row_store::{ColumnReader, Mapping, RowBatch};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use std::simd::i32x16;
use std::simd::num::SimdInt;
use std::sync::Arc;

/// The most bytes of texts that wait.
const MOST_BYTES: usize = 1 << 20;

/// What waits of a column.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Source {
    /// Nothing: there are no values, or all rows have the same one.
    Same,
    /// The rows of a column of the input, in the list with this index.
    Input(usize),
    /// The values, in the column buffer with this index in [`FewRows::batch`].
    Values(usize),
}

struct Column {
    /// The column of the first batch.
    desc: ColumnDesc,
    source: Source,
    reader: Option<ColumnReader>,
}

/// Outcome of a bounded single-batch copy for window storage release.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum CopyOutcome {
    /// All requested columns fit within `max_bytes` and were written to `target`.
    Copied,
    /// Copying exceeded `max_bytes`, hit a non-copyable column/error, or hit OOM; keep the window.
    Skipped,
}

/// The rows of several batches of a step, in their order, accumulated directly into a
/// reusable [`RowBatch`] without swapping vectors across stages or allocators.
pub struct FewRows {
    allocator: QdbAllocator,
    tier: Tier,
    rows: usize,
    /// The batch currently accumulating or last emitted.
    batch: Option<Arc<RowBatch, QdbAllocator>>,
    /// Earlier emitted batches that a reader kept under `Lifetime::Values`.
    kept: AcVec<Arc<RowBatch, QdbAllocator>>,
    /// The first `used_columns` and `used_lists` are those of the waiting rows.
    columns: AcVec<Column>,
    used_columns: usize,
    /// For each list index in `batch`, the column index in the first batch whose mapping it holds.
    lists: AcVec<usize>,
    used_lists: usize,
}

impl Renew for FewRows {
    fn renew(&mut self, excess: &mut Excess) {
        self.clear();
        for column in self.columns.iter_mut() {
            if let Some(reader) = &mut column.reader {
                reader.renew(excess);
            }
        }
        renew_room(&mut self.columns, excess);
        self.lists.renew(excess);
        for kept in self.kept.iter_mut() {
            if let Some(batch) = Arc::get_mut(kept) {
                batch.renew(excess);
            }
        }
        renew_room(&mut self.kept, excess);
        if let Some(batch) = self.batch.as_mut().and_then(Arc::get_mut) {
            batch.renew(excess);
            if excess.takes(size_of::<RowBatch>()) {
                self.batch = None;
            }
        }
    }
}

fn mapping_of(column: &ColumnDesc) -> Mapping {
    (column.index, column.identity_start, column.identity_step)
}

/// Whether both are the same column but for its rows.
pub(super) fn is_same_column(a: &ColumnDesc, b: &ColumnDesc) -> bool {
    let storage = |of: &ColumnDesc| {
        let values = (of.data, of.data_size, of.aux, of.aux_size);
        (
            of.layout,
            of.ty,
            values,
            of.errors,
            of.error_count,
            of.symbols,
        )
    };
    storage(a) == storage(b)
}

/// Whether the values of `column` can move: none of them failed, and the dictionary of a SYMBOL
/// lasts longer than the batch, which that of a computed one does not.
///
/// # Safety
/// As for [`FewRows::add`].
unsafe fn can_move(column: &ColumnDesc) -> KernelResult<bool> {
    let ty = SqlType::of(column.ty);
    if column.error_count > 0 || ty.tag() == tag::RECORD || ty.vector_width().is_none() {
        return Ok(false);
    }
    if ty != SqlType::SYMBOL {
        return Ok(true);
    }
    // `layout::DICT` carries `dict_id` in `column.symbols`, never a `Symbols` pointer.
    if column.layout == layout::DICT {
        return Ok(false);
    }
    // SAFETY: forwarded to the caller.
    let symbols = unsafe { Symbols::at(column.symbols) }?;
    // the engine's own dictionaries have a negative identity
    Ok(symbols.is_none_or(|symbols| symbols.desc().id >= 0))
}

impl FewRows {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            allocator: allocator.clone(),
            tier: Tier::detect(),
            rows: 0,
            batch: None,
            kept: AcVec::new_in(allocator.clone()),
            columns: AcVec::new_in(allocator.clone()),
            used_columns: 0,
            lists: AcVec::new_in(allocator.clone()),
            used_lists: 0,
        }
    }

    pub fn rows(&self) -> usize {
        self.rows
    }

    pub fn batch(&self) -> Option<&Arc<RowBatch, QdbAllocator>> {
        self.batch.as_ref()
    }

    pub fn clear(&mut self) {
        (self.rows, self.used_columns, self.used_lists) = (0, 0, 0);
        if let Some(batch) = self.batch.as_mut().and_then(Arc::get_mut) {
            batch.clear();
        }
    }

    /// Whether the texts of the waiting rows take `bytes`, or as many as may wait.
    pub fn has_bytes(&self, bytes: usize) -> bool {
        let texts = self
            .batch
            .as_ref()
            .map_or(0, |batch| batch.buffer_arena_bytes());
        texts >= bytes.min(MOST_BYTES)
    }

    /// Adds the `rows` rows of a batch, and returns whether it did: not when its columns differ from
    /// those of the rows that wait, or have values that cannot move or cell errors. `input` has the
    /// columns that stay where they are.
    ///
    /// # Safety
    /// The columns of both describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load).
    pub unsafe fn add(
        &mut self,
        batch: &[ColumnDesc],
        rows: usize,
        input: &[ColumnDesc],
    ) -> KernelResult<bool> {
        // Never collect a batch with a cell error: errors must only fire when read.
        if batch.iter().any(|column| column.error_count > 0) {
            return Ok(false);
        }
        // SAFETY: forwarded to the caller, in both calls.
        let can_follow = unsafe {
            match self.rows {
                0 => self.begin(batch, input),
                _ => self.is_alike(batch),
            }
        }?;
        if !can_follow {
            return Ok(false);
        }
        let first = self.rows;
        let next_rows = first + rows;
        let tier = self.tier;
        let used_lists = self.used_lists;
        let used_columns = self.used_columns;
        let result = (|| -> KernelResult<()> {
            let dst = self
                .batch
                .as_mut()
                .and_then(Arc::get_mut)
                .ok_or_else(|| KernelError::invalid("a batch that a reader keeps"))?;
            for (list_idx, &col_idx) in self.lists.iter().take(used_lists).enumerate() {
                let Some(rows_vec) = dst.list_rows_mut(list_idx) else {
                    continue;
                };
                if rows_vec.len() < next_rows {
                    rows_vec.resize(next_rows, 0)?;
                }
                let target = rows_vec.get_mut(first..next_rows).unwrap_or_default();
                if let Some(column) = batch.get(col_idx) {
                    // SAFETY: forwarded to the caller.
                    unsafe { write_rows(tier, mapping_of(column), target) };
                }
            }
            for (at, (column, desc)) in
                (0u32..).zip(self.columns.iter_mut().take(used_columns).zip(batch))
            {
                if let Source::Values(buf_idx) = column.source {
                    let Some(values) = dst.buffer_vector_mut(buf_idx) else {
                        continue;
                    };
                    // SAFETY: forwarded to the caller.
                    unsafe { column.append(desc, at, first, rows, tier, values) }?;
                }
            }
            Ok(())
        })();
        if let Err(err) = result {
            self.clear();
            return Err(err);
        }
        self.rows = next_rows;
        Ok(true)
    }

    /// Finalizes the accumulated rows in `self.batch` and returns a reference to it.
    pub fn finish(&mut self) -> KernelResult<&Arc<RowBatch, QdbAllocator>> {
        let rows = self.rows;
        let used_columns = self.used_columns;
        let dst = self
            .batch
            .as_mut()
            .and_then(Arc::get_mut)
            .ok_or_else(|| KernelError::invalid("a batch that a reader keeps"))?;
        for (at, column) in self.columns.iter().take(used_columns).enumerate() {
            if let Source::Input(list_idx) = column.source {
                let ptr = dst.list_ptr(list_idx);
                if let Some(desc) = dst.columns_mut().get_mut(at) {
                    desc.index = ptr;
                    desc.identity_start = 0;
                    desc.identity_step = 1;
                }
            }
        }
        dst.end(rows, None)?;
        (self.rows, self.used_columns, self.used_lists) = (0, 0, 0);
        self.batch
            .as_ref()
            .ok_or_else(|| KernelError::invalid("missing collected batch"))
    }

    /// Copies the `rows` rows of `columns` directly into `batch` if their copied bytes fit within
    /// `max_bytes`. Reuses `self.columns`'s readers across calls for zero per-batch allocation after
    /// warmup. Skips cleanly (returning [`CopyOutcome::Skipped`]) on any cell error, non-copyable
    /// column, budget overflow, or out-of-memory error (clearing TLS alloc error on OOM so the
    /// caller keeps the original window storage without failing the query).
    ///
    /// # Safety
    /// Each entry in `columns` describes readable memory for `rows` rows, see
    /// [`input::load`](crate::kernel::expr::input::load).
    pub unsafe fn copy_bounded(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
        max_bytes: usize,
        batch: &mut RowBatch,
    ) -> KernelResult<CopyOutcome> {
        if rows == 0 || columns.is_empty() {
            batch.clear();
            batch.end(0, None)?;
            return Ok(CopyOutcome::Skipped);
        }
        for desc in columns {
            // SAFETY: forwarded to the caller.
            if matches!(desc.layout, layout::ABSENT | layout::UNREAD) || !unsafe { can_move(desc) }?
            {
                batch.clear();
                batch.end(0, None)?;
                return Ok(CopyOutcome::Skipped);
            }
        }
        let outcome = (|| -> KernelResult<CopyOutcome> {
            while self.columns.len() < columns.len() {
                self.columns.push(Column {
                    desc: ColumnDesc::default(),
                    source: Source::Same,
                    reader: None,
                })?;
            }
            batch.clear();
            let mut total_bytes: usize = 0;
            for (at, (column, desc)) in (0u32..).zip(self.columns.iter_mut().zip(columns)) {
                let ty = SqlType::of(desc.ty);
                let width = ty.vector_width().unwrap_or(0);
                if column
                    .reader
                    .as_ref()
                    .is_none_or(|reader| reader.ty() != ty)
                {
                    column.reader = Some(ColumnReader::new(ty, &self.allocator)?);
                }
                let Some(reader) = &mut column.reader else {
                    batch.clear();
                    batch.end(0, None)?;
                    return Ok(CopyOutcome::Skipped);
                };
                // SAFETY: forwarded to the caller.
                unsafe { reader.read(desc, at, rows, self.tier) }?;
                let vector = reader.vector();
                let out_symbols = if ty == SqlType::SYMBOL {
                    desc.symbols
                } else {
                    0
                };
                if !ty.is_variable() {
                    let col_bytes = rows.saturating_mul(width);
                    if total_bytes.saturating_add(col_bytes) > max_bytes {
                        batch.clear();
                        batch.end(0, None)?;
                        return Ok(CopyOutcome::Skipped);
                    }
                    total_bytes += col_bytes;
                    batch.compute(ty, out_symbols, |target, _| {
                        target.dense_bytes(rows)?.copy_from_slice(vector.bytes());
                        Ok(())
                    })?;
                } else if ty.tag() == tag::VARCHAR {
                    // `OutputBuffer::describe` emits `VARCHAR_SLICE` (`copies = None`), storing
                    // raw `View::address()` pointers into `aux` without copying or inlining text
                    // bytes. Pre-compute exact budget before allocating so oversized columns skip
                    // with zero allocations, and copy payload bytes once into `target`'s arena so
                    // both short and long strings outlive the released source window.
                    let views = vector.values::<View>()?;
                    let aux_bytes = rows.saturating_mul(16);
                    let text_bytes = views
                        .iter()
                        .fold(0usize, |acc, v| acc.saturating_add(v.size(ty)));
                    let col_bytes = aux_bytes.saturating_add(text_bytes);
                    if total_bytes.saturating_add(col_bytes) > max_bytes {
                        batch.clear();
                        batch.end(0, None)?;
                        return Ok(CopyOutcome::Skipped);
                    }
                    total_bytes += col_bytes;
                    batch.compute(ty, out_symbols, |target, _| {
                        let (dst, arena) = target.views(rows)?;
                        arena.expect(text_bytes);
                        for (dst, view) in dst.iter_mut().zip(views) {
                            // SAFETY: forwarded to the caller.
                            *dst = if view.is_null() {
                                View::NULL
                            } else {
                                unsafe { view.copy_to(ty, arena) }?
                            };
                        }
                        Ok(())
                    })?;
                } else {
                    // STRING, BINARY, and ARRAY are copied straight from their views into
                    // OutputBuffer's data + aux buffers by `batch.end()`, avoiding double copy.
                    let views = vector.values::<View>()?;
                    let col_bytes = match ty.tag() {
                        tag::STRING => {
                            let aux = (rows + 1).saturating_mul(8);
                            let data: usize = views
                                .iter()
                                .fold(0usize, |acc, v| acc.saturating_add(4 + v.size(ty)));
                            aux.saturating_add(data)
                        }
                        tag::BINARY => {
                            let aux = (rows + 1).saturating_mul(8);
                            let data: usize = views
                                .iter()
                                .fold(0usize, |acc, v| acc.saturating_add(8 + v.size(ty)));
                            aux.saturating_add(data)
                        }
                        tag::ARRAY => {
                            let aux = (rows + 1).saturating_mul(16);
                            let data: usize = views.iter().fold(0usize, |acc, v| {
                                if v.is_null() {
                                    acc
                                } else {
                                    acc.saturating_add(v.size(ty).saturating_add(8))
                                }
                            });
                            aux.saturating_add(data)
                        }
                        _ => usize::MAX,
                    };
                    if total_bytes.saturating_add(col_bytes) > max_bytes {
                        batch.clear();
                        batch.end(0, None)?;
                        return Ok(CopyOutcome::Skipped);
                    }
                    total_bytes += col_bytes;
                    batch.compute(ty, out_symbols, |target, _| {
                        target.dense::<View>(rows)?.copy_from_slice(views);
                        Ok(())
                    })?;
                }
            }
            batch.end(rows, None)?;
            if batch.written() > max_bytes {
                batch.clear();
                batch.end(0, None)?;
                return Ok(CopyOutcome::Skipped);
            }
            Ok(CopyOutcome::Copied)
        })();
        match outcome {
            Ok(status) => Ok(status),
            Err(err) if matches!(err.kind(), KernelErrorKind::OutOfMemory(_)) => {
                let _ = take_last_alloc_error();
                batch.clear();
                let _ = batch.end(0, None);
                Ok(CopyOutcome::Skipped)
            }
            Err(err) => {
                batch.clear();
                let _ = batch.end(0, None);
                Err(err)
            }
        }
    }

    /// Obtains a unique writable `RowBatch` in `self.batch`, rotating any held one into `self.kept`.
    fn writable_batch(&mut self) -> KernelResult<&mut RowBatch> {
        let needs_new = self
            .batch
            .as_mut()
            .is_none_or(|batch| Arc::get_mut(batch).is_none());
        if needs_new {
            let replacement = match self
                .kept
                .iter_mut()
                .position(|batch| Arc::get_mut(batch).is_some())
            {
                Some(idx) => {
                    let existing = self.batch.take();
                    if let Some(held) = existing {
                        std::mem::replace(&mut self.kept[idx], held)
                    } else {
                        let last = self.kept.len() - 1;
                        self.kept.swap(idx, last);
                        pop(&mut self.kept)
                            .ok_or_else(|| KernelError::invalid("missing kept batch"))?
                    }
                }
                None => {
                    if let Some(held) = self.batch.take() {
                        self.kept.push(held)?;
                    }
                    shared(RowBatch::new(&self.allocator), &self.allocator)?
                }
            };
            self.batch = Some(replacement);
        }
        self.batch
            .as_mut()
            .and_then(Arc::get_mut)
            .ok_or_else(|| KernelError::invalid("a batch that a reader keeps"))
    }

    /// Chooses what waits of each column of `batch`, and returns whether its rows can.
    ///
    /// # Safety
    /// As for [`FewRows::add`].
    unsafe fn begin(&mut self, batch: &[ColumnDesc], input: &[ColumnDesc]) -> KernelResult<bool> {
        // Validate every non-input column before touching `self.batch`.
        for desc in batch {
            let is_input = input.iter().any(|own| is_same_column(own, desc));
            if !matches!(desc.layout, layout::ABSENT | layout::UNREAD) && !is_input {
                // SAFETY: forwarded to the caller.
                if !unsafe { can_move(desc) }? {
                    return Ok(false);
                }
            }
        }
        (self.rows, self.used_columns, self.used_lists) = (0, 0, 0);
        while self.columns.len() < batch.len() {
            self.columns.push(Column {
                desc: ColumnDesc::default(),
                source: Source::Same,
                reader: None,
            })?;
        }
        self.writable_batch()?.clear();
        let allocator = self.allocator.clone();
        for (at, &desc) in batch.iter().enumerate() {
            let is_input = input.iter().any(|own| is_same_column(own, &desc));
            let is_constant = desc.index == 0 && desc.identity_step == 0;
            let source = if matches!(desc.layout, layout::ABSENT | layout::UNREAD)
                || is_input && is_constant
            {
                if let Some(dst) = self.batch.as_mut().and_then(Arc::get_mut) {
                    dst.add(desc)?;
                }
                Source::Same
            } else if is_input {
                let list_idx = self.list_of(batch, at)?;
                if let Some(dst) = self.batch.as_mut().and_then(Arc::get_mut) {
                    dst.add(ColumnDesc { identity_start: 0, identity_step: 1, ..desc })?;
                }
                Source::Input(list_idx)
            } else {
                let ty = SqlType::of(desc.ty);
                if let Some(column) = self.columns.get_mut(at) {
                    if column
                        .reader
                        .as_ref()
                        .is_none_or(|reader| reader.ty() != ty)
                    {
                        column.reader = Some(ColumnReader::new(ty, &allocator)?);
                    }
                }
                let out_symbols = if ty == SqlType::SYMBOL {
                    desc.symbols
                } else {
                    0
                };
                let buf_idx = self
                    .batch
                    .as_mut()
                    .and_then(Arc::get_mut)
                    .ok_or_else(|| KernelError::invalid("a batch that a reader keeps"))?
                    .reserve_column(ty, out_symbols)?;
                Source::Values(buf_idx)
            };
            if let Some(column) = self.columns.get_mut(at) {
                (column.desc, column.source) = (desc, source);
            }
        }
        self.used_columns = batch.len();
        Ok(true)
    }

    /// The list for the rows of column `at` of `batch`: that of a column before it with the
    /// same mapping, or a newly reserved one in `self.batch`.
    fn list_of(&mut self, batch: &[ColumnDesc], at: usize) -> KernelResult<usize> {
        let mapping = |col: usize| batch.get(col).map(mapping_of);
        let mut known = self.lists.iter().take(self.used_lists);
        if let Some(list) = known.position(|&col| mapping(col) == mapping(at)) {
            return Ok(list);
        }
        let dst = self
            .batch
            .as_mut()
            .and_then(Arc::get_mut)
            .ok_or_else(|| KernelError::invalid("a batch that a reader keeps"))?;
        let list_idx = dst.reserve_list()?;
        if self.used_lists == self.lists.len() {
            self.lists.push(at)?;
        } else if let Some(slot) = self.lists.get_mut(self.used_lists) {
            *slot = at;
        }
        debug_assert_eq!(list_idx, self.used_lists);
        self.used_lists += 1;
        Ok(list_idx)
    }

    /// Whether the rows of `batch` can follow those that wait.
    ///
    /// # Safety
    /// As for [`FewRows::add`].
    unsafe fn is_alike(&self, batch: &[ColumnDesc]) -> KernelResult<bool> {
        if batch.len() != self.used_columns {
            return Ok(false);
        }
        for (column, desc) in self.columns.iter().zip(batch) {
            let own = &column.desc;
            let is_alike = match column.source {
                Source::Same => is_same_column(own, desc) && mapping_of(own) == mapping_of(desc),
                Source::Input(list) => {
                    let first = self.lists.get(list).and_then(|&col| batch.get(col));
                    is_same_column(own, desc) && first.map(mapping_of) == Some(mapping_of(desc))
                }
                Source::Values(_) => {
                    let own_sym = if SqlType::of(own.ty) == SqlType::SYMBOL {
                        own.symbols
                    } else {
                        0
                    };
                    let desc_sym = if SqlType::of(desc.ty) == SqlType::SYMBOL {
                        desc.symbols
                    } else {
                        0
                    };
                    let is_same = (own.ty, own_sym) == (desc.ty, desc_sym);
                    // SAFETY: forwarded to the caller.
                    is_same
                        && !matches!(desc.layout, layout::ABSENT | layout::UNREAD)
                        && unsafe { can_move(desc) }?
                }
            };
            if !is_alike {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl Column {
    /// Appends the values of `desc`, column `at` of a batch of `rows` rows, behind the first
    /// `first` rows directly into `values`.
    ///
    /// # Safety
    /// As for [`FewRows::add`].
    unsafe fn append(
        &mut self,
        desc: &ColumnDesc,
        at: u32,
        first: usize,
        rows: usize,
        tier: Tier,
        values: &mut OwnedVector,
    ) -> KernelResult<()> {
        let Some(reader) = &mut self.reader else {
            return Ok(());
        };
        // SAFETY: forwarded to the caller.
        unsafe { reader.read(desc, at, rows, tier) }?;
        let (ty, vector) = (reader.ty(), reader.vector());
        if !ty.is_variable() {
            let start = first * vector.width();
            let target = values.dense_bytes(first + rows)?;
            target
                .get_mut(start..)
                .unwrap_or_default()
                .copy_from_slice(vector.bytes());
            return Ok(());
        }
        let (target, arena) = values.views(first + rows)?;
        let target = target.get_mut(first..).unwrap_or_default();
        for (target, view) in target.iter_mut().zip(vector.values::<View>()?) {
            // SAFETY: forwarded to the caller.
            *target = unsafe { view.copy_to(ty, arena) }?;
        }
        Ok(())
    }
}

struct FillRows<'a> {
    start: i32,
    step: i32,
    target: &'a mut [u32],
}

impl SimdTask for FillRows<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { start, step, target } = self;
        let iota = i32x16::from_array([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]);
        let mut cur = i32x16::splat(start) + iota * i32x16::splat(step);
        let inc = i32x16::splat(step.wrapping_mul(16));
        let (chunks, tail) = target.as_chunks_mut::<16>();
        for chunk in chunks.iter_mut() {
            *chunk = cur.cast::<u32>().to_array();
            cur += inc;
        }
        let mut next = start.wrapping_add(step.wrapping_mul((chunks.len() * 16) as i32));
        for slot in tail {
            *slot = next as u32;
            next = next.wrapping_add(step);
        }
    }
}

/// Writes the first rows of a column of the mapping `mapping`.
///
/// # Safety
/// The index of `mapping`, unless it is 0, holds an int for each of them.
unsafe fn write_rows(tier: Tier, (index, start, step): Mapping, target: &mut [u32]) {
    if index == 0 {
        dispatch(tier, FillRows { start, step, target });
    } else {
        let index = index as *const u32;
        // SAFETY: forwarded to the caller. Nothing else has the target.
        unsafe {
            std::ptr::copy_nonoverlapping(
                index as *const u8,
                target.as_mut_ptr() as *mut u8,
                size_of_val(target),
            )
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::errors::CellError;
    use crate::kernel::expr::tests::layouts::{utf16, Column};
    use crate::kernel::fixtures::{long, null_of, read, Cell};

    fn text(s: &str) -> Cell {
        Some(s.as_bytes().to_vec())
    }

    #[test]
    fn copy_bounded_copies_fixed_and_variable_types_within_budget() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut copier = FewRows::new(&alloc);
        let mut target = RowBatch::new(&alloc);

        let longs = Column::fixed(SqlType::LONG, &[long(10), null_of(SqlType::LONG), long(-5)]);
        let varchars = Column::slices(&[text("alpha"), None, text("0123456789abcdef")]);
        let strings = Column::strings(&[Some(utf16("hi")), None, Some(utf16("world"))]);
        let binaries = Column::binary(&[Some(vec![1, 2, 3]), None, Some(vec![9, 8])]);
        let descs = [
            longs.desc(),
            varchars.desc(),
            strings.desc(),
            binaries.desc(),
        ];

        // Tight budget skips cleanly without modifying output rows.
        let skipped = unsafe { copier.copy_bounded(&descs, 3, 16, &mut target) }.unwrap();
        assert_eq!(skipped, CopyOutcome::Skipped);
        assert_eq!(target.rows(), 0);

        // Generous budget copies all 4 columns preserving values and NULLs.
        let copied = unsafe { copier.copy_bounded(&descs, 3, 4096, &mut target) }.unwrap();
        assert_eq!(copied, CopyOutcome::Copied);
        assert_eq!(target.rows(), 3);
        assert!(target.written() <= 4096);
        assert_eq!(read(target.columns(), target.rows()), read(&descs, 3));

        // Second warm call allocates nothing.
        let before = tas.malloc_count() + tas.realloc_count();
        let copied2 = unsafe { copier.copy_bounded(&descs, 3, 4096, &mut target) }.unwrap();
        assert_eq!(copied2, CopyOutcome::Copied);
        assert_eq!(tas.malloc_count() + tas.realloc_count(), before);
    }

    #[test]
    fn copy_bounded_skips_cell_errors_and_oom_cleanly() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut copier = FewRows::new(&alloc);
        let mut target = RowBatch::new(&alloc);
        let longs = Column::fixed(SqlType::LONG, &[long(1), long(2)]);
        let err = CellError::default();
        let bad = ColumnDesc {
            errors: &raw const err as u64,
            error_count: 1,
            ..longs.desc()
        };
        assert_eq!(
            unsafe { copier.copy_bounded(&[bad], 2, 1024, &mut target) }.unwrap(),
            CopyOutcome::Skipped
        );
        // Also verify FewRows::add refuses batches with cell errors.
        assert!(!unsafe { copier.add(&[bad], 2, &[]) }.unwrap());
        assert_eq!(copier.rows(), 0);

        // Tight allocator limit triggers OOM inside copy_bounded and returns Skipped cleanly
        // with no lingering TLS alloc error.
        let limited = TestAllocatorState::new();
        limited.set_mem_rss_limit(256);
        let lim_alloc = limited.allocator();
        let mut lim_copier = FewRows::new(&lim_alloc);
        let mut lim_target = RowBatch::new(&lim_alloc);
        let big_str = "x".repeat(1024);
        let big = Column::slices(&[text(&big_str), text(&big_str)]);
        let outcome =
            unsafe { lim_copier.copy_bounded(&[big.desc()], 2, 100_000, &mut lim_target) }.unwrap();
        assert_eq!(outcome, CopyOutcome::Skipped);
        assert_eq!(lim_target.rows(), 0);
        assert!(take_last_alloc_error().is_none());
    }

    #[test]
    fn copy_bounded_early_skip_clears_target_and_rejects_record() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut copier = FewRows::new(&alloc);
        let mut target = RowBatch::new(&alloc);
        let longs = Column::fixed(SqlType::LONG, &[long(7), long(8)]);

        // Populate target first so we verify every early-skip path clears stale rows.
        assert_eq!(
            unsafe { copier.copy_bounded(&[longs.desc()], 2, 1024, &mut target) }.unwrap(),
            CopyOutcome::Copied
        );
        assert_eq!(target.rows(), 2);

        // 0 rows -> Skipped & cleared.
        assert_eq!(
            unsafe { copier.copy_bounded(&[longs.desc()], 0, 1024, &mut target) }.unwrap(),
            CopyOutcome::Skipped
        );
        assert_eq!(target.rows(), 0);

        // Repopulate, then test empty column slice -> Skipped & cleared.
        assert_eq!(
            unsafe { copier.copy_bounded(&[longs.desc()], 2, 1024, &mut target) }.unwrap(),
            CopyOutcome::Copied
        );
        assert_eq!(
            unsafe { copier.copy_bounded(&[], 2, 1024, &mut target) }.unwrap(),
            CopyOutcome::Skipped
        );
        assert_eq!(target.rows(), 0);

        // Repopulate, then test LAYOUT_ABSENT -> Skipped & cleared.
        assert_eq!(
            unsafe { copier.copy_bounded(&[longs.desc()], 2, 1024, &mut target) }.unwrap(),
            CopyOutcome::Copied
        );
        let absent = ColumnDesc { layout: layout::ABSENT, ..longs.desc() };
        assert_eq!(
            unsafe { copier.copy_bounded(&[absent], 2, 1024, &mut target) }.unwrap(),
            CopyOutcome::Skipped
        );
        assert_eq!(target.rows(), 0);

        // Repopulate, then test tag::RECORD -> can_move returns false, Skipped & cleared.
        assert_eq!(
            unsafe { copier.copy_bounded(&[longs.desc()], 2, 1024, &mut target) }.unwrap(),
            CopyOutcome::Copied
        );
        let record = ColumnDesc { ty: tag::RECORD as i32, ..longs.desc() };
        assert!(!unsafe { can_move(&record) }.unwrap());
        assert_eq!(
            unsafe { copier.copy_bounded(&[record], 2, 1024, &mut target) }.unwrap(),
            CopyOutcome::Skipped
        );
        assert_eq!(target.rows(), 0);

        // Hostile `(SYMBOL, DICT)` must be rejected without dereferencing `symbols` as `Symbols`.
        let hostile_sym_dict = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::SYMBOL.code(),
            symbols: 0xDEAD_BEEF,
            ..longs.desc()
        };
        assert!(!unsafe { can_move(&hostile_sym_dict) }.unwrap());
        assert_eq!(
            unsafe { copier.copy_bounded(&[hostile_sym_dict], 2, 1024, &mut target) }.unwrap(),
            CopyOutcome::Skipped
        );

        // Valid `layout::DICT` LONG must copy cleanly and clear `dict_id` on materialized output.
        let dict_vals = [100i64, 200];
        let dict_codes = [1i32, 0];
        let dict_long = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::LONG.code(),
            data: dict_codes.as_ptr() as u64,
            data_size: std::mem::size_of_val(&dict_codes) as u64,
            aux: dict_vals.as_ptr() as u64,
            aux_size: std::mem::size_of_val(&dict_vals) as u64,
            identity_step: 1,
            symbols: 0xCAFE_1234,
            ..ColumnDesc::default()
        };
        assert_eq!(
            unsafe { copier.copy_bounded(&[dict_long], 2, 1024, &mut target) }.unwrap(),
            CopyOutcome::Copied
        );
        assert_eq!(target.rows(), 2);
        assert_eq!(target.columns()[0].symbols, 0);
        drop((target, copier, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn few_rows_add_and_copy_bounded_dict_layout_coverage() {
        use crate::kernel::expr::input::VARCHAR_ASCII;
        use crate::kernel::fixtures::Dictionary;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        let mk_varchar_aux = |entries: &[&str]| -> Vec<[u64; 2]> {
            entries
                .iter()
                .map(|s| {
                    [
                        ((s.len() as u64) << 4) | VARCHAR_ASCII | 1,
                        s.as_ptr() as u64,
                    ]
                })
                .collect()
        };

        // 1. FewRows::add() + begin() + is_alike() + finish() on Source::Values with layout::DICT:
        //    - Batch 1: VARCHAR DICT + LONG DICT with NULL codes (-1)
        //    - Batch 2: different dict_ids (must coalesce via is_alike ignoring non-SYMBOL dict_id)
        //    - Batch 3: mixed layout::VARCHAR + layout::FIXED (must also coalesce)
        let mut few = FewRows::new(&alloc);
        let s1 = ["alpha", "beta_long_payload_for_arena"];
        let aux1 = mk_varchar_aux(&s1);
        let vc1 = [0i32, -1, 1];
        let lvals1 = [10i64, 20];
        let lc1 = [1i32, -1, 0];
        let v_dict1 = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: vc1.as_ptr() as u64,
            data_size: size_of_val(&vc1) as u64,
            aux: aux1.as_ptr() as u64,
            aux_size: size_of_val(aux1.as_slice()) as u64,
            identity_step: 1,
            symbols: 0xCAFE_0001,
            ..ColumnDesc::default()
        };
        let l_dict1 = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::LONG.code(),
            data: lc1.as_ptr() as u64,
            data_size: size_of_val(&lc1) as u64,
            aux: lvals1.as_ptr() as u64,
            aux_size: size_of_val(&lvals1) as u64,
            identity_step: 1,
            symbols: 0xCAFE_0002,
            ..ColumnDesc::default()
        };
        assert!(unsafe { few.add(&[v_dict1, l_dict1], 3, &[]) }.unwrap());

        let s2 = ["gamma", "delta"];
        let aux2 = mk_varchar_aux(&s2);
        let vc2 = [1i32, 0];
        let lvals2 = [30i64, 40];
        let lc2 = [-1i32, 1];
        let v_dict2 = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: vc2.as_ptr() as u64,
            data_size: size_of_val(&vc2) as u64,
            aux: aux2.as_ptr() as u64,
            aux_size: size_of_val(aux2.as_slice()) as u64,
            identity_step: 1,
            symbols: 0xCAFE_0003,
            ..ColumnDesc::default()
        };
        let l_dict2 = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::LONG.code(),
            data: lc2.as_ptr() as u64,
            data_size: size_of_val(&lc2) as u64,
            aux: lvals2.as_ptr() as u64,
            aux_size: size_of_val(&lvals2) as u64,
            identity_step: 1,
            symbols: 0xCAFE_0004,
            ..ColumnDesc::default()
        };
        assert!(unsafe { few.add(&[v_dict2, l_dict2], 2, &[]) }.unwrap());

        // Batch 3: mixed layout::VARCHAR_SLICE + layout::FIXED must coalesce into same Source::Values.
        let v_slice_strings = ["epsilon"];
        let v_slice_aux = mk_varchar_aux(&v_slice_strings);
        let v_slice = ColumnDesc {
            layout: layout::VARCHAR_SLICE,
            ty: SqlType::VARCHAR.code(),
            aux: v_slice_aux.as_ptr() as u64,
            aux_size: size_of_val(v_slice_aux.as_slice()) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let l_fixed = Column::fixed(SqlType::LONG, &[long(50)]);
        assert!(unsafe { few.add(&[v_slice, l_fixed.desc()], 1, &[]) }.unwrap());
        assert_eq!(few.rows(), 6);

        let finished = few.finish().unwrap();
        assert_eq!(finished.rows(), 6);
        assert_eq!(finished.columns()[0].symbols, 0);
        assert_eq!(finished.columns()[1].symbols, 0);
        let got = read(finished.columns(), 6);
        assert_eq!(
            got,
            vec![
                vec![text("alpha"), long(20)],
                vec![null_of(SqlType::VARCHAR), null_of(SqlType::LONG)],
                vec![text("beta_long_payload_for_arena"), long(10)],
                vec![text("delta"), null_of(SqlType::LONG)],
                vec![text("gamma"), long(40)],
                vec![text("epsilon"), long(50)],
            ]
        );

        // 2. dict_id == 0 on batch 2 must return Err and cleanly reset pending rows.
        assert!(unsafe { few.add(&[v_dict1, l_dict1], 3, &[]) }.unwrap());
        assert_eq!(few.rows(), 3);
        let zero_dict_id = ColumnDesc { symbols: 0, ..v_dict2 };
        assert!(unsafe { few.add(&[zero_dict_id, l_dict2], 2, &[]) }.is_err());
        assert_eq!(few.rows(), 0);

        // 3. Hostile `(SYMBOL, layout::DICT)` on batch 2 must be rejected cleanly without deref.
        let dict = Dictionary::new(vec![utf16("sym_a"), utf16("sym_b")], 77);
        let sym_vals = [0i32, 1];
        let sym_fixed = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::SYMBOL.code(),
            data: sym_vals.as_ptr() as u64,
            data_size: size_of_val(&sym_vals) as u64,
            identity_step: 1,
            symbols: dict.address(),
            ..ColumnDesc::default()
        };
        assert!(unsafe { few.add(&[sym_fixed], 2, &[]) }.unwrap());
        assert_eq!(few.rows(), 2);
        let hostile_sym_dict = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::SYMBOL.code(),
            data: sym_vals.as_ptr() as u64,
            data_size: size_of_val(&sym_vals) as u64,
            aux: sym_vals.as_ptr() as u64,
            aux_size: size_of_val(&sym_vals) as u64,
            identity_step: 1,
            symbols: 0xDEAD_BEEF,
            ..ColumnDesc::default()
        };
        assert!(!unsafe { few.add(&[hostile_sym_dict], 2, &[]) }.unwrap());
        // Hostile batch 2 with same `symbols` as batch 1 must also be rejected via `can_move`.
        let hostile_same_sym = ColumnDesc { symbols: dict.address(), ..hostile_sym_dict };
        assert!(!unsafe { few.add(&[hostile_same_sym], 2, &[]) }.unwrap());
        few.clear();

        // 4. FewRows::copy_bounded on VARCHAR layout::DICT with NULLs (-1).
        let mut target = RowBatch::new(&alloc);
        assert_eq!(
            unsafe { few.copy_bounded(&[v_dict1], 3, 4096, &mut target) }.unwrap(),
            CopyOutcome::Copied
        );
        assert_eq!(target.rows(), 3);
        assert_eq!(target.columns()[0].symbols, 0);
        let copied = read(target.columns(), 3);
        assert_eq!(
            copied,
            vec![
                vec![text("alpha")],
                vec![null_of(SqlType::VARCHAR)],
                vec![text("beta_long_payload_for_arena")],
            ]
        );

        drop((target, few, dict, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn copy_bounded_varchar_exact_budget_and_survives_source_drop() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut copier = FewRows::new(&alloc);
        let mut target = RowBatch::new(&alloc);

        let expected = vec![
            vec![text("a")],
            vec![text("")],
            vec![None],
            vec![text("short9byt")],
            vec![text("longer-than-nine-bytes-varchar-payload")],
        ];
        // Exact written size = 5 * 16 aux bytes + (1 + 0 + 0 + 9 + 38) text bytes = 128 bytes.
        let exact_bytes = 5 * 16 + 1 + 9 + 38;
        {
            let varchars = Column::slices(&[
                text("a"),
                text(""),
                None,
                text("short9byt"),
                text("longer-than-nine-bytes-varchar-payload"),
            ]);
            let descs = [varchars.desc()];

            // 1 byte below exact budget skips BEFORE allocating into `target`.
            let before_alloc = target.buffer_arena_bytes();
            assert_eq!(
                unsafe { copier.copy_bounded(&descs, 5, exact_bytes - 1, &mut target) }.unwrap(),
                CopyOutcome::Skipped
            );
            assert_eq!(target.rows(), 0);
            assert_eq!(target.buffer_arena_bytes(), before_alloc);

            // Exact budget succeeds and copies payload bytes once into `target`'s arena.
            assert_eq!(
                unsafe { copier.copy_bounded(&descs, 5, exact_bytes, &mut target) }.unwrap(),
                CopyOutcome::Copied
            );
            assert_eq!(target.rows(), 5);
            assert_eq!(target.written(), exact_bytes);
        }
        // Source `varchars` is dropped; both short (<= 9B) and long (> 9B) VARCHAR rows must
        // remain readable in `target`.
        assert_eq!(read(target.columns(), target.rows()), expected);
        drop((target, copier, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn write_rows_simd_matches_scalar_across_lengths_and_steps() {
        let tier = Tier::detect();
        for len in [0, 1, 7, 15, 16, 17, 31, 32, 33, 65] {
            for (start, step) in [
                (0, 1),
                (100, -1),
                (i32::MAX - 5, 3),
                (i32::MIN + 2, -7),
                (42, 0),
            ] {
                let mut actual = vec![0u32; len];
                // SAFETY: `index == 0` never dereferences a pointer.
                unsafe { write_rows(tier, (0, start, step), &mut actual) };
                let expected: Vec<u32> = (0..len as i32)
                    .map(|row| start.wrapping_add(step.wrapping_mul(row)) as u32)
                    .collect();
                assert_eq!(actual, expected, "len={len} start={start} step={step}");
            }
        }
    }
}
