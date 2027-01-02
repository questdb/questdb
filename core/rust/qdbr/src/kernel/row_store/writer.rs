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

//! Batches to rows, for a kernel that keeps values past their batch.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::{layout as col_layout, ColumnDesc};
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::view::View;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::columns::{
    scatter, scatter_raw_columns, ColumnReader, FailedCells, MAX_STACK_COLUMNS,
};
use crate::kernel::row_store::layout::{Field, RowLayout, MAX_INLINE_TEXT_BYTES};
use crate::kernel::simd::Tier;
use alloc_checked::claim::Claim;

/// What rows point at, and their cells that failed.
pub struct Kept {
    pub texts: Arena,
    pub failed: FailedCells,
    /// The data of the errors.
    errors: CellErrors,
    garbage: usize,
}

impl Renew for Kept {
    fn renew(&mut self, excess: &mut Excess) {
        self.texts.renew(excess);
        self.failed = FailedCells::new(self.failed.allocator());
        self.errors.renew(excess);
        self.garbage = 0;
    }
}

impl Kept {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            texts: Arena::new(allocator.clone()),
            failed: FailedCells::new(allocator),
            errors: CellErrors::new(allocator.clone()),
            garbage: 0,
        }
    }

    pub fn clear(&mut self) {
        self.texts.clear();
        self.failed = FailedCells::new(self.failed.allocator());
        self.errors.clear();
        self.garbage = 0;
    }

    /// Keeps the error of the value `field` of the row that the failed cells name `row`.
    ///
    /// # Safety
    /// The data of the error is readable.
    unsafe fn keep_error(&mut self, row: u64, field: u32, error: CellError) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.failed.keep(&mut self.errors, row, field, error) }
    }

    /// Keeps what the values of the last read of `reader` point at, those of the field `field` of
    /// rows whose names in the failed cells count up from `first`.
    ///
    /// # Safety
    /// The batch of that read is still there.
    pub unsafe fn keep_column(
        &mut self,
        reader: &mut ColumnReader,
        field: u32,
        first: u64,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, in the whole function.
        unsafe {
            if reader.ty().is_variable() {
                reader.keep_texts(&mut self.texts)?;
            }
            for error in reader.errors() {
                self.keep_error(first + error.row as u64, field, *error)?;
            }
        }
        Ok(())
    }

    /// The bytes that texts and errors take, with [`Kept::garbage`].
    pub fn size(&self) -> usize {
        self.texts.taken() + size_of_val(self.errors.records())
    }

    /// The most bytes of them that belong to replaced rows. An error counts from its batch on.
    pub fn garbage(&self) -> usize {
        self.garbage
    }

    /// Keeps what the row at `row` points at, whose own is in `other`: where it can, in place of
    /// what the row at `old` points at here, if there is one. Its failed cells go by the name
    /// `from` there, and by `to` here.
    ///
    /// # Safety
    /// The rows are written, with values of `layout`, and no one else uses them.
    pub unsafe fn take_row(
        &mut self,
        layout: &RowLayout,
        other: &Self,
        row: u64,
        old: Option<u64>,
        from: u64,
        to: u64,
    ) -> KernelResult<()> {
        for (at, field) in layout.fields().iter().enumerate() {
            // SAFETY: forwarded to the caller, in the whole loop.
            unsafe {
                if field.ty.is_variable() {
                    let is_inline = layout.uses_inline_text(field.ty);
                    let value = (row as usize + field.offset) as *mut View;
                    let view = value.read_unaligned();
                    let old_view = old.map_or(View::NULL, |old| {
                        ((old as usize + field.offset) as *const View).read_unaligned()
                    });
                    let old_bytes = if is_inline && old_view.size(field.ty) <= MAX_INLINE_TEXT_BYTES
                    {
                        0
                    } else {
                        old_view.size(field.ty)
                    };
                    let safe_old =
                        if old_bytes > 0 && self.texts.owns(old_view.address(), old_bytes) {
                            old_view
                        } else {
                            View::NULL
                        };
                    if !is_inline || view.size(field.ty) > MAX_INLINE_TEXT_BYTES {
                        // Reuse `old_view` in place only when owned by `self.texts` so immutable
                        // lasting pages are never overwritten, while equal-length replacements
                        // avoid allocation churn and fragmentation.
                        let copy = view.copy_over(field.ty, safe_old, &mut self.texts)?;
                        value.write_unaligned(copy);
                        self.garbage += copy.garbage_over(field.ty, safe_old);
                    } else {
                        self.garbage += safe_old.size(field.ty);
                    }
                }
                if let Some(error) = other.failed.find(from, at as u32) {
                    self.keep_error(to, at as u32, *error)?;
                }
            }
        }
        Ok(())
    }

    /// Drops what no row points at. `rows` has the address of each row and the name of its
    /// failed cells. It frees the old texts chunk by chunk as it copies them, so it takes much
    /// less memory than they do.
    ///
    /// # Safety
    /// The rows are written, with values of `layout` that lie here, and no one else uses them.
    pub unsafe fn retain(
        &mut self,
        layout: &RowLayout,
        rows: impl Iterator<Item = (u64, u64)> + Clone,
    ) -> KernelResult<()> {
        let allocator = self.failed.allocator().clone();
        let old_garbage = self.garbage;
        self.garbage = 0;
        if !self.failed.is_empty() {
            self.failed.sort();
            let old_failed = std::mem::replace(&mut self.failed, FailedCells::new(&allocator));
            // they hold the data of the errors
            let old_errors =
                std::mem::replace(&mut self.errors, CellErrors::new(allocator.clone()));
            let copied = (|| -> KernelResult<()> {
                for cell in rows.clone().flat_map(|(_, name)| old_failed.of_row(name)) {
                    // SAFETY: the data of the error is still there.
                    unsafe { self.keep_error(cell.row, cell.field, cell.error) }?;
                }
                Ok(())
            })();
            if let Err(err) = copied {
                self.failed = old_failed;
                self.errors = old_errors;
                self.garbage = old_garbage;
                return Err(err);
            }
        }

        let mut old = self.texts.new_like();
        std::mem::swap(&mut old, &mut self.texts);
        let chunks = match old.chunks() {
            Ok(chunks) => chunks,
            Err(err) => {
                self.texts = old;
                self.garbage = old_garbage;
                return Err(err);
            }
        };
        if chunks.is_empty() {
            return Ok(());
        }
        let texts = rows.flat_map(|(row, _)| {
            let fields = layout
                .fields()
                .iter()
                .filter(|field| field.ty.is_variable());
            fields.map(move |field| {
                (
                    (row as usize + field.offset) as *mut View,
                    field.ty,
                    layout.uses_inline_text(field.ty),
                )
            })
        });
        // the place of the chunk of each text that actually lies inside `old`
        let places = texts.filter_map(|(cell, ty, is_inline)| {
            // SAFETY: the cell is one of a row (caller).
            let view = unsafe { cell.read_unaligned() };
            let size = view.size(ty);
            if size == 0 || (is_inline && size <= MAX_INLINE_TEXT_BYTES) {
                return None;
            }
            let address = view.address();
            let place = chunks
                .partition_point(|chunk| chunk.0 <= address)
                .checked_sub(1)?;
            (address < chunks[place].1).then_some((place, size, Moved { cell, ty }))
        });
        struct RetainPlan {
            starts: AcVec<usize>,
            live_bytes: AcVec<usize>,
            order: AcVec<usize>,
            count: usize,
        }
        let prep = (|| -> KernelResult<RetainPlan> {
            let mut starts = AcVec::new_in(allocator.clone());
            starts.resize(chunks.len(), 0)?;
            let mut live_bytes = AcVec::new_in(allocator.clone());
            live_bytes.resize(chunks.len(), 0)?;
            for (place, size, _) in places.clone() {
                starts[place] += 1;
                live_bytes[place] += size;
            }
            let mut order = AcVec::with_capacity_in(chunks.len(), allocator.clone())?;
            // Reserve room for every live chunk in `self.texts` before freeing any dead chunk or
            // copying any text, so OOM rollback via `absorb_remaining` is always infallible.
            self.texts.ensure_chunk_spare(chunks.len())?;
            let mut count = 0;
            for (place, (&(_, _, chunk), start)) in chunks.iter().zip(starts.iter_mut()).enumerate()
            {
                if *start == 0 {
                    old.free(chunk);
                } else {
                    order.push(place)?;
                }
                count += std::mem::replace(start, count);
            }
            Ok(RetainPlan { starts, live_bytes, order, count })
        })();
        let RetainPlan { mut starts, live_bytes, mut order, count } = match prep {
            Ok(prep) => prep,
            Err(err) => {
                // `old` is untouched when `prep` fails before freeing any dead chunk.
                self.texts = old;
                self.garbage = old_garbage;
                return Err(err);
            }
        };
        let mut moved = AcVec::new_in(allocator);
        if let Err(err) = moved.resize(
            count,
            Moved { cell: std::ptr::null_mut(), ty: SqlType::LONG },
        ) {
            self.texts.absorb_remaining(&mut old);
            self.garbage = old_garbage;
            return Err(err.into());
        }
        for (place, _, text) in places {
            moved[starts[place]] = text;
            starts[place] += 1;
        }
        order.sort_unstable_by(|&a, &b| {
            let gain = |place: usize| {
                old.chunk_size(chunks[place].2) as isize - live_bytes[place] as isize
            };
            gain(b)
                .cmp(&gain(a))
                .then_with(|| chunks[a].2.cmp(&chunks[b].2))
        });
        // each start is now the end of its chunk's slice in `moved`
        let mut remaining_live = order.len();
        for &place in order.iter() {
            let first = place.checked_sub(1).map_or(0, |prev| starts[prev]);
            let end = starts[place];
            for &Moved { cell, ty } in moved.get(first..end).unwrap_or_default() {
                if let Err(err) = self.texts.ensure_chunk_spare(remaining_live + 1) {
                    self.texts.absorb_remaining(&mut old);
                    self.garbage = old_garbage;
                    return Err(err);
                }
                // SAFETY: as above, and the text lies in the chunk.
                let copy = match unsafe { cell.read_unaligned().copy_to(ty, &mut self.texts) } {
                    Ok(copy) => copy,
                    Err(err) => {
                        self.texts.absorb_remaining(&mut old);
                        self.garbage = old_garbage;
                        return Err(err);
                    }
                };
                // SAFETY: `cell` is a live `View` in a row.
                unsafe { cell.write_unaligned(copy) };
            }
            old.free(chunks[place].2);
            remaining_live -= 1;
        }
        Ok(())
    }
}

/// A text on its way to another chunk: where its [`View`] lies.
#[derive(Copy, Clone)]
struct Moved {
    cell: *mut View,
    ty: SqlType,
}

impl Claim for Moved {}

/// Writes the values of batches to rows of one layout.
pub struct RowWriter {
    reader: ColumnReader,
    /// Whether the rows hold values that it replaces.
    is_replacing: bool,
    /// Whether short texts are packed inline in row slots rather than stored in an arena.
    inline_texts: bool,
    tier: Tier,
}

impl Renew for RowWriter {
    fn renew(&mut self, excess: &mut Excess) {
        self.reader.renew(excess);
    }
}

impl RowWriter {
    pub fn new(layout: &RowLayout, allocator: &QdbAllocator) -> KernelResult<Self> {
        for field in layout.fields() {
            field
                .ty
                .vector_width()
                .ok_or_else(|| KernelError::invalid(format!("no column holds a {}", field.ty)))?;
        }
        let first = layout
            .fields()
            .first()
            .map_or(SqlType::LONG, |field| field.ty);
        Ok(Self {
            reader: ColumnReader::new(first, allocator)?,
            is_replacing: false,
            inline_texts: layout.uses_inline_text(SqlType::VARCHAR),
            tier: Tier::detect(),
        })
    }

    /// A writer that replaces the values of its rows, and with them, where it can, what they
    /// point at. A new row is all 0.
    pub fn replacing(layout: &RowLayout, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            is_replacing: true,
            ..Self::new(layout, allocator)?
        })
    }

    /// The bytes that the texts of `rows` rows of a batch take, see [`RowWriter::write`].
    ///
    /// # Safety
    /// The columns describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load).
    pub unsafe fn text_bytes(
        &mut self,
        layout: &RowLayout,
        values: impl Iterator<Item = u32>,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<usize> {
        let mut bytes = 0;
        for (field, column) in layout.fields().iter().zip(values) {
            if field.ty.is_variable() {
                self.reader.set_type(field.ty)?;
                // SAFETY: forwarded to the caller.
                unsafe {
                    self.reader
                        .read(column_of(columns, column)?, column, rows, self.tier)
                }?;
                bytes += self.reader.text_bytes()?;
            }
        }
        Ok(bytes)
    }

    /// Reads one column into `self.reader`, keeps or replaces its variable-width texts in `texts`
    /// unless `is_lasting`, scatters its values into `rows`, and records any cell errors in
    /// `failed`/`errors`. Returns `(garbage_bytes, has_errors)`.
    ///
    /// # Safety
    /// `desc` describes readable memory for `rows.len()` rows, no one else uses `rows` (which
    /// contain `field`), and when replacing, old variable-width texts lie in the arena returned
    /// by `texts`.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn write_column<'a>(
        &mut self,
        desc: &ColumnDesc,
        column: u32,
        field_index: u32,
        field: &Field,
        rows: &[u64],
        is_lasting: bool,
        texts: impl FnOnce() -> KernelResult<&'a mut Arena>,
        name: impl Fn(u32) -> Option<u64>,
        failed: &mut FailedCells,
        errors: &mut CellErrors,
    ) -> KernelResult<(usize, bool)> {
        self.reader.set_type(field.ty)?;
        // SAFETY: forwarded to the caller, in the whole function.
        unsafe { self.reader.read(desc, column, rows.len(), self.tier) }?;
        let mut garbage = 0;
        if field.ty.is_variable() {
            let is_inline = self.inline_texts && field.ty.is_text();
            if !is_lasting {
                let arena = texts()?;
                if self.is_replacing {
                    let old = |row: usize| match rows.get(row) {
                        Some(&row) => {
                            // SAFETY: `row` holds a written value of `field`.
                            let v = unsafe {
                                ((row as usize + field.offset) as *const View).read_unaligned()
                            };
                            if is_inline && v.size(field.ty) <= MAX_INLINE_TEXT_BYTES {
                                View::NULL
                            } else {
                                v
                            }
                        }
                        None => View::NULL,
                    };
                    garbage += unsafe { self.reader.replace_texts(old, arena) }?;
                } else {
                    unsafe { self.reader.keep_texts(arena) }?;
                }
            } else if self.is_replacing {
                let arena = texts()?;
                for &row in rows {
                    // SAFETY: `row` holds a written value of `field`.
                    let old_view =
                        unsafe { ((row as usize + field.offset) as *const View).read_unaligned() };
                    let old_size = old_view.size(field.ty);
                    if old_size > 0
                        && !(is_inline && old_size <= MAX_INLINE_TEXT_BYTES)
                        && arena.owns(old_view.address(), old_size)
                    {
                        garbage += old_size;
                    }
                }
            }
        }
        unsafe { scatter(self.reader.vector(), field, rows) }?;
        let mut has_errors = false;
        for error in self.reader.errors() {
            if let Some(row) = name(error.row) {
                unsafe { failed.keep(errors, row, field_index, *error) }?;
                garbage += size_of_val(error);
                has_errors = true;
            }
        }
        Ok((garbage, has_errors))
    }

    /// Writes the values of a batch to the rows at `rows`, one for each of its rows, and what
    /// they point at to `kept`, where `names` has what the failed cells of each row go by.
    /// `values` has the column of each field, and `None` for one that stays as it is. A non-zero
    /// byte in `lasting` promises that the texts of that column outlive the rows.
    ///
    /// # Safety
    /// The columns describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), and no one else uses the rows, which
    /// have the layout `layout`. What the values point at that this replaces is in `kept`.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn write(
        &mut self,
        layout: &RowLayout,
        values: impl Iterator<Item = Option<u32>>,
        columns: &[ColumnDesc],
        rows: &[u64],
        names: &[u64],
        lasting: &[u8],
        kept: &mut Kept,
    ) -> KernelResult<()> {
        let mut direct_fields = [std::mem::MaybeUninit::<Field>::uninit(); MAX_STACK_COLUMNS];
        let mut direct_ptrs = [std::mem::MaybeUninit::<*const u8>::uninit(); MAX_STACK_COLUMNS];
        let mut n_direct = 0usize;
        let mut max_end = 0usize;
        for (at, column) in values.enumerate() {
            let Some(column) = column else {
                continue;
            };
            let desc = column_of(columns, column)?;
            let field = layout.field(at)?;
            if !rows.is_empty() && n_direct < MAX_STACK_COLUMNS {
                if let Some(ptr) = direct_fixed_ptr(desc, field, rows.len()) {
                    direct_fields[n_direct].write(*field);
                    direct_ptrs[n_direct].write(ptr);
                    n_direct += 1;
                    max_end = max_end.max(field.offset + field.width);
                    continue;
                }
            }
            let is_lasting = lasting.get(column as usize).is_some_and(|&byte| byte != 0);
            // SAFETY: forwarded to the caller.
            let (garbage, _) = unsafe {
                self.write_column(
                    desc,
                    column,
                    at as u32,
                    field,
                    rows,
                    is_lasting,
                    || Ok(&mut kept.texts),
                    |row| names.get(row as usize).copied(),
                    &mut kept.failed,
                    &mut kept.errors,
                )
            }?;
            kept.garbage += garbage;
        }
        if n_direct > 0 {
            let dense_mask = if n_direct == 64 {
                u64::MAX
            } else {
                (1u64 << n_direct) - 1
            };
            // SAFETY: `0..n_direct` elements of both arrays were initialized above, every entry in
            // `direct_ptrs[..n_direct]` was validated by `direct_fixed_ptr` against `desc.data_size`
            // and alignment, and `rows` are writable non-overlapping rows.
            unsafe {
                let fields_init =
                    std::slice::from_raw_parts(direct_fields.as_ptr().cast::<Field>(), n_direct);
                let ptrs_init =
                    std::slice::from_raw_parts(direct_ptrs.as_ptr().cast::<*const u8>(), n_direct);
                scatter_raw_columns(self.tier, fields_init, ptrs_init, dense_mask, max_end, rows)
            }?;
        }
        Ok(())
    }
}

/// Returns the readable aligned base pointer of a dense, unindexed, error-free, step-1
/// `layout::FIXED` non-variable column whose type matches `field` and whose buffer covers `rows`,
/// enabling zero-copy multi-column L1-chunked SIMD scatter.
#[inline(always)]
fn direct_fixed_ptr(desc: &ColumnDesc, field: &Field, rows: usize) -> Option<*const u8> {
    if desc.layout != col_layout::FIXED
        || desc.ty != field.ty.code()
        || field.ty.is_variable()
        || desc.index != 0
        || desc.identity_step != 1
        || desc.identity_start < 0
        || desc.error_count != 0
        || desc.data == 0
    {
        return None;
    }
    let width = field.width as u64;
    let from = (desc.identity_start as u64).checked_mul(width)?;
    let bytes = u64::try_from(rows).ok()?.checked_mul(width)?;
    if bytes > isize::MAX as u64 {
        return None;
    }
    let end = from.checked_add(bytes)?;
    let ptr = desc.data.checked_add(from)?;
    ptr.checked_add(bytes)?;
    if end <= desc.data_size && ptr.is_multiple_of(field.width.min(8) as u64) {
        Some(ptr as *const u8)
    } else {
        None
    }
}

/// The column `column` of a batch.
pub fn column_of(columns: &[ColumnDesc], column: u32) -> KernelResult<&ColumnDesc> {
    let desc = columns.get(column as usize);
    desc.ok_or_else(|| KernelError::invalid(format!("a batch without its column {column}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::row_store::layout::RowLayout;

    #[test]
    fn retain_ignores_lasting_views_past_arena_chunk_end() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let layout = RowLayout::new(0, [(SqlType::VARCHAR, None)], &alloc).unwrap();
        let mut kept = Kept::new(&alloc);

        // Allocate an arena text chunk and a separate lasting heap buffer outside the arena.
        let arena_view = {
            let stored = kept.texts.store(b"in-arena-text", 1).unwrap();
            View::of_bytes(SqlType::VARCHAR, stored).unwrap()
        };
        // Create several heap allocations so at least one lies above the arena chunk's start.
        let external_bufs: Vec<Vec<u8>> = (0..32)
            .map(|i| format!("lasting-external-buffer-{i:04}-payload").into_bytes())
            .collect();
        let chunks = kept.texts.chunks().unwrap();
        let (chunk_start, chunk_end, _) = chunks[0];
        let external = external_bufs
            .iter()
            .find(|buf| (buf.as_ptr() as u64) >= chunk_end)
            .unwrap_or(&external_bufs[0]);
        let lasting_addr = external.as_ptr() as u64;
        assert!(lasting_addr < chunk_start || lasting_addr >= chunk_end);
        let lasting_view = View::of_bytes(SqlType::VARCHAR, external).unwrap();

        let mut rows = vec![0u8; layout.stride() * 2];
        let r0 = rows.as_mut_ptr() as u64;
        let r1 = r0 + layout.stride() as u64;
        let offset = layout.field(0).unwrap().offset;
        // SAFETY: `r0` and `r1` are aligned row buffers for `layout`.
        unsafe {
            ((r0 as usize + offset) as *mut View).write_unaligned(arena_view);
            ((r1 as usize + offset) as *mut View).write_unaligned(lasting_view);
        }

        // Retain ONLY the lasting row: the arena chunk is completely dead and must be freed,
        // while the lasting view's pointer must NOT be copied into the arena.
        // SAFETY: `r1` is a valid row of `layout`.
        unsafe { kept.retain(&layout, std::iter::once((r1, 1))) }.unwrap();
        // SAFETY: `r1` still holds a valid `View`.
        let after = unsafe { ((r1 as usize + offset) as *const View).read_unaligned() };
        assert_eq!(after.address(), lasting_addr);
        // SAFETY: `external` is still alive.
        assert_eq!(
            unsafe { after.bytes(SqlType::VARCHAR) },
            external.as_slice()
        );
        assert_eq!(kept.texts.allocated(), 0);
    }

    #[test]
    fn retain_preserves_live_texts_on_pre_and_mid_compaction_oom() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();
        let layout = RowLayout::new(0, [(SqlType::VARCHAR, None)], &alloc).unwrap();
        let mut kept = Kept::new(&alloc);
        kept.texts.limit_chunks(512);

        // Populate 6 distinct chunks of ~512 bytes each (live rows spread across chunks).
        let row_count = 24usize;
        let mut rows = vec![0u8; layout.stride() * row_count];
        let offset = layout.field(0).unwrap().offset;
        let mut expected = Vec::with_capacity(row_count);
        for i in 0..row_count {
            let text = format!("row-{i:04}-{}", "x".repeat(160));
            let stored = kept.texts.store(text.as_bytes(), 1).unwrap();
            let view = View::of_bytes(SqlType::VARCHAR, stored).unwrap();
            let row_addr = rows.as_mut_ptr() as usize + i * layout.stride();
            // SAFETY: `row_addr` is inside `rows`.
            unsafe { ((row_addr + offset) as *mut View).write_unaligned(view) };
            expected.push(text);
        }
        assert!(kept.texts.chunks().unwrap().len() >= 4);

        let row_iter = (0..row_count).map(|i| {
            (
                rows.as_ptr() as u64 + (i * layout.stride()) as u64,
                i as u64,
            )
        });

        // 1. Pre-compaction OOM (limit == current usage -> metadata allocation fails immediately).
        let used = tas.tracker_used();
        tas.set_tracker_limit(used);
        // SAFETY: all rows are live.
        let err = unsafe { kept.retain(&layout, row_iter.clone()) }.unwrap_err();
        assert!(err.is_out_of_memory(), "expected OOM, got {err}");
        // Every single row view must remain readable with zero UAF.
        for (i, exp) in expected.iter().enumerate() {
            let row_addr = rows.as_ptr() as usize + i * layout.stride();
            // SAFETY: rollback kept old chunks alive.
            let view = unsafe { ((row_addr + offset) as *const View).read_unaligned() };
            assert_eq!(unsafe { view.bytes(SqlType::VARCHAR) }, exp.as_bytes());
        }

        // 2. Mid-compaction OOM: allow metadata + first new chunk, fail on second new chunk.
        let used = tas.tracker_used();
        tas.set_tracker_limit(used + 1_400);
        // SAFETY: all rows are live.
        let mid_result = unsafe { kept.retain(&layout, row_iter.clone()) };
        assert!(
            mid_result.is_err(),
            "tight budget should trigger mid-compaction OOM"
        );
        assert!(mid_result.unwrap_err().is_out_of_memory());
        // Arena must remain fully valid (no empty chunks, `taken()` works, every view readable).
        let _ = kept.texts.taken();
        for (i, exp) in expected.iter().enumerate() {
            let row_addr = rows.as_ptr() as usize + i * layout.stride();
            // SAFETY: `absorb_remaining` kept uncopied chunks alive alongside copied chunks.
            let view = unsafe { ((row_addr + offset) as *const View).read_unaligned() };
            assert_eq!(unsafe { view.bytes(SqlType::VARCHAR) }, exp.as_bytes());
        }

        // 3. After lifting the limit, a subsequent `retain` succeeds cleanly.
        tas.set_tracker_limit(0);
        // SAFETY: all rows are still live.
        unsafe { kept.retain(&layout, row_iter) }.unwrap();
        for (i, exp) in expected.iter().enumerate() {
            let row_addr = rows.as_ptr() as usize + i * layout.stride();
            // SAFETY: compacted chunks are live.
            let view = unsafe { ((row_addr + offset) as *const View).read_unaligned() };
            assert_eq!(unsafe { view.bytes(SqlType::VARCHAR) }, exp.as_bytes());
        }
        drop((kept, layout));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn take_row_and_retain_guard_inline_texts_and_never_corrupt_lasting_pages() {
        use crate::kernel::row_store::layout::pack_inline_text;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut layout = RowLayout::new(0, [(SqlType::VARCHAR, None)], &alloc).unwrap();
        layout.enable_inline_texts();
        let offset = layout.field(0).unwrap().offset;

        let mut dst_kept = Kept::new(&alloc);
        let src_kept = Kept::new(&alloc);

        // 1. Inline text in `src` replacing a lasting (immutable) text in `dst`:
        //    must NOT dereference inline word 1 and must NOT overwrite the lasting buffer.
        let lasting_buf = b"immutable-lasting-page-buffer-123456".to_vec();
        let lasting_view = View::of_bytes(SqlType::VARCHAR, &lasting_buf).unwrap();
        let short_raw = View::of_bytes(SqlType::VARCHAR, b"short12bytes").unwrap();
        // SAFETY: `short_raw` is 12 bytes and readable.
        let inline_view = unsafe { pack_inline_text(short_raw, SqlType::VARCHAR) };

        let mut old_row = vec![0u8; layout.stride()];
        let mut new_row = vec![0u8; layout.stride()];
        let old_addr = old_row.as_mut_ptr() as u64;
        let new_addr = new_row.as_mut_ptr() as u64;
        // SAFETY: row buffers are sized to `layout.stride()`.
        unsafe {
            ((old_addr as usize + offset) as *mut View).write_unaligned(lasting_view);
            ((new_addr as usize + offset) as *mut View).write_unaligned(inline_view);
            dst_kept
                .take_row(&layout, &src_kept, new_addr, Some(old_addr), 0, 0)
                .unwrap();
        }
        assert_eq!(
            lasting_buf.as_slice(),
            b"immutable-lasting-page-buffer-123456"
        );
        // SAFETY: `new_addr` still holds the unchanged inline slot.
        let taken_inline =
            unsafe { ((new_addr as usize + offset) as *const View).read_unaligned() };
        assert_eq!(taken_inline, inline_view);

        // 2. Heap (>12B) text in `src` replacing a lasting text in `dst`:
        //    must allocate in `dst_kept.texts` without modifying `lasting_buf`.
        let long_src = b"replacement-longer-than-12".to_vec();
        let long_view = View::of_bytes(SqlType::VARCHAR, &long_src).unwrap();
        // SAFETY: `new_addr` and `old_addr` are valid row buffers.
        unsafe {
            ((new_addr as usize + offset) as *mut View).write_unaligned(long_view);
            dst_kept
                .take_row(&layout, &src_kept, new_addr, Some(old_addr), 0, 0)
                .unwrap();
        }
        assert_eq!(
            lasting_buf.as_slice(),
            b"immutable-lasting-page-buffer-123456",
            "take_row must never overwrite lasting page in place"
        );
        // SAFETY: copied into `dst_kept.texts`.
        let copied = unsafe { ((new_addr as usize + offset) as *const View).read_unaligned() };
        assert_eq!(
            unsafe { copied.bytes(SqlType::VARCHAR) },
            long_src.as_slice()
        );

        // 3. `retain` with one inline row and one heap row must skip the inline row and retain the heap row.
        // SAFETY: both rows are valid.
        unsafe {
            ((old_addr as usize + offset) as *mut View).write_unaligned(inline_view);
            dst_kept
                .retain(&layout, [(old_addr, 0), (new_addr, 1)].into_iter())
                .unwrap();
            assert_eq!(
                ((old_addr as usize + offset) as *const View).read_unaligned(),
                inline_view
            );
            let after = ((new_addr as usize + offset) as *const View).read_unaligned();
            assert_eq!(after.bytes(SqlType::VARCHAR), long_src.as_slice());
        }
        drop((dst_kept, src_kept, layout));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
