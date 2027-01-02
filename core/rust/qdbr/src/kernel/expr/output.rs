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

//! The output columns of an evaluation, as Java publishes them.
//!
//! **An output points into memory of its own, the [`Values`], into the constants
//! of the program, or into the batch.** It never points into the state, whose
//! vectors, slots and tables the next batch or the next execution writes again.
//! Only the dictionary of a computed SYMBOL is that of the state, which adds to
//! it for as long as its execution lasts. Nor does it point into the batch when
//! its readers may keep it for longer, see [`Lifetime`]: they then hold the
//! [`Values`] and nothing else, whose bytes are what their batch takes.
//!
//! An output copies its values only where that rule or its layout asks for it:
//!
//! - fixed-width values are computed in place: the memory of the output is the room
//!   of the root's vector, see [`Values::lend`]. A root that is a column may point at
//!   it;
//! - a VARCHAR column has the layout VARCHAR_SLICE, whose entries hold the
//!   addresses of the texts. The instructions whose texts are those of the root write
//!   them to the arena of its output, and what the root takes from a constant, or a
//!   column, may stay there. A text the root took from elsewhere, such as an operand's,
//!   is copied;
//! - STRING, BINARY and ARRAY have no such layout, so their values are copied
//!   once.
//!
//! An output of one value that every row of an execution shares stays in its
//! [`Values`] from batch to batch, and its root evaluates once for each of them.
//!
//! A batch that evaluates in pieces, see [`crate::kernel::expr::pieces`], adds
//! the values of each piece to its outputs.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::boundary::assert_layout;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::{self, Arena, ArenaMark, Texts};
use crate::kernel::expr::array;
use crate::kernel::expr::errors::{CellError, CellErrors, Failures};
use crate::kernel::expr::input::{
    layout, ColumnDesc, VARCHAR_ASCII, VARCHAR_MAX_SIZE, VARCHAR_NULL,
};
use crate::kernel::expr::pieces::Piece;
use crate::kernel::expr::program::{Instr, Program};
use crate::kernel::expr::registers::Registers;
use crate::kernel::expr::registry::{Op, Scope};
use crate::kernel::expr::symbols::SymbolsDesc;
use crate::kernel::expr::types::{null_of, tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::{copy_bytes, View};
use crate::kernel::held::shared;
use crate::kernel::lists::{renew_room, Excess, Renew};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier, WORD};
use alloc_checked::claim::Claim;
use std::mem::size_of;
use std::slice;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// One output column, which Java publishes as a `ColumnView` of `layout`
/// over the addresses, mapped as the identity when `rows` is the batch's
/// and as a constant when it is 1 for a batch of more rows.
#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct OutputDesc {
    pub layout: i32,
    /// The rows of values: the batch's, or 1 for a value every row shares.
    pub rows: i32,
    pub data: u64,
    pub data_size: u64,
    pub aux: u64,
    pub aux_size: u64,
    /// The address of the [`SymbolsDesc`] of a SYMBOL's dictionary, or 0.
    pub symbols: u64,
    /// The address of the [`CellError`]s of the column, by row.
    pub errors: u64,
    pub error_count: u64,
}

// NativeExpressions.java writes or reads it at these places.
assert_layout!(
    OutputDesc,
    64,
    layout = 0,
    rows = 4,
    data = 8,
    data_size = 16,
    aux = 24,
    aux_size = 32,
    symbols = 40,
    errors = 48,
    error_count = 56
);

impl OutputDesc {
    /// The output, of values of type `ty`, as a column of the batch that it was computed for.
    pub fn column(&self, ty: SqlType) -> ColumnDesc {
        ColumnDesc {
            layout: self.layout,
            ty: ty.code(),
            data: self.data,
            data_size: self.data_size,
            aux: self.aux,
            aux_size: self.aux_size,
            index: 0,
            identity_start: 0,
            identity_step: (self.rows != 1) as i32,
            errors: self.errors,
            error_count: self.error_count,
            symbols: self.symbols,
            slice_pages: 0,
            slice_pages_count: 0,
        }
    }
}

/// The size Java reads for each [`OutputDesc`].
pub const OUTPUT_DESC_SIZE: usize = size_of::<OutputDesc>();

/// What Java reads of [`Values`], after an evaluation wrote them.
#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct ValuesDesc {
    /// The address of an [`OutputDesc`] per root.
    pub outputs: u64,
    /// The bytes the values take, but for what they point at elsewhere.
    pub written: u64,
    /// The bytes the values allocated.
    pub capacity: u64,
    /// The address of the [`CellError`]s of every output, by root, and within a
    /// root by row.
    pub errors: u64,
    pub error_count: u64,
    /// The address of the first error that [ends the batch](CellError::ends_batch),
    /// or 0.
    pub failure: u64,
}

// NativeExpressions.java writes or reads it at these places.
assert_layout!(
    ValuesDesc,
    48,
    outputs = 0,
    written = 8,
    capacity = 16,
    errors = 24,
    error_count = 32,
    failure = 40
);

/// The size Java reads for a [`ValuesDesc`].
pub const VALUES_DESC_SIZE: usize = size_of::<ValuesDesc>();

/// How long the outputs of an evaluation last.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum Lifetime {
    /// As long as the batch, into which they may point.
    #[default]
    Batch,
    /// For as long as a reader keeps their [`Values`].
    Values,
}

/// An execution of a state, which no other one of any state equals.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Execution(u64);

impl Execution {
    pub fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

/// Detached variable-width backing buffers moved out of an [`OutputBuffer`] so a downstream
/// consumer (such as a stored window) can retain the column in place without copying.
pub struct SharedOutput {
    data_ptr: u64,
    aux_ptr: u64,
    _data: AcVec<u64>,
    _aux: AcVec<u64>,
    _arena: Option<Arena>,
}

// SAFETY: once detached, `SharedOutput` is immutable and only dropped when its last `Arc` drops.
unsafe impl Send for SharedOutput {}
// SAFETY: as above.
unsafe impl Sync for SharedOutput {}

/// A reference-counted handle to detached variable-width output memory.
pub type HeldOutput = Arc<SharedOutput, QdbAllocator>;

impl SharedOutput {
    pub(crate) fn new(
        data_ptr: u64,
        aux_ptr: u64,
        data: AcVec<u64>,
        aux: AcVec<u64>,
        arena: Option<Arena>,
    ) -> Self {
        Self {
            data_ptr,
            aux_ptr,
            _data: data,
            _aux: aux,
            _arena: arena,
        }
    }

    pub(crate) fn matches(&self, desc: &ColumnDesc) -> bool {
        (self.data_ptr == 0 || self.data_ptr == desc.data)
            && (self.aux_ptr == 0 || self.aux_ptr == desc.aux)
    }

    /// Total memory currently retained by this detached output buffer.
    pub(crate) fn allocated_bytes(&self) -> usize {
        (self._data.capacity() + self._aux.capacity()) * size_of::<u64>()
            + self._arena.as_ref().map_or(0, Arena::allocated)
    }

    /// Re-validates that every non-null, non-empty `VARCHAR_SLICE` row in `desc` points into this
    /// shared output's detached arena. Non-`VARCHAR_SLICE` layouts are self-contained once matched.
    ///
    /// # Safety
    /// `desc.aux` (and `desc.index` if non-zero) are valid for `rows` rows.
    pub(crate) unsafe fn validates(&self, desc: &ColumnDesc, rows: usize) -> bool {
        if desc.layout != layout::VARCHAR_SLICE {
            return true;
        }
        self._arena
            .as_ref()
            // SAFETY: forwarded to the caller.
            .and_then(|arena| unsafe { live_varchar_bytes(desc, rows, arena) })
            .is_some()
    }
}

/// The outputs of an evaluation with the memory they point at. A driver whose
/// reader keeps a batch keeps its values and evaluates the next batch into
/// others; the values of any program take those of any other.
#[repr(C)]
pub struct Values {
    /// Java reads it at the address of the values.
    desc: ValuesDesc,
    outputs: AcVec<OutputDesc>,
    /// The memory of each output. Outputs past those of the program keep theirs
    /// for a program with more.
    buffers: AcVec<OutputBuffer>,
    /// Detached variable-width buffers still referenced by the current batch's descriptors.
    shared: AcVec<HeldOutput>,
    /// The cells that failed. No output that lasts has any.
    errors: CellErrors,
    /// The program of the outputs, whose constants they may point at.
    program: Option<Arc<Program, QdbAllocator>>,
    /// The execution of the outputs.
    execution: Option<Execution>,
    /// Whether every output lasts for the execution, see [`Values::is_lasting`].
    is_complete: bool,
}

impl Renew for Values {
    fn renew(&mut self, excess: &mut Excess) {
        self.desc = ValuesDesc::default();
        self.outputs.renew(excess);
        self.buffers.iter_mut().for_each(|own| own.renew(excess));
        self.shared.renew(excess);
        self.errors.renew(excess);
        self.program = None;
        self.execution = None;
        self.is_complete = false;
    }
}

impl Values {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            desc: ValuesDesc::default(),
            outputs: AcVec::new_in(allocator.clone()),
            buffers: AcVec::new_in(allocator.clone()),
            shared: AcVec::new_in(allocator.clone()),
            errors: CellErrors::new(allocator.clone()),
            program: None,
            execution: None,
            is_complete: false,
        }
    }

    pub fn allocator(&self) -> &QdbAllocator {
        self.outputs.allocator()
    }

    pub fn outputs(&self) -> &[OutputDesc] {
        &self.outputs
    }

    pub fn desc(&self) -> &ValuesDesc {
        &self.desc
    }

    /// The cells that failed, by root, and within a root by row.
    pub fn errors(&self) -> &[CellError] {
        self.errors.records()
    }

    /// The rows of a batch of `rows` rows before the first that
    /// [ends it](CellError::ends_batch).
    pub fn completed_rows(&self, rows: usize) -> usize {
        self.failure().map_or(rows, |error| error.row as usize)
    }

    /// Forgets detached shared variable-width buffers from the previous batch.
    pub fn clear_shared(&mut self) {
        self.shared.clear();
    }

    /// Forgets the errors of the last evaluation.
    pub fn clear_errors(&mut self) {
        self.errors.clear();
        self.describe_errors();
    }

    /// Makes `error` the only error, whose row counts from the row `first` of the
    /// batch on.
    pub fn set_error(&mut self, error: &CellError, first: usize) -> KernelResult<()> {
        self.errors.clear();
        // SAFETY: as for [`Values::add_errors`].
        unsafe {
            self.errors
                .push(CellError { row: error.row + first as u32, ..*error })
        }?;
        self.describe_errors();
        Ok(())
    }

    /// Adds the errors of `failures`, whose rows count from the row `first` of the
    /// batch on.
    pub fn add_errors(&mut self, failures: &Failures, first: usize) -> KernelResult<()> {
        for error in failures.records() {
            let row = error.row + first as u32;
            // SAFETY: the data of a record lies in memory that the evaluation, which
            // goes on, reads or keeps.
            unsafe { self.errors.push(CellError { row, ..*error }) }?;
        }
        Ok(())
    }

    /// Tells the reader of the outputs which of their cells failed.
    pub fn describe_errors(&mut self) {
        self.errors.sort();
        let mut records = self.errors.records();
        self.desc.errors = records.as_ptr() as u64;
        self.desc.error_count = records.len() as u64;
        self.desc.failure = self.failure().map_or(0, |error| &raw const *error as u64);
        if records.is_empty() {
            return;
        }
        for (root, output) in self.outputs.iter_mut().enumerate() {
            let count = records.partition_point(|record| record.root as usize <= root);
            let (own, others) = records.split_at(count);
            output.errors = own.as_ptr() as u64;
            output.error_count = count as u64;
            records = others;
        }
    }

    /// The first error that [ends the batch](CellError::ends_batch).
    pub fn failure(&self) -> Option<&CellError> {
        let failures = self.errors().iter().filter(|error| error.ends_batch());
        failures.min_by_key(|error| error.row)
    }

    /// Starts an evaluation of `program` in the execution `execution`, which ends
    /// the outputs of the last, but for those that last for this execution.
    pub fn begin(
        &mut self,
        program: &Arc<Program, QdbAllocator>,
        execution: Execution,
    ) -> KernelResult<()> {
        self.desc.written = 0;
        self.shared.clear();
        self.clear_errors();
        if self.execution != Some(execution) {
            self.execution = None;
            self.is_complete = false;
            for buffer in self.buffers.iter_mut() {
                buffer.is_lasting = false;
                buffer.arena.clear();
            }
            let count = program.roots().len();
            self.outputs.clear();
            self.outputs.resize_with(count, OutputDesc::default)?;
            if self.buffers.len() < count {
                let allocator = self.outputs.allocator().clone();
                self.buffers
                    .resize_with(count, || OutputBuffer::new(allocator.clone()))?;
            }
            self.program = Some(Arc::clone(program));
            self.execution = Some(execution);
        }
        for (output, buffer) in self.outputs.iter_mut().zip(self.buffers.iter_mut()) {
            if !buffer.is_lasting {
                *output = OutputDesc::default();
                buffer.arena.clear();
            }
        }
        Ok(())
    }

    /// Whether the output of the root `index` holds the value that every row of
    /// the execution shares.
    pub fn is_lasting(&self, index: usize) -> bool {
        self.buffers
            .get(index)
            .is_some_and(|buffer| buffer.is_lasting)
    }

    /// Whether the outputs hold what every batch of `execution` has in common, so
    /// that a batch has nothing to evaluate into them.
    pub fn is_complete(&self, execution: Execution) -> bool {
        self.is_complete && self.execution == Some(execution)
    }

    /// Tells the arenas what the `rows` rows of a batch take when a row takes the bytes
    /// of `text_bytes`, by root.
    pub fn expect(&mut self, text_bytes: &[usize], rows: usize) {
        for (bytes, buffer) in text_bytes.iter().zip(self.buffers.iter_mut()) {
            buffer.arena.expect(bytes * rows);
        }
    }

    /// Makes the memory of the output of the root `index` the room of the instructions whose
    /// values are its own, for the rows of `piece`, unless their sizes vary or they hold for
    /// the execution. [`Registers::restore`] gives them their own again.
    pub fn lend(
        &mut self,
        index: usize,
        root: &Root,
        piece: &Piece,
        program: &Program,
        registers: &mut Registers,
    ) -> KernelResult<()> {
        if !root.has_room(program)? {
            return Ok(());
        }
        let buffer = self
            .buffers
            .get_mut(index)
            .ok_or_else(|| no_output(index))?;
        let width = registers.vector_mut(root.instr)?.room_width();
        let from = piece.first * width;
        // a value that all rows share takes the room of one
        let rows = piece.batch_rows.max(1);
        let data = room(&mut buffer.data, rows * width, from)?;
        for at in root.writers(program) {
            // SAFETY: the buffer keeps the rows from the first of the piece on where they are
            // until another batch evaluates into it, when the vectors have other room. One of
            // them writes the values, which the others only read.
            unsafe {
                registers
                    .vector_mut(at)?
                    .lend(data.as_mut_ptr().add(from), rows - piece.first)
            };
        }
        Ok(())
    }

    /// Hands the arenas of the VARCHAR outputs of `roots` to the kernels, or takes them back.
    pub fn exchange(&mut self, roots: &[Root], texts: &mut Texts) -> KernelResult<()> {
        for (root, buffer) in roots.iter().zip(self.buffers.iter_mut()) {
            if root.ty == SqlType::VARCHAR {
                std::mem::swap(&mut buffer.arena, texts.arena_mut(root.arena)?);
            }
        }
        Ok(())
    }

    /// Marks the current positions and lasting flags of all output arenas before evaluating a piece.
    pub fn mark_arenas(&mut self) {
        for buffer in self.buffers.iter_mut() {
            buffer.mark = buffer.arena.mark();
            buffer.was_lasting = buffer.is_lasting;
        }
    }

    /// Rewinds all output arenas and lasting flags to the state saved by [`Values::mark_arenas`].
    pub fn rewind_arenas(&mut self) {
        for buffer in self.buffers.iter_mut() {
            buffer.arena.rewind(buffer.mark);
            buffer.is_lasting = buffer.was_lasting;
        }
    }

    /// Adds the values of `piece`, which the vector of the root `index` holds,
    /// to its output, and the type's NULL at each row of the root that failed. The arena
    /// of a VARCHAR output is among `texts`. With `is_borrowed`, the root is a column that
    /// lends the values of the batch, and the output points at it. With `has_dict_varchar`,
    /// a ready `DictKeyTable` holds `VARCHAR` views in state-owned memory that a non-column
    /// `VARCHAR` root must copy into its output arena.
    #[allow(clippy::too_many_arguments)]
    pub fn complete(
        &mut self,
        index: usize,
        root: &Root,
        piece: &Piece,
        vector: &mut Vector,
        texts: &mut Texts,
        failures: &mut Failures,
        lifetime: Lifetime,
        is_borrowed: bool,
        has_dict_varchar: bool,
    ) -> KernelResult<()> {
        let (Some(buffer), Some(output)) =
            (self.buffers.get_mut(index), self.outputs.get_mut(index))
        else {
            return Err(no_output(index));
        };
        if failures.has_root_failures() {
            write_nulls(vector, root.ty, piece.rows, failures)?;
        }
        if piece.first == 0 {
            // a piece may have one value for rows that differ from the others
            let is_shared =
                vector.is_scalar() && (root.is_shared || is_borrowed || piece.is_whole());
            output.rows = if is_shared {
                1
            } else {
                piece.batch_rows as i32
            };
        } else if output.rows == 1 {
            return Ok(());
        }
        // the vector of a root with a failed row is dense
        let is_lasting = root.is_shared && vector.is_scalar() && piece.first == 0 && piece.rows > 0;
        if output.rows != 1 && vector.is_scalar() {
            vector.materialize(piece.rows)?;
        }
        if root.ty == SqlType::VARCHAR {
            let is_copied = (root.column.is_none() && has_dict_varchar)
                || match root.texts {
                    Place::Program => false,
                    Place::Batch => lifetime == Lifetime::Values,
                    Place::State => true,
                };
            let arena = texts.arena_mut(root.arena)?;
            let pool = self.program.as_ref().map(|program| program.pool());
            let copies = is_copied.then_some(pool.unwrap_or_default());
            let copies = copies.map(|pool| (&mut *arena, pool));
            buffer.slices(vector.values()?, copies, piece, output)?;
            arena.expect(piece.expect(0, arena.taken()));
        } else {
            buffer.add(vector, root.ty, piece, output, is_borrowed)?;
        }
        buffer.is_lasting = is_lasting;
        Ok(())
    }

    /// The bytes that the values of varying sizes take, of the outputs of
    /// `roots`.
    pub fn variable_bytes(&self, roots: &[Root]) -> usize {
        roots
            .iter()
            .zip(self.buffers.iter())
            .zip(self.outputs.iter())
            .filter(|((root, _), _)| root.ty.is_variable())
            .map(|((_, buffer), output)| buffer.written(output))
            .sum()
    }

    /// Ends an evaluation of `rows` rows, and writes the bytes a row of each VARCHAR of
    /// `roots` took to `text_bytes`.
    pub fn finish(&mut self, roots: &[Root], text_bytes: &mut [usize], rows: usize) {
        let failed_row = self.failure().map(|error| error.row as usize);
        self.is_complete = self
            .buffers
            .iter()
            .take(roots.len())
            .all(|buffer| buffer.is_lasting);
        self.describe_errors();
        let (mut written, mut capacity) = (0, self.errors.allocated());
        for (index, buffer) in self.buffers.iter_mut().enumerate() {
            let (Some(root), Some(output)) = (roots.get(index), self.outputs.get_mut(index)) else {
                capacity += buffer.allocated();
                continue;
            };
            if failed_row.is_some() && rows < output.rows as usize {
                buffer.pad_tail(output, rows);
            }
            capacity += buffer.allocated();
            written += buffer.written(output);
            if root.ty == SqlType::VARCHAR {
                if let Some(bytes) = text_bytes.get_mut(index) {
                    *bytes = buffer.arena.taken().div_ceil(rows.max(1));
                }
            }
        }
        self.desc = ValuesDesc {
            outputs: self.outputs.as_ptr() as u64,
            written: written as u64,
            capacity: capacity as u64,
            ..self.desc
        };
    }

    /// Shares the backing memory of the variable-width column described by `desc` when this
    /// [`Values`] owns it and the live values for `rows` fill at least half of its buffer.
    ///
    /// # Safety
    /// `desc` describes readable memory for `rows` rows produced by this `Values`, and no other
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
        for buffer in self.buffers.iter_mut() {
            // SAFETY: forwarded to the caller.
            if let Some((held, detached)) = unsafe { buffer.try_share(desc, rows, ty, None) }? {
                self.desc.capacity = self.desc.capacity.saturating_sub(detached as u64);
                self.shared.push(Arc::clone(&held))?;
                return Ok(Some(held));
            }
        }
        Ok(None)
    }

    /// Compacts a fixed-width owned output buffer of `root` in-place using 64-row filter bitmask
    /// `words` (`total_rows` -> `kept_rows`). Returns `false` if the output is borrowed or not
    /// eligible for in-place compaction (caller must fall back to indexed evaluation).
    pub(crate) fn compact_fixed_in_place(
        &mut self,
        root: usize,
        width: usize,
        words: &[u64],
        total_rows: usize,
        kept_rows: usize,
        tier: Tier,
    ) -> bool {
        let (Some(buffer), Some(output)) = (self.buffers.get_mut(root), self.outputs.get_mut(root))
        else {
            return false;
        };
        if output.error_count != 0 {
            return false;
        }
        let elem_width = if output.layout == layout::COMPACT {
            size_of::<i64>()
        } else {
            width
        };
        let Some(compact_width) = CompactWidth::of(elem_width) else {
            return false;
        };
        if words.len() < total_rows.div_ceil(WORD) {
            return false;
        }
        // A scalar output (1 value for all rows) needs no compaction; a 1-row non-scalar batch
        // still compacts cleanly if `kept_rows == 0`.
        if output.rows == 1 {
            if total_rows == 1 && kept_rows == 0 {
                output.rows = 0;
                output.data_size = 0;
                buffer.is_lasting = false;
                self.desc.written = self.desc.written.saturating_sub(elem_width as u64);
            }
            return true;
        }
        if output.rows as usize != total_rows
            || !matches!(output.layout, layout::FIXED | layout::COMPACT)
        {
            return false;
        }
        // Only compact buffers strictly owned by this `OutputBuffer` (never borrowed input memory).
        let buf_ptr = buffer.data.as_mut_ptr() as *mut u8;
        if output.data != buf_ptr as u64 {
            return false;
        }
        let buf_bytes = buffer.data.len() * size_of::<u64>();
        let needed_bytes = total_rows.saturating_mul(elem_width);
        if buf_bytes < needed_bytes || output.data_size < needed_bytes as u64 {
            return false;
        }
        // SAFETY: `buf_ptr` points to owned writable memory of at least `total_rows * elem_width`
        // bytes, `kept_rows <= total_rows`, and `words` covers `total_rows.div_ceil(WORD)` words.
        let compacted =
            unsafe { compact_bytes_in_place(buf_ptr, compact_width, words, total_rows, tier) };
        debug_assert_eq!(compacted, kept_rows);
        output.rows = compacted as i32;
        output.data_size = (compacted * elem_width) as u64;
        let dropped_bytes = total_rows
            .saturating_sub(compacted)
            .saturating_mul(elem_width) as u64;
        self.desc.written = self.desc.written.saturating_sub(dropped_bytes);
        true
    }
}

/// Supported element byte widths for [`compact_bytes_in_place`].
#[derive(Copy, Clone)]
enum CompactWidth {
    W1,
    W2,
    W4,
    W8,
    W16,
    W32,
}

impl CompactWidth {
    fn of(width: usize) -> Option<Self> {
        match width {
            1 => Some(Self::W1),
            2 => Some(Self::W2),
            4 => Some(Self::W4),
            8 => Some(Self::W8),
            16 => Some(Self::W16),
            32 => Some(Self::W32),
            _ => None,
        }
    }
}

/// Compacts `total_rows` fixed-width elements of `width` bytes in-place at `ptr` according to
/// 64-row bitmask `words`, returning the number of kept elements.
///
/// # Safety
/// `ptr` must point to at least `total_rows * width` writable bytes, and `words` must hold at
/// least `total_rows.div_ceil(WORD)` bitmask words.
unsafe fn compact_bytes_in_place(
    ptr: *mut u8,
    width: CompactWidth,
    words: &[u64],
    total_rows: usize,
    tier: Tier,
) -> usize {
    struct CompactTask {
        ptr: *mut u8,
        width: CompactWidth,
        words_ptr: *const u64,
        total_rows: usize,
    }

    impl SimdTask for CompactTask {
        type Output = usize;

        #[inline(always)]
        fn run<S: Simd>(self, simd: S) -> usize {
            let Self { ptr, width, words_ptr, total_rows } = self;
            let full_blocks = total_rows / WORD;
            let rem = total_rows % WORD;
            let mut written = 0usize;
            // SAFETY: caller guarantees `total_rows * width` writable bytes at `ptr` and
            // `total_rows.div_ceil(WORD)` readable words at `words_ptr`. For every full block
            // `b`, `written <= b * 64`, so `dst <= src`, and `src + 64 <= total_rows`.
            unsafe {
                macro_rules! run_simd {
                    ($ty:ty, $method:ident) => {{
                        let base = ptr as *mut $ty;
                        for b in 0..full_blocks {
                            let mask = *words_ptr.add(b);
                            if mask == 0 {
                                continue;
                            }
                            let src = base.add(b * WORD);
                            let dst = base.add(written);
                            if mask == u64::MAX && dst == src {
                                written += WORD;
                                continue;
                            }
                            written += simd.$method(src, mask, dst);
                        }
                        if rem > 0 {
                            let mask = *words_ptr.add(full_blocks) & ((1u64 << rem) - 1);
                            if mask != 0 {
                                let src = base.add(full_blocks * WORD);
                                let mut bits = mask;
                                while bits != 0 {
                                    let lane = bits.trailing_zeros() as usize;
                                    let val = src.add(lane).read_unaligned();
                                    base.add(written).write_unaligned(val);
                                    written += 1;
                                    bits &= bits - 1;
                                }
                            }
                        }
                    }};
                }
                match width {
                    CompactWidth::W1 => run_simd!(u8, compress_u8_64),
                    CompactWidth::W2 => run_simd!(u16, compress_u16_64),
                    CompactWidth::W4 => run_simd!(u32, compress_u32_64),
                    CompactWidth::W8 => run_simd!(u64, compress_u64_64),
                    CompactWidth::W16 => {
                        let base = ptr as *mut [u64; 2];
                        for b in 0..total_rows.div_ceil(WORD) {
                            let mut bits = *words_ptr.add(b);
                            if b == full_blocks && rem > 0 {
                                bits &= (1u64 << rem) - 1;
                            }
                            let src = base.add(b * WORD);
                            if bits == u64::MAX && written == b * WORD && b < full_blocks {
                                written += WORD;
                                continue;
                            }
                            while bits != 0 {
                                let lane = bits.trailing_zeros() as usize;
                                let val = src.add(lane).read_unaligned();
                                base.add(written).write_unaligned(val);
                                written += 1;
                                bits &= bits - 1;
                            }
                        }
                    }
                    CompactWidth::W32 => {
                        let base = ptr as *mut [u64; 4];
                        for b in 0..total_rows.div_ceil(WORD) {
                            let mut bits = *words_ptr.add(b);
                            if b == full_blocks && rem > 0 {
                                bits &= (1u64 << rem) - 1;
                            }
                            let src = base.add(b * WORD);
                            if bits == u64::MAX && written == b * WORD && b < full_blocks {
                                written += WORD;
                                continue;
                            }
                            while bits != 0 {
                                let lane = bits.trailing_zeros() as usize;
                                let val = src.add(lane).read_unaligned();
                                base.add(written).write_unaligned(val);
                                written += 1;
                                bits &= bits - 1;
                            }
                        }
                    }
                }
            }
            written
        }
    }

    dispatch(
        tier,
        CompactTask { ptr, width, words_ptr: words.as_ptr(), total_rows },
    )
}

#[cold]
fn no_output(index: usize) -> KernelError {
    KernelError::invalid(format!("no output for root {index}"))
}

/// What the output of a root is made of.
#[derive(Copy, Clone, Debug)]
pub struct Root {
    pub instr: u16,
    pub ty: SqlType,
    /// Whether the value is the same for every row of an execution.
    is_shared: bool,
    /// The column of the batch that the root is, if it is one.
    pub column: Option<u32>,
    /// The arena of the texts of a VARCHAR, see [`Texts`].
    pub arena: u16,
    texts: Place,
}

impl Claim for Root {}

impl Root {
    /// Whether the memory of the output is room for the values of the root.
    pub fn has_room(&self, program: &Program) -> KernelResult<bool> {
        Ok(!self.ty.is_variable() && !program.instr(self.instr as usize)?.is_held)
    }

    /// The instructions whose values are those of the root and that write the memory of its
    /// output: the root itself, and the bodies of a LET that [`mark_writers`] marked.
    pub fn writers<'a>(&self, program: &'a Program) -> impl Iterator<Item = u16> + 'a {
        std::iter::successors(Some(self.instr), |&at| {
            let instr = program.instrs().get(at as usize)?;
            let body = body(program, instr)?;
            let is_output = program.instrs().get(body as usize)?.is_output;
            is_output.then_some(body)
        })
    }
}

/// Where the texts of a VARCHAR output lie that its arena does not hold.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Place {
    /// Among the constants of the program, or in memory that never changes.
    Program,
    /// In the batch or in the state for as long as the execution, or as for
    /// [`Place::Program`].
    Batch,
    /// Some lie elsewhere, in memory that the next batch may write.
    State,
}

impl Claim for Place {}

/// Marks the instructions of `program` whose values are those of a root of a fixed width, so
/// that they write the memory of its output. The conjuncts of a filter evaluate without
/// outputs, and so does a site.
pub fn mark_writers(program: &mut Program) -> KernelResult<()> {
    if !program.conjuncts().is_empty() {
        return Ok(());
    }
    for index in 0..program.roots().len() {
        let mut next = program.roots().get(index).copied();
        while let Some(at) = next {
            let instr = program.instr(at as usize)?;
            if instr.is_held || instr.site.is_some() || instr.ty.is_variable() {
                break;
            }
            next = body(program, instr);
            program.instr_mut(at as usize)?.is_output = true;
        }
    }
    Ok(())
}

/// The instruction whose value is that of `instr`, for a LET.
pub fn body(program: &Program, instr: &Instr) -> Option<u16> {
    match (instr.op, program.args(instr)) {
        (Op::Let, &[_, body]) => Some(body),
        _ => None,
    }
}

/// The outputs of the roots of `program`.
pub fn roots(program: &Program, allocator: &QdbAllocator) -> KernelResult<AcVec<Root>> {
    // where the texts of each instruction lie, and where when it writes its own to the arena
    // of an output, for those of a VARCHAR
    let instrs = match program.root_types().contains(&SqlType::VARCHAR) {
        true => program.instrs(),
        false => &[],
    };
    let mut places: AcVec<(Place, Place)> =
        AcVec::with_capacity_in(instrs.len(), allocator.clone())?;
    // where a text lies that a kernel takes from its operand `arg`
    let text_of = |places: &[(Place, Place)], arg: u16| {
        let ty = program.instrs().get(arg as usize)?.ty;
        match ty.tag() {
            // one of its dictionary
            tag::SYMBOL => Some(Place::State),
            _ if ty.is_variable() => Some(places.get(arg as usize)?.0),
            _ => None,
        }
    };
    for instr in instrs {
        let place = match instr.op {
            Op::Constant { .. } => (Place::Program, Place::Program),
            // no batch writes the values of an execution
            Op::Column { .. } => (Place::Batch, Place::Batch),
            _ if instr.is_held => (Place::Batch, Place::Batch),
            // the table of a site grows with its dictionary
            _ if instr.site.is_some() => (Place::State, Place::State),
            Op::Coalesce | Op::Choose { .. } | Op::Case { .. } | Op::Let | Op::Ref => {
                let args = program.args(instr);
                let chosen = (0..args.len()).filter(|&index| instr.op.is_choice(index, args.len()));
                chosen
                    .filter_map(|index| places.get(args[index] as usize))
                    .fold((Place::Program, Place::Program), |all, place| {
                        (all.0.max(place.0), all.1.max(place.1))
                    })
            }
            Op::Kernel(_) | Op::Reversed(_) | Op::Guarded { .. } | Op::Staged { .. } => {
                // a kernel may take a text from an operand
                let args = program.args(instr).iter();
                let taken = args.filter_map(|&arg| text_of(&places, arg));
                (Place::State, taken.max().unwrap_or(Place::Program))
            }
            Op::Prepared(preparer) => {
                // the setup has read its operands, and the kernel that it made, which may have
                // texts of its own, lasts as long as the execution
                let taken = program.args(instr).iter().enumerate();
                let taken = taken.filter(|&(index, _)| !preparer.setup.contains(index));
                let taken = taken.filter_map(|(_, &arg)| text_of(&places, arg));
                (Place::State, taken.fold(Place::Batch, Place::max))
            }
            _ => (Place::State, Place::State),
        };
        places.push(place)?;
    }
    let mut roots = AcVec::with_capacity_in(program.roots().len(), allocator.clone())?;
    let mut arenas = Texts::OUTPUTS..;
    for (&root, &ty) in program.roots().iter().zip(program.root_types()) {
        let instr = program.instr(root as usize)?;
        roots.push(Root {
            instr: root,
            ty,
            is_shared: instr.scope != Scope::Row,
            column: match instr.op {
                Op::Column { index } => Some(index),
                _ => None,
            },
            arena: match ty {
                SqlType::VARCHAR => arenas.next().unwrap_or_default(),
                _ => Texts::SCRATCH,
            },
            texts: places
                .get(root as usize)
                .map_or(Place::State, |place| place.1),
        })?;
    }
    Ok(roots)
}

/// Writes the NULL of `ty` at each row of the root that failed.
#[cold]
fn write_nulls(
    vector: &mut Vector,
    ty: SqlType,
    rows: usize,
    failures: &mut Failures,
) -> KernelResult<()> {
    let width = vector.width();
    let null = if vector.is_compact() {
        let mut bytes = [0u8; crate::kernel::expr::vector::MAX_WIDTH];
        bytes[..size_of::<i64>()].copy_from_slice(&i64::MIN.to_le_bytes());
        bytes
    } else {
        null_of(ty)?
    };
    let null = &null[..width];
    vector.materialize(rows)?;
    let bytes = vector.dense_bytes(rows)?;
    for row in failures.root_rows() {
        let at = row * width;
        if let Some(slot) = bytes.get_mut(at..at + width) {
            slot.copy_from_slice(null);
        }
    }
    Ok(())
}

/// The memory of one output.
pub struct OutputBuffer {
    /// The values of a fixed width, or the data that the entries of a STRING, a
    /// BINARY or an ARRAY point into: words, as the elements of an ARRAY need
    /// their alignment.
    data: AcVec<u64>,
    /// The entries of values that vary in size.
    aux: AcVec<u64>,
    /// The texts of a VARCHAR.
    arena: Arena,
    /// Saved position of `arena` before evaluating the current piece.
    mark: ArenaMark,
    /// Saved `is_lasting` before evaluating the current piece.
    was_lasting: bool,
    /// The dictionary of a SYMBOL.
    symbols: SymbolsDesc,
    /// Whether the output is the value that every row of the execution shares.
    is_lasting: bool,
}

impl Renew for OutputBuffer {
    fn renew(&mut self, excess: &mut Excess) {
        renew_room(&mut self.data, excess);
        renew_room(&mut self.aux, excess);
        self.arena.renew(excess);
        self.mark = ArenaMark::default();
        self.was_lasting = false;
        self.is_lasting = false;
    }
}

impl OutputBuffer {
    pub fn new(allocator: QdbAllocator) -> Self {
        Self {
            data: AcVec::new_in(allocator.clone()),
            aux: AcVec::new_in(allocator.clone()),
            arena: Arena::new(allocator),
            mark: ArenaMark::default(),
            was_lasting: false,
            symbols: SymbolsDesc::default(),
            is_lasting: false,
        }
    }

    /// Describes the values of type `ty` that `vector` holds for `rows` rows, in
    /// the layout Java reads. The descriptor may point at the memory of the
    /// vector.
    pub fn describe(
        &mut self,
        vector: &Vector,
        ty: SqlType,
        rows: usize,
    ) -> KernelResult<OutputDesc> {
        let mut output = OutputDesc {
            rows: if vector.is_scalar() { 1 } else { rows as i32 },
            ..OutputDesc::default()
        };
        self.add(vector, ty, &Piece::whole(rows), &mut output, true)?;
        Ok(output)
    }

    /// Adds the values of type `ty` that `vector` holds for `piece` to `output`, which
    /// points at those of a fixed width with `is_borrowed`.
    fn add(
        &mut self,
        vector: &Vector,
        ty: SqlType,
        piece: &Piece,
        output: &mut OutputDesc,
        is_borrowed: bool,
    ) -> KernelResult<()> {
        match ty.tag() {
            tag::VARCHAR => self.slices(vector.values()?, None, piece, output),
            tag::STRING => self.prefixed::<4>(vector, ty, layout::STRING, piece, output),
            tag::BINARY => self.prefixed::<8>(vector, ty, layout::BINARY, piece, output),
            tag::ARRAY => self.arrays(vector, ty, piece, output),
            // every reader takes NULL from a column that is not there
            tag::NULL => {
                output.layout = layout::ABSENT;
                Ok(())
            }
            _ => self.fixed(vector, piece, output, is_borrowed),
        }
    }

    /// The bytes the values of `output` take in the buffer. A column of the
    /// batch takes none.
    pub fn written(&self, output: &OutputDesc) -> usize {
        let is_own = output.data == self.data.as_ptr() as u64;
        let data = if is_own { output.data_size } else { 0 };
        (data + output.aux_size) as usize + self.arena.taken()
    }

    /// The bytes the buffer allocated.
    pub fn allocated(&self) -> usize {
        (self.aux.capacity() + self.data.capacity()) * size_of::<u64>() + self.arena.allocated()
    }

    /// Detaches and wraps this buffer's variable-width storage in a [`HeldOutput`] when `desc`
    /// points into it and the live values of `rows` fill at least half of the backing buffer.
    ///
    /// For `VARCHAR_SLICE`, checks `external_arena` if provided (used by `ColumnBuffer`), or
    /// `self.arena` otherwise, and shares only when every non-null, non-empty slice resides inside
    /// that arena.
    ///
    /// # Safety
    /// `desc` describes readable memory for `rows` rows.
    pub(crate) unsafe fn try_share(
        &mut self,
        desc: &ColumnDesc,
        rows: usize,
        ty: SqlType,
        external_arena: Option<&mut Arena>,
    ) -> KernelResult<Option<(HeldOutput, usize)>> {
        if self.is_lasting || rows == 0 || desc.error_count != 0 {
            return Ok(None);
        }
        match (desc.layout, ty.tag()) {
            (layout::STRING, tag::STRING)
            | (layout::BINARY, tag::BINARY)
            | (layout::ARRAY, tag::ARRAY) => {
                if self.data.is_empty()
                    || self.aux.is_empty()
                    || desc.data != self.data.as_ptr() as u64
                    || desc.aux != self.aux.as_ptr() as u64
                    || desc.data_size == 0
                {
                    return Ok(None);
                }
                let allocated = (self.data.capacity() + self.aux.capacity()) * size_of::<u64>();
                // SAFETY: forwarded to the caller; aux and index cover `rows` rows.
                let Some((live_data, unique_rows)) = (unsafe { live_data_bytes(desc, rows) })
                else {
                    return Ok(None);
                };
                let aux_entry = if desc.layout == layout::ARRAY { 16 } else { 8 };
                let live_total = live_data.saturating_add(unique_rows.saturating_mul(aux_entry));
                if live_data == 0 || live_total.saturating_mul(2) < allocated {
                    return Ok(None);
                }
                let allocator = self.data.allocator().clone();
                // Allocate the Arc before detaching `self.data`/`self.aux` so OOM never leaves
                // `desc` pointing at dropped memory.
                let mut held = shared(
                    SharedOutput::new(
                        0,
                        0,
                        AcVec::new_in(allocator.clone()),
                        AcVec::new_in(allocator.clone()),
                        None,
                    ),
                    &allocator,
                )?;
                if let Some(slot) = Arc::get_mut(&mut held) {
                    let data = std::mem::replace(&mut self.data, AcVec::new_in(allocator.clone()));
                    let aux = std::mem::replace(&mut self.aux, AcVec::new_in(allocator.clone()));
                    *slot = SharedOutput::new(desc.data, desc.aux, data, aux, None);
                }
                Ok(Some((held, allocated)))
            }
            (layout::VARCHAR_SLICE, tag::VARCHAR) => {
                if self.aux.is_empty() || desc.aux != self.aux.as_ptr() as u64 {
                    return Ok(None);
                }
                let arena = external_arena.unwrap_or(&mut self.arena);
                let arena_alloc = arena.allocated();
                if arena_alloc == 0 {
                    return Ok(None);
                }
                let allocated = arena_alloc + self.aux.capacity() * size_of::<u64>();
                // SAFETY: forwarded to the caller; aux and index cover `rows` rows.
                let Some((live_text, unique_rows)) =
                    (unsafe { live_varchar_bytes(desc, rows, arena) })
                else {
                    return Ok(None);
                };
                let live_total = live_text.saturating_add(unique_rows.saturating_mul(16));
                if live_text == 0 || live_total.saturating_mul(2) < allocated {
                    return Ok(None);
                }
                let allocator = self.aux.allocator().clone();
                // Allocate the Arc before detaching `self.aux`/`arena` so OOM never leaves
                // `desc` pointing at dropped memory.
                let mut held = shared(
                    SharedOutput::new(
                        0,
                        0,
                        AcVec::new_in(allocator.clone()),
                        AcVec::new_in(allocator.clone()),
                        None,
                    ),
                    &allocator,
                )?;
                if let Some(slot) = Arc::get_mut(&mut held) {
                    let aux = std::mem::replace(&mut self.aux, AcVec::new_in(allocator.clone()));
                    let empty_arena = arena.new_like();
                    let detached_arena = std::mem::replace(arena, empty_arena);
                    *slot = SharedOutput::new(
                        0,
                        desc.aux,
                        AcVec::new_in(allocator.clone()),
                        aux,
                        Some(detached_arena),
                    );
                }
                Ok(Some((held, allocated)))
            }
            _ => Ok(None),
        }
    }

    /// Fills unwritten variable-width tail entries `rows..output.rows` after an early failure so
    /// every entry in `0..output.rows` remains a valid NULL within `output.data_size`.
    fn pad_tail(&mut self, output: &mut OutputDesc, rows: usize) {
        let total = output.rows as usize;
        if rows >= total || rows == 0 {
            return;
        }
        match output.layout {
            layout::VARCHAR_SLICE => {
                let null = [VARCHAR_NULL, 0];
                for row in rows..total {
                    if let Some(slot) = self.aux.get_mut(row * 2..row * 2 + 2) {
                        slot.copy_from_slice(&null);
                    }
                }
            }
            layout::STRING | layout::BINARY => {
                let len_bytes = if output.layout == layout::STRING {
                    4
                } else {
                    8
                };
                let mut offset = output.data_size as usize;
                let needed = offset + (total - rows) * len_bytes;
                let capacity = self.data.len() * size_of::<u64>();
                if needed <= capacity {
                    // SAFETY: `self.data` is initialized `u64` words of `capacity` bytes.
                    let data = unsafe {
                        slice::from_raw_parts_mut(self.data.as_mut_ptr().cast::<u8>(), capacity)
                    };
                    // Every tail row receives a `-1` NULL length prefix (`0xFF` bytes), keeping
                    // `aux` strictly monotonic and every entry within `output.data_size`.
                    data[offset..needed].fill(0xFF);
                    for row in rows..total {
                        if let Some(slot) = self.aux.get_mut(row) {
                            *slot = offset as u64;
                        }
                        offset += len_bytes;
                    }
                    if let Some(end) = self.aux.get_mut(total) {
                        *end = offset as u64;
                    }
                    output.data_size = offset as u64;
                }
            }
            layout::ARRAY => {
                let end = output.data_size;
                for row in rows..total {
                    if let Some(slot) = self.aux.get_mut(row * 2..row * 2 + 2) {
                        slot[0] = end;
                        slot[1] = 0;
                    }
                }
                if let Some(behind) = self.aux.get_mut(total * 2) {
                    *behind = end;
                }
            }
            _ => {}
        }
    }

    /// Adds values of a fixed width. The instructions of most roots wrote them to the buffer
    /// already, see [`Values::lend`].
    fn fixed(
        &mut self,
        vector: &Vector,
        piece: &Piece,
        output: &mut OutputDesc,
        is_borrowed: bool,
    ) -> KernelResult<()> {
        output.layout = if vector.is_compact() {
            layout::COMPACT
        } else {
            layout::FIXED
        };
        if let Some(symbols) = vector.symbols() {
            self.symbols = *symbols.desc();
            output.symbols = &raw const self.symbols as u64;
        }
        let values = vector.bytes();
        let size = output.rows as usize * vector.width();
        output.data_size = size as u64;
        if is_borrowed {
            if piece.first == 0 {
                if size > 0 && values.is_empty() {
                    return Err(past_the_output());
                }
                output.data = values.as_ptr() as u64;
            }
            return Ok(());
        }
        let from = piece.first * vector.width();
        if values.as_ptr() as usize != self.data.as_ptr() as usize + from {
            room(&mut self.data, size, from)?
                .get_mut(from..from + values.len())
                .ok_or_else(past_the_output)?
                .copy_from_slice(values);
        }
        output.data = self.data.as_ptr() as u64;
        Ok(())
    }

    /// Adds VARCHAR values as slices of the memory their views point at. With
    /// `copies`, an arena and the constants of the program, a text that lies in
    /// neither is copied into the arena.
    #[inline(never)]
    fn slices(
        &mut self,
        views: &[View],
        mut copies: Option<(&mut Arena, &[u8])>,
        piece: &Piece,
        output: &mut OutputDesc,
    ) -> KernelResult<()> {
        let size = output.rows as usize * size_of::<View>();
        let from = piece.first * size_of::<View>();
        let aux = room(&mut self.aux, size, from)?;
        let entries = aux
            .get_mut(from..from + size_of_val(views))
            .ok_or_else(past_the_output)?;
        let is_in = |pool: &[u8], address: u64| {
            address.wrapping_sub(pool.as_ptr() as u64) < pool.len() as u64
        };
        // whether the arena has a text of this piece
        let has_own = copies
            .as_ref()
            .is_some_and(|(arena, _)| arena.mark() != self.mark);
        let (mut longest, mut near) = (0, 0);
        for (view, entry) in views.iter().zip(entries.as_chunks_mut::<16>().0) {
            let size = view.len();
            longest = longest.max(size);
            let words = if view.is_null() {
                [VARCHAR_NULL, 0]
            } else {
                let mut address = view.address();
                if let Some((arena, pool)) = &mut copies {
                    let is_own = has_own && arena.holds(address, &mut near);
                    if size > 0 && !is_own && !is_in(pool, address) {
                        // SAFETY: every row of the piece is computed, so each has
                        // a view of this piece.
                        let text = unsafe { view.bytes(SqlType::VARCHAR) };
                        address = arena.store(text, 1)?.as_ptr() as u64;
                    }
                }
                let ascii = if view.is_ascii() { VARCHAR_ASCII } else { 0 };
                [(size as u64) << 4 | ascii, address]
            };
            entry.copy_from_slice(words.map(u64::to_le_bytes).as_flattened());
        }
        if longest > VARCHAR_MAX_SIZE {
            return Err(KernelError::query(format!(
                "a VARCHAR is too long [size={longest}, max={VARCHAR_MAX_SIZE}]"
            )));
        }
        output.layout = layout::VARCHAR_SLICE;
        output.aux = aux.as_ptr() as u64;
        output.aux_size = size as u64;
        Ok(())
    }

    /// Adds STRING or BINARY values: each its length in `LEN` bytes, -1 for
    /// NULL, and then its bytes, with an entry for the offset of each value and
    /// one for the end of the last.
    #[inline(never)]
    fn prefixed<const LEN: usize>(
        &mut self,
        vector: &Vector,
        ty: SqlType,
        layout: i32,
        piece: &Piece,
        output: &mut OutputDesc,
    ) -> KernelResult<()> {
        let views = vector.values::<View>()?;
        let start = self.start_of::<8>(piece)?;
        let added = views
            .iter()
            .try_fold(0usize, |acc, view| {
                LEN.checked_add(view.size(ty))
                    .and_then(|n| acc.checked_add(n))
            })
            .ok_or_else(past_the_output)?;
        let size = start.checked_add(added).ok_or_else(past_the_output)?;
        let count = (output.rows as usize)
            .checked_add(1)
            .ok_or_else(past_the_output)?;
        let aux_bytes = count.checked_mul(8).ok_or_else(past_the_output)?;
        let aux = room(&mut self.aux, aux_bytes, piece.first * 8)?;
        let tail_nulls = (output.rows as usize)
            .saturating_sub(piece.end())
            .saturating_mul(LEN);
        let expected = piece
            .expect(start, added)
            .max(size.saturating_add(tail_nulls));
        let data = room(&mut self.data, expected, start)?;
        let entries = aux
            .get_mut(piece.first * 8..)
            .ok_or_else(past_the_output)?
            .as_chunks_mut::<8>()
            .0;
        let mut rest = data.get_mut(start..size).ok_or_else(past_the_output)?;
        for (view, entry) in views.iter().zip(entries.iter_mut()) {
            *entry = (size - rest.len()).to_le_bytes();
            // a STRING counts its characters, a BINARY its bytes
            let len: i64 = if view.is_null() {
                -1
            } else if ty.tag() == tag::STRING {
                view.len() as i64
            } else {
                view.size(ty) as i64
            };
            // SAFETY: every row of the piece is computed, so each has a view of
            // this piece.
            let bytes = unsafe { view.bytes(ty) };
            let (target, after) = rest
                .split_at_mut_checked(LEN + bytes.len())
                .ok_or_else(past_the_output)?;
            target[..LEN].copy_from_slice(&len.to_le_bytes()[..LEN]);
            copy_bytes(bytes, &mut target[LEN..]);
            rest = after;
        }
        *entries.get_mut(views.len()).ok_or_else(past_the_output)? = size.to_le_bytes();
        output.layout = layout;
        output.data = data.as_ptr() as u64;
        output.data_size = size as u64;
        output.aux = aux.as_ptr() as u64;
        output.aux_size = count as u64 * 8;
        Ok(())
    }

    /// Where the data of `piece` starts: behind that of the rows before it, as their last
    /// entry of `SIZE` bytes tells, whether the piece evaluates for the first time or again.
    fn start_of<const SIZE: usize>(&self, piece: &Piece) -> KernelResult<usize> {
        if piece.first == 0 {
            return Ok(0);
        }
        let entry = self.aux.get(piece.first * SIZE / size_of::<u64>());
        entry
            .map(|&start| start as usize)
            .ok_or_else(past_the_output)
    }

    /// Adds ARRAY values: an entry of the offset, the size and the type of each
    /// data entry. An array that reads the elements of another one becomes an
    /// entry here, see [`array`].
    #[inline(never)]
    fn arrays(
        &mut self,
        vector: &Vector,
        ty: SqlType,
        piece: &Piece,
        output: &mut OutputDesc,
    ) -> KernelResult<()> {
        let views = vector.values::<View>()?;
        let start = self.start_of::<16>(piece)?;
        // Check if every non-NULL entry is already an 8-byte-aligned data entry, and whether
        // they lie contiguously in memory (as produced by ARRAY_LITERAL / array arithmetic).
        let mut all_aligned = start.is_multiple_of(8);
        let mut all_contiguous = all_aligned;
        let mut first_addr = 0u64;
        let mut expected_addr = 0u64;
        let mut total_aligned = 0usize;
        for &view in views {
            if view.is_null() {
                continue;
            }
            let addr = view.address();
            let entry_len = view.size(SqlType::ARRAY);
            if view.is_derived_array()
                || !addr.is_multiple_of(8)
                || !entry_len.is_multiple_of(8)
                || (entry_len > 0 && addr == 0)
            {
                all_aligned = false;
                all_contiguous = false;
                break;
            }
            if all_contiguous {
                if first_addr == 0 {
                    first_addr = addr;
                    expected_addr = addr.wrapping_add(entry_len as u64);
                } else if addr == expected_addr {
                    expected_addr = expected_addr.wrapping_add(entry_len as u64);
                } else {
                    all_contiguous = false;
                }
            }
            total_aligned = total_aligned.saturating_add(entry_len);
        }
        let size = if all_aligned {
            start.saturating_add(total_aligned)
        } else {
            let mut size = start;
            for &view in views.iter().filter(|view| !view.is_null()) {
                // SAFETY: as for `prefixed`.
                (_, size) = unsafe { array::place(size, view, ty) }?;
            }
            size
        };
        // an entry behind the last tells where the next piece starts
        let count = output.rows as usize;
        let aux = room(&mut self.aux, (count + 1) * 16, piece.first * 16)?;
        let data = room(&mut self.data, piece.expect(start, size - start), start)?;
        let entries = aux
            .get_mut(piece.first * 16..)
            .ok_or_else(past_the_output)?
            .as_chunks_mut::<16>()
            .0;
        let mut end = start;
        if all_contiguous && total_aligned > 0 {
            let target = data.get_mut(start..size).ok_or_else(past_the_output)?;
            // SAFETY: every non-NULL view lies contiguously from `first_addr` for `total_aligned`
            // bytes, valid for this piece, and does not overlap `self.data`.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    first_addr as *const u8,
                    target.as_mut_ptr(),
                    total_aligned,
                );
            }
            for (&view, entry) in views.iter().zip(entries.iter_mut()) {
                let words = if view.is_null() {
                    [end as u64, 0]
                } else {
                    let entry_len = view.size(SqlType::ARRAY);
                    let at = end;
                    end += entry_len;
                    [
                        at as u64,
                        entry_len as u64 | (view.array_type() as u32 as u64) << 32,
                    ]
                };
                entry.copy_from_slice(words.map(u64::to_le_bytes).as_flattened());
            }
        } else if all_aligned {
            for (&view, entry) in views.iter().zip(entries.iter_mut()) {
                let words = if view.is_null() {
                    [end as u64, 0]
                } else {
                    let entry_len = view.size(SqlType::ARRAY);
                    let at = end;
                    end += entry_len;
                    let target = data.get_mut(at..end).ok_or_else(past_the_output)?;
                    if entry_len > 0 {
                        // SAFETY: every non-NULL view points to `entry_len` readable bytes.
                        unsafe {
                            std::ptr::copy_nonoverlapping(
                                view.address() as *const u8,
                                target.as_mut_ptr(),
                                entry_len,
                            );
                        }
                    }
                    [
                        at as u64,
                        entry_len as u64 | (view.array_type() as u32 as u64) << 32,
                    ]
                };
                entry.copy_from_slice(words.map(u64::to_le_bytes).as_flattened());
            }
        } else {
            for (&view, entry) in views.iter().zip(entries.iter_mut()) {
                let mut words = [end as u64, 0];
                if !view.is_null() {
                    // SAFETY: as for `prefixed`.
                    let (at, next) = unsafe { array::place(end, view, ty) }?;
                    let target = data.get_mut(end..next).ok_or_else(past_the_output)?;
                    // the gap would otherwise hold bytes of an earlier batch
                    let (gap, target) = target.split_at_mut(at - end);
                    gap.fill(0);
                    // SAFETY: as for `prefixed`.
                    unsafe { array::write_entry(view, ty, target) }?;
                    words = [
                        at as u64,
                        (next - at) as u64 | (view.array_type() as u32 as u64) << 32,
                    ];
                    end = next;
                }
                entry.copy_from_slice(words.map(u64::to_le_bytes).as_flattened());
            }
        }
        let behind = entries.get_mut(views.len()).ok_or_else(past_the_output)?;
        behind[..8].copy_from_slice(&end.to_le_bytes());
        output.layout = layout::ARRAY;
        output.data = data.as_ptr() as u64;
        output.data_size = size as u64;
        output.aux = aux.as_ptr() as u64;
        output.aux_size = count as u64 * 16;
        Ok(())
    }
}

/// The bytes of `buffer`, `size` or more, of which the first `kept` stay as they
/// are and the others hold anything. A buffer that grows keeps the room that
/// [`arena::spare`] tells.
fn room(buffer: &mut AcVec<u64>, size: usize, kept: usize) -> KernelResult<&mut [u8]> {
    let words = size.div_ceil(8);
    if buffer.len() < words {
        if kept == 0 {
            *buffer = AcVec::new_in(buffer.allocator().clone());
        }
        let count = words + arena::spare(words);
        let mut grown = AcVec::with_capacity_in(count, buffer.allocator().clone())?;
        grown.extend_from_slice(buffer.get(..kept.div_ceil(8)).unwrap_or_default())?;
        grown.resize(count, 0)?;
        *buffer = grown;
    }
    let size = buffer.len() * 8;
    // SAFETY: the words are initialised bytes.
    Ok(unsafe { slice::from_raw_parts_mut(buffer.as_mut_ptr().cast::<u8>(), size) })
}

#[cold]
fn past_the_output() -> KernelError {
    KernelError::invalid("a value past its output")
}

/// Visits each unique physical row index referenced by `desc` over `rows` rows, returning the
/// count of unique physical rows visited or `None` if an index is out of bounds or non-monotonic
/// indices exceed the stack deduplication window.
///
/// # Safety
/// `desc.index` (if non-zero) is valid for `rows` `u32` elements.
unsafe fn for_each_unique_phys(
    desc: &ColumnDesc,
    rows: usize,
    full_rows: usize,
    mut visit: impl FnMut(usize) -> Option<()>,
) -> Option<usize> {
    if rows == 0 {
        return Some(0);
    }
    if desc.index == 0 {
        if desc.identity_step == 0 {
            let phys = desc.identity_start as usize;
            if phys >= full_rows {
                return None;
            }
            visit(phys)?;
            return Some(1);
        }
        for r in 0..rows {
            let phys = desc.identity_start as isize + r as isize * desc.identity_step as isize;
            if phys < 0 || phys as usize >= full_rows {
                return None;
            }
            visit(phys as usize)?;
        }
        return Some(rows);
    }
    let index = desc.index as *const u32;
    let mut prev: Option<usize> = None;
    let mut seen: Option<[u64; 64]> = None;
    let mut unique = 0usize;
    for r in 0..rows {
        // SAFETY: forwarded to the caller.
        let phys = unsafe { *index.add(r) } as usize;
        if phys >= full_rows {
            return None;
        }
        if let Some(bits) = &mut seen {
            let word = phys >> 6;
            let mask = 1u64 << (phys & 63);
            if bits[word] & mask != 0 {
                continue;
            }
            bits[word] |= mask;
            visit(phys)?;
            unique += 1;
        } else if prev.is_none_or(|p| phys > p) {
            prev = Some(phys);
            visit(phys)?;
            unique += 1;
        } else {
            // Non-monotonic or repeated physical index (e.g. 1-to-N join/unnest or permutation).
            if full_rows > 64 * 64 {
                return None;
            }
            let mut bits = [0u64; 64];
            for prior in 0..r {
                // SAFETY: forwarded to the caller; every prior index was validated `< full_rows`.
                let p = unsafe { *index.add(prior) } as usize;
                bits[p >> 6] |= 1u64 << (p & 63);
            }
            let word = phys >> 6;
            let mask = 1u64 << (phys & 63);
            if bits[word] & mask == 0 {
                bits[word] |= mask;
                visit(phys)?;
                unique += 1;
            }
            seen = Some(bits);
        }
    }
    Some(unique)
}

/// Computes `(live_payload_bytes, unique_rows)` referenced by `rows` rows of a `STRING`, `BINARY`,
/// or `ARRAY` descriptor without double-counting repeated physical rows.
///
/// # Safety
/// `desc.aux` (and `desc.index` if non-zero) are valid for `rows` rows.
unsafe fn live_data_bytes(desc: &ColumnDesc, rows: usize) -> Option<(usize, usize)> {
    let full_rows = match desc.layout {
        layout::ARRAY => (desc.aux_size as usize) / 16,
        _ => (desc.aux_size as usize / 8).saturating_sub(1),
    };
    if desc.index == 0 && desc.identity_start == 0 && desc.identity_step == 1 && rows == full_rows {
        return Some((desc.data_size as usize, full_rows));
    }
    let aux = desc.aux as *const u64;
    let mut live = 0usize;
    let unique = match desc.layout {
        layout::ARRAY => {
            // SAFETY: forwarded to the caller.
            unsafe {
                for_each_unique_phys(desc, rows, full_rows, |phys| {
                    // SAFETY: `phys < full_rows` and each ARRAY aux entry is 2 u64 words.
                    let meta = *aux.add(phys * 2 + 1);
                    live += (meta as u32) as usize;
                    Some(())
                })
            }?
        }
        _ => {
            // SAFETY: forwarded to the caller.
            unsafe {
                for_each_unique_phys(desc, rows, full_rows, |phys| {
                    // SAFETY: `phys + 1 <= full_rows` and aux has `full_rows + 1` u64 entries.
                    let (lo, hi) = (*aux.add(phys), *aux.add(phys + 1));
                    live += hi.saturating_sub(lo) as usize;
                    Some(())
                })
            }?
        }
    };
    Some((live, unique))
}

/// Computes `(live_text_bytes, unique_rows)` referenced by `rows` rows of a `VARCHAR_SLICE`
/// descriptor, returning `None` if any non-null, non-empty text resides outside `arena` or if
/// indices cannot be deduplicated.
///
/// # Safety
/// `desc.aux` (and `desc.index` if non-zero) are valid for `rows` rows.
unsafe fn live_varchar_bytes(
    desc: &ColumnDesc,
    rows: usize,
    arena: &Arena,
) -> Option<(usize, usize)> {
    let full_rows = (desc.aux_size as usize) / 16;
    let aux = desc.aux as *const u64;
    let mut near = 0usize;
    let mut live = 0usize;
    // SAFETY: forwarded to the caller.
    let unique = unsafe {
        for_each_unique_phys(desc, rows, full_rows, |phys| {
            // SAFETY: `phys < full_rows` and each VARCHAR_SLICE entry is 2 u64 words.
            let low = u64::from_le(*aux.add(phys * 2));
            if low & VARCHAR_NULL != 0 {
                return Some(());
            }
            let len = (low as u32 >> 4) as usize;
            if len == 0 {
                return Some(());
            }
            let ptr = u64::from_le(*aux.add(phys * 2 + 1));
            if !arena.holds(ptr, &mut near) {
                return None;
            }
            live += len;
            Some(())
        })
    }?;
    Some((live, unique))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::state::Options;
    use crate::kernel::expr::tests::{fixed, state_on, tiers, Writer};
    use crate::kernel::expr::types::SqlType;

    #[test]
    fn wave4a_compact_fixed_in_place_widths_tails_scalar_and_written() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        for tier in tiers() {
            for &total_rows in &[1usize, 63, 65, 129] {
                let word_count = total_rows.div_ceil(WORD);
                let rem = total_rows % WORD;
                let mut words = vec![0u64; word_count];
                let mut expected_rows = Vec::new();
                for r in 0..total_rows {
                    if r % 3 != 1 || r == total_rows - 1 {
                        words[r / WORD] |= 1u64 << (r % WORD);
                        expected_rows.push(r);
                    }
                }
                // Deliberately poison all stray high bits past `rem` in the tail word to verify
                // `[H3]` masking across all widths (including 16-byte and 32-byte loops).
                if rem > 0 {
                    words[word_count - 1] |= !((1u64 << rem) - 1);
                }
                let kept_rows = expected_rows.len();

                for (ty, width) in [
                    (SqlType::BYTE, 1usize),
                    (SqlType::SHORT, 2),
                    (SqlType::INT, 4),
                    (SqlType::LONG, 8),
                    (SqlType::UUID, 16),
                    (SqlType::LONG256, 32),
                ] {
                    let mut raw = vec![0u8; total_rows * width];
                    for r in 0..total_rows {
                        for b in 0..width {
                            raw[r * width + b] = ((r * 31 + b * 7 + 13) & 0xFF) as u8;
                        }
                    }
                    let expected_bytes: Vec<u8> = expected_rows
                        .iter()
                        .flat_map(|&r| {
                            (0..width).map(move |b| ((r * 31 + b * 7 + 13) & 0xFF) as u8)
                        })
                        .collect();

                    let mut w = Writer::default();
                    let c0 = w.column(0, ty);
                    w.root(c0);
                    let mut st = state_on(&w, tier, &tas);
                    st.open().unwrap();
                    let col = ColumnDesc {
                        layout: layout::FIXED,
                        ty: ty.code(),
                        data: raw.as_ptr() as u64,
                        data_size: raw.len() as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    };
                    let mut values = Values::new(&allocator);
                    // `Lifetime::Values` copies the input column into an owned `OutputBuffer`.
                    let opts = Options { lifetime: Lifetime::Values, ..Options::default() };
                    // SAFETY: `col` points into `raw` for `total_rows`.
                    let done =
                        unsafe { st.evaluate_into(&mut values, &[col], total_rows, opts) }.unwrap();
                    assert_eq!(done, total_rows);
                    let written_before = values.desc().written;
                    assert_eq!(written_before, (total_rows * width) as u64);

                    // Guard `[H3]`: unsupported widths and short masks return `false` cleanly.
                    assert!(
                        !values.compact_fixed_in_place(0, 0, &words, total_rows, kept_rows, tier)
                    );
                    assert!(
                        !values.compact_fixed_in_place(0, 3, &words, total_rows, kept_rows, tier)
                    );
                    assert!(
                        !values.compact_fixed_in_place(0, 64, &words, total_rows, kept_rows, tier)
                    );
                    assert!(!values.compact_fixed_in_place(
                        0,
                        width,
                        &words[..word_count - 1],
                        total_rows,
                        kept_rows,
                        tier
                    ));
                    assert_eq!(values.desc().written, written_before);

                    assert!(values
                        .compact_fixed_in_place(0, width, &words, total_rows, kept_rows, tier));
                    let out = values.outputs()[0];
                    assert_eq!(out.rows as usize, kept_rows);
                    assert_eq!(out.data_size as usize, kept_rows * width);
                    // `[M1]`: `desc.written` reflects the compacted byte count.
                    assert_eq!(values.desc().written, (kept_rows * width) as u64);
                    // SAFETY: `out.data` holds `kept_rows * width` bytes inside `values`.
                    let actual = unsafe {
                        std::slice::from_raw_parts(out.data as *const u8, kept_rows * width)
                    };
                    assert_eq!(
                        actual,
                        expected_bytes.as_slice(),
                        "tier={} width={width} total_rows={total_rows}",
                        tier.isa().name()
                    );
                }
            }

            // Scalar output (`output.rows == 1`) stays scalar and keeps `desc.written` unchanged.
            let mut w = Writer::default();
            let k = w.long(0x1234_5678_1234_5678i64);
            w.root(k);
            let mut st = state_on(&w, tier, &tas);
            st.open().unwrap();
            let mut values = Values::new(&allocator);
            let opts = Options { lifetime: Lifetime::Values, ..Options::default() };
            // SAFETY: no input columns read.
            let done = unsafe { st.evaluate_into(&mut values, &[], 129, opts) }.unwrap();
            assert_eq!(done, 129);
            let written_before = values.desc().written;
            let words = [0x5555_5555_5555_5555u64; 3];
            assert!(values.compact_fixed_in_place(0, 8, &words, 129, 65, tier));
            assert_eq!(values.outputs()[0].rows, 1);
            assert_eq!(values.desc().written, written_before);

            // 1-row batch compacted to 0 rows clears `buffer.is_lasting`.
            let mut w1 = Writer::default();
            let c0 = w1.column(0, SqlType::LONG);
            let one = w1.long(1);
            let add = w1.call("ADD_LONG", SqlType::LONG, &[c0, one]);
            w1.root(add);
            let mut st1 = state_on(&w1, tier, &tas);
            st1.open().unwrap();
            let mut values1 = Values::new(&allocator);
            let col_data = [42i64];
            // SAFETY: `col_data` outlives `evaluate_into`.
            let done1 = unsafe {
                st1.evaluate_into(&mut values1, &[fixed(SqlType::LONG, &col_data)], 1, opts)
            }
            .unwrap();
            assert_eq!(done1, 1);
            values1.buffers[0].is_lasting = true;
            assert!(values1.compact_fixed_in_place(0, 8, &[0u64], 1, 0, tier));
            assert_eq!(values1.outputs()[0].rows, 0);
            assert!(!values1.buffers[0].is_lasting);
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
