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

//! What one driver collects of the input.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::output::{HeldOutput, Values};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::held::Held;
use crate::kernel::key_columns::{hash_rows, KeyForm, KeyReader, SymbolKeys};
use crate::kernel::key_map::KeyMap;
use crate::kernel::key_spec::KeySpec;
use crate::kernel::partition::Partitioning;
use crate::kernel::progress::Progress;
use crate::kernel::row_store::{ColumnReader, FailedCells, RowArray, RowBatch, RowBuffer};
use crate::kernel::simd::{dispatch, KeyRange, Simd as IsaSimd, SimdTask, Tier, CHUNK};
use crate::kernel::window::memory::with_width;
use crate::kernel::window::operator::batches::{copy_index, is_run, is_stored, Batch};
use crate::kernel::window::operator::execution::WindowExecution;
use crate::kernel::window::operator::group::WindowWorker;
use crate::kernel::window::operator::rows::OwnRows;
use crate::kernel::window::operator::spec::{OwnKept, WindowSpec};
use crate::kernel::window::operator::totals::Adder;
use crate::kernel::BATCH_ROWS;
use std::simd::cmp::{SimdOrd, SimdPartialEq};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{Mask, Select, Simd};
use std::sync::Arc;

/// Maximum distinct partition keys handled by dense counting-sort grouping before spilling to
/// hash-spread row storage.
pub(super) const MAX_COUNTED_KEYS: usize = 100_000;

/// A batch of rows.
#[derive(Copy, Clone)]
pub struct WindowInput<'a> {
    pub columns: &'a [ColumnDesc],
    /// At most [`BATCH_ROWS`].
    pub rows: usize,
    /// The place of the first row in the order of the input. Those of the other rows count up
    /// from it, and no other batch has rows between them. A [`WindowStream`](super::WindowStream)
    /// takes the batches in their order instead.
    pub first_token: u64,
    /// A byte for each column, or none. Bit 0 (`1`) promises that the memory of the values lasts
    /// as long as the execution; bit 1 (`2`) promises that any row-index mapping (`desc.index`)
    /// lasts as long as the execution too; bit 2 (`4`) marks `owners[column]` as a `*mut Held<Values>`
    /// whose dense variable-width buffer may be shared in place; bit 3 (`8`) marks `owners[column]`
    /// as a `*mut Held<RowBatch>` likewise.
    pub lasting: &'a [u8],
    /// Optional per-column Rust output handle (`*mut Held<Values>` or `*mut Held<RowBatch>`)
    /// corresponding to bits 2 and 3 of [`Self::lasting`].
    pub owners: &'a [u64],
}

impl WindowInput<'_> {
    pub(super) fn check(&self) -> KernelResult<()> {
        match self.rows <= BATCH_ROWS {
            true => Ok(()),
            false => Err(KernelError::invalid(format!(
                "a batch of {} rows",
                self.rows
            ))),
        }
    }

    fn column(&self, column: u32) -> KernelResult<&ColumnDesc> {
        let desc = self.columns.get(column as usize);
        desc.ok_or_else(|| KernelError::invalid("a batch lacks a kept column"))
    }

    fn is_lasting(&self, column: u32) -> bool {
        let byte = self.lasting.get(column as usize);
        byte.is_some_and(|&byte| byte & 1 != 0)
    }

    fn is_mapping_lasting(&self, column: u32) -> bool {
        let byte = self.lasting.get(column as usize);
        byte.is_some_and(|&byte| byte & 2 != 0)
    }

    fn owner_kind(&self, column: u32) -> (u8, u64) {
        let kind = self.lasting.get(column as usize).copied().unwrap_or(0) & 0b1100;
        let ptr = self.owners.get(column as usize).copied().unwrap_or(0);
        (kind, ptr)
    }

    /// Whether `kept` is a pass-through variable-width column whose backing buffer may be detached
    /// and shared from a Rust `Values` or `RowBatch` without copying.
    fn is_shareable(&self, kept: &OwnKept) -> bool {
        if kept.is_read || kept.field.is_some() || !kept.is_output || !kept.ty.is_variable() {
            return false;
        }
        if self.is_lasting(kept.column) {
            return false;
        }
        let (kind, ptr) = self.owner_kind(kept.column);
        if kind == 0 || ptr == 0 {
            return false;
        }
        self.columns
            .get(kept.column as usize)
            .is_some_and(|desc| desc.error_count == 0 && is_stored(desc, kept.ty))
    }

    /// Attempts to share the backing buffer of column `column` from its Rust `Values` or
    /// `RowBatch` owner without copying. Returns `Ok(None)` if the column is not owned by that
    /// buffer or if its live values fill less than half of the buffer.
    ///
    /// # Safety
    /// When `lasting[column]` has bit 2 or 3 set and `owners[column]` is non-zero, `owners[column]`
    /// must point to the live, exclusively accessible `Held<Values>` or `Held<RowBatch>` that
    /// produced `desc`.
    unsafe fn try_share(
        &self,
        column: u32,
        desc: &ColumnDesc,
        rows: usize,
        ty: SqlType,
    ) -> KernelResult<Option<HeldOutput>> {
        let (kind, ptr) = self.owner_kind(column);
        if ptr == 0 || desc.error_count != 0 || !is_stored(desc, ty) {
            return Ok(None);
        }
        if kind & 4 != 0 {
            // SAFETY: forwarded to the caller.
            let values = unsafe { &mut (*(ptr as *mut Held<Values>)).value };
            // SAFETY: forwarded to the caller.
            return unsafe { values.share_column(desc, rows, ty) };
        }
        if kind & 8 != 0 {
            // SAFETY: forwarded to the caller.
            let batch = unsafe { &mut (*(ptr as *mut Held<RowBatch>)).value };
            // SAFETY: forwarded to the caller.
            return unsafe { batch.share_column(desc, rows, ty) };
        }
        Ok(None)
    }

    /// The column `kept`, if its values may stay where they are.
    fn in_place(&self, kept: &OwnKept) -> Option<&ColumnDesc> {
        let desc = self.columns.get(kept.column as usize)?;
        if !self.is_lasting(kept.column) {
            return None;
        }
        let ok = if !kept.is_read && kept.field.is_none() {
            kept.is_output && is_stored(desc, kept.ty)
        } else {
            is_run(desc, kept.ty)
        };
        ok.then_some(desc)
    }

    /// Whether `kept` is a pass-through STRING, BINARY or ARRAY column whose values serialize
    /// directly into the batch's arena as a self-contained descriptor.
    fn is_direct_variable(&self, kept: &OwnKept) -> bool {
        !kept.is_read
            && kept.field.is_none()
            && kept.is_output
            && matches!(kept.ty.tag(), tag::STRING | tag::BINARY | tag::ARRAY)
            && !self.is_lasting(kept.column)
            && self
                .columns
                .get(kept.column as usize)
                .is_some_and(|desc| desc.error_count == 0)
    }
}

/// The rows of one driver.
pub(super) struct Collected {
    /// With a PARTITION BY in row-store mode, what the calls read of the rows. Else they read
    /// the batches (unpartitioned or counted mode).
    pub store: Option<OwnRows>,
    /// Whether this driver stayed in counted mode (`batch.numbers` populated, `store` is `None`).
    pub is_counted: bool,
    /// Distinct driver-local partition keys when `is_counted` is true (handed over at `finish`).
    pub local_keys: Option<RowArray>,
    /// Min/max/sentinel summary of `local_keys` for integer keys, computed in parallel at `finish`.
    pub local_key_range: KeyRange,
    /// Copied variable-width texts referenced by `local_keys` (and by spilled rows in `store`).
    pub key_texts: Option<Arena>,
    pub rows: usize,
    pub batches: AcVec<Batch>,
    /// The first row of the last stretch of rows without others between them.
    stretch: usize,
    /// The values and the texts of the batches.
    pub arena: Arena,
    /// Shared variable-width buffers retained from upstream Rust `Values`/`RowBatch` outputs.
    pub shared: AcVec<HeldOutput>,
    /// The bytes of the texts in it.
    pub text_bytes: usize,
    /// The cells of the output that failed, by the number of the row and the kept column, and
    /// the data of their errors.
    pub failed: FailedCells,
    errors: CellErrors,
}

// SAFETY: once a driver gave its rows up, a shared reference only reads their addresses.
unsafe impl Send for Collected {}
// SAFETY: as above.
unsafe impl Sync for Collected {}

impl Collected {
    pub fn new(spec: &WindowSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        let is_counted = spec.is_counted_eligible;
        let has_store = spec.keys.is_some() && !is_counted;
        let mut arena = Arena::new(allocator.clone());
        if let Some(limit) = allocator.query_limit() {
            arena.limit_chunks(if limit <= 4 << 20 { 1 << 8 } else { limit / 64 });
        }
        Ok(Self {
            store: has_store.then(|| OwnRows::new(allocator)).transpose()?,
            is_counted,
            local_keys: None,
            local_key_range: KeyRange::EMPTY,
            key_texts: None,
            rows: 0,
            batches: AcVec::new_in(allocator.clone()),
            stretch: 0,
            arena,
            shared: AcVec::new_in(allocator.clone()),
            text_bytes: 0,
            failed: FailedCells::new(allocator),
            errors: CellErrors::new(allocator.clone()),
        })
    }

    /// Spills all counted batches of this driver into hash-spread row storage (`OwnRows`),
    /// releasing `local_keys` while keeping `key_texts` alive for variable-width key views copied
    /// into the row store.
    pub fn spill_to_store(
        &mut self,
        spec: &WindowSpec,
        partitioning: Partitioning,
        tier: Tier,
    ) -> KernelResult<()> {
        if !self.is_counted {
            return Ok(());
        }
        let allocator = self.batches.allocator().clone();
        let Some(own) = &spec.keys else {
            self.is_counted = false;
            return Ok(());
        };
        let mut store = OwnRows::new(&allocator)?;
        if self.rows == 0 {
            self.store = Some(store);
            self.local_keys = None;
            self.local_key_range = KeyRange::EMPTY;
            self.key_texts = None;
            self.is_counted = false;
            return Ok(());
        }
        let local_keys = self
            .local_keys
            .as_ref()
            .ok_or_else(|| KernelError::invalid("counted driver without local keys"))?;
        let key_count = local_keys.len();
        let key_stride = local_keys.stride();
        let mut key_hashes = AcVec::new_in(allocator.clone());
        key_hashes.resize(key_count, 0u64)?;
        let mut hash_buf = [0u64; CHUNK];
        for chunk_start in (0..key_count).step_by(CHUNK) {
            let chunk_len = CHUNK.min(key_count - chunk_start);
            // SAFETY: `local_keys` holds `key_count` valid key rows whose texts live in
            // `self.key_texts` or lasting input memory.
            unsafe {
                hash_rows(
                    own.shape.form(),
                    tier,
                    local_keys.row(chunk_start),
                    key_stride,
                    chunk_len,
                    &mut hash_buf,
                );
            }
            key_hashes[chunk_start..chunk_start + chunk_len]
                .copy_from_slice(&hash_buf[..chunk_len]);
        }
        let stride = spec.layout.stride();
        let token_field = spec
            .token()
            .ok_or_else(|| KernelError::invalid("a row of an input without tokens"))?;
        let token_offset = spec.layout.field(token_field)?.offset;
        let mut field_info = AcVec::new_in(allocator.clone());
        for (at, kept) in spec.kept.iter().enumerate() {
            if let Some(field) = kept.field {
                let f = spec.layout.field(field)?;
                field_info.push((at, f.offset, f.width))?;
            }
        }
        let mut hashes = AcVec::new_in(allocator);
        hashes.resize(BATCH_ROWS, 0u64)?;
        for batch in self.batches.iter_mut() {
            let rows = batch.rows;
            if rows == 0 {
                batch.clear_numbers();
                continue;
            }
            // SAFETY: `batch.numbers` lives in `self.arena`, whose existing chunks never move.
            let nums_slice = unsafe { batch.numbers() };
            if nums_slice.len() != rows {
                return Err(KernelError::invalid(
                    "counted batch numbers disagree with row count",
                ));
            }
            let nums_ptr = nums_slice.as_ptr();
            // SAFETY: exclusive access while spilling; `self.arena` never relocates `nums_ptr`,
            // and `nums_slice.len() == rows` was checked above.
            let addrs = unsafe { batch.alloc_addresses(&mut self.arena) }?;
            let nums = unsafe { std::slice::from_raw_parts(nums_ptr, rows) };
            let mut offset = 0;
            while offset < rows {
                let len = BATCH_ROWS.min(rows - offset);
                for i in 0..len {
                    hashes[i] = key_hashes[nums[offset + i] as usize];
                }
                store.spread.place(
                    partitioning,
                    &hashes[..len],
                    stride,
                    &mut addrs[offset..offset + len],
                )?;
                for i in 0..len {
                    let dst = addrs[offset + i] as *mut u8;
                    let key_src = local_keys.row(nums[offset + i] as usize) as *const u8;
                    let token = batch.first_token + (offset + i) as u64;
                    // SAFETY: `dst` has `stride` bytes (`key_stride <= stride`,
                    // `token_offset + 8 <= stride`).
                    unsafe {
                        std::ptr::copy_nonoverlapping(key_src, dst, key_stride);
                        (dst.add(token_offset) as *mut u64).write_unaligned(token);
                    }
                }
                offset += len;
            }
            for &(kept_idx, field_offset, width) in field_info.iter() {
                // SAFETY: kept column with a field has readable values in `batch`.
                let src_base = unsafe { batch.address(kept_idx, width) }
                    .ok_or_else(|| KernelError::invalid("a counted batch without values"))?;
                with_width!(width, V => {
                    let src = src_base as *const V;
                    for (r, &addr) in addrs.iter().enumerate() {
                        // SAFETY: `addr + field_offset` has room for `V`, and `src + r` is valid.
                        unsafe {
                            let val = src.add(r).read_unaligned();
                            ((addr as usize + field_offset) as *mut V).write_unaligned(val);
                        }
                    }
                });
            }
            batch.clear_numbers();
        }
        if store.spread.is_due(partitioning) {
            store.split(spec, partitioning, tier, &self.batches)?;
        }
        self.store = Some(store);
        self.local_keys = None;
        self.local_key_range = KeyRange::EMPTY;
        self.is_counted = false;
        Ok(())
    }

    /// The rows of the row store, or all without one.
    pub fn stored(&self) -> usize {
        let store = self.store.as_ref();
        store.map_or(self.rows, |own| own.spread.rows())
    }

    /// Total bulk native memory held by this driver's collected batches, arena, and shared buffers.
    pub fn allocated_bytes(&self) -> usize {
        let store_bytes = self.store.as_ref().map_or(0, |own| {
            own.spread.allocated_bytes() + own.entries.capacity() * size_of::<u64>()
        });
        let shared_bytes: usize = self.shared.iter().map(|s| s.allocated_bytes()).sum();
        let key_text_bytes = self.key_texts.as_ref().map_or(0, Arena::allocated);
        store_bytes
            + self.arena.allocated()
            + key_text_bytes
            + shared_bytes
            + self.batches.capacity() * size_of::<Batch>()
    }

    /// Releases all bulk memory held by this driver's collected batches and arenas.
    pub fn free(&mut self) {
        let allocator = self.batches.allocator().clone();
        self.store = None;
        self.is_counted = false;
        self.local_keys = None;
        self.local_key_range = KeyRange::EMPTY;
        self.key_texts = None;
        self.rows = 0;
        self.batches = AcVec::new_in(allocator.clone());
        self.arena = Arena::new(allocator.clone());
        self.shared = AcVec::new_in(allocator.clone());
        self.failed = FailedCells::new(&allocator);
        self.errors = CellErrors::new(allocator);
    }

    /// The address of each entry.
    pub fn entries(&self) -> &[u64] {
        self.store.as_ref().map_or(&[], |own| &own.entries)
    }

    /// Whether the rows are still in one buffer, but have several partitions.
    pub fn is_in_one_buffer(&self, partitioning: Partitioning) -> bool {
        self.store.as_ref().is_some_and(|own| {
            partitioning.count() > 1 && own.spread.rows() > 0 && !own.spread.is_partitioned()
        })
    }

    /// Moves the rows, which are in one buffer, into those of their partitions.
    pub fn split(
        &mut self,
        spec: &WindowSpec,
        partitioning: Partitioning,
        tier: Tier,
    ) -> KernelResult<()> {
        match &mut self.store {
            Some(own) => own.split(spec, partitioning, tier, &self.batches),
            None => Ok(()),
        }
    }

    /// Whether the tokens of the rows rise in each buffer, and a partition has few of these.
    pub fn is_rising(&self, partitioning: Partitioning) -> bool {
        let is_gathered = |own: &OwnRows| partitioning.count() == 1 && own.spread.is_partitioned();
        let is_next = |pair: &[Batch]| pair[0].first_token < pair[1].first_token;
        !self.store.as_ref().is_some_and(is_gathered) && self.batches.windows(2).all(is_next)
    }

    /// Moves the buffers with the rows of a partition to `buffers`.
    pub fn take(
        &mut self,
        partitioning: Partitioning,
        at: usize,
        stride: usize,
        buffers: &mut AcVec<RowBuffer>,
    ) -> KernelResult<()> {
        if let Some(own) = &mut self.store {
            own.spread.take(partitioning, at, stride, buffers)?;
        }
        Ok(())
    }

    /// Takes the batch for the rows of `input` out of the list: the last one if they go behind
    /// its own, else a new one.
    fn next_batch(&mut self, spec: &WindowSpec, input: &WindowInput) -> KernelResult<Batch> {
        let WindowInput { first_token, rows, .. } = *input;
        let is_copied = !spec.kept.iter().any(|kept| {
            input.in_place(kept).is_some()
                || input.is_shareable(kept)
                || input.is_direct_variable(kept)
        });
        let last = self.batches.last().copied();
        let last = last.filter(|last| last.is_before(first_token));
        if let Some(last) = last.filter(|last| is_copied && last.has_room(rows)) {
            self.batches.truncate(self.batches.len() - 1);
            return Ok(last);
        }
        let room = if !is_copied {
            rows
        } else if self
            .batches
            .allocator()
            .query_limit()
            .is_some_and(|limit| limit <= 4 << 20)
        {
            if rows >= BATCH_ROWS / 16 {
                rows
            } else {
                Batch::room_for(rows, self.rows - self.stretch).min(BATCH_ROWS / 4)
            }
        } else {
            Batch::room_for(rows, self.rows - self.stretch)
        };
        if rows >= crate::kernel::window::operator::batches::FEW_ROWS {
            self.stretch = self.rows + rows;
        } else if last.is_none() {
            self.stretch = self.rows;
        }
        Batch::new(
            first_token,
            self.rows,
            room,
            spec.kept.len(),
            &mut self.arena,
        )
    }

    /// Copies the texts of `column` to where they outlast its batch.
    ///
    /// # Safety
    /// The batch of the last read is still there.
    unsafe fn keep_texts(&mut self, column: &mut ColumnReader) -> KernelResult<()> {
        let before = self.arena.taken();
        // SAFETY: forwarded to the caller.
        unsafe { column.keep_texts(&mut self.arena) }?;
        self.text_bytes += self.arena.taken() - before;
        Ok(())
    }

    /// Keeps the errors of the cells of the next rows, as those of the kept column `column`.
    #[cold]
    fn keep_errors(&mut self, errors: &[CellError], column: usize) -> KernelResult<()> {
        for error in errors {
            let row = self.rows as u64 + error.row as u64;
            // SAFETY: the data of the error lies in the batch, which is still there.
            unsafe {
                self.failed
                    .keep(&mut self.errors, row, column as u32, *error)?;
            }
        }
        Ok(())
    }
}

/// Copies the texts of the keys that do not last.
///
/// # Safety
/// `keys` has read the keys `own` of the batch, whose memory is still readable.
unsafe fn keep_texts(
    keys: &mut KeyReader,
    own: &KeySpec,
    input: &WindowInput,
    collected: &mut Collected,
) -> KernelResult<()> {
    if own.shape.form() != KeyForm::Hash {
        return Ok(());
    }
    for (key, &column) in keys.columns_mut().iter_mut().zip(own.columns.iter()) {
        if key.ty().is_variable() && !input.is_lasting(column) {
            // SAFETY: forwarded to the caller.
            unsafe { collected.keep_texts(key) }?;
        }
    }
    Ok(())
}

/// Marks lasting variable-width key columns on `keys` using only bit 0 of `input.lasting`,
/// because [`KeyReader::leave_texts`] treats any non-zero byte as lasting.
fn set_lasting_key_texts(
    keys: &mut KeyReader,
    own: &KeySpec,
    input: &WindowInput,
    allocator: &QdbAllocator,
) -> KernelResult<()> {
    if own.shape.form() != KeyForm::Hash {
        return Ok(());
    }
    let mut stack = [0u8; 64];
    let mut heap;
    let masked: &[u8] = if input.lasting.len() <= stack.len() {
        for (dst, &byte) in stack.iter_mut().zip(input.lasting) {
            *dst = byte & 1;
        }
        &stack[..input.lasting.len()]
    } else {
        heap = AcVec::with_capacity_in(input.lasting.len(), allocator.clone())?;
        for &byte in input.lasting {
            heap.push(byte & 1)?;
        }
        &heap
    };
    keys.leave_texts(&own.columns, masked)
}

/// What a thread needs: it takes batches and keeps their rows, and has the memory for the
/// calls of the rounds.
pub struct WindowDriver {
    spec: Arc<WindowSpec, QdbAllocator>,
    pub(super) tier: Tier,
    keys: Option<KeyReader>,
    /// Driver-local partition key map active while `collected.is_counted` is true.
    local_map: Option<KeyMap>,
    columns: AcVec<ColumnReader>,
    /// For a window of totals.
    adder: Option<Adder>,
    collected: Collected,
    /// Whether a push failed half way, which leaves rows without values.
    is_broken: bool,
    /// The error of the cell that ended the input, and its data.
    failure: CellErrors,
    /// The number of the driver among those whose input ended.
    pub(super) id: Option<usize>,
    worker: Option<WindowWorker>,
}

// SAFETY: a driver owns the memory that its pointers lead to.
unsafe impl Send for WindowDriver {}

impl WindowDriver {
    pub fn new(
        spec: Arc<WindowSpec, QdbAllocator>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Ok(Self {
            tier: Tier::detect(),
            keys: None,
            local_map: None,
            columns: AcVec::new_in(allocator.clone()),
            adder: None,
            collected: Collected::new(&spec, allocator)?,
            is_broken: false,
            failure: CellErrors::new(allocator.clone()),
            id: None,
            worker: None,
            spec,
        })
    }

    /// Initializes per-column readers, key reader, and total adder lazily on the first non-empty
    /// batch so idle drivers allocate nothing.
    fn ensure_readers(&mut self) -> KernelResult<()> {
        if self.columns.len() == self.spec.kept.len()
            && self.keys.is_some() == self.spec.keys.is_some()
            && (self.local_map.is_some() || !self.collected.is_counted)
        {
            return Ok(());
        }
        let allocator = self.columns.allocator().clone();
        if self.columns.len() < self.spec.kept.len() {
            self.columns
                .reserve(self.spec.kept.len() - self.columns.len())?;
            for kept in &self.spec.kept[self.columns.len()..] {
                self.columns.push(ColumnReader::new(kept.ty, &allocator)?)?;
            }
        }
        if self.keys.is_none() {
            if let Some(own) = self.spec.keys.as_ref() {
                self.keys = Some(KeyReader::new(&own.shape, &allocator)?);
                if self.spec.is_total {
                    self.adder = Some(Adder::new(&self.spec, own, self.tier, &allocator)?);
                }
            }
        }
        if self.local_map.is_none() && self.collected.is_counted {
            if let Some(own) = self.spec.keys.as_ref() {
                let mut map = KeyMap::new(&own.shape, self.tier, &allocator)?;
                if allocator
                    .query_limit()
                    .is_some_and(|limit| limit <= 4 << 20)
                {
                    map.grow_little();
                }
                self.local_map = Some(map);
            }
        }
        Ok(())
    }

    /// The error of the cell for which a push returned [`Progress::Failed`].
    pub fn failure(&self) -> Option<&CellError> {
        self.failure.records().first()
    }

    /// Keeps the rows of a batch, and returns [`Progress::NeedsInput`], or
    /// [`Progress::Failed`] for a cell that failed and that a key or a call reads, which ends
    /// the input.
    ///
    /// # Safety
    /// The columns describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), for the call.
    pub unsafe fn push(
        &mut self,
        execution: &WindowExecution,
        input: &WindowInput,
    ) -> KernelResult<Progress> {
        input.check()?;
        if self.is_broken || self.id.is_some() {
            return Err(KernelError::invalid(
                "a batch for a driver that failed or ended",
            ));
        }
        if input.rows == 0 {
            return Ok(Progress::NeedsInput);
        }
        self.is_broken = true;
        self.ensure_readers()?;
        // SAFETY: forwarded to the caller.
        if !unsafe { self.keep(execution.partitioning(), input) }? {
            return Ok(Progress::Failed);
        }
        self.is_broken = false;
        Ok(Progress::NeedsInput)
    }

    /// # Safety
    /// As for [`WindowDriver::push`]. There are rows.
    unsafe fn keep(
        &mut self,
        partitioning: Partitioning,
        input: &WindowInput,
    ) -> KernelResult<bool> {
        let WindowInput { columns, rows, first_token, .. } = *input;
        let Self {
            spec,
            tier,
            keys,
            local_map,
            columns: readers,
            adder,
            collected,
            failure,
            ..
        } = self;
        let (spec, tier) = (&**spec, *tier);
        let mut batch = collected.next_batch(spec, input)?;
        let mut addresses: &[u64] = &[];
        if let (Some(keys), Some(own)) = (keys.as_mut(), &spec.keys) {
            let KeySpec { shape, columns: own_columns, .. } = own;
            if collected.is_counted {
                let map = local_map
                    .as_mut()
                    .ok_or_else(|| KernelError::invalid("counted driver without local map"))?;
                // SAFETY: forwarded to the caller, in all calls.
                let failed = unsafe { keys.read_columns(shape, columns, own_columns, rows, tier) }?;
                if let Some(error) = failed {
                    return unsafe { fail(spec, tier, input, readers, error, 0, failure) };
                }
                let nums = unsafe { batch.next_numbers(rows, &mut collected.arena) }?;
                let is_found = keys
                    .integers()
                    .is_some_and(|integers| map.find_integers(integers, nums));
                if !is_found {
                    keys.fill_words(rows, SymbolKeys::Own, tier)?;
                    set_lasting_key_texts(keys, own, input, collected.batches.allocator())?;
                    let before = map.texts().taken();
                    // SAFETY: forwarded to the caller.
                    unsafe { map.number(keys, nums) }?;
                    collected.text_bytes += map.texts().taken().saturating_sub(before);
                }
            } else {
                // SAFETY: forwarded to the caller, in all calls.
                let failed =
                    unsafe { keys.read(shape, columns, own_columns, rows, SymbolKeys::Own, tier) }?;
                if let Some(error) = failed {
                    return unsafe { fail(spec, tier, input, readers, error, 0, failure) };
                }
                if !spec.is_total {
                    keys.hash(tier)?;
                    unsafe { keep_texts(keys, own, input, collected) }?;
                }
                if let Some(store) = collected.store.as_mut().filter(|_| !spec.is_total) {
                    // SAFETY: the batch has room for the rows, and the driver is the only one to
                    // use it.
                    let to = unsafe { batch.next_addresses(rows, &mut collected.arena) }?;
                    unsafe { store.add(spec, own, partitioning, keys, first_token, to) }?;
                    addresses = to;
                }
            }
        }
        let mut copied_indexes = [(0u64, 0u64); 4];
        let mut copied_count = 0usize;
        for (at, (reader, kept)) in readers.iter_mut().zip(spec.kept.iter()).enumerate() {
            if !kept.is_read && kept.field.is_none() && !kept.is_output {
                continue;
            }
            let in_place = input.in_place(kept);
            let shared_desc = if in_place.is_none() && input.is_shareable(kept) {
                let desc = input.column(kept.column)?;
                // SAFETY: forwarded to the caller; `owners[kept.column]` is exclusively accessible.
                if let Some(held) = unsafe { input.try_share(kept.column, desc, rows, kept.ty) }? {
                    let is_dup = collected
                        .shared
                        .last()
                        .is_some_and(|prev| Arc::ptr_eq(prev, &held));
                    if !is_dup {
                        collected.shared.push(held)?;
                    }
                    Some(desc)
                } else {
                    None
                }
            } else {
                None
            };
            if let Some(desc) = in_place
                .filter(|_| !kept.is_read && kept.field.is_none())
                .or(shared_desc)
            {
                let stored = if desc.index == 0 || input.is_mapping_lasting(kept.column) {
                    *desc
                } else {
                    let index = match copied_indexes[..copied_count]
                        .iter()
                        .find(|&&(src, _)| src == desc.index)
                    {
                        Some(&(_, dst)) => dst,
                        None => {
                            // SAFETY: `desc.index` holds `rows` physical row numbers for this
                            // batch.
                            let index =
                                unsafe { copy_index(desc.index, rows, &mut collected.arena) }?;
                            if copied_count < copied_indexes.len() {
                                copied_indexes[copied_count] = (desc.index, index);
                                copied_count += 1;
                            }
                            index
                        }
                    };
                    ColumnDesc { index, ..*desc }
                };
                // SAFETY: the column lasts (with any transient index copied into the arena), and a
                // batch with one in place is new.
                unsafe { batch.leave(at, &stored) };
                continue;
            }
            // SAFETY: as above.
            unsafe { reader.read(input.column(kept.column)?, kept.column, rows, tier) }?;
            let failed = reader.errors().iter().min_by_key(|error| error.row);
            if let Some(&error) = failed.filter(|_| kept.is_read) {
                return unsafe { fail(spec, tier, input, readers, error, at + 1, failure) };
            }
            if kept.field.is_none() && !kept.is_output {
                // the values go to the entries
                continue;
            }
            if input.is_direct_variable(kept) && reader.errors().is_empty() {
                let views = reader.vector().values()?;
                // SAFETY: `reader` just read the batch, which is still there, and `next_batch`
                // gave a fresh batch.
                collected.text_bytes +=
                    unsafe { batch.store_variable(at, kept.ty, views, &mut collected.arena) }?;
                continue;
            }
            if kept.ty.is_variable() && !input.is_lasting(kept.column) {
                // SAFETY: the batch is still there.
                unsafe { collected.keep_texts(reader) }?;
            }
            if !reader.errors().is_empty() {
                collected.keep_errors(reader.errors(), at)?;
            }
            let values = reader.vector();
            if let (Some(field), Some(store)) = (kept.field, &mut collected.store) {
                // SAFETY: the rows are those of this batch.
                unsafe { store.put(spec, field, values, addresses) }?;
                if !kept.is_output {
                    continue;
                }
            }
            // calls read the values where they are, not what describes them
            if let Some(desc) = in_place.filter(|_| !values.is_in_room()) {
                // SAFETY: as above.
                unsafe { batch.leave(at, desc) };
                continue;
            }
            if !kept.is_read && kept.field.is_none() && kept.ty.tag() == tag::VARCHAR {
                // SAFETY: the texts last (in `collected.arena` or lasting input) and the batch has
                // room for `rows` more entries.
                unsafe {
                    batch.copy_varchar_slices(at, values.values()?, &mut collected.arena)?;
                }
                continue;
            }
            // SAFETY: the batch has room for the rows, and copied the column for all others.
            unsafe { batch.copy(at, values.width(), values.bytes(), &mut collected.arena) }?;
        }
        if let (Some(adder), Some(keys)) = (adder, keys) {
            // SAFETY: the batch has room for the rows, and the driver is the only one to use it.
            let entries = unsafe { batch.next_entries(rows, &mut collected.arena) }?;
            // SAFETY: the readers have the columns of the batch, which is still there.
            unsafe { adder.add(spec, partitioning, keys, readers, collected, entries) }?;
        }
        batch.rows += rows;
        collected.rows += rows;
        collected.batches.push(batch)?;
        if collected.is_counted
            && local_map
                .as_ref()
                .is_some_and(|map| map.len() > MAX_COUNTED_KEYS)
        {
            if let Some(map) = local_map.take() {
                let (local_keys, key_texts) = map.into_keys();
                collected.local_keys = Some(local_keys);
                collected.key_texts = Some(key_texts);
            }
            collected.spill_to_store(spec, partitioning, tier)?;
        }
        let is_due = |own: &OwnRows| own.spread.is_due(partitioning);
        if collected.store.as_ref().is_some_and(is_due) {
            collected.split(spec, partitioning, tier)?;
        }
        Ok(true)
    }

    /// Ends the input of the driver, releases ingestion-only scratch, and returns its rows.
    pub(super) fn finish(&mut self) -> KernelResult<Collected> {
        if self.is_broken || self.id.is_some() {
            return Err(KernelError::invalid(
                "the end of a driver that failed or ended",
            ));
        }
        let allocator = self.columns.allocator().clone();
        if let Some(map) = self.local_map.take() {
            if self.collected.is_counted && self.collected.rows > 0 {
                let (local_keys, key_texts) = map.into_keys();
                if let Some(own) = self.spec.keys.as_ref() {
                    // SAFETY: `local_keys` holds `local_keys.len()` initialized key rows.
                    self.collected.local_key_range = unsafe {
                        compute_local_key_range(
                            own.shape.form(),
                            own.shape.sentinel(),
                            &local_keys,
                            self.tier,
                        )
                    };
                }
                self.collected.local_keys = Some(local_keys);
                self.collected.key_texts = Some(key_texts);
            }
        }
        self.collected.failed.sort();
        let empty = Collected::new(&self.spec, &allocator)?;
        let collected = std::mem::replace(&mut self.collected, empty);
        // Input ingestion is complete; drop per-column/key readers and total-adder scratch
        // immediately so combine, evaluation, and late-read fetch do not compete with dead buffers.
        self.keys = None;
        self.columns = AcVec::new_in(allocator);
        self.adder = None;
        Ok(collected)
    }

    /// The memory for the calls of the rounds, once the driver ended.
    pub(super) fn worker(&mut self) -> KernelResult<&mut WindowWorker> {
        let id = self.id;
        let id = id.ok_or_else(|| KernelError::invalid("a call for a driver that did not end"))?;
        if self.worker.is_none() {
            self.worker = Some(WindowWorker::new(id, &self.spec, self.columns.allocator())?);
        }
        let none = || KernelError::invalid("a driver without memory for calls");
        self.worker.as_mut().ok_or_else(none)
    }
}

/// Ends the input with the error of the first row that has one: `error`, or that of a
/// kept column from number `at` on.
///
/// # Safety
/// As for [`WindowDriver::push`].
#[cold]
unsafe fn fail(
    spec: &WindowSpec,
    tier: Tier,
    input: &WindowInput,
    readers: &mut [ColumnReader],
    mut error: CellError,
    at: usize,
    failure: &mut CellErrors,
) -> KernelResult<bool> {
    for (reader, kept) in readers.iter_mut().zip(spec.kept.iter()).skip(at) {
        if !kept.is_read {
            continue;
        }
        let desc = input.column(kept.column)?;
        // SAFETY: forwarded to the caller.
        unsafe { reader.read(desc, kept.column, error.row as usize, tier) }?;
        let first = reader.errors().iter().min_by_key(|error| error.row);
        error = first.copied().unwrap_or(error);
    }
    failure.clear();
    // SAFETY: the data of the error lies in the batch.
    unsafe { failure.push(error) }?;
    Ok(false)
}

/// Computes the signed integer [`KeyRange`] of a driver's distinct `local_keys` using SIMD
/// vector reductions. Returns [`KeyRange::EMPTY`] for hashed or empty key arrays.
///
/// # Safety
/// `local_keys` holds `local_keys.len()` initialized rows of `form`.
unsafe fn compute_local_key_range(
    form: KeyForm,
    sentinel: i64,
    local_keys: &RowArray,
    tier: Tier,
) -> KeyRange {
    let len = local_keys.len();
    if len == 0 || form == KeyForm::Hash {
        return KeyRange::EMPTY;
    }
    let base = local_keys.row(0) as *const u8;
    let stride = local_keys.stride();
    match form {
        KeyForm::Word32 if stride == size_of::<i32>() => {
            // SAFETY: `local_keys` holds `len` contiguous 4-byte key rows.
            let bytes = unsafe { std::slice::from_raw_parts(base, len * size_of::<i32>()) };
            dispatch(tier, RangeI32Task::<4> { bytes, sentinel })
        }
        KeyForm::Word32 if cfg!(target_endian = "little") && stride == size_of::<u64>() => {
            // SAFETY: `local_keys` holds `len` contiguous 8-byte key rows with the 4-byte key in
            // the low 32 bits (standard `RowLayout` 8-byte alignment for `Word32`).
            let bytes = unsafe { std::slice::from_raw_parts(base, len * size_of::<u64>()) };
            dispatch(tier, RangeI32Task::<8> { bytes, sentinel })
        }
        KeyForm::Word64 if stride == size_of::<i64>() => {
            // SAFETY: `local_keys` holds `len` contiguous 8-byte key rows.
            let bytes = unsafe { std::slice::from_raw_parts(base, len * size_of::<i64>()) };
            dispatch(tier, RangeI64Task { bytes, sentinel })
        }
        KeyForm::Word32 => {
            let mut range = KeyRange::EMPTY;
            for i in 0..len {
                // SAFETY: row `i` starts with a 4-byte signed word.
                let w = unsafe { (local_keys.row(i) as *const i32).read_unaligned() } as i64;
                if w == sentinel {
                    range.has_sentinel = true;
                } else {
                    range.min = range.min.min(w);
                    range.max = range.max.max(w);
                }
            }
            range
        }
        KeyForm::Word64 => {
            let mut range = KeyRange::EMPTY;
            for i in 0..len {
                // SAFETY: row `i` starts with an 8-byte signed word.
                let w = unsafe { (local_keys.row(i) as *const i64).read_unaligned() };
                if w == sentinel {
                    range.has_sentinel = true;
                } else {
                    range.min = range.min.min(w);
                    range.max = range.max.max(w);
                }
            }
            range
        }
        KeyForm::Hash => KeyRange::EMPTY,
    }
}

struct RangeI32Task<'a, const STRIDE: usize> {
    bytes: &'a [u8],
    sentinel: i64,
}

impl<const STRIDE: usize> SimdTask for RangeI32Task<'_, STRIDE> {
    type Output = KeyRange;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> KeyRange {
        let Self { bytes, sentinel } = self;
        let len = bytes.len() / STRIDE;
        let ptr = bytes.as_ptr();
        let mut min_v = Simd::<i32, 8>::splat(i32::MAX);
        let mut max_v = Simd::<i32, 8>::splat(i32::MIN);
        let mut has_s = Mask::<i32, 8>::splat(false);
        let sentinel_i32 = i32::try_from(sentinel).ok();
        let mut i = 0usize;
        if let Some(s) = sentinel_i32 {
            let s_v = Simd::<i32, 8>::splat(s);
            let max_fill = Simd::<i32, 8>::splat(i32::MAX);
            let min_fill = Simd::<i32, 8>::splat(i32::MIN);
            while i + 8 <= len {
                let v = if STRIDE == size_of::<i32>() {
                    let mut arr = [0i32; 8];
                    // SAFETY: `i + 8 <= len` implies `8 * 4` readable bytes at `ptr.add(i * 4)`.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            ptr.add(i * STRIDE),
                            arr.as_mut_ptr().cast::<u8>(),
                            size_of::<[i32; 8]>(),
                        );
                    }
                    Simd::from_array(arr)
                } else {
                    let mut raw = [0u64; 8];
                    // SAFETY: `i + 8 <= len` implies `8 * 8` readable bytes at `ptr.add(i * 8)`.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            ptr.add(i * STRIDE),
                            raw.as_mut_ptr().cast::<u8>(),
                            size_of::<[u64; 8]>(),
                        );
                    }
                    Simd::from_array(raw).cast::<i32>()
                };
                let is_s = v.simd_eq(s_v);
                has_s |= is_s;
                min_v = min_v.simd_min(is_s.select(max_fill, v));
                max_v = max_v.simd_max(is_s.select(min_fill, v));
                i += 8;
            }
        } else {
            while i + 8 <= len {
                let v = if STRIDE == size_of::<i32>() {
                    let mut arr = [0i32; 8];
                    // SAFETY: `i + 8 <= len` implies `8 * 4` readable bytes at `ptr.add(i * 4)`.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            ptr.add(i * STRIDE),
                            arr.as_mut_ptr().cast::<u8>(),
                            size_of::<[i32; 8]>(),
                        );
                    }
                    Simd::from_array(arr)
                } else {
                    let mut raw = [0u64; 8];
                    // SAFETY: `i + 8 <= len` implies `8 * 8` readable bytes at `ptr.add(i * 8)`.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            ptr.add(i * STRIDE),
                            raw.as_mut_ptr().cast::<u8>(),
                            size_of::<[u64; 8]>(),
                        );
                    }
                    Simd::from_array(raw).cast::<i32>()
                };
                min_v = min_v.simd_min(v);
                max_v = max_v.simd_max(v);
                i += 8;
            }
        }
        let mut min_val = min_v.reduce_min();
        let mut max_val = max_v.reduce_max();
        let mut has_sentinel = has_s.any();
        while i < len {
            // SAFETY: `i < len` implies `STRIDE >= 4` readable bytes at `ptr.add(i * STRIDE)`.
            let w = unsafe { (ptr.add(i * STRIDE) as *const i32).read_unaligned() };
            if sentinel_i32 == Some(w) {
                has_sentinel = true;
            } else {
                min_val = min_val.min(w);
                max_val = max_val.max(w);
            }
            i += 1;
        }
        if min_val <= max_val {
            KeyRange {
                min: min_val as i64,
                max: max_val as i64,
                has_sentinel,
            }
        } else {
            KeyRange { has_sentinel, ..KeyRange::EMPTY }
        }
    }
}

struct RangeI64Task<'a> {
    bytes: &'a [u8],
    sentinel: i64,
}

impl SimdTask for RangeI64Task<'_> {
    type Output = KeyRange;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> KeyRange {
        let Self { bytes, sentinel } = self;
        let len = bytes.len() / size_of::<i64>();
        let ptr = bytes.as_ptr();
        let s_v = Simd::<i64, 8>::splat(sentinel);
        let max_fill = Simd::<i64, 8>::splat(i64::MAX);
        let min_fill = Simd::<i64, 8>::splat(i64::MIN);
        let mut min_v = max_fill;
        let mut max_v = min_fill;
        let mut has_s = Mask::<i64, 8>::splat(false);
        let mut i = 0usize;
        while i + 8 <= len {
            let mut arr = [0i64; 8];
            // SAFETY: `i + 8 <= len` implies 64 readable bytes at `ptr.add(i * 8)`.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    ptr.add(i * size_of::<i64>()),
                    arr.as_mut_ptr().cast::<u8>(),
                    size_of::<[i64; 8]>(),
                );
            }
            let v = Simd::from_array(arr);
            let is_s = v.simd_eq(s_v);
            has_s |= is_s;
            min_v = min_v.simd_min(is_s.select(max_fill, v));
            max_v = max_v.simd_max(is_s.select(min_fill, v));
            i += 8;
        }
        let mut min_val = min_v.reduce_min();
        let mut max_val = max_v.reduce_max();
        let mut has_sentinel = has_s.any();
        while i < len {
            // SAFETY: `i < len` implies 8 readable bytes at `ptr.add(i * 8)`.
            let w = unsafe { (ptr.add(i * size_of::<i64>()) as *const i64).read_unaligned() };
            if w == sentinel {
                has_sentinel = true;
            } else {
                min_val = min_val.min(w);
                max_val = max_val.max(w);
            }
            i += 1;
        }
        if min_val <= max_val {
            KeyRange { min: min_val, max: max_val, has_sentinel }
        } else {
            KeyRange { has_sentinel, ..KeyRange::EMPTY }
        }
    }
}
