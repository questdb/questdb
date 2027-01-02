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

//! The batches of the input, as the drivers keep them.
//!
//! A column that goes from the input to the output as it is stays where it is: in the pages of
//! a table when these outlive the window, else in a copy that never moves. A reader hands the
//! rows out in the batches in which they came, with the results next to them, and touches none
//! of these values.
//!
//! Batches of a few rows, as a filter leaves them, are copied one behind the other into one with
//! more room, so that whoever reads the output gets batches worth their cost. A batch with a
//! column that stays in place is a stretch of a table, and stays as it came.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::array;
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::{
    layout, ColumnDesc, VARCHAR_ASCII, VARCHAR_MAX_SIZE, VARCHAR_NULL,
};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::view::{copy_bytes, Utf8, View};
use crate::kernel::lists::pop;
use crate::kernel::row_store::{Failed, RowBatch};
use crate::kernel::window::operator::collect::Collected;
use crate::kernel::window::TASK;
use crate::kernel::BATCH_ROWS;
use alloc_checked::claim::Claim;
use std::cell::UnsafeCell;
use std::ops::Range;
use std::ptr::{copy_nonoverlapping, null_mut};
use std::slice;

/// The rows below which a batch is copied next to others.
pub(super) const FEW_ROWS: usize = BATCH_ROWS / 2;

/// Where a batch has the values of a kept column.
#[derive(Copy, Clone)]
enum Values {
    /// Nowhere: only the row store has them.
    InStore,
    /// Where the input or the batch's arena has them, in their final layout.
    InPlace(ColumnDesc),
    /// In a copy, one after another, those that vary in size as views.
    Copied(*mut u8),
    /// In 16-byte `VARCHAR_SLICE` entries in the batch's arena, whose texts last with the batch.
    VarcharSlices(*mut [u64; 2]),
}

/// Rows of a driver, one after another in the order of the input.
#[derive(Copy, Clone)]
pub(super) struct Batch {
    /// The token of the first row. Those of the others count up from it.
    pub first_token: u64,
    pub rows: usize,
    /// The number of the first row among those of the driver.
    pub start: usize,
    /// The rows that the copies have room for.
    room: usize,
    /// By kept column.
    values: *mut Values,
    /// The address of each row in the row store, or null without one.
    addresses: *mut u64,
    /// The number of the entry of each row, or null without entries.
    entries: *mut u32,
    /// Per-row driver-local partition number in counted mode, or null otherwise.
    numbers: *mut u32,
}

// SAFETY: the driver that made a batch owns the memory, and once it ended nobody changes what
// it wrote.
unsafe impl Send for Batch {}
// SAFETY: as above.
unsafe impl Sync for Batch {}
impl Claim for Batch {}

impl Batch {
    /// A batch without rows, but with room for `room`, of `columns` kept columns. The rows come
    /// from `first_token` on, after the `start` rows that the driver has.
    pub fn new(
        first_token: u64,
        start: usize,
        room: usize,
        columns: usize,
        arena: &mut Arena,
    ) -> KernelResult<Self> {
        let values = room_for::<Values>(columns, arena)?;
        for column in 0..columns {
            // SAFETY: there is room for one per column.
            unsafe { values.add(column).write(Values::InStore) };
        }
        Ok(Self {
            first_token,
            rows: 0,
            start,
            room,
            values,
            addresses: null_mut(),
            entries: null_mut(),
            numbers: null_mut(),
        })
    }

    /// The room of a new batch for `rows` rows that some copies are of, when the stretch before
    /// them had `stretch` rows: a new stretch gets the room of the last one, however short, and one
    /// that goes on twice what it had. So no more room stays empty than there are rows.
    pub fn room_for(rows: usize, stretch: usize) -> usize {
        match rows >= FEW_ROWS {
            true => rows,
            false => stretch.clamp(rows, BATCH_ROWS),
        }
    }

    /// Whether a batch from `first_token` on goes on where this one ends.
    pub fn is_before(&self, first_token: u64) -> bool {
        self.first_token + self.rows as u64 == first_token
    }

    /// Whether `rows` more rows, some copies of which it takes, fit the batch.
    pub fn has_room(&self, rows: usize) -> bool {
        rows < FEW_ROWS && self.rows + rows <= self.room
    }

    /// Room for the addresses of the next `rows` rows.
    ///
    /// # Safety
    /// The batch has room for the rows, and nothing else uses the addresses.
    pub unsafe fn next_addresses<'a>(
        &mut self,
        rows: usize,
        arena: &mut Arena,
    ) -> KernelResult<&'a mut [u64]> {
        if self.addresses.is_null() {
            self.addresses = room_for(self.room, arena)?;
        }
        // SAFETY: forwarded to the caller.
        Ok(unsafe { slice::from_raw_parts_mut(self.addresses.add(self.rows), rows) })
    }

    /// Room for the numbers of the entries of the next `rows` rows.
    ///
    /// # Safety
    /// As for [`Batch::next_addresses`].
    pub unsafe fn next_entries<'a>(
        &mut self,
        rows: usize,
        arena: &mut Arena,
    ) -> KernelResult<&'a mut [u32]> {
        if self.entries.is_null() {
            self.entries = room_for(self.room, arena)?;
        }
        // SAFETY: forwarded to the caller.
        Ok(unsafe { slice::from_raw_parts_mut(self.entries.add(self.rows), rows) })
    }

    /// Room for the local partition numbers of the next `rows` rows in counted mode.
    ///
    /// # Safety
    /// As for [`Batch::next_addresses`].
    pub unsafe fn next_numbers<'a>(
        &mut self,
        rows: usize,
        arena: &mut Arena,
    ) -> KernelResult<&'a mut [u32]> {
        if self.numbers.is_null() {
            self.numbers = room_for(self.room, arena)?;
        }
        // SAFETY: forwarded to the caller.
        Ok(unsafe { slice::from_raw_parts_mut(self.numbers.add(self.rows), rows) })
    }

    /// Driver-local partition numbers of the rows in this batch, or empty if not in counted mode.
    ///
    /// # Safety
    /// All `self.rows` numbers were written and nothing mutates them any more.
    pub unsafe fn numbers(&self) -> &[u32] {
        if self.numbers.is_null() {
            return &[];
        }
        // SAFETY: forwarded to the caller.
        unsafe { slice::from_raw_parts(self.numbers, self.rows) }
    }

    /// Allocates row-store addresses for all `self.rows` rows when spilling a counted batch into
    /// `OwnRows`, sealing `room` so later pushes never append onto this batch.
    ///
    /// # Safety
    /// Nothing else accesses the batch while spilling.
    pub unsafe fn alloc_addresses<'a>(&mut self, arena: &mut Arena) -> KernelResult<&'a mut [u64]> {
        self.room = self.rows;
        self.addresses = room_for(self.rows, arena)?;
        // SAFETY: `self.addresses` has room for `self.rows` `u64` entries.
        Ok(unsafe { slice::from_raw_parts_mut(self.addresses, self.rows) })
    }

    /// Clears the counted partition-number pointer after spilling this batch into `OwnRows`.
    pub fn clear_numbers(&mut self) {
        self.numbers = null_mut();
    }

    /// The addresses of the rows, to change, of which a batch without them has none.
    ///
    /// # Safety
    /// Nothing else uses the addresses.
    pub unsafe fn addresses_mut<'a>(self) -> &'a mut [u64] {
        if self.addresses.is_null() {
            return &mut [];
        }
        // SAFETY: forwarded to the caller.
        unsafe { slice::from_raw_parts_mut(self.addresses, self.rows) }
    }

    /// Leaves the values of the kept column `column` where `desc` has them.
    ///
    /// # Safety
    /// The batch has the column, and no rows yet. The memory of the column lasts as long as the
    /// batch.
    pub unsafe fn leave(&mut self, column: usize, desc: &ColumnDesc) {
        // SAFETY: forwarded to the caller.
        unsafe { self.values.add(column).write(Values::InPlace(*desc)) };
    }

    /// Copies the values of the kept column `column` of the next rows, each `width` bytes wide.
    ///
    /// # Safety
    /// The batch has the column, which was copied for the rows that it has, and room for the
    /// rows.
    pub unsafe fn copy(
        &mut self,
        column: usize,
        width: usize,
        values: &[u8],
        arena: &mut Arena,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, here and below.
        let own = unsafe { &mut *self.values.add(column) };
        let room = match *own {
            Values::Copied(room) => room,
            _ => {
                let room = room_for::<u64>((self.room * width).div_ceil(8), arena)?.cast();
                *own = Values::Copied(room);
                room
            }
        };
        unsafe { copy_nonoverlapping(values.as_ptr(), room.add(self.rows * width), values.len()) };
        Ok(())
    }

    /// Copies VARCHAR views as 16-byte `VARCHAR_SLICE` entries into the batch's arena.
    ///
    /// # Safety
    /// The batch has the column, which holds `VARCHAR_SLICE` entries for any earlier rows, and
    /// room for `views.len()` more rows. The texts that `views` point at last as long as the
    /// batch.
    pub unsafe fn copy_varchar_slices(
        &mut self,
        column: usize,
        views: &[View],
        arena: &mut Arena,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, here and below.
        let own = unsafe { &mut *self.values.add(column) };
        let room = match *own {
            Values::VarcharSlices(room) => room,
            _ => {
                let room = room_for::<[u64; 2]>(self.room, arena)?;
                *own = Values::VarcharSlices(room);
                room
            }
        };
        let entries = unsafe { slice::from_raw_parts_mut(room.add(self.rows), views.len()) };
        let mut longest = 0usize;
        for (view, entry) in views.iter().zip(entries.iter_mut()) {
            let size = view.len();
            longest = longest.max(size);
            *entry = if view.is_null() {
                [VARCHAR_NULL.to_le(), 0]
            } else {
                let ascii = if view.is_ascii() { VARCHAR_ASCII } else { 0 };
                [
                    (((size as u64) << 4) | ascii).to_le(),
                    view.address().to_le(),
                ]
            };
        }
        if longest > VARCHAR_MAX_SIZE {
            return Err(KernelError::query(format!(
                "a VARCHAR is too long [size={longest}, max={VARCHAR_MAX_SIZE}]"
            )));
        }
        Ok(())
    }

    /// Serializes STRING, BINARY or ARRAY views directly into `arena` as a self-contained
    /// [`Values::InPlace`] column, and returns the payload bytes copied.
    ///
    /// # Safety
    /// The batch has the column, and no rows yet. Every view in `views` points at readable values
    /// of type `ty`.
    pub unsafe fn store_variable(
        &mut self,
        column: usize,
        ty: SqlType,
        views: &[View],
        arena: &mut Arena,
    ) -> KernelResult<usize> {
        // SAFETY: forwarded to the caller, in all arms.
        let (desc, payload) = unsafe {
            match ty.tag() {
                tag::STRING => store_prefixed::<4>(views, ty, layout::STRING, arena)?,
                tag::BINARY => store_prefixed::<8>(views, ty, layout::BINARY, arena)?,
                tag::ARRAY => store_arrays(views, ty, arena)?,
                _ => {
                    return Err(KernelError::invalid(format!(
                        "cannot store {ty} directly as a variable column"
                    )))
                }
            }
        };
        // SAFETY: forwarded to the caller.
        unsafe { self.leave(column, &desc) };
        Ok(payload)
    }

    /// The address of the values of the kept column `column`, each `width` bytes wide, or `None`
    /// if only the row store has them.
    ///
    /// # Safety
    /// The batch has the column, of values that do not vary in size if they stayed in place.
    pub unsafe fn address(&self, column: usize, width: usize) -> Option<u64> {
        // SAFETY: forwarded to the caller.
        match unsafe { *self.values.add(column) } {
            Values::InStore | Values::VarcharSlices(_) => None,
            Values::InPlace(desc) => Some(desc.data + desc.identity_start as u64 * width as u64),
            Values::Copied(room) => Some(room as u64),
        }
    }
}

/// Whether a column's values are stored in its own memory in type `ty`, without cell errors.
pub(super) fn is_stored(desc: &ColumnDesc, ty: SqlType) -> bool {
    desc.error_count == 0
        && !matches!(
            desc.layout,
            layout::ABSENT | layout::ROW_ID | layout::UNREAD
        )
        && desc.ty == ty.code()
        && (desc.layout != layout::DICT || ty != SqlType::SYMBOL)
}

/// Whether the rows of a batch are neighbours in dense fixed-width storage of a column, and none
/// has an error.
pub(super) fn is_run(desc: &ColumnDesc, ty: SqlType) -> bool {
    desc.layout == layout::FIXED
        && desc.index == 0
        && desc.identity_step == 1
        && is_stored(desc, ty)
}

/// Copies the `rows` physical row indexes at `index` into `arena`, and returns the copy's
/// address.
///
/// # Safety
/// `index` points at `rows` readable `u32` values.
pub(super) unsafe fn copy_index(index: u64, rows: usize, arena: &mut Arena) -> KernelResult<u64> {
    let room = room_for::<u32>(rows, arena)?;
    // SAFETY: forwarded to the caller; `room` holds `rows` u32s.
    unsafe {
        copy_nonoverlapping(
            index as *const u8,
            room.cast::<u8>(),
            rows * size_of::<u32>(),
        )
    };
    Ok(room as u64)
}

/// Serializes STRING (`LEN = 4`) or BINARY (`LEN = 8`) views directly into `arena`, returning
/// the descriptor and the copied payload bytes (excluding length prefixes).
///
/// # Safety
/// Every view in `views` points at readable values of type `ty`.
unsafe fn store_prefixed<const LEN: usize>(
    views: &[View],
    ty: SqlType,
    layout: i32,
    arena: &mut Arena,
) -> KernelResult<(ColumnDesc, usize)> {
    let payload: usize = views.iter().map(|view| view.size(ty)).sum();
    let data_size = views.len() * LEN + payload;
    let aux_count = views.len() + 1;
    let aux_ptr = room_for::<u64>(aux_count, arena)?;
    let data_ptr = arena.reserve(data_size, align_of::<u64>())?.as_mut_ptr();
    arena.commit(data_size)?;
    // SAFETY: `aux_ptr` and `data_ptr` are disjoint committed slices in `arena`.
    let entries = unsafe { slice::from_raw_parts_mut(aux_ptr, aux_count) };
    let mut rest = unsafe { slice::from_raw_parts_mut(data_ptr, data_size) };
    for (view, entry) in views.iter().zip(entries.iter_mut()) {
        *entry = ((data_size - rest.len()) as u64).to_le();
        // a STRING counts its characters, a BINARY its bytes
        let len: i64 = if view.is_null() {
            -1
        } else if ty.tag() == tag::STRING {
            view.len() as i64
        } else {
            view.size(ty) as i64
        };
        // SAFETY: forwarded to the caller.
        let bytes = unsafe { view.bytes(ty) };
        let (target, after) = rest
            .split_at_mut_checked(LEN + bytes.len())
            .ok_or_else(|| KernelError::invalid("a value past its output"))?;
        target[..LEN].copy_from_slice(&len.to_le_bytes()[..LEN]);
        copy_bytes(bytes, &mut target[LEN..]);
        rest = after;
    }
    if let Some(last) = entries.get_mut(views.len()) {
        *last = (data_size as u64).to_le();
    }
    let desc = ColumnDesc {
        layout,
        ty: ty.code(),
        data: data_ptr as u64,
        data_size: data_size as u64,
        aux: aux_ptr as u64,
        aux_size: (aux_count * size_of::<u64>()) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    Ok((desc, payload))
}

/// Serializes ARRAY views directly into `arena`, returning the descriptor and the copied array
/// entry bytes.
///
/// # Safety
/// Every view in `views` points at a readable array of type `ty`.
unsafe fn store_arrays(
    views: &[View],
    ty: SqlType,
    arena: &mut Arena,
) -> KernelResult<(ColumnDesc, usize)> {
    let mut data_size = 0usize;
    for &view in views.iter().filter(|view| !view.is_null()) {
        // SAFETY: forwarded to the caller.
        (_, data_size) = unsafe { array::place(data_size, view, ty) }?;
    }
    let aux_ptr = room_for::<[u64; 2]>(views.len(), arena)?;
    let data_ptr = if data_size == 0 {
        null_mut()
    } else {
        let ptr = arena.reserve(data_size, align_of::<u64>())?.as_mut_ptr();
        arena.commit(data_size)?;
        ptr
    };
    let mut payload = 0usize;
    {
        // SAFETY: `aux_ptr` holds `views.len()` entries; when `data_size > 0`, `data_ptr` is a
        // disjoint 8-byte-aligned slice of `data_size` bytes in `arena`.
        let entries = unsafe { slice::from_raw_parts_mut(aux_ptr, views.len()) };
        let data = if data_size == 0 {
            &mut []
        } else {
            unsafe { slice::from_raw_parts_mut(data_ptr, data_size) }
        };
        let mut end = 0usize;
        for (&view, entry) in views.iter().zip(entries.iter_mut()) {
            if view.is_null() {
                *entry = [(end as u64).to_le(), 0];
                continue;
            }
            // SAFETY: forwarded to the caller.
            let (at, next) = unsafe { array::place(end, view, ty) }?;
            let target = data
                .get_mut(end..next)
                .ok_or_else(|| KernelError::invalid("an array past its output"))?;
            let (gap, target) = target.split_at_mut(at - end);
            gap.fill(0);
            // SAFETY: forwarded to the caller.
            unsafe { array::write_entry(view, ty, target) }?;
            let size = next - at;
            payload += size;
            *entry = [
                (at as u64).to_le(),
                ((size as u64) | ((view.array_type() as u32 as u64) << 32)).to_le(),
            ];
            end = next;
        }
    }
    let data = if data_size == 0 {
        aux_ptr as u64
    } else {
        data_ptr as u64
    };
    let desc = ColumnDesc {
        layout: layout::ARRAY,
        ty: ty.code(),
        data,
        data_size: data_size as u64,
        aux: aux_ptr as u64,
        aux_size: (views.len() * size_of::<[u64; 2]>()) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    Ok((desc, payload))
}

/// Room for `len` values, which hold anything, for as long as `arena` lives.
fn room_for<T: Copy>(len: usize, arena: &mut Arena) -> KernelResult<*mut T> {
    let size = len * size_of::<T>();
    let room = arena.reserve(size, align_of::<T>())?.as_mut_ptr();
    arena.commit(size)?;
    Ok(room.cast())
}

/// A batch among those of all drivers.
#[derive(Copy, Clone)]
pub(super) struct Placed {
    pub driver: usize,
    /// The number of the first row in the order of the input.
    pub first: usize,
    pub batch: Batch,
}

impl Claim for Placed {}

/// The batches of all drivers in the order of the input.
pub(super) struct Batches {
    list: AcVec<Placed>,
    /// The first batch of each part, and the end of the last one.
    parts: AcVec<usize>,
    rows: usize,
    /// Has the memory that the batches lead to.
    collected: AcVec<UnsafeCell<Collected>>,
}

// SAFETY: `collected` elements are mutated via `UnsafeCell` only during parallel teardown
// after all readers have stopped, with distinct driver indices per thread.
unsafe impl Send for Batches {}
// SAFETY: as above.
unsafe impl Sync for Batches {}

impl Batches {
    pub fn new(mut collected: AcVec<Collected>) -> KernelResult<Self> {
        let allocator = &collected.allocator().clone();
        let mut list = AcVec::new_in(allocator.clone());
        for (driver, own) in collected.iter().enumerate() {
            let placed = own.batches.iter();
            list.extend(placed.map(|&batch| Placed { driver, first: 0, batch }))?;
        }
        list.sort_unstable_by_key(|placed: &Placed| placed.batch.first_token);
        let mut parts = AcVec::new_in(allocator.clone());
        let (mut rows, mut part_rows, mut end) = (0, TASK, 0);
        for (at, placed) in list.iter_mut().enumerate() {
            let Batch { first_token, rows: own, .. } = placed.batch;
            if first_token < end {
                return Err(KernelError::invalid(
                    "a batch with rows between those of another one",
                ));
            }
            end = first_token + own as u64;
            placed.first = rows;
            rows += own;
            part_rows += own;
            if part_rows > TASK {
                parts.push(at)?;
                part_rows = own;
            }
        }
        parts.push(list.len())?;
        let mut wrapped = AcVec::with_capacity_in(collected.len(), allocator.clone())?;
        while let Some(own) = pop(&mut collected) {
            wrapped.push(UnsafeCell::new(own))?;
        }
        wrapped.reverse();
        Ok(Self { list, parts, rows, collected: wrapped })
    }

    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Number of driver collections backing these batches.
    pub fn driver_count(&self) -> usize {
        self.collected.len()
    }

    /// Total bulk bytes held across all driver collections.
    pub fn allocated_bytes(&self) -> usize {
        // SAFETY: `collected` is not mutated concurrently with `allocated_bytes`.
        self.collected
            .iter()
            .map(|own| unsafe { (*own.get()).allocated_bytes() })
            .sum()
    }

    /// Frees driver collection `index` once no readers use these batches.
    ///
    /// # Safety
    /// No reader reads the batches, and no two threads free the same `index` concurrently.
    pub unsafe fn free_driver(&self, index: usize) {
        if let Some(cell) = self.collected.get(index) {
            // SAFETY: caller guarantees exclusive access to this driver slot during teardown.
            unsafe { (*cell.get()).free() };
        }
    }

    /// See [`WindowExecution::text_bytes`](super::WindowExecution::text_bytes).
    pub fn text_bytes(&self) -> usize {
        // SAFETY: `collected` is immutable until teardown.
        self.collected
            .iter()
            .map(|own| unsafe { (*own.get()).text_bytes })
            .sum()
    }

    pub fn allocator(&self) -> &QdbAllocator {
        self.list.allocator()
    }

    pub fn iter(&self) -> slice::Iter<'_, Placed> {
        self.list.iter()
    }

    pub fn get(&self, index: usize) -> KernelResult<&Placed> {
        let placed = self.list.get(index);
        placed.ok_or_else(|| KernelError::invalid(format!("no batch {index} of a window")))
    }

    /// The parts of the rows, one after another, of at most [`TASK`] rows unless a batch has
    /// more.
    pub fn parts(&self) -> usize {
        self.parts.len() - 1
    }

    /// The batches of a part, of which there is one at least.
    pub fn part(&self, part: usize) -> KernelResult<Range<usize>> {
        match self.parts.get(part..).unwrap_or_default() {
            [from, to, ..] => Ok(*from..*to),
            _ => Err(KernelError::invalid(format!("no part {part} of a window"))),
        }
    }

    /// The batches that have some of the rows `rows`, each with those of its rows.
    pub fn of(&self, rows: Range<usize>) -> impl Iterator<Item = (&Placed, Range<usize>)> {
        let is_before = |placed: &Placed| placed.first + placed.batch.rows <= rows.start;
        let first = self.list.partition_point(is_before);
        let placed = self.list[first..].iter();
        placed
            .take_while(move |placed| placed.first < rows.end)
            .map(move |placed| {
                let from = rows.start.max(placed.first) - placed.first;
                (placed, from..placed.batch.rows.min(rows.end - placed.first))
            })
    }

    /// The cells of the kept columns that failed in the batch `placed`, each with the reference of
    /// its row: the address in the row store, or its number in the order of the input.
    pub fn failed(&self, placed: &Placed) -> impl Iterator<Item = (usize, Failed)> + '_ {
        let Batch { start, rows, addresses, .. } = placed.batch;
        // SAFETY: `collected` is immutable during evaluation and reading.
        let (first, failed) = (placed.first, unsafe {
            &(*self.collected[placed.driver].get()).failed
        });
        let cells = failed.of_rows(start as u64..(start + rows) as u64);
        cells.map(move |cell| {
            let row = cell.row as usize - start;
            let reference = match addresses.is_null() {
                true => first + row,
                // SAFETY: the driver gave each row of the batch an address.
                false => unsafe { *addresses.add(row) as usize },
            };
            (reference, cell)
        })
    }

    /// The address of each row of the batch `placed` in the row store, or that of its entry, for
    /// which `buffer` has room.
    ///
    /// # Safety
    /// The rows have addresses or entries, which nobody moves any more.
    pub unsafe fn addresses<'a>(
        &'a self,
        placed: &Placed,
        buffer: &'a mut AcVec<u64>,
    ) -> KernelResult<&'a [u64]> {
        let Batch { rows, addresses, entries, .. } = placed.batch;
        if entries.is_null() {
            // SAFETY: forwarded to the caller, here and below.
            return Ok(unsafe { slice::from_raw_parts(addresses, rows) });
        }
        let numbers = unsafe { slice::from_raw_parts(entries, rows) };
        // SAFETY: `collected` is immutable while readers read results.
        let entries = unsafe { (*self.collected[placed.driver].get()).entries() };
        buffer.clear();
        // SAFETY: the driver made the entries that it gave the numbers of.
        let address = |&number: &u32| unsafe { *entries.get_unchecked(number as usize) };
        buffer.extend(numbers.iter().map(address))?;
        Ok(buffer)
    }

    /// The address of the values of the kept column `column` of all rows, if they lie one after
    /// another.
    ///
    /// # Safety
    /// As for [`Batch::address`] for each batch.
    pub unsafe fn run(&self, column: usize, width: usize) -> Option<u64> {
        // SAFETY: forwarded to the caller, in both calls.
        let first = unsafe { self.list.first()?.batch.address(column, width) }?;
        let mut placed = self.list.iter();
        let is_next = |placed: &Placed| {
            let address = unsafe { placed.batch.address(column, width) };
            address == Some(first + (placed.first * width) as u64)
        };
        placed.all(is_next).then_some(first)
    }

    /// Adds the kept column `column` of the batch `placed` to `output`, and returns whether the
    /// emitted column's values and mapping stay in storage that lasts as long as the execution
    /// (rather than in `output`).
    ///
    /// # Safety
    /// The column is of type `ty`. The output is read no longer than the batches live.
    pub unsafe fn read(
        &self,
        placed: &Placed,
        column: usize,
        ty: SqlType,
        symbols: u64,
        output: &mut RowBatch,
    ) -> KernelResult<bool> {
        let batch = &placed.batch;
        // SAFETY: `collected` is immutable while readers read results.
        let failed = self
            .collected
            .get(placed.driver)
            .map(|own| unsafe { &(*own.get()).failed });
        let has_errors = failed.is_some_and(|failed| {
            !failed.is_empty()
                && failed
                    .of_rows(batch.start as u64..(batch.start + batch.rows) as u64)
                    .any(|cell| cell.field == column as u32)
        });
        // SAFETY: forwarded to the caller, in this function.
        let room = match unsafe { *batch.values.add(column) } {
            Values::InPlace(desc) => {
                // `layout::DICT` carries `dict_id` in `desc.symbols`, not a `Symbols` pointer.
                let symbols = if desc.layout == layout::DICT {
                    desc.symbols
                } else {
                    symbols
                };
                output.add(ColumnDesc { symbols, ..desc })?;
                return Ok(true);
            }
            Values::VarcharSlices(room) => {
                if !has_errors {
                    output.add(ColumnDesc {
                        layout: layout::VARCHAR_SLICE,
                        ty: SqlType::VARCHAR.code(),
                        aux: room as u64,
                        aux_size: (batch.rows * size_of::<[u64; 2]>()) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    })?;
                    return Ok(true);
                }
                output.compute(ty, symbols, |values, errors| {
                    let views = values.dense::<View>(batch.rows)?;
                    // SAFETY: `room` holds `batch.rows` `VARCHAR_SLICE` entries whose texts live
                    // as long as the batch.
                    let slices = unsafe { slice::from_raw_parts(room, batch.rows) };
                    for (entry, out) in slices.iter().zip(views.iter_mut()) {
                        let low = u64::from_le(entry[0]);
                        let address = u64::from_le(entry[1]);
                        *out = if low & VARCHAR_NULL != 0 {
                            View::NULL
                        } else {
                            let size = (low as u32 >> 4) as usize;
                            if size == 0 {
                                View::from_parts(0, true, 0, 0)
                            } else {
                                // SAFETY: the text lives in `collected.arena` or lasting storage.
                                let text =
                                    unsafe { slice::from_raw_parts(address as *const u8, size) };
                                View::text::<Utf8>(text, low & VARCHAR_ASCII != 0)?
                            }
                        };
                    }
                    if let Some(failed) = failed {
                        for row in 0..batch.rows {
                            if let Some(error) =
                                failed.find((batch.start + row) as u64, column as u32)
                            {
                                unsafe { errors.push(CellError { row: row as u32, ..*error }) }?;
                            }
                        }
                    }
                    Ok(())
                })?;
                return Ok(false);
            }
            Values::Copied(room) => room,
            Values::InStore => {
                return Err(KernelError::invalid(
                    "a column that the output does not have",
                ));
            }
        };
        if !has_errors {
            if ty.tag() == tag::NULL {
                output.add(ColumnDesc {
                    layout: layout::ABSENT,
                    ty: ty.code(),
                    identity_step: 1,
                    ..ColumnDesc::default()
                })?;
                return Ok(true);
            }
            if !ty.is_variable() {
                if let Some(width) = ty.vector_width() {
                    output.add(ColumnDesc {
                        layout: layout::FIXED,
                        ty: ty.code(),
                        data: room as u64,
                        data_size: (batch.rows * width) as u64,
                        identity_step: 1,
                        symbols,
                        ..ColumnDesc::default()
                    })?;
                    return Ok(true);
                }
            }
        }
        output.compute(ty, symbols, |values, errors| {
            unsafe { values.vector_mut().borrow(room, batch.rows, false) };
            if let Some(failed) = failed.filter(|_| has_errors) {
                for row in 0..batch.rows {
                    if let Some(error) = failed.find((batch.start + row) as u64, column as u32) {
                        unsafe { errors.push(CellError { row: row as u32, ..*error }) }?;
                    }
                }
            }
            Ok(())
        })?;
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::error::KernelErrorKind;

    #[test]
    fn oversize_varchar_slice_returns_query_error() {
        let tas = TestAllocatorState::new();
        let mut arena = Arena::new(tas.allocator());
        let mut batch = Batch::new(0, 0, 2, 1, &mut arena).unwrap();
        let at_limit = View::from_parts(VARCHAR_MAX_SIZE, true, 0, 0);
        // SAFETY: `copy_varchar_slices` reads only the view header and address.
        unsafe { batch.copy_varchar_slices(0, &[at_limit], &mut arena) }.unwrap();

        let oversize = View::from_parts(VARCHAR_MAX_SIZE + 1, true, 0, 0);
        // SAFETY: as above.
        let error = unsafe { batch.copy_varchar_slices(0, &[oversize], &mut arena) }.unwrap_err();
        assert!(matches!(error.kind(), KernelErrorKind::Query));
        assert!(error.message().contains("a VARCHAR is too long"));

        drop(arena);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
