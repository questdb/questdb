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

//! The tasks that put the rows of a right side in time order.

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::types::SqlType;
use crate::kernel::join::ordered::ByKey;
use crate::kernel::lists::room_for;
use crate::kernel::row_store::{Block, Failed, FailedCells};
use crate::kernel::sort::driver::Refs;
use crate::kernel::sort::encode::Input;
use crate::kernel::sort::run::{sort_run, KeyOrder};
use crate::kernel::sort::Sort;
use crate::kernel::time::dense;
use crate::kernel::time::right::driver::{Scratch, TimeEntry};
use crate::kernel::time::right::spec::SHORT_ROWS;
use crate::kernel::time::right::{Merge, Right, RightSpec, HEAVY_ROWS, RANGE_ROWS};
use crate::kernel::time::SIGN;
use crate::kernel::BATCH_ROWS;

/// The rows of a key from its head on.
#[derive(Copy, Clone)]
pub(super) struct KeyRows {
    pub(super) head: u64,
    pub(super) rows: usize,
    /// The position of the first one.
    pub(super) first: usize,
}

/// A key that several threads put in order.
pub(super) struct Heavy {
    pub(super) key: KeyRows,
    /// Whether its rows lie in time order, as far as tasks looked.
    pub(super) is_ordered: bool,
    /// The sort of an unordered key, the times of its rows as they lie, and once the sort
    /// ended the places of the rows in their order.
    pub(super) sort: Option<Sort>,
    pub(super) unordered: Option<Block>,
    pub(super) order: *const u32,
}

// SAFETY: the tasks of a round write ranges of the blocks that do not overlap, and what the
// next round reads. A sort tells which of its calls may overlap, and each task uses the
// memory of its own driver.
unsafe impl Sync for Heavy {}
// SAFETY: a heavy key owns what it points at.
unsafe impl Send for Heavy {}

impl Heavy {
    pub(super) fn new(key: KeyRows) -> Self {
        Self {
            key,
            is_ordered: true,
            sort: None,
            unordered: None,
            order: std::ptr::null(),
        }
    }
}

/// What the task of a partition leaves.
pub(super) struct Ordered {
    /// The most rows that a key has.
    pub(super) most_rows: usize,
    /// The keys that are left to several threads.
    pub(super) heavy: AcVec<KeyRows>,
    /// The values that failed, by the place of their row, and those of the arrays by
    /// position.
    pub(super) failed: FailedCells,
    pub(super) failed_dense: AcVec<Failed>,
}

/// Adds those of `failed` that lie in the arrays to `failed_dense`, for the rows
/// `row_of(0..count)`, whose positions start at `position`. Their `field` is the number of the
/// array.
fn note_failed(
    spec: &RightSpec,
    failed: &FailedCells,
    row_of: impl Fn(usize) -> u64,
    position: usize,
    count: usize,
    failed_dense: &mut AcVec<Failed>,
) -> KernelResult<()> {
    if failed.is_empty() || spec.dense().is_empty() {
        return Ok(());
    }
    for at in 0..count {
        for cell in failed.of_row(row_of(at)) {
            let columns = spec.dense().iter().zip(0..);
            for (_, field) in columns.filter(|(&field, _)| field == cell.field) {
                let row = (position + at) as u64;
                failed_dense.push(Failed { row, field, error: cell.error })?;
            }
        }
    }
    Ok(())
}

impl Merge {
    /// Puts the rows of each key of a partition in time order.
    ///
    /// # Safety
    /// No one else reads or writes the rows of the partition.
    pub(super) unsafe fn order(
        &self,
        right: &Right,
        scratch: &mut Scratch,
        partition: usize,
        first: usize,
    ) -> KernelResult<Ordered> {
        let spec = &*right.spec;
        let table = right.table()?;
        let stride = spec.layout().stride();
        let (start, rows) = table
            .partitions()
            .nth(partition)
            .ok_or_else(|| KernelError::invalid("no such partition"))?;
        let allocator = scratch.rows.allocator().clone();
        let mut ordered = Ordered {
            most_rows: 0,
            heavy: AcVec::new_in(allocator.clone()),
            failed: FailedCells::new(&allocator),
            failed_dense: AcVec::new_in(allocator),
        };
        let failed = &mut ordered.failed;
        if !table.failed().is_empty() {
            for row in 0..rows {
                for cell in table.failed().of_row(start + (row * stride) as u64) {
                    failed.push(cell)?;
                }
            }
        }
        let times = self.result.arrays.times.ptr() as *mut i64;
        let mut done = 0;
        while done < rows {
            let head = start + (done * stride) as u64;
            // SAFETY: the rows are those of the partition, here and below.
            let mut count = unsafe { table.same_word(head, rows - done) };
            if table.has_collisions() {
                // SAFETY: as above.
                count = unsafe { gather_key(spec, &table, scratch, failed, head, count) }?;
            }
            let position = first + done;
            ordered.most_rows = ordered.most_rows.max(count);
            done += count;
            if count >= HEAVY_ROWS {
                ordered
                    .heavy
                    .push(KeyRows { head, rows: count, first: position })?;
                continue;
            }
            let row_of = |row: usize| head + (row * stride) as u64;
            // SAFETY: as above, and the positions of the partition are those of its rows.
            unsafe {
                if !is_ordered(spec, head, 0, count) {
                    sort_key(spec, scratch, failed, head, count)?;
                }
                if count > SHORT_ROWS || spec.has_all_times {
                    for row in 0..count {
                        times.add(position + row).write(spec.time_of(row_of(row)));
                    }
                }
                self.fill_dense(spec, row_of, position, count)?;
                spec.set_head(head, position, count, std::ptr::null());
            }
            note_failed(
                spec,
                failed,
                row_of,
                position,
                count,
                &mut ordered.failed_dense,
            )?;
        }
        Ok(ordered)
    }

    /// Writes the values of the rows `row_of(0..count)` to the arrays, from `position` on.
    ///
    /// # Safety
    /// The rows are rows of the table, and no one else uses these positions.
    #[inline(always)]
    unsafe fn fill_dense(
        &self,
        spec: &RightSpec,
        row_of: impl Fn(usize) -> u64,
        position: usize,
        count: usize,
    ) -> KernelResult<()> {
        for (&field, target) in spec.dense().iter().zip(self.result.arrays.dense.iter()) {
            let field = spec.layout().field(field as usize)?;
            macro_rules! copy {
                ($ty:ty) => {{
                    let target = target.ptr() as *mut $ty;
                    for at in 0..count {
                        // SAFETY: the field lies in the row, and the array has a value for
                        // each position (caller).
                        unsafe {
                            let value = (row_of(at) as usize + field.offset) as *const $ty;
                            target
                                .add(position + at)
                                .write_unaligned(value.read_unaligned());
                        }
                    }
                }};
            }
            match field.width {
                1 => copy!(u8),
                2 => copy!(u16),
                4 => copy!(u32),
                8 => copy!(u64),
                16 => copy!([u64; 2]),
                32 => copy!([u64; 4]),
                width => {
                    let message = format!("no value of a row is {width} bytes wide");
                    return Err(KernelError::invalid(message));
                }
            }
        }
        Ok(())
    }

    /// Writes the times of a range of a heavy key to their array, and returns whether its
    /// rows lie in time order.
    ///
    /// # Safety
    /// No other task takes the range, and no one writes the rows.
    pub(super) unsafe fn read_times(&self, right: &Right, heavy: &Heavy, first: usize) -> bool {
        let spec = &*right.spec;
        let stride = spec.layout().stride();
        let times = self.result.arrays.times.ptr() as *mut i64;
        let count = RANGE_ROWS.min(heavy.key.rows - first);
        for at in first..first + count {
            // SAFETY: the row is one of the key, and has a position.
            unsafe {
                let time = spec.time_of(heavy.key.head + (at * stride) as u64);
                times.add(heavy.key.first + at).write(time);
            }
        }
        // SAFETY: as above.
        unsafe { is_ordered(spec, heavy.key.head, first, count) }
    }

    /// Takes a range of a heavy key into its sort, and its times out of their array, which
    /// takes them back in their order.
    ///
    /// # Safety
    /// No other task takes the range, and no other call uses the driver `number` of the
    /// sort.
    pub(super) unsafe fn push_range(
        &self,
        right: &Right,
        scratch: &mut Scratch,
        heavy: &Heavy,
        sort: &Sort,
        number: usize,
        first: usize,
    ) -> KernelResult<()> {
        let spec = &*right.spec;
        let stride = spec.layout().stride();
        let end = heavy.key.rows.min(first + RANGE_ROWS);
        let unordered = heavy.unordered.as_ref();
        let unordered = unordered.ok_or_else(|| KernelError::invalid("no copy of the times"))?;
        // SAFETY: the array has the times of the key, and the copy room for them. No one
        // writes the range before the next round.
        let times = unsafe {
            let times = (self.result.arrays.times.ptr() as *const i64).add(heavy.key.first + first);
            let copy = (unordered.ptr() as *mut i64).add(first);
            std::ptr::copy_nonoverlapping(times, copy, end - first);
            std::slice::from_raw_parts(copy, end - first)
        };
        let start = first;
        for first in (first..end).step_by(BATCH_ROWS) {
            let count = BATCH_ROWS.min(end - first);
            let tokens = room_for(count, &mut scratch.tokens)?;
            for (at, token) in tokens.iter_mut().enumerate() {
                let row = heavy.key.head + ((first + at) * stride) as u64;
                // SAFETY: the row is one of the key.
                *token = unsafe { spec.token_of(row) };
            }
            let times = times.get(first - start..).unwrap_or_default();
            let times = times.get(..count).unwrap_or_default();
            let columns = [dense(spec.time.1, times)];
            let ids = dense(SqlType::LONG, tokens);
            let input = Input {
                columns: &columns,
                batch_rows: count,
                from: 0,
                rows: count,
                ordinals: None,
                ids: Some(&ids),
                id_base: 0,
            };
            // SAFETY: forwarded to the caller; the columns last as long as the call.
            unsafe { sort.push(self.sort_keys()?, number, &input, Refs::Rows(first as u64)) }?;
        }
        Ok(())
    }

    /// Writes a range of a heavy key to the arrays, in the order that the sort found, and
    /// returns the values that failed.
    ///
    /// # Safety
    /// No other task takes the range, and the sort ended.
    pub(super) unsafe fn settle(
        &self,
        right: &Right,
        heavy: &Heavy,
        first: usize,
    ) -> KernelResult<AcVec<Failed>> {
        let spec = &*right.spec;
        let failed = &self.result.failed;
        let mut failed_dense = AcVec::new_in(failed.allocator().clone());
        let stride = spec.layout().stride();
        let count = RANGE_ROWS.min(heavy.key.rows - first);
        let position = heavy.key.first + first;
        let Some(unordered) = &heavy.unordered else {
            let row_of = |at: usize| heavy.key.head + ((first + at) * stride) as u64;
            // SAFETY: the rows are those of the key; the rest is the caller's.
            unsafe { self.fill_dense(spec, row_of, position, count) }?;
            note_failed(spec, failed, row_of, position, count, &mut failed_dense)?;
            return Ok(failed_dense);
        };
        // SAFETY: the order holds the place of each row, and both blocks a time for each.
        let (order, times) = unsafe {
            let order = std::slice::from_raw_parts(heavy.order.add(first), count);
            let times = (self.result.arrays.times.ptr() as *mut i64).add(position);
            (order, std::slice::from_raw_parts_mut(times, count))
        };
        for (time, &place) in times.iter_mut().zip(order) {
            // SAFETY: as above.
            *time = unsafe { (unordered.ptr() as *const i64).add(place as usize).read() };
        }
        let place_of = |at: usize| order.get(at).copied().unwrap_or(0) as usize;
        let row_of = |at: usize| heavy.key.head + (place_of(at) * stride) as u64;
        // SAFETY: as above.
        unsafe { self.fill_dense(spec, row_of, position, count) }?;
        note_failed(spec, failed, row_of, position, count, &mut failed_dense)?;
        Ok(failed_dense)
    }
}

/// Whether each of the `count` rows of a key from its row `first` on is after the one
/// before it, the first one included when there is one.
///
/// # Safety
/// `head` is that of a key with these rows, which no one writes.
unsafe fn is_ordered(spec: &RightSpec, head: u64, first: usize, count: usize) -> bool {
    let stride = spec.layout().stride();
    let place = |at: usize| {
        let row = head + (at * stride) as u64;
        // SAFETY: the row is one of the key.
        unsafe { (spec.time_of(row), spec.token_of(row)) }
    };
    let (from, end) = (first.max(1), first + count);
    let mut last = place(from - 1);
    let mut is_ordered = true;
    for at in from..end {
        let (time, token) = place(at);
        is_ordered &= (time > last.0) | ((time == last.0) & (token > last.1));
        last = (time, token);
    }
    is_ordered
}

/// Sorts the `count` rows of the key at `head`.
///
/// # Safety
/// As for [`Merge::order`].
unsafe fn sort_key(
    spec: &RightSpec,
    scratch: &mut Scratch,
    failed: &mut FailedCells,
    head: u64,
    count: usize,
) -> KernelResult<()> {
    let stride = spec.layout().stride();
    scratch.entries.clear();
    scratch.entries.reserve(count)?;
    for at in 0..count {
        let row = head + (at * stride) as u64;
        // SAFETY: the row is one of the key.
        let (time, token) = unsafe { (spec.time_of(row), spec.token_of(row)) };
        scratch
            .entries
            .push(TimeEntry { words: [time as u64 ^ SIGN, token], row: at as u64 })?;
    }
    // no two rows have the same token
    sort_run(
        &mut scratch.entries,
        &mut scratch.sort,
        true,
        KeyOrder::Unknown,
    );
    // SAFETY: the entries are a permutation of the rows of the key.
    unsafe { permute(spec, scratch, failed, head) }
}

/// Moves the rows from `head` on to the places that `scratch.entries` gives them: the
/// row `row` of the entry `at` goes to the place `at`.
///
/// # Safety
/// As for [`Merge::order`], and the entries are a permutation of as many
/// rows.
unsafe fn permute(
    spec: &RightSpec,
    scratch: &mut Scratch,
    failed: &mut FailedCells,
    head: u64,
) -> KernelResult<()> {
    let stride = spec.layout().stride();
    let count = scratch.entries.len();
    let words = count * stride / 8;
    if scratch.rows.len() < words {
        scratch.rows.resize(words, 0)?;
    }
    let from = scratch.rows.as_mut_ptr() as *mut u8;
    // SAFETY: the rows are `count * stride` bytes, and so is the room for them, which
    // is memory of its own; each entry has a place below `count`.
    unsafe {
        std::ptr::copy_nonoverlapping(head as *const u8, from, count * stride);
        for (at, entry) in scratch.entries.iter().enumerate() {
            let to = (head as usize + at * stride) as *mut u8;
            std::ptr::copy_nonoverlapping(from.add(entry.row as usize * stride), to, stride);
        }
    }
    if !failed.is_empty() {
        let mut places = AcVec::new_in(scratch.rows.allocator().clone());
        places.resize(count, 0u64)?;
        for (at, entry) in scratch.entries.iter().enumerate() {
            if let Some(place) = places.get_mut(entry.row as usize) {
                *place = head + (at * stride) as u64;
            }
        }
        let place = |row: u64| {
            let at = (row - head) as usize / stride;
            places.get(at).copied().unwrap_or(row)
        };
        failed.move_rows(head, head + (count * stride) as u64, place);
    }
    Ok(())
}

/// Moves the rows of the key at `head` to the front of the `count` rows from there on,
/// which have its word but may have other keys, and returns their number.
///
/// # Safety
/// As for [`Merge::order`].
#[cold]
unsafe fn gather_key(
    spec: &RightSpec,
    table: &ByKey,
    scratch: &mut Scratch,
    failed: &mut FailedCells,
    head: u64,
    count: usize,
) -> KernelResult<usize> {
    let stride = spec.layout().stride();
    scratch.entries.clear();
    for own in [true, false] {
        for at in 0..count {
            // SAFETY: the rows are those of the table.
            if unsafe { table.has_same_key(head, head + (at * stride) as u64) }? == own {
                scratch
                    .entries
                    .push(TimeEntry { words: [own as u64, 0], row: at as u64 })?;
            }
        }
    }
    let own = scratch.entries.partition_point(|entry| entry.words[0] == 1);
    if own < count {
        // SAFETY: the entries hold each row once.
        unsafe { permute(spec, scratch, failed, head) }?;
    }
    Ok(own)
}
