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

//! The entry points of a [`RowFetch`], bound through `java.lang.foreign` (see
//! [`crate::kernel::boundary`]).
//!
//! One thread at a time uses a fetch. It passes ids, and the columns that it read of them, which
//! stay as they are for the call, and for as long as [`Texts`] says.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::allocator::QdbAllocator;
use crate::kernel::boundary::{call, free_handle, live, live_mut, slice_at_mut};
use crate::kernel::error::KernelError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::held::{excess_of, make, size, values_at, Held, TablePagesDesc};
use crate::kernel::lists::Renew;
use crate::kernel::row_store::{RowBatch, RowFetch, Texts};

const CONTEXT: &str = "native row fetch";

/// Makes a fetch, whose batches have other columns if `is_appending`, and ids if `has_ids`, see
/// [`RowFetch::new`].
#[no_mangle]
pub extern "C" fn qdb_row_fetch_create(
    allocator: *const QdbAllocator,
    is_appending: i64,
    has_ids: i64,
    id_offset: i64,
) -> i64 {
    // SAFETY: Java passes the allocator of the execution, which outlives the fetch.
    let run = || unsafe {
        make(allocator, allocator, |_, allocator| {
            let id_offset = (has_ids != 0).then_some(id_offset as u64);
            Ok(RowFetch::new(is_appending != 0, id_offset, allocator))
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_row_fetch_destroy(fetch: *mut Held<RowFetch>) {
    // SAFETY: Java destroys a fetch once, after its last call.
    unsafe { free_handle(fetch) }
}

/// Forgets the last execution and frees lists while there are `excess` bytes to free, see
/// [`RowFetch::renew`].
#[no_mangle]
pub extern "C" fn qdb_row_fetch_renew(fetch: *mut Held<RowFetch>, excess: i64) -> i64 {
    // SAFETY: the thread owns the fetch, which no one reads any more.
    let run = || unsafe {
        let mut excess = excess_of(excess)?;
        live_mut(fetch, "fetch")?.value.renew(&mut excess);
        Ok(())
    };
    call(CONTEXT, run)
}

/// Adds `count` rows, see [`RowFetch::add`].
#[no_mangle]
pub extern "C" fn qdb_row_fetch_add(
    fetch: *mut Held<RowFetch>,
    ids: *const ColumnDesc,
    count: i64,
) -> i64 {
    // SAFETY: the thread owns the fetch and the ids.
    let run = || unsafe {
        let rows = size(count, "row count")?;
        live_mut(fetch, "fetch")?.value.add(live(ids, "ids")?, rows)
    };
    call(CONTEXT, run)
}

/// Finds the frames of the rows added, see [`RowFetch::begin`]. Java reads the
/// [`RowFetchDesc`](super::fetch::RowFetchDesc) at the handle then.
#[no_mangle]
pub extern "C" fn qdb_row_fetch_begin(fetch: *mut Held<RowFetch>) -> i64 {
    // SAFETY: the thread owns the fetch.
    let run = || unsafe { live_mut(fetch, "fetch")?.value.begin() };
    call(CONTEXT, run)
}

/// Writes the rows from the one at `place` on that lie before row `end` of its frame, as their
/// distances from row `start`, to `output`, which has room for `room` LONGs, or INTs with `is_int`.
/// Returns their number, see [`RowFetch::take`].
#[no_mangle]
pub extern "C" fn qdb_row_fetch_take(
    fetch: *const Held<RowFetch>,
    place: i64,
    start: i64,
    end: i64,
    output: *mut u8,
    room: i64,
    is_int: i64,
) -> i64 {
    // SAFETY: the thread owns the fetch and the output.
    let run = || unsafe {
        let (start, end) = (size(start, "row")? as u64, size(end, "row")? as u64);
        let room = size(room, "room")?;
        let rows = &live(fetch, "fetch")?.value;
        let rows = rows.take(size(place, "place")?, start, end)?;
        let count = rows.len();
        if count > room || is_int != 0 && end - start > 1 << 31 {
            return Err(KernelError::invalid(format!(
                "{count} rows of {start}..{end} do not fit in {room}"
            )));
        }
        if is_int != 0 {
            let output = slice_at_mut(output as *mut i32, count, "output")?;
            output
                .iter_mut()
                .zip(rows)
                .for_each(|(output, row)| *output = row as i32);
        } else {
            let output = slice_at_mut(output as *mut u64, count, "output")?;
            output
                .iter_mut()
                .zip(rows)
                .for_each(|(output, row)| *output = row);
        }
        Ok(count)
    };
    call(CONTEXT, run)
}

/// Writes the values of the `count` rows from the one at `place` on, which the columns at `columns`
/// have, to `batch`, see [`RowFetch::read`]. The texts of the columns stay for the whole batch if
/// `is_lasting`.
#[no_mangle]
pub extern "C" fn qdb_row_fetch_read(
    fetch: *mut Held<RowFetch>,
    place: i64,
    count: i64,
    columns: *const ColumnDesc,
    column_count: i64,
    is_lasting: i64,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns the fetch and the batch, and Java describes what it read.
    let run = || unsafe {
        let place = size(place, "place")?;
        let places = place..place.saturating_add(size(count, "row count")?);
        let columns = values_at(columns, column_count, "column")?;
        let texts = match is_lasting {
            0 => Texts::Now,
            _ => Texts::Batch,
        };
        let batch = &mut live_mut(batch, "batch")?.value;
        live_mut(fetch, "fetch")?
            .value
            .read(places, columns, texts, batch)
    };
    call(CONTEXT, run)
}

/// Writes the rows added, which `pages` have, to `batch`, see [`RowFetch::read_pages`].
#[no_mangle]
pub extern "C" fn qdb_row_fetch_read_pages(
    fetch: *mut Held<RowFetch>,
    pages: *const TablePagesDesc,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns the fetch and the batch, and the scan keeps the pages.
    let run = || unsafe {
        let (pages, columns) = live(pages, "pages")?.pages()?;
        // a negative column is one that no frame has
        let columns = columns
            .iter()
            .map(|column| (column.column as usize, SqlType::of(column.ty)));
        let batch = &mut live_mut(batch, "batch")?.value;
        live_mut(fetch, "fetch")?
            .value
            .read_pages(&pages, columns, batch)
    };
    call(CONTEXT, run)
}
