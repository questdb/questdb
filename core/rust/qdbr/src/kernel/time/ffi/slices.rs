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

//! The slices of a table that a driver of a WINDOW or a SPLICE JOIN reads, which belong to it.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use super::{destroys, output_at, renews, OpenFrameDesc, CONTEXT};
use crate::allocator::QdbAllocator;
use crate::kernel::boundary::{call, live, live_mut, non_negative, read};
use crate::kernel::held::{make, Held};
#[cfg(doc)]
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::time::table::frames::Table;
use crate::kernel::time::table::slices::Slices;

// Standalone `Held<Slices>` handles are also passed to functions taking `*mut Slices`.
const _: () = assert!(std::mem::offset_of!(Held<Slices>, value) == 0);

destroys! {
    qdb_time_destroy_slices: Held<Slices>,
}

renews! {
    qdb_time_renew_slices: Slices,
}

/// Creates a standalone [`Slices`] driver reading the timestamp column `time`.
#[no_mangle]
pub extern "C" fn qdb_time_create_slices(time: i32, allocator: *const QdbAllocator) -> i64 {
    let run = || {
        let time = non_negative(time as i64, "time column")? as u32;
        // SAFETY: Java passes a live allocator that outlives the slices handle.
        unsafe {
            make(allocator, allocator, |_, alloc| {
                Ok(Slices::new(time, alloc))
            })
        }
    };
    call(CONTEXT, run)
}

/// Begins an ascending range slice `(from_exclusive, to_inclusive]`, optionally including leading
/// NULL (`i64::MIN`) timestamps when `include_nulls` is non-zero.
#[no_mangle]
pub extern "C" fn qdb_time_slices_begin_range(
    slices: *mut Slices,
    from_exclusive: i64,
    to_inclusive: i64,
    include_nulls: i32,
) -> i64 {
    let run = || {
        // SAFETY: the thread owns the driver of the slices.
        let slices = unsafe { live_mut(slices, "slices") }?;
        slices.begin_range_asc(from_exclusive, to_inclusive, include_nulls != 0)
    };
    call(CONTEXT, run)
}

/// Begins a descending range slice `(from_exclusive, to_inclusive]`, optionally including trailing
/// NULL (`i64::MIN`) timestamps when `include_nulls` is non-zero.
#[no_mangle]
pub extern "C" fn qdb_time_slices_begin_range_desc(
    slices: *mut Slices,
    from_exclusive: i64,
    to_inclusive: i64,
    include_nulls: i32,
) -> i64 {
    let run = || {
        // SAFETY: the thread owns the driver of the slices.
        let slices = unsafe { live_mut(slices, "slices") }?;
        slices.begin_range_desc(from_exclusive, to_inclusive, include_nulls != 0)
    };
    call(CONTEXT, run)
}

/// Goes on to read the slice, see [`Slices::next`], and returns the [`Progress`].
#[no_mangle]
pub extern "C" fn qdb_time_next_slice(
    slices: *mut Slices,
    table: *const Held<Table>,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns the driver of the slices and the output, and the open frame is
    // still there.
    let run = || unsafe {
        let slices = live_mut(slices, "slices")?;
        let table = &live(table, "table")?.value;
        Ok(slices.next(table, output_at(batch)?)?.code())
    };
    call(CONTEXT, run)
}

/// The number of the frame that the slice needs.
#[no_mangle]
pub extern "C" fn qdb_time_slice_frame(slices: *const Slices) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver of the slices, here and below.
        let slices = unsafe { live(slices, "slices") };
        slices.map(|slices| slices.wanted())
    })
}

/// Opens the frame that the slice needs, which has `rows` rows.
#[no_mangle]
pub extern "C" fn qdb_time_open_slice_frame(
    slices: *mut Slices,
    table: *const Held<Table>,
    frame: *const OpenFrameDesc,
) -> i64 {
    // SAFETY: the frame stays until the slice needs another one or Java closes it.
    let run = || unsafe {
        let frame = live(frame, "frame")?.rows()?;
        live_mut(slices, "slices")?.open_frame(&live(table, "table")?.value, frame)
    };
    call(CONTEXT, run)
}

/// Closes the open frame, see [`Slices::close_frame`].
#[no_mangle]
pub extern "C" fn qdb_time_close_slice_frame(slices: *mut Slices) -> i64 {
    read(CONTEXT, || {
        // SAFETY: see `qdb_time_slice_frame`.
        let slices = unsafe { live_mut(slices, "slices") };
        slices.map(|slices| slices.close_frame())
    })
}
