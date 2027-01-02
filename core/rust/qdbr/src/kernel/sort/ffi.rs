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

//! The entry points of the sort, which
//! `io.questdb.griffin.batch.kernel.NativeSort` binds through
//! `java.lang.foreign` (see [`crate::kernel::boundary`]). Its Javadoc is the
//! contract of every call. Its constants are those of [`flags`](super::keys::flags) and the
//! offsets of [`KeyDesc`](super::keys::KeyDesc) and [`Stretch`].

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::allocator::QdbAllocator;
use crate::kernel::boundary::{
    call, free_handle, into_handle, live, live_mut, non_negative, Handle,
};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::sort::keys::KEY_DESC_SIZE;
use crate::kernel::sort::streams::{Streams, Stretch};
use crate::kernel::sort::KernelError;
use std::mem::size_of;

const CONTEXT: &str = "sort";

impl Handle for Streams {
    fn allocator(&self) -> &QdbAllocator {
        Streams::allocator(self)
    }
}

#[no_mangle]
extern "C" fn qdb_sort_create_streams(
    allocator: *const QdbAllocator,
    ty: i32,
    count: i32,
    is_desc: i8,
) -> i64 {
    // SAFETY: Java passes a live allocator that outlives the merge.
    call(CONTEXT, || unsafe {
        live(allocator, "allocator").and_then(|allocator| {
            let count = non_negative(count as i64, "streams")? as usize;
            into_handle(Streams::new(allocator.clone(), ty, count, is_desc != 0)?)
        })
    })
}

#[no_mangle]
extern "C" fn qdb_sort_destroy_streams(streams: *mut Streams) {
    // SAFETY: Java passes a merge it created and no longer uses.
    unsafe { free_handle(streams) };
}

/// Returns the address of the first [`CellError`](crate::kernel::expr::errors::CellError)
/// of the timestamps, or 0.
#[no_mangle]
extern "C" fn qdb_sort_feed_stream(
    streams: *mut Streams,
    stream: i32,
    timestamps: *const ColumnDesc,
    rows: i32,
) -> i64 {
    // SAFETY: Java passes a live merge no other call uses, and a column that lasts for
    // the call.
    call(CONTEXT, || unsafe {
        live_mut(streams, "merge").and_then(|streams| {
            let stream = non_negative(stream as i64, "stream")? as usize;
            let rows = non_negative(rows as i64, "rows")? as usize;
            let error = streams.feed(stream, live(timestamps, "timestamps")?, rows)?;
            Ok(error.map_or(std::ptr::null(), std::ptr::from_ref))
        })
    })
}

/// Returns the address of the [`Step`](super::streams::Step).
#[no_mangle]
extern "C" fn qdb_sort_step_streams(streams: *mut Streams, max_rows: i32) -> i64 {
    // SAFETY: Java passes a live merge no other call uses.
    call(CONTEXT, || unsafe {
        live_mut(streams, "merge").and_then(|streams| {
            let max_rows = non_negative(max_rows as i64, "rows")? as usize;
            streams.step(max_rows).map(std::ptr::from_ref)
        })
    })
}

/// Skips up to `max_rows` merged rows without copying payload columns, writing updated per-stream
/// row positions into `positions` (`stream_count` `i32`s) and returning the number of rows skipped.
#[no_mangle]
extern "C" fn qdb_sort_skip_streams(
    streams: *mut Streams,
    max_rows: i32,
    positions: *mut i32,
    stream_count: i32,
) -> i64 {
    // SAFETY: Java passes a live merge and writable `positions` buffer of `stream_count` ints.
    call(CONTEXT, || unsafe {
        live_mut(streams, "merge").and_then(|streams| {
            let max_rows = non_negative(max_rows as i64, "rows")? as usize;
            let count = non_negative(stream_count as i64, "streams")? as usize;
            let out = if count == 0 {
                &mut [][..]
            } else {
                std::slice::from_raw_parts_mut(live_mut(positions, "positions")?, count)
            };
            Ok(streams.skip(max_rows, out)? as i64)
        })
    })
}

/// Gathers a fixed-width column of type `ty` into `dst` following the order of the last step.
#[no_mangle]
extern "C" fn qdb_sort_gather_fixed(
    streams: *const Streams,
    descs: *const ColumnDesc,
    stream_count: i32,
    ty: i32,
    dst: *mut u8,
) -> i64 {
    // SAFETY: Java passes live streams, `stream_count` descriptors, and a destination buffer sized
    // for the last step's rows.
    call(CONTEXT, || unsafe {
        live(streams, "merge").and_then(|streams| {
            let count = non_negative(stream_count as i64, "streams")? as usize;
            let slice = if count == 0 {
                &[][..]
            } else {
                std::slice::from_raw_parts(live(descs, "descs")?, count)
            };
            streams.gather_fixed(slice, ty, dst)?;
            Ok(0i64)
        })
    })
}

/// Returns the data byte length required to gather a variable-width column for the last step.
#[no_mangle]
extern "C" fn qdb_sort_var_size(
    streams: *const Streams,
    descs: *const ColumnDesc,
    stream_count: i32,
    var_kind: i32,
) -> i64 {
    // SAFETY: Java passes live streams and `stream_count` descriptors for the last step.
    call(CONTEXT, || unsafe {
        live(streams, "merge").and_then(|streams| {
            let count = non_negative(stream_count as i64, "streams")? as usize;
            let slice = if count == 0 {
                &[][..]
            } else {
                std::slice::from_raw_parts(live(descs, "descs")?, count)
            };
            let size = streams.var_data_size(slice, var_kind)?;
            i64::try_from(size).map_err(|_| {
                KernelError::invalid(format!("variable gather size {size} exceeds i64"))
            })
        })
    })
}

/// Gathers a variable-width column (`VARCHAR`, `STRING`, or `BINARY`) into `dst_aux`/`dst_data`
/// following the order of the last step.
#[no_mangle]
extern "C" fn qdb_sort_gather_var(
    streams: *const Streams,
    descs: *const ColumnDesc,
    stream_count: i32,
    var_kind: i32,
    dst_aux: *mut u8,
    dst_data: *mut u8,
    dst_data_base_off: i64,
) -> i64 {
    // SAFETY: Java passes live streams, `stream_count` descriptors, and pre-sized destination
    // aux/data buffers for the last step.
    call(CONTEXT, || unsafe {
        live(streams, "merge").and_then(|streams| {
            let count = non_negative(stream_count as i64, "streams")? as usize;
            let base_off = non_negative(dst_data_base_off, "dst_data_base_off")? as u64;
            let slice = if count == 0 {
                &[][..]
            } else {
                std::slice::from_raw_parts(live(descs, "descs")?, count)
            };
            streams.gather_var(slice, var_kind, dst_aux, dst_data, base_off)?;
            Ok(0i64)
        })
    })
}

#[no_mangle]
extern "C" fn qdb_sort_key_desc_size() -> i64 {
    KEY_DESC_SIZE as i64
}

#[no_mangle]
extern "C" fn qdb_sort_stretch_size() -> i64 {
    size_of::<Stretch>() as i64
}
