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

#[no_mangle]
extern "C" fn qdb_sort_key_desc_size() -> i64 {
    KEY_DESC_SIZE as i64
}

#[no_mangle]
extern "C" fn qdb_sort_stretch_size() -> i64 {
    size_of::<Stretch>() as i64
}
