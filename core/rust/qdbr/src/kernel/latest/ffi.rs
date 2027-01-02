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

//! The entry points of LATEST ON, bound through `java.lang.foreign` (see
//! [`crate::kernel::boundary`]).
//!
//! Every address is an `i64` in Java. The calls and what may run at once are those of
//! [`crate::kernel::latest`]; what Rust relies on beyond it:
//!
//! - *Specifications.* One per plan. What is made from one may outlive it.
//! - *Executions, drivers and readers.* Java destroys an execution after the last call of any
//!   driver or reader that uses it.
//! - *Input.* The columns of a batch and its ids stay for the call.
//! - *Output.* A reader writes rows to a
//!   [`RowBatch`](crate::kernel::row_store::RowBatch), which no other thread uses during the
//!   call. It stays valid until a call writes it again, for as long as the execution is there.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::allocator::{CountedCall, QdbAllocator};
use crate::kernel::bitmap_index::BitmapIndex;
use crate::kernel::boundary::{
    assert_layout, call, free_handle, live, live_mut, non_negative, read, slice_at_mut,
};
use crate::kernel::error::KernelError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::held::{
    excess_of, make, shared, size, typed, values_at, Held, Shared, TypedColumn,
};
use crate::kernel::latest::index::NOT_FOUND;
use crate::kernel::latest::{
    IndexRead, Input, Keys, Latest, LatestDriver, LatestReader, LatestSpec, Listed, Newness, Order,
    Rank,
};
use crate::kernel::lists::Renew;
#[cfg(doc)]
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::AtomicU32;
use std::sync::Arc;

const CONTEXT: &str = "native LATEST ON";

/// The columns of a LATEST ON, as Java writes them.
#[repr(C)]
pub struct SpecDesc {
    pub keys: *const TypedColumn,
    pub key_count: i64,
    pub kept: *const TypedColumn,
    pub kept_count: i64,
    /// The column of [`Newness::Time`].
    pub time: TypedColumn,
    /// The place of the [`Newness`] among its kinds.
    pub newness: i32,
    /// That of the [`Order`].
    pub order: i32,
    /// Whether the ids of the rows are their ranks, and whether the output has them.
    pub is_rank_id: i32,
    pub has_ids: i32,
    /// See [`Rank::Id`].
    pub flip: u64,
}

// NativeLatestOn.java writes or reads it at these places.
assert_layout!(
    SpecDesc,
    64,
    keys = 0,
    key_count = 8,
    kept = 16,
    kept_count = 24,
    time = 32,
    newness = 40,
    order = 44,
    is_rank_id = 48,
    has_ids = 52,
    flip = 56
);

/// See [`Keys`].
#[repr(C)]
pub struct KeysDesc {
    /// The number of symbols of each column.
    pub symbols: *const u32,
    pub column_count: i64,
    pub count: i64,
    /// Null without a list.
    pub listed: *const i32,
    pub listed_count: i64,
    pub is_excluded: i64,
}

// NativeLatestOn.java writes or reads it at these places.
assert_layout!(
    KeysDesc,
    48,
    symbols = 0,
    column_count = 8,
    count = 16,
    listed = 24,
    listed_count = 32,
    is_excluded = 40
);

/// A batch of rows.
#[repr(C)]
pub struct InputDesc {
    pub columns: *const ColumnDesc,
    pub column_count: i64,
    pub rows: i64,
    pub first_token: i64,
    /// See [`Input::ids`], or null.
    pub ids: *const ColumnDesc,
}

// NativeLatestOn.java writes or reads it at these places.
assert_layout!(
    InputDesc,
    40,
    columns = 0,
    column_count = 8,
    rows = 16,
    first_token = 24,
    ids = 32
);

/// The newest rows of some keys by a bitmap index, see [`IndexRead`].
#[repr(C)]
pub struct IndexDesc {
    pub index: BitmapIndex,
    /// The rows of the frame, as rows of the partition.
    pub first_row: i64,
    pub end_row: i64,
    pub keys: *const i32,
    /// Threads share it, and no one writes it in another way during the call.
    pub found: *const AtomicU32,
    pub key_count: i64,
    pub frame: i64,
    /// Where the rows go: room for one of each key.
    pub rows: *mut i32,
    /// What the read did.
    pub read_keys: i64,
    pub read_rows: i64,
    pub new_keys: i64,
}

// NativeLatestOn.java writes or reads it at these places.
assert_layout!(
    IndexDesc,
    128,
    index = 0,
    first_row = 48,
    end_row = 56,
    keys = 64,
    found = 72,
    key_count = 80,
    frame = 88,
    rows = 96,
    read_keys = 104,
    read_rows = 112,
    new_keys = 120
);

/// See [`LatestSpec::new`].
#[no_mangle]
pub extern "C" fn qdb_latest_create_spec(
    desc: *const SpecDesc,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: Java passes a live allocator, which outlives the plan, and describes the columns
    // for the call.
    let run = || unsafe {
        make(desc, allocator, |desc, allocator| {
            let keys = typed(values_at(desc.keys, desc.key_count, "key")?, allocator)?;
            let kept = typed(values_at(desc.kept, desc.kept_count, "column")?, allocator)?;
            let newness = match desc.newness {
                0 => Newness::Time(
                    non_negative(desc.time.column as i64, "column")? as u32,
                    SqlType::of(desc.time.ty),
                ),
                1 => Newness::Last,
                2 => Newness::First,
                other => return Err(KernelError::invalid(format!("no newness {other}"))),
            };
            let order = match desc.order {
                0 => Order::Rows,
                1 => Order::Keys,
                2 => Order::Listed,
                other => return Err(KernelError::invalid(format!("no order {other}"))),
            };
            let rank = match desc.is_rank_id != 0 {
                true => Rank::Id { flip: desc.flip },
                false => Rank::Token,
            };
            let has_ids = desc.has_ids != 0;
            shared(
                LatestSpec::new(&keys, newness, rank, kept, has_ids, order, allocator)?,
                allocator,
            )
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_latest_destroy_spec(spec: *mut Shared<LatestSpec>) {
    // SAFETY: Java destroys an object once, after its last call, here and in all others.
    unsafe { free_handle(spec) }
}

/// With `keys` see [`Latest::of_symbols`], or without [`Latest::new`]. `drivers` is the most
/// drivers that the execution has.
#[no_mangle]
pub extern "C" fn qdb_latest_create(
    spec: *const Shared<LatestSpec>,
    allocator: *const QdbAllocator,
    keys: *const KeysDesc,
    drivers: i32,
) -> i64 {
    // SAFETY: Java passes a live specification and the allocator of the execution, which
    // outlives it, here and in all calls that create an object, and describes the keys for the
    // call.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            let spec = Arc::clone(&spec.value);
            if keys.is_null() {
                let drivers = non_negative(drivers as i64, "driver count")? as usize;
                return Latest::new(spec, drivers, allocator);
            }
            let desc = live(keys, "keys")?;
            let listed = match desc.listed.is_null() {
                true => None,
                false => Some(Listed {
                    symbols: values_at(desc.listed, desc.listed_count, "listed key")?,
                    is_excluded: desc.is_excluded != 0,
                }),
            };
            let keys = Keys {
                symbols: values_at(desc.symbols, desc.column_count, "key")?,
                count: non_negative(desc.count, "key count")?,
                listed,
            };
            Latest::of_symbols(spec, &keys, allocator)
        })
    };
    call(CONTEXT, run)
}

/// Reopens a kept LATEST ON execution for another run, reusing its buffers.
#[no_mangle]
pub extern "C" fn qdb_latest_reopen(
    latest: *mut Held<Latest>,
    spec: *const Shared<LatestSpec>,
    keys: *const KeysDesc,
    drivers: i32,
) -> i64 {
    // SAFETY: Java passes a live kept execution that no other thread uses, a live spec, and
    // describes the keys for the call.
    let run = || unsafe {
        let latest = &mut live_mut(latest, "execution")?.value;
        let spec = Arc::clone(&live(spec, "specification")?.value);
        if keys.is_null() {
            let drivers = non_negative(drivers as i64, "driver count")? as usize;
            return latest.reopen(spec, None, drivers);
        }
        let desc = live(keys, "keys")?;
        let listed = match desc.listed.is_null() {
            true => None,
            false => Some(Listed {
                symbols: values_at(desc.listed, desc.listed_count, "listed key")?,
                is_excluded: desc.is_excluded != 0,
            }),
        };
        let keys = Keys {
            symbols: values_at(desc.symbols, desc.column_count, "key")?,
            count: non_negative(desc.count, "key count")?,
            listed,
        };
        latest.reopen(spec, Some(&keys), 1)
    };
    call(CONTEXT, run)
}

/// Gives a kept driver's rows back and clears a kept LATEST ON at execution release.
#[no_mangle]
pub extern "C" fn qdb_latest_recycle(latest: *mut Held<Latest>, driver: *mut Held<LatestDriver>) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let _counted = CountedCall::begin();
        // SAFETY: Java passes live objects that no one else uses, or null for no driver.
        unsafe {
            if let Some(latest) = latest.as_mut() {
                let driver = driver.as_mut().map(|driver| &mut driver.value);
                latest.value.recycle(driver);
            }
        }
    }));
}

/// Ends the execution of a kept LATEST ON, freeing `excess` bytes, see [`Renew`].
#[no_mangle]
pub extern "C" fn qdb_latest_renew(latest: *mut Held<Latest>, excess: i64) -> i64 {
    // SAFETY: no one uses the execution after it ended.
    let run = || unsafe {
        let latest = &mut live_mut(latest, "execution")?.value;
        latest.renew(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

/// `driver`: one that stays for the next execution, and gets the memory of its rows back, or null.
#[no_mangle]
pub extern "C" fn qdb_latest_destroy(latest: *mut Held<Latest>, driver: *mut Held<LatestDriver>) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let _counted = CountedCall::begin();
        // SAFETY: Java passes live objects that no one else uses, or null for no driver.
        unsafe {
            if let (Some(latest), Some(driver)) = (latest.as_mut(), driver.as_mut()) {
                driver.value.recycle(&mut latest.value);
            }
        }
    }));
    // SAFETY: Java destroys `latest` once and no other call uses it.
    unsafe { free_handle(latest) };
}

#[no_mangle]
pub extern "C" fn qdb_latest_create_driver(allocator: *const QdbAllocator) -> i64 {
    // SAFETY: Java passes a live allocator, which outlives the driver.
    let run = || unsafe {
        make(allocator, allocator, |_, allocator| {
            Ok(LatestDriver::new(allocator))
        })
    };
    call(CONTEXT, run)
}

/// Ends the execution of a driver, which is to free `excess` bytes, see [`Renew`].
#[no_mangle]
pub extern "C" fn qdb_latest_renew_driver(driver: *mut Held<LatestDriver>, excess: i64) -> i64 {
    // SAFETY: no one uses the driver of an execution that ended.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        driver.renew(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_latest_destroy_driver(driver: *mut Held<LatestDriver>) {
    // SAFETY: see `qdb_latest_destroy_spec`.
    unsafe { free_handle(driver) }
}

/// Takes the rows of a batch and returns the [`Progress`], see [`LatestDriver::push`]; for
/// [`Progress::Failed`] see [`qdb_latest_failure`].
#[no_mangle]
pub extern "C" fn qdb_latest_push(
    latest: *const Held<Latest>,
    driver: *mut Held<LatestDriver>,
    input: *const InputDesc,
) -> i64 {
    // SAFETY: the thread owns the driver, and Java describes its batch.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        let desc = live(input, "input")?;
        let ids = match desc.ids.is_null() {
            true => None,
            false => Some(live(desc.ids, "ids")?),
        };
        let input = Input {
            columns: values_at(desc.columns, desc.column_count, "column")?,
            rows: size(desc.rows, "row count")?,
            first_token: non_negative(desc.first_token, "first token")?,
            ids,
        };
        let progress = driver.push(&live(latest, "execution")?.value, &input)?;
        Ok(progress.code())
    };
    call(CONTEXT, run)
}

/// The address of the [`CellError`](crate::kernel::expr::errors::CellError) of the cell that
/// failed in the last push, or 0.
#[no_mangle]
pub extern "C" fn qdb_latest_failure(driver: *const Held<LatestDriver>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let result = unsafe { live(driver, "driver") };
        let address = |driver: &Held<LatestDriver>| {
            let failure = driver.value.failure();
            failure.map_or(std::ptr::null(), |error| error as *const _)
        };
        result.map(address)
    })
}

/// The ordinal of the first morsel that can end, see [`LatestDriver::end`].
#[no_mangle]
pub extern "C" fn qdb_latest_end(driver: *const Held<LatestDriver>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let result = unsafe { live(driver, "driver") };
        result.map(|driver| driver.value.end() as i64)
    })
}

/// Ends the input of a driver.
#[no_mangle]
pub extern "C" fn qdb_latest_finish(driver: *mut Held<LatestDriver>) -> i64 {
    call(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let result = unsafe { live_mut(driver, "driver") };
        result.map(|driver| driver.value.finish()).map(|()| 0i64)
    })
}

/// Plans the next round of the merge, once every driver finished and every task of the last
/// round ended, and returns its number of tasks, or 0 when the output is ready.
#[no_mangle]
pub extern "C" fn qdb_latest_next_round(latest: *const Held<Latest>) -> i64 {
    // SAFETY: Java passes a live execution.
    let run = || unsafe { live(latest, "execution") }.and_then(|it| it.value.next_round());
    call(CONTEXT, run)
}

/// Runs a task of the round to its end, with the memory of a driver that no other thread uses.
/// The tasks of a round run in any order, each once.
#[no_mangle]
pub extern "C" fn qdb_latest_merge(
    latest: *const Held<Latest>,
    driver: *mut Held<LatestDriver>,
    task: i64,
) -> i64 {
    // SAFETY: the thread owns the driver.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        let latest = &live(latest, "execution")?.value;
        latest.merge(driver, size(task, "task")?)
    };
    call(CONTEXT, run)
}

/// The number of parts of the output, once it is ready.
#[no_mangle]
pub extern "C" fn qdb_latest_parts(latest: *const Held<Latest>) -> i64 {
    // SAFETY: Java passes a live execution.
    let run = || unsafe { live(latest, "execution") }.and_then(|it| it.value.parts());
    call(CONTEXT, run)
}

/// Reads the newest rows of keys from a bitmap index, see [`IndexRead::run`], and writes what
/// it did to `desc`.
#[no_mangle]
pub extern "C" fn qdb_latest_read_index(desc: *mut IndexDesc) -> i64 {
    // SAFETY: Java describes the files that its reader mapped, and arrays of `key_count`
    // values, of which no one else uses `rows`.
    let run = || unsafe {
        let desc = live_mut(desc, "index")?;
        desc.index.validate()?;
        let keys = values_at(desc.keys, desc.key_count, "key")?;
        if !keys.is_empty() && desc.rows.is_null() {
            return Err(KernelError::invalid("no room for the rows"));
        }
        let rows = slice_at_mut(desc.rows, keys.len(), "rows")?;
        if desc.frame < 0 || desc.frame >= NOT_FOUND as i64 {
            return Err(KernelError::invalid(format!(
                "frame out of range [frame={}]",
                desc.frame
            )));
        }
        let first_row = non_negative(desc.first_row, "row")?;
        let end_row = non_negative(desc.end_row, "row")?;
        if first_row > end_row {
            return Err(KernelError::invalid("row range start exceeds end"));
        }
        let read = IndexRead {
            index: desc.index,
            keys,
            found: values_at(desc.found, desc.key_count, "key")?,
            frame: desc.frame as u32,
            rows: first_row..end_row,
        }
        .run(rows)?;
        desc.read_keys = read.keys as i64;
        desc.read_rows = read.rows as i64;
        desc.new_keys = read.new_keys as i64;
        Ok(0i64)
    };
    call(CONTEXT, run)
}

/// The output of a reader names no dictionaries: Java has its own tables for the keys of a
/// SYMBOL.
#[no_mangle]
pub extern "C" fn qdb_latest_create_reader(allocator: *const QdbAllocator) -> i64 {
    // SAFETY: see `qdb_latest_create_driver`.
    let run = || unsafe {
        make(allocator, allocator, |_, allocator| {
            LatestReader::new(&[], allocator)
        })
    };
    call(CONTEXT, run)
}

/// Ends the execution of a reader, as [`qdb_latest_renew_driver`] does for a driver.
#[no_mangle]
pub extern "C" fn qdb_latest_renew_reader(reader: *mut Held<LatestReader>, excess: i64) -> i64 {
    // SAFETY: no one uses the reader of an execution that ended.
    let run = || unsafe {
        let reader = &mut live_mut(reader, "reader")?.value;
        reader.renew(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_latest_destroy_reader(reader: *mut Held<LatestReader>) {
    // SAFETY: see `qdb_latest_destroy_spec`.
    unsafe { free_handle(reader) }
}

/// Starts to read a part of the output.
#[no_mangle]
pub extern "C" fn qdb_latest_reader_begin(
    reader: *mut Held<LatestReader>,
    latest: *const Held<Latest>,
    part: i64,
) -> i64 {
    // SAFETY: the thread owns the reader.
    let run = || unsafe {
        let reader = &mut live_mut(reader, "reader")?.value;
        reader.begin(&live(latest, "execution")?.value, size(part, "part")?)
    };
    call(CONTEXT, run)
}

/// Writes the next rows of the part, at most `max_rows`, to `batch`, and returns the
/// [`Progress`].
#[no_mangle]
pub extern "C" fn qdb_latest_reader_next(
    reader: *mut Held<LatestReader>,
    latest: *const Held<Latest>,
    max_rows: i64,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns the reader and the batch.
    let run = || unsafe {
        let reader = &mut live_mut(reader, "reader")?.value;
        let batch = &mut live_mut(batch, "batch")?.value;
        let latest = &live(latest, "execution")?.value;
        let progress = reader.next(latest, size(max_rows, "row count")?, batch)?;
        Ok(progress.code())
    };
    call(CONTEXT, run)
}
