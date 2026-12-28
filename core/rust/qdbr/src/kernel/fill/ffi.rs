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

//! The entry points of FILL, bound through `java.lang.foreign` (see
//! [`crate::kernel::boundary`]).
//!
//! Every address is an `i64` in Java. The calls and what may run at once are those of
//! [`crate::kernel::fill`]; what Rust relies on beyond it:
//!
//! - *Specifications.* One per plan. What is made from one may outlive it. The
//!   descriptions that make one, or lay a grid, are read during the call alone.
//! - *Fillings, streams, drivers and readers.* One filling, or one stream, per execution,
//!   from its allocator. Java destroys a filling after the last call of any driver or reader
//!   that uses it.
//! - *Input.* The columns of a batch stay for the call. Those that a stream
//!   passes on stay for as long as someone reads the output.
//! - *Output.* A call that returns rows writes them to a
//!   [`RowBatch`](crate::kernel::row_store::RowBatch), which no other thread uses during the
//!   call. It stays valid until a call writes it again, for as long as the filling or the
//!   stream is there.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::allocator::{CountedCall, QdbAllocator};
use crate::kernel::boundary::{
    assert_layout, call, free_handle, live, live_mut, non_negative, read,
};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::fill::{Fill, FillDriver, FillReader, FillSpec, FillStream, Filling};
use crate::kernel::held::{excess_of, list_of, make, shared, size, values_at, Held, Shared};
use crate::kernel::lists::Renew;
#[cfg(doc)]
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::sample_by::ffi::{grid_of, GridDesc};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

const CONTEXT: &str = "native FILL";

/// A column of the input, and what fills it, as Java writes it.
#[repr(C)]
#[derive(Copy, Clone)]
pub struct FillDesc {
    pub ty: i32,
    /// The place of the [`Fill`] among its kinds.
    pub fill: i32,
    /// The column whose value a [`Fill::Previous`] repeats.
    pub source: i32,
}

// NativeFills.java writes or reads it at these places.
assert_layout!(FillDesc, 12, ty = 0, fill = 4, source = 8);

/// A batch of rows of data.
#[repr(C)]
pub struct InputDesc {
    pub columns: *const ColumnDesc,
    pub column_count: i64,
    pub rows: i64,
    /// The order token of the first row, from which those of the others count up.
    pub first_token: i64,
}

// NativeFills.java writes or reads it at these places.
assert_layout!(
    InputDesc,
    32,
    columns = 0,
    column_count = 8,
    rows = 16,
    first_token = 24
);

fn fill_of(desc: &FillDesc) -> KernelResult<(SqlType, Fill)> {
    let fill = match desc.fill {
        0 => Fill::Bucket,
        1 => Fill::Key,
        2 => Fill::Constant,
        3 => Fill::Previous(non_negative(desc.source as i64, "column")? as u32),
        4 => Fill::Linear,
        5 => Fill::Way,
        6 => Fill::Null,
        other => return Err(KernelError::invalid(format!("no fill {other}"))),
    };
    Ok((SqlType::of(desc.ty), fill))
}

/// The columns, the number of rows and the first token of a batch.
///
/// # Safety
/// `desc` is null or a description whose addresses hold what their counts say.
unsafe fn input_of<'a>(desc: *const InputDesc) -> KernelResult<(&'a [ColumnDesc], usize, u64)> {
    // SAFETY: forwarded to the caller, in this block.
    unsafe {
        let desc = live(desc, "input")?;
        let columns = values_at(desc.columns, desc.column_count, "column")?;
        Ok((
            columns,
            size(desc.rows, "row count")?,
            desc.first_token as u64,
        ))
    }
}

/// The address of an error, or 0.
fn failure_of(failure: Option<&CellError>) -> *const CellError {
    failure.map_or(std::ptr::null(), |error| error)
}

/// `is_data_first`, see [`FillSpec::new`].
#[no_mangle]
pub extern "C" fn qdb_fill_create_spec(
    columns: *const FillDesc,
    column_count: i32,
    is_data_first: i32,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: Java passes a live allocator, which outlives the plan, and as many
    // descriptions as it says.
    let run = || unsafe {
        make(allocator, allocator, |_, allocator| {
            let columns = values_at(columns, column_count as i64, "column")?;
            let columns = list_of(columns.iter().map(fill_of), allocator)?;
            shared(
                FillSpec::new(&columns, is_data_first != 0, allocator)?,
                allocator,
            )
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_fill_destroy_spec(spec: *mut Shared<FillSpec>) {
    // SAFETY: Java destroys an object once, after its last call, here and in all others.
    unsafe { free_handle(spec) }
}

// ---- the FILL with keys ----

/// See [`Filling::new`].
#[no_mangle]
pub extern "C" fn qdb_fill_create(
    spec: *const Shared<FillSpec>,
    allocator: *const QdbAllocator,
    constants: *const ColumnDesc,
    column_count: i32,
    drivers: i32,
) -> i64 {
    // SAFETY: Java passes a live specification and the allocator of the execution, which
    // outlives it, here and in all calls that create an object, and describes a row of
    // constants.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            let constants = values_at(constants, column_count as i64, "column")?;
            let drivers = non_negative(drivers as i64, "driver count")? as usize;
            Filling::new(Arc::clone(&spec.value), constants, drivers, allocator)
        })
    };
    call(CONTEXT, run)
}

/// Reopens a kept filling for a new execution.
#[no_mangle]
pub extern "C" fn qdb_fill_reopen(
    filling: *mut Held<Filling>,
    constants: *const ColumnDesc,
    column_count: i32,
    drivers: i32,
) -> i64 {
    // SAFETY: Java passes a live kept filling that no other thread uses, and describes a row of
    // constants for the call.
    let run = || unsafe {
        let filling = &mut live_mut(filling, "filling")?.value;
        let constants = values_at(constants, column_count as i64, "column")?;
        let drivers = non_negative(drivers as i64, "driver count")? as usize;
        filling.reopen(constants, drivers)
    };
    call(CONTEXT, run)
}

/// Gives a kept driver's keys and rows back and clears a kept filling at execution release.
#[no_mangle]
pub extern "C" fn qdb_fill_recycle(filling: *mut Held<Filling>, driver: *mut Held<FillDriver>) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let _counted = CountedCall::begin();
        // SAFETY: Java passes live objects that no one else uses, or null for no driver.
        unsafe {
            if let Some(filling) = filling.as_mut() {
                let driver = driver.as_mut().map(|driver| &mut driver.value);
                filling.value.recycle(driver);
            }
        }
    }));
}

/// Ends the execution of a kept filling, freeing `excess` bytes, see [`Renew`].
#[no_mangle]
pub extern "C" fn qdb_fill_renew(filling: *mut Held<Filling>, excess: i64) -> i64 {
    // SAFETY: no one uses the filling of an execution that ended.
    let run = || unsafe {
        let filling = &mut live_mut(filling, "filling")?.value;
        filling.renew(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

/// `driver`: one that stays for the next execution and gets the memory of its keys and rows back,
/// or null.
#[no_mangle]
pub extern "C" fn qdb_fill_destroy(filling: *mut Held<Filling>, driver: *mut Held<FillDriver>) {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let _counted = CountedCall::begin();
        // SAFETY: Java passes live objects that no one else uses, or null for no driver.
        unsafe {
            if let (Some(filling), Some(driver)) = (filling.as_mut(), driver.as_mut()) {
                driver.value.recycle(&mut filling.value);
            }
        }
    }));
    // SAFETY: Java destroys `filling` once and no other call uses it.
    unsafe { free_handle(filling) };
}

#[no_mangle]
pub extern "C" fn qdb_fill_create_driver(
    spec: *const Shared<FillSpec>,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: see `qdb_fill_create`.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            FillDriver::new(Arc::clone(&spec.value), allocator)
        })
    };
    call(CONTEXT, run)
}

/// Ends the execution of a driver, which is to free `excess` bytes, see [`Renew`].
#[no_mangle]
pub extern "C" fn qdb_fill_renew_driver(driver: *mut Held<FillDriver>, excess: i64) -> i64 {
    // SAFETY: no one uses the driver of an execution that ended.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        driver.renew(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_fill_destroy_driver(driver: *mut Held<FillDriver>) {
    // SAFETY: see `qdb_fill_destroy_spec`.
    unsafe { free_handle(driver) }
}

/// Keeps the rows of a batch and returns the [`Progress`]: [`Progress::NeedsInput`], or
/// [`Progress::Failed`], see [`qdb_fill_failure`].
#[no_mangle]
pub extern "C" fn qdb_fill_push(
    filling: *const Held<Filling>,
    driver: *mut Held<FillDriver>,
    input: *const InputDesc,
) -> i64 {
    // SAFETY: the thread owns the driver, and Java describes its batch.
    let run = || unsafe {
        let filling = &live(filling, "filling")?.value;
        let driver = &mut live_mut(driver, "driver")?.value;
        let (columns, rows, token) = input_of(input)?;
        let progress = driver.push(filling, columns, rows, token)?;
        Ok(progress.code())
    };
    call(CONTEXT, run)
}

/// The address of the [`CellError`] of the cell that failed in the last push, or 0.
#[no_mangle]
pub extern "C" fn qdb_fill_failure(driver: *const Held<FillDriver>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let result = unsafe { live(driver, "driver") };
        result.map(|driver| failure_of(driver.value.failure()))
    })
}

/// Ends the input of a driver. Threads may do so at once.
#[no_mangle]
pub extern "C" fn qdb_fill_finish(
    filling: *const Held<Filling>,
    driver: *mut Held<FillDriver>,
) -> i64 {
    // SAFETY: the thread owns the driver.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        live(filling, "filling")?.value.finish(driver)
    };
    call(CONTEXT, run)
}

/// Plans the next round of the merge, once the grid is laid and every task of the last round
/// ended, and returns its number of tasks, or 0 when the output is ready. `driver`: an idle driver
/// whose worker runs a small merge on this thread, or null.
#[no_mangle]
pub extern "C" fn qdb_fill_next_round(
    filling: *const Held<Filling>,
    driver: *mut Held<FillDriver>,
) -> i64 {
    // SAFETY: Java passes a live filling and no one uses `driver` while planning a round.
    let run = || unsafe {
        let filling = &live(filling, "filling")?.value;
        let driver = driver.as_mut().map(|driver| &mut driver.value);
        filling.next_round(driver)
    };
    call(CONTEXT, run)
}

/// Runs a task of the round to its end, with the memory of a driver that no other thread uses.
/// The tasks of a round run in any order, each once.
#[no_mangle]
pub extern "C" fn qdb_fill_merge(
    filling: *const Held<Filling>,
    driver: *mut Held<FillDriver>,
    task: i64,
) -> i64 {
    // SAFETY: the thread owns the driver.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        let filling = &live(filling, "filling")?.value;
        filling.merge(driver, size(task, "task")?)
    };
    call(CONTEXT, run)
}

/// Writes the first bucket with a row of data to `bucket`, once every driver finished, and
/// returns 1, or 0 without a row.
#[no_mangle]
pub extern "C" fn qdb_fill_first_bucket(filling: *const Held<Filling>, bucket: *mut i64) -> i64 {
    // SAFETY: Java passes a live filling and the address of a long.
    let run = || unsafe {
        let first = live(filling, "filling")?.value.first_bucket();
        if let Some(first) = first {
            *live_mut(bucket, "bucket")? = first;
        }
        Ok(first.is_some() as i64)
    };
    call(CONTEXT, run)
}

/// Sets the number of output reader drivers before [`qdb_fill_lay_grid`].
#[no_mangle]
pub extern "C" fn qdb_fill_set_output_drivers(filling: *const Held<Filling>, drivers: i32) -> i64 {
    // SAFETY: Java passes a live filling before the grid is laid.
    let run = || unsafe {
        let filling = &live(filling, "filling")?.value;
        let drivers = non_negative(drivers as i64, "driver count")? as usize;
        filling.set_output_drivers(drivers)?;
        Ok(())
    };
    call(CONTEXT, run)
}

/// See [`Filling::lay_grid`].
#[no_mangle]
pub extern "C" fn qdb_fill_lay_grid(filling: *const Held<Filling>, grid: *const GridDesc) -> i64 {
    // SAFETY: Java passes a live filling and describes a grid.
    let run = || unsafe { live(filling, "filling")?.value.lay_grid(&grid_of(grid)?) };
    call(CONTEXT, run)
}

/// The number of parts of the output, after the last round.
#[no_mangle]
pub extern "C" fn qdb_fill_parts(filling: *const Held<Filling>) -> i64 {
    // SAFETY: Java passes a live filling.
    let run = || unsafe { Ok(live(filling, "filling")?.value.parts()? as i64) };
    call(CONTEXT, run)
}

/// The output of a reader, and of a stream, names no dictionaries: Java has its own tables
/// for the keys of a SYMBOL.
#[no_mangle]
pub extern "C" fn qdb_fill_create_reader(
    spec: *const Shared<FillSpec>,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: see `qdb_fill_create`.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            FillReader::new(&spec.value, &[], allocator)
        })
    };
    call(CONTEXT, run)
}

/// Ends the execution of a reader, as [`qdb_fill_renew_driver`] does for a driver.
#[no_mangle]
pub extern "C" fn qdb_fill_renew_reader(reader: *mut Held<FillReader>, excess: i64) -> i64 {
    // SAFETY: no one uses the reader of an execution that ended.
    let run = || unsafe {
        let reader = &mut live_mut(reader, "reader")?.value;
        reader.renew(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_fill_destroy_reader(reader: *mut Held<FillReader>) {
    // SAFETY: see `qdb_fill_destroy_spec`.
    unsafe { free_handle(reader) }
}

/// Starts to read a part of the output.
#[no_mangle]
pub extern "C" fn qdb_fill_reader_begin(
    reader: *mut Held<FillReader>,
    filling: *const Held<Filling>,
    part: i64,
) -> i64 {
    // SAFETY: the thread owns the reader.
    let run = || unsafe {
        let reader = &mut live_mut(reader, "reader")?.value;
        reader.begin(
            &live(filling, "filling")?.value,
            non_negative(part, "part")?,
        )
    };
    call(CONTEXT, run)
}

/// Writes the next rows of the part to `batch`, and returns the [`Progress`].
#[no_mangle]
pub extern "C" fn qdb_fill_reader_next(
    reader: *mut Held<FillReader>,
    filling: *const Held<Filling>,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns the reader and the batch.
    let run = || unsafe {
        let reader = &mut live_mut(reader, "reader")?.value;
        let batch = &mut live_mut(batch, "batch")?.value;
        let progress = reader.next(&live(filling, "filling")?.value, batch)?;
        Ok(progress.code())
    };
    call(CONTEXT, run)
}

// ---- the FILL without a key ----

/// See [`FillStream::empty`].
#[no_mangle]
pub extern "C" fn qdb_fill_create_stream(
    spec: *const Shared<FillSpec>,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: see `qdb_fill_create`.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            FillStream::empty(Arc::clone(&spec.value), &[], allocator)
        })
    };
    call(CONTEXT, run)
}

/// Sets the constants of a stream for an execution, see [`FillStream::set_constants`].
#[no_mangle]
pub extern "C" fn qdb_fill_stream_set_constants(
    stream: *mut Held<FillStream>,
    constants: *const ColumnDesc,
    column_count: i32,
) -> i64 {
    // SAFETY: the thread owns the stream, and Java describes a row of constants.
    let run = || unsafe {
        let stream = &mut live_mut(stream, "stream")?.value;
        let constants = values_at(constants, column_count as i64, "column")?;
        stream.set_constants(constants)
    };
    call(CONTEXT, run)
}

/// Ends the execution of a stream, as [`qdb_fill_renew_driver`] does for a driver.
#[no_mangle]
pub extern "C" fn qdb_fill_renew_stream(stream: *mut Held<FillStream>, excess: i64) -> i64 {
    // SAFETY: no one uses the stream of an execution that ended.
    let run = || unsafe {
        let stream = &mut live_mut(stream, "stream")?.value;
        stream.renew(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_fill_destroy_stream(stream: *mut Held<FillStream>) {
    // SAFETY: see `qdb_fill_destroy_spec`.
    unsafe { free_handle(stream) }
}

/// See [`FillStream::push`]. Returns the [`Progress`]; for [`Progress::Failed`] see
/// [`qdb_fill_stream_failure`].
#[no_mangle]
pub extern "C" fn qdb_fill_stream_push(
    stream: *mut Held<FillStream>,
    input: *const InputDesc,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns the stream and the batch, and Java describes the input.
    let run = || unsafe {
        let stream = &mut live_mut(stream, "stream")?.value;
        let (columns, rows, _) = input_of(input)?;
        let batch = &mut live_mut(batch, "batch")?.value;
        Ok(stream.push(columns, rows, batch)?.code())
    };
    call(CONTEXT, run)
}

/// The address of the [`CellError`] of the cell that failed in the last push, or 0.
#[no_mangle]
pub extern "C" fn qdb_fill_stream_failure(stream: *const Held<FillStream>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the stream.
        let result = unsafe { live(stream, "stream") };
        result.map(|stream| failure_of(stream.value.failure()))
    })
}

/// Writes the bucket of the first row to `bucket`, see [`FillStream::first_bucket`].
#[no_mangle]
pub extern "C" fn qdb_fill_stream_first_bucket(
    stream: *const Held<FillStream>,
    bucket: *mut i64,
) -> i64 {
    // SAFETY: the thread owns the stream, and Java passes the address of a long.
    let run = || unsafe {
        *live_mut(bucket, "bucket")? = live(stream, "stream")?.value.first_bucket()?;
        Ok(())
    };
    call(CONTEXT, run)
}

/// See [`FillStream::lay_grid`].
#[no_mangle]
pub extern "C" fn qdb_fill_stream_lay_grid(
    stream: *mut Held<FillStream>,
    grid: *const GridDesc,
) -> i64 {
    // SAFETY: the thread owns the stream, and Java describes a grid.
    let run = || unsafe { live_mut(stream, "stream")?.value.lay_grid(&grid_of(grid)?) };
    call(CONTEXT, run)
}

/// See [`FillStream::finish`].
#[no_mangle]
pub extern "C" fn qdb_fill_stream_finish(stream: *mut Held<FillStream>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the stream.
        let result = unsafe { live_mut(stream, "stream") };
        result.map(|stream| stream.value.finish())
    })
}

/// Writes the next rows to `batch`, and returns the [`Progress`], see [`FillStream::next`].
#[no_mangle]
pub extern "C" fn qdb_fill_stream_next(
    stream: *mut Held<FillStream>,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns the stream and the batch.
    let run = || unsafe {
        let batch = &mut live_mut(batch, "batch")?.value;
        Ok(live_mut(stream, "stream")?.value.next(batch)?.code())
    };
    call(CONTEXT, run)
}
