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

//! The entry points of window functions, which
//! `io.questdb.griffin.batch.kernel.NativeWindow` binds through `java.lang.foreign` (see
//! [`crate::kernel::boundary`]).
//!
//! Every address is an `i64` in Java. The calls and what may run at once are those of the
//! [`operator`](crate::kernel::window::operator); what Rust relies on beyond it:
//!
//! - *Specifications.* One per plan. What is made from one may outlive it. The
//!   description that makes one is read during the call alone.
//! - *Executions, drivers, readers and streams.* From the allocator of an execution. Java
//!   destroys an execution after the last call of any driver or reader that uses it.
//! - *Batches.* The columns of a batch stay for the call, and those of a stream until the next
//!   push. What a batch says lasts, and the dictionaries, stay as long as the execution.
//! - *Output.* A call writes the [`RowBatch`] of its caller, which no other thread uses during
//!   the call. It stays valid until a call writes it again, for as long as the execution is
//!   there, and in a stream the columns of the input.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::boundary::{
    assert_layout, call, free_handle, live, live_mut, non_negative, read,
};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::held::{
    list_of, make, shared, size, typed, values_at, Held, Shared, TypedColumn,
};
#[cfg(doc)]
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::sort::keys::KeyDesc;
use crate::kernel::window::create::Family;
use crate::kernel::window::frame::{Bound, BoundKind, BoundOffset, Exclusion, Frame, FrameMode};
use crate::kernel::window::operator::{
    CallOver, Kept, Order, WindowDriver, WindowExecution, WindowInput, WindowReader, WindowSpec,
    WindowStream, FAR_BYTES,
};
use std::sync::Arc;

const CONTEXT: &str = "native window";

/// An ORDER BY, see [`Order`]. The columns of its keys are places in the list of kept ones.
#[repr(C)]
#[derive(Copy, Clone)]
pub struct OrderDesc {
    pub keys: *const KeyDesc,
    pub key_count: i64,
    /// Number of leading ORDER BY keys already delivered by the input (`0` = none, `+n` = first
    /// `n` keys match requested direction, `-n` = first `n` keys are in reverse of requested
    /// direction).
    pub delivered_keys: i32,
    pub has_exact_peers: i32,
}

// NativeWindow.java writes or reads it at these places.
assert_layout!(
    OrderDesc,
    24,
    keys = 0,
    key_count = 8,
    delivered_keys = 16,
    has_exact_peers = 20
);

/// A call of a window function, see [`CallOver`] and [`Frame`].
#[repr(C)]
#[derive(Copy, Clone)]
pub struct CallDesc {
    /// The place of the function in [`Family::ALL`].
    pub family: i32,
    pub result: i32,
    /// Places in the list of kept columns.
    pub args: *const u32,
    pub arg_count: i64,
    pub params: *const i64,
    pub param_count: i64,
    /// Non-negative 256-bit little-endian magnitude of the frame start offset (`[0; 4]` for
    /// UNBOUNDED / CURRENT ROW).
    pub lo: [u64; 4],
    /// Non-negative 256-bit little-endian magnitude of the frame end offset (`[0; 4]` for
    /// UNBOUNDED / CURRENT ROW).
    pub hi: [u64; 4],
    /// Framing mode (`0 = Rows`, `1 = Range`, `2 = Groups`, `3 = LegacyTimeRange`).
    pub frame_mode: u8,
    /// Frame start bound kind (`0 = UnboundedPreceding`, `1 = Preceding`, `2 = CurrentRow`,
    /// `3 = Following`, `4 = UnboundedFollowing`).
    pub lo_kind: u8,
    /// Frame end bound kind (same discriminant encoding as `lo_kind`).
    pub hi_kind: u8,
    /// Exclusion mode (`0 = NoOthers`, `1 = CurrentRow`, `2 = Group`, `3 = Ties`).
    pub exclusion: u8,
    pub is_ignoring_nulls: i32,
    /// The place of the ORDER BY in the list of those.
    pub order: i32,
    /// Where an error of the call points at in the query.
    pub position: i32,
}

// NativeWindow.java writes or reads it at these places.
assert_layout!(
    CallDesc,
    120,
    family = 0,
    result = 4,
    args = 8,
    arg_count = 16,
    params = 24,
    param_count = 32,
    lo = 40,
    hi = 72,
    frame_mode = 104,
    lo_kind = 105,
    hi_kind = 106,
    exclusion = 107,
    is_ignoring_nulls = 108,
    order = 112,
    position = 116
);

/// A column that the rows keep, see [`Kept`].
#[repr(C)]
#[derive(Copy, Clone)]
pub struct KeptDesc {
    pub column: i32,
    pub ty: i32,
    pub is_output: i32,
}

// NativeWindow.java writes or reads it at these places.
assert_layout!(KeptDesc, 12, column = 0, ty = 4, is_output = 8);

/// The windows of an operator, see [`WindowSpec`].
#[repr(C)]
#[derive(Copy, Clone)]
pub struct SpecDesc {
    pub keys: *const TypedColumn,
    pub key_count: i64,
    pub kept: *const KeptDesc,
    pub kept_count: i64,
    pub orders: *const OrderDesc,
    pub order_count: i64,
    pub calls: *const CallDesc,
    pub call_count: i64,
    /// The place of the designated timestamp in the list of kept columns, or a negative
    /// number.
    pub time: i64,
}

// NativeWindow.java writes or reads it at these places.
assert_layout!(
    SpecDesc,
    72,
    keys = 0,
    key_count = 8,
    kept = 16,
    kept_count = 24,
    orders = 32,
    order_count = 40,
    calls = 48,
    call_count = 56,
    time = 64
);

/// A batch of rows.
#[repr(C)]
pub struct InputDesc {
    pub columns: *const ColumnDesc,
    pub column_count: i64,
    pub rows: i64,
    pub first_token: i64,
    /// A byte for each column telling whether its values/mapping last or are shareable, or null.
    pub lasting: *const u8,
    /// Optional per-column Rust output handle (`*mut Held<Values>` or `*mut Held<RowBatch>`), or
    /// null when no column is shareable in Rust.
    pub owners: *const u64,
}

// NativeWindow.java writes or reads it at these places.
assert_layout!(
    InputDesc,
    48,
    columns = 0,
    column_count = 8,
    rows = 16,
    first_token = 24,
    lasting = 32,
    owners = 40
);

/// # Safety
/// The addresses of `desc` hold what their counts say.
unsafe fn spec_of(desc: &SpecDesc, allocator: &QdbAllocator) -> KernelResult<WindowSpec> {
    // SAFETY: forwarded to the caller, in this block.
    let (keys, kept, orders, calls) = unsafe {
        (
            typed(values_at(desc.keys, desc.key_count, "key")?, allocator)?,
            values_at(desc.kept, desc.kept_count, "kept column")?,
            values_at(desc.orders, desc.order_count, "order")?,
            values_at(desc.calls, desc.call_count, "call")?,
        )
    };
    let kept = kept.iter().map(|desc| {
        Ok(Kept {
            column: non_negative(desc.column as i64, "kept column")? as u32,
            ty: SqlType::of(desc.ty),
            is_output: desc.is_output != 0,
        })
    });
    let kept: AcVec<Kept> = list_of(kept, allocator)?;
    let orders = orders.iter().map(|desc| {
        Ok(Order {
            // SAFETY: as above.
            keys: unsafe { values_at(desc.keys, desc.key_count, "key of an order") }?,
            delivered_keys: desc.delivered_keys,
            has_exact_peers: desc.has_exact_peers != 0,
        })
    });
    let orders = list_of(orders, allocator)?;
    let calls = calls.iter().map(|desc| {
        let code = desc.family;
        let family = Family::of_code(code)
            .ok_or_else(|| KernelError::invalid(format!("no window function {code}")))?;
        let frame = Frame::new(
            FrameMode::from_u8(desc.frame_mode)?,
            Bound {
                kind: BoundKind::from_u8(desc.lo_kind)?,
                offset: BoundOffset { words: desc.lo },
            },
            Bound {
                kind: BoundKind::from_u8(desc.hi_kind)?,
                offset: BoundOffset { words: desc.hi },
            },
            Exclusion::from_u8(desc.exclusion)?,
        )?;
        Ok(CallOver {
            family,
            // SAFETY: as above, here and below.
            args: unsafe { values_at(desc.args, desc.arg_count, "argument") }?,
            result: SqlType::of(desc.result),
            frame,
            is_ignoring_nulls: desc.is_ignoring_nulls != 0,
            params: unsafe { values_at(desc.params, desc.param_count, "parameter") }?,
            position: desc.position,
            order: non_negative(desc.order as i64, "order")? as u32,
        })
    });
    let calls = list_of(calls, allocator)?;
    WindowSpec::new(
        &keys,
        &kept,
        &orders,
        &calls,
        u32::try_from(desc.time).ok(),
        allocator,
    )
}

/// # Safety
/// `desc` is null or a description whose addresses hold what their counts say.
unsafe fn input_of<'a>(desc: *const InputDesc) -> KernelResult<WindowInput<'a>> {
    // SAFETY: forwarded to the caller, in this block.
    unsafe {
        let desc = live(desc, "input")?;
        let lasting = if desc.lasting.is_null() {
            0
        } else {
            desc.column_count
        };
        let owners = if desc.owners.is_null() {
            0
        } else {
            desc.column_count
        };
        Ok(WindowInput {
            columns: values_at(desc.columns, desc.column_count, "column")?,
            rows: size(desc.rows, "row count")?,
            first_token: desc.first_token as u64,
            lasting: values_at(desc.lasting, lasting, "column")?,
            owners: values_at(desc.owners, owners, "owner")?,
        })
    }
}

/// The code of the window function whose name are the `size` bytes at `name`, or -1.
#[no_mangle]
pub extern "C" fn qdb_window_family(name: *const u8, size: i64) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes the bytes of the name.
        let name = unsafe { values_at(name, size, "name") };
        let code = |name| {
            let family = std::str::from_utf8(name).ok().and_then(Family::of_name);
            family.map_or(-1, |family| family as i64)
        };
        name.map(code)
    })
}

#[no_mangle]
pub extern "C" fn qdb_window_create_spec(
    desc: *const SpecDesc,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: Java passes a live allocator, which outlives the plan, and a description
    // whose addresses hold what their counts say.
    let run = || unsafe {
        make(desc, allocator, |desc, allocator| {
            shared(spec_of(desc, allocator)?, allocator)
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_window_destroy_spec(spec: *mut Shared<WindowSpec>) {
    // SAFETY: Java destroys an object once, after its last call, here and in all others.
    unsafe { free_handle(spec) }
}

/// See [`WindowSpec::is_stream`].
#[no_mangle]
pub extern "C" fn qdb_window_is_stream(spec: *const Shared<WindowSpec>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes a live specification.
        let spec = unsafe { live(spec, "specification") };
        spec.map(|spec| spec.value.is_stream())
    })
}

/// See [`WindowExecution::new`].
#[no_mangle]
pub extern "C" fn qdb_window_create(
    spec: *const Shared<WindowSpec>,
    allocator: *const QdbAllocator,
    expected_rows: i64,
    prior_bits: i32,
) -> i64 {
    // SAFETY: Java passes a live specification and the allocator of the execution, which
    // outlives it, here and in all calls that create an object.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            WindowExecution::new(
                Arc::clone(&spec.value),
                non_negative(expected_rows, "expected rows")?,
                non_negative(prior_bits as i64, "prior bits")? as u32,
                allocator,
            )
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_window_destroy(execution: *mut Held<WindowExecution>) {
    // SAFETY: see `qdb_window_destroy_spec`.
    unsafe { free_handle(execution) }
}

#[no_mangle]
pub extern "C" fn qdb_window_create_driver(
    spec: *const Shared<WindowSpec>,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: see `qdb_window_create`.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            WindowDriver::new(Arc::clone(&spec.value), allocator)
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_window_destroy_driver(driver: *mut Held<WindowDriver>) {
    // SAFETY: see `qdb_window_destroy_spec`.
    unsafe { free_handle(driver) }
}

/// Keeps the rows of a batch and returns the [`Progress`]: [`Progress::NeedsInput`], or
/// [`Progress::Failed`], see [`qdb_window_failure`].
#[no_mangle]
pub extern "C" fn qdb_window_push(
    execution: *const Held<WindowExecution>,
    driver: *mut Held<WindowDriver>,
    input: *const InputDesc,
) -> i64 {
    // SAFETY: the thread owns the driver, and Java describes its batch.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        let progress = driver.push(&live(execution, "execution")?.value, &input_of(input)?)?;
        Ok(progress.code())
    };
    call(CONTEXT, run)
}

/// The address of the [`CellError`] of the cell that failed in the last push, or 0.
#[no_mangle]
pub extern "C" fn qdb_window_failure(driver: *const Held<WindowDriver>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let driver = unsafe { live(driver, "driver") };
        let address = |error: &CellError| std::ptr::from_ref(error);
        driver.map(|driver| driver.value.failure().map_or(std::ptr::null(), address))
    })
}

/// Ends the input of a driver. Threads may do so at once.
#[no_mangle]
pub extern "C" fn qdb_window_finish(
    execution: *const Held<WindowExecution>,
    driver: *mut Held<WindowDriver>,
) -> i64 {
    // SAFETY: the thread owns the driver.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        live(execution, "execution")?.value.finish(driver)
    };
    call(CONTEXT, run)
}

/// Plans the next round, alone, once every driver finished and every call of the last round
/// ended, and returns its calls, or 0 once the rows are there. `symbols` has the address of a
/// dictionary, or 0, for each kept column.
#[no_mangle]
pub extern "C" fn qdb_window_next_round(
    execution: *const Held<WindowExecution>,
    symbols: *const u64,
    kept_count: i32,
) -> i64 {
    // SAFETY: the dictionaries last as long as the execution.
    let run = || unsafe {
        let symbols = values_at(symbols, kept_count as i64, "dictionary")?;
        live(execution, "execution")?.value.next_round(symbols)
    };
    call(CONTEXT, run)
}

/// Runs a task of the round, with the memory of a driver that no other thread uses.
#[no_mangle]
pub extern "C" fn qdb_window_run(
    execution: *const Held<WindowExecution>,
    driver: *mut Held<WindowDriver>,
    task: i64,
) -> i64 {
    // SAFETY: the thread owns the driver, and Java runs each task once.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        live(execution, "execution")?
            .value
            .run(driver, size(task, "task")?)
    };
    call(CONTEXT, run)
}

/// The number of parts of the result, once the last round ended.
#[no_mangle]
pub extern "C" fn qdb_window_parts(execution: *const Held<WindowExecution>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes a live execution.
        let execution = unsafe { live(execution, "execution") };
        execution.and_then(|execution| execution.value.parts())
    })
}

/// See [`WindowExecution::text_bytes`], once the last round ended.
#[no_mangle]
pub extern "C" fn qdb_window_text_bytes(execution: *const Held<WindowExecution>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes a live execution.
        let execution = unsafe { live(execution, "execution") };
        execution.and_then(|execution| execution.value.text_bytes())
    })
}

/// Number of independently freeable bulk parts in a completed execution (0 before completion).
#[no_mangle]
pub extern "C" fn qdb_window_free_parts(execution: *const Held<WindowExecution>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes a live execution.
        Ok(unsafe { live(execution, "execution") }?.value.free_parts())
    })
}

/// Total bulk native bytes held across all freeable parts of a completed execution.
#[no_mangle]
pub extern "C" fn qdb_window_part_bytes(execution: *const Held<WindowExecution>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes a live execution.
        Ok(unsafe { live(execution, "execution") }?.value.part_bytes())
    })
}

/// Frees part `part` of a completed window execution once all readers have stopped.
/// Threads may call this concurrently for distinct `part` indices.
#[no_mangle]
pub extern "C" fn qdb_window_free_part(execution: *const Held<WindowExecution>, part: i64) -> i64 {
    // SAFETY: Java calls this during teardown once all readers stopped,
    // with distinct `part` indices per thread.
    let run = || unsafe {
        live(execution, "execution")?
            .value
            .free_part(size(part, "part")?)
    };
    call(CONTEXT, run)
}

/// See [`WindowReader::new`].
#[no_mangle]
pub extern "C" fn qdb_window_create_reader(
    spec: *const Shared<WindowSpec>,
    allocator: *const QdbAllocator,
    outputs: *const u32,
    output_count: i32,
) -> i64 {
    // SAFETY: see `qdb_window_create`.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            let outputs = values_at(outputs, output_count as i64, "output")?;
            WindowReader::new(Arc::clone(&spec.value), outputs, allocator)
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_window_destroy_reader(reader: *mut Held<WindowReader>) {
    // SAFETY: see `qdb_window_destroy_spec`.
    unsafe { free_handle(reader) }
}

/// Starts to read a part of the result.
#[no_mangle]
pub extern "C" fn qdb_window_reader_begin(
    reader: *mut Held<WindowReader>,
    execution: *const Held<WindowExecution>,
    part: i64,
) -> i64 {
    // SAFETY: the thread owns the reader.
    let run = || unsafe {
        let reader = &mut live_mut(reader, "reader")?.value;
        reader.begin(&live(execution, "execution")?.value, size(part, "part")?)
    };
    call(CONTEXT, run)
}

/// Writes the next rows of the part to `batch`, and returns the [`Progress`].
#[no_mangle]
pub extern "C" fn qdb_window_reader_next(
    reader: *mut Held<WindowReader>,
    execution: *const Held<WindowExecution>,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns the reader and the batch.
    let run = || unsafe {
        let reader = &mut live_mut(reader, "reader")?.value;
        let batch = &mut live_mut(batch, "batch")?.value;
        let progress = reader.next(&live(execution, "execution")?.value, batch)?;
        Ok(progress.code())
    };
    call(CONTEXT, run)
}

/// The address of a byte per output telling whether the last [`qdb_window_reader_next`] left
/// that column's values and mapping in storage that lasts as long as the execution.
#[no_mangle]
pub extern "C" fn qdb_window_reader_lasting(reader: *const Held<WindowReader>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the reader.
        let reader = unsafe { live(reader, "reader") };
        reader.map(|reader| reader.value.lasting().as_ptr())
    })
}

// ---- windows over input that comes in their order ----

/// See [`WindowStream::new`]. `is_split` is not 0 for lanes that share the partitions as soon as
/// there are several.
#[no_mangle]
pub extern "C" fn qdb_stream_window_create(
    spec: *const Shared<WindowSpec>,
    allocator: *const QdbAllocator,
    drivers: i32,
    is_split: i32,
) -> i64 {
    // SAFETY: see `qdb_window_create`.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            let drivers = size(drivers as i64, "drivers")?;
            let most_bytes = if is_split != 0 { 0 } else { FAR_BYTES };
            WindowStream::new(Arc::clone(&spec.value), drivers, most_bytes, allocator)
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_stream_window_destroy(stream: *mut Held<WindowStream>) {
    // SAFETY: see `qdb_window_destroy_spec`.
    unsafe { free_handle(stream) }
}

/// Calls `run` with a stream and the number of one of its drivers.
///
/// # Safety
/// The stream is live.
unsafe fn stream_call(
    stream: *const Held<WindowStream>,
    driver: i32,
    run: impl FnOnce(&WindowStream, usize) -> KernelResult<i64>,
) -> i64 {
    call(CONTEXT, || {
        // SAFETY: forwarded to the caller.
        let stream = unsafe { live(stream, "stream") }?;
        run(&stream.value, size(driver as i64, "driver")?)
    })
}

/// See [`WindowStream::begin`].
#[no_mangle]
pub extern "C" fn qdb_stream_window_begin(
    stream: *const Held<WindowStream>,
    driver: i32,
    morsel: i64,
) -> i64 {
    // SAFETY: Java passes a live stream, and has one thread run a driver at a time, here and
    // below.
    unsafe {
        stream_call(stream, driver, |stream, driver| {
            stream.begin(driver, non_negative(morsel, "morsel")?)?;
            Ok(0)
        })
    }
}

/// See [`WindowStream::has_turn`].
#[no_mangle]
pub extern "C" fn qdb_stream_window_has_turn(
    stream: *const Held<WindowStream>,
    driver: i32,
) -> i64 {
    // SAFETY: as for `qdb_stream_window_begin`.
    unsafe {
        stream_call(stream, driver, |stream, driver| {
            Ok(stream.has_turn(driver)? as i64)
        })
    }
}

/// See [`WindowStream::await_turn`].
#[no_mangle]
pub extern "C" fn qdb_stream_window_await_turn(
    stream: *const Held<WindowStream>,
    driver: i32,
) -> i64 {
    // SAFETY: as for `qdb_stream_window_begin`.
    unsafe {
        stream_call(stream, driver, |stream, driver| {
            Ok(stream.await_turn(driver)? as i64)
        })
    }
}

/// Writes the rows of `input` with their results to `batch`, and returns the [`Progress`], see
/// [`WindowStream::push`].
#[no_mangle]
pub extern "C" fn qdb_stream_window_push(
    stream: *const Held<WindowStream>,
    driver: i32,
    input: *const InputDesc,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: as for `qdb_stream_window_begin`. The thread owns the batch, and Java describes
    // its input.
    unsafe {
        stream_call(stream, driver, |stream, driver| {
            let batch = &mut live_mut(batch, "batch")?.value;
            Ok(stream.push(driver, &input_of(input)?, batch)?.code())
        })
    }
}

/// See [`WindowStream::keep`].
#[no_mangle]
pub extern "C" fn qdb_stream_window_keep(
    stream: *const Held<WindowStream>,
    driver: i32,
    input: *const InputDesc,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: as for `qdb_stream_window_push`. Java keeps the memory of the input, and leaves the
    // batch alone until it has the results.
    unsafe {
        stream_call(stream, driver, |stream, driver| {
            let batch = &mut live_mut(batch, "batch")?.value;
            Ok(stream.keep(driver, &input_of(input)?, batch)?.code())
        })
    }
}

/// See [`WindowStream::end`].
#[no_mangle]
pub extern "C" fn qdb_stream_window_end(stream: *const Held<WindowStream>, driver: i32) -> i64 {
    // SAFETY: as for `qdb_stream_window_begin`.
    unsafe {
        stream_call(stream, driver, |stream, driver| {
            stream.end(driver)?;
            Ok(0)
        })
    }
}

/// Returns the number of a driver to wake, or -1 for none, see [`WindowStream::run`].
#[no_mangle]
pub extern "C" fn qdb_stream_window_run(stream: *const Held<WindowStream>, driver: i32) -> i64 {
    // SAFETY: as for `qdb_stream_window_begin`.
    unsafe {
        stream_call(stream, driver, |stream, driver| {
            let woken = stream.run(driver)?;
            Ok(woken.map_or(-1, |driver| driver as i64))
        })
    }
}

/// See [`WindowStream::renew`]. No other call runs.
#[no_mangle]
pub extern "C" fn qdb_stream_window_renew(stream: *mut Held<WindowStream>) -> i64 {
    // SAFETY: see `qdb_window_create`.
    call(CONTEXT, || unsafe {
        Ok(live_mut(stream, "stream")?.value.renew() as i64)
    })
}

/// See [`WindowStream::kept_size`].
#[no_mangle]
pub extern "C" fn qdb_stream_window_kept_size(
    stream: *const Held<WindowStream>,
    driver: i32,
) -> i64 {
    // SAFETY: as for `qdb_stream_window_begin`.
    unsafe {
        stream_call(stream, driver, |stream, driver| {
            Ok(stream.kept_size(driver)? as i64)
        })
    }
}

/// See [`WindowStream::is_done`].
#[no_mangle]
pub extern "C" fn qdb_stream_window_is_done(stream: *const Held<WindowStream>, driver: i32) -> i64 {
    // SAFETY: as for `qdb_stream_window_begin`.
    unsafe {
        stream_call(stream, driver, |stream, driver| {
            Ok(stream.is_done(driver)? as i64)
        })
    }
}

/// See [`WindowStream::is_split`].
#[no_mangle]
pub extern "C" fn qdb_stream_window_is_split(stream: *const Held<WindowStream>) -> i64 {
    // SAFETY: as for `qdb_stream_window_begin`.
    unsafe { stream_call(stream, 0, |stream, _| Ok(stream.is_split() as i64)) }
}

/// See [`WindowStream::next`].
#[no_mangle]
pub extern "C" fn qdb_stream_window_next(
    stream: *const Held<WindowStream>,
    driver: i32,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: as for `qdb_stream_window_push`.
    unsafe {
        stream_call(stream, driver, |stream, driver| {
            let batch = &mut live_mut(batch, "batch")?.value;
            Ok(stream.next(driver, batch)?.code())
        })
    }
}
