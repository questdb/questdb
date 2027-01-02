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

//! WINDOW JOIN over a collected right side, or slices of a table.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use super::{
    batch_at, batch_rows, column_of, destroys, optional, output_at, renews, Keys, ReachDesc,
    CONTEXT,
};
use crate::allocator::QdbAllocator;
use crate::kernel::agg::create::Function;
use crate::kernel::boundary::{assert_layout, call, live, live_mut, non_negative, read};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::held::{
    list_of, make, shared, typed, values_at, Held, KeyDesc, Shared, TypedColumn,
};
#[cfg(doc)]
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::time::right::RightSpec;
use crate::kernel::time::side::Side;
use crate::kernel::time::table::frames::Table;
use crate::kernel::time::table::slices::Slices;
use crate::kernel::time::window::driver::WindowDriver;
use crate::kernel::time::window::frames::{FrameParts, Prevailing};
use crate::kernel::time::window::pairs::PairParts;
use crate::kernel::time::window::prevailing::PrevailingParts;
use crate::kernel::time::window::slice_rows::{SliceParts, SliceSpec};
use crate::kernel::time::window::{Source, WindowCall, WindowSpec};
use std::sync::Arc;

/// An aggregate call, as Java writes it, see [`WindowCall`].
#[repr(C)]
pub struct CallDesc {
    /// The code of `qdb_aggregate_function`.
    pub function: i32,
    pub result: i32,
    pub args: *const u32,
    pub params: *const i64,
    pub arg_count: i32,
    pub param_count: i32,
    pub position: i32,
    /// The argument of the pairs with the condition of the call, or a negative number.
    pub condition: i32,
}

// NativeWindowJoins.java writes or reads it at these places.
assert_layout!(
    CallDesc,
    40,
    function = 0,
    result = 4,
    args = 8,
    params = 16,
    arg_count = 24,
    param_count = 28,
    position = 32,
    condition = 36
);

/// What the driver of a WINDOW JOIN reads of a table, as Java writes it, see [`SliceParts`].
#[repr(C)]
pub struct SliceDesc {
    /// `build` is a column of the rows that Java brings, and `probe` one of a left batch.
    pub keys: *const KeyDesc,
    pub key_count: i64,
    pub columns: *const TypedColumn,
    pub column_count: i64,
    pub time: TypedColumn,
    pub frame_time: i32,
}

// NativeWindowJoins.java writes or reads it at these places.
assert_layout!(
    SliceDesc,
    48,
    keys = 0,
    key_count = 8,
    columns = 16,
    column_count = 24,
    time = 32,
    frame_time = 40
);

/// A WINDOW JOIN, as Java writes it. Each `*_count` is that of the values at the address
/// before it.
#[repr(C)]
pub struct WindowDesc {
    /// The right side that threads collect, or null.
    pub right: *const Shared<RightSpec>,
    /// Otherwise the slices of a table.
    pub slices: *const SliceDesc,
    pub calls: *const CallDesc,
    pub call_count: i64,
    /// The columns of the left side that the expressions over pairs read.
    pub pair_left: *const u32,
    pub pair_left_count: i64,
    /// The types of the arguments that it returns.
    pub pair_args: *const i32,
    /// Negative for a join without expressions over pairs.
    pub pair_arg_count: i64,
    /// How far a window reaches back from the time of its row, and ahead.
    pub before: ReachDesc,
    pub after: ReachDesc,
    pub time: TypedColumn,
    pub has_prevailing: i32,
    /// Whether the first expression is a filter.
    pub has_filter: i32,
    /// The column of the left side with the time of the row that prevails, or a negative number
    /// when that is among the rows of the right side.
    pub prevailing_time: i32,
    /// The columns with the values of that row, see [`PrevailingParts::values`].
    pub prevailing_values: *const u32,
    pub prevailing_value_count: i64,
}

// NativeWindowJoins.java writes or reads it at these places.
assert_layout!(
    WindowDesc,
    136,
    right = 0,
    slices = 8,
    calls = 16,
    call_count = 24,
    pair_left = 32,
    pair_left_count = 40,
    pair_args = 48,
    pair_arg_count = 56,
    before = 64,
    after = 80,
    time = 96,
    has_prevailing = 104,
    has_filter = 108,
    prevailing_time = 112,
    prevailing_values = 120,
    prevailing_value_count = 128
);

/// # Safety
/// The addresses of `desc` hold what their counts say.
unsafe fn slice_spec(desc: &SliceDesc, allocator: &QdbAllocator) -> KernelResult<SliceSpec> {
    // SAFETY: forwarded to the caller.
    let (keys, columns) = unsafe {
        (
            values_at(desc.keys, desc.key_count, "key")?,
            values_at(desc.columns, desc.column_count, "column")?,
        )
    };
    let keys = Keys::new(keys, allocator)?;
    let parts = SliceParts {
        keys: &keys.parts,
        left: &keys.left,
        right: &keys.right,
        columns: &typed(columns, allocator)?,
        time: column_of(desc.time)?,
        frame_time: non_negative(desc.frame_time as i64, "column")? as u32,
    };
    SliceSpec::new(parts, allocator)
}

/// # Safety
/// The addresses of `desc` hold what their counts say, and the right side a live
/// specification.
unsafe fn window_spec(desc: &WindowDesc, allocator: &QdbAllocator) -> KernelResult<WindowSpec> {
    // SAFETY: forwarded to the caller, here and below.
    let source = unsafe {
        match desc.slices.as_ref() {
            Some(slices) => Source::Table(slice_spec(slices, allocator)?),
            None => Source::Collected(Arc::clone(&live(desc.right, "right side")?.value)),
        }
    };
    let calls = unsafe { values_at(desc.calls, desc.call_count, "call") }?;
    let calls = calls.iter().map(|call| {
        let function = Function::of_code(call.function);
        Ok(WindowCall {
            function: function.ok_or_else(|| KernelError::invalid("no such aggregate"))?,
            args: unsafe { values_at(call.args, call.arg_count as i64, "argument") }?,
            result: SqlType::of(call.result),
            params: unsafe { values_at(call.params, call.param_count as i64, "constant") }?,
            position: call.position,
            condition: optional(call.condition),
        })
    });
    let count = desc.prevailing_value_count;
    let values = unsafe { values_at(desc.prevailing_values, count, "left column") }?;
    let prevailing = optional(desc.prevailing_time).map(|time| PrevailingParts { time, values });
    let frames = FrameParts {
        time: column_of(desc.time)?,
        before: desc.before.reach(),
        after: desc.after.reach(),
        prevailing: match (desc.has_prevailing != 0, prevailing) {
            (false, _) => Prevailing::Nowhere,
            (true, None) => Prevailing::InSide,
            (true, Some(_)) => Prevailing::InLeft,
        },
    };
    let has_pairs = desc.pair_arg_count >= 0;
    let codes = unsafe { values_at(desc.pair_args, desc.pair_arg_count.max(0), "argument") }?;
    let args = list_of(codes.iter().map(|&code| Ok(SqlType::of(code))), allocator)?;
    let left = unsafe { values_at(desc.pair_left, desc.pair_left_count, "left column") }?;
    let pairs = PairParts {
        left,
        has_filter: desc.has_filter != 0,
        args: &args,
    };
    WindowSpec::new(
        source,
        frames,
        prevailing,
        has_pairs.then_some(pairs),
        &list_of(calls, allocator)?,
        allocator,
    )
}

destroys! {
    qdb_time_destroy_window_spec: Shared<WindowSpec>,
    qdb_time_destroy_window: Held<WindowDriver>,
}

renews! {
    qdb_time_renew_window: WindowDriver,
}

#[no_mangle]
pub extern "C" fn qdb_time_create_window_spec(
    desc: *const WindowDesc,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: Java passes a live allocator, which outlives the plan, and a description whose
    // addresses hold what their counts say.
    let run = || unsafe {
        make(desc, allocator, |desc, allocator| {
            shared(window_spec(desc, allocator)?, allocator)
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_time_create_window(
    spec: *const Shared<WindowSpec>,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: see `qdb_time_create_right`.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            WindowDriver::new(Arc::clone(&spec.value), allocator)
        })
    };
    call(CONTEXT, run)
}

/// Takes a left batch.
#[no_mangle]
pub extern "C" fn qdb_time_begin_window(
    driver: *mut Held<WindowDriver>,
    side: *const Held<Side>,
    columns: *const ColumnDesc,
    column_count: i32,
    rows: i32,
) -> i64 {
    // SAFETY: see `qdb_time_push_right`; the batch stays until its output is read.
    let run = || unsafe {
        let columns = values_at(columns, column_count as i64, "column")?;
        let driver = &mut live_mut(driver, "driver")?.value;
        driver.begin(&live(side, "side")?.value, columns, batch_rows(rows)?)
    };
    call(CONTEXT, run)
}

/// Goes on with the batch, see [`WindowDriver::next`], and returns the [`Progress`]. `side` is null
/// for a join with slices of a table.
#[no_mangle]
pub extern "C" fn qdb_time_next_window(
    driver: *mut Held<WindowDriver>,
    side: *const Held<Side>,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns the driver and the output, and the left batch is still there.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        let side = side.as_ref().map(|side| &side.value);
        Ok(driver.next(side, output_at(batch)?)?.code())
    };
    call(CONTEXT, run)
}

/// Takes what the pairs of [`Progress::Evaluate`] evaluate to, a column for each expression.
/// `side` is as for [`qdb_time_next_window`].
#[no_mangle]
pub extern "C" fn qdb_time_resolve_window(
    driver: *mut Held<WindowDriver>,
    side: *const Held<Side>,
    columns: *const ColumnDesc,
    column_count: i32,
) -> i64 {
    // SAFETY: the thread owns the driver, and Java describes the columns.
    let run = || unsafe {
        let columns = values_at(columns, column_count as i64, "column")?;
        let driver = &mut live_mut(driver, "driver")?.value;
        driver.resolve(side.as_ref().map(|side| &side.value), columns)
    };
    call(CONTEXT, run)
}

// ---- the slices of a table ----

/// Takes a left batch whose right rows lie in the table, see [`WindowDriver::begin_slice`].
#[no_mangle]
pub extern "C" fn qdb_time_begin_slice(
    driver: *mut Held<WindowDriver>,
    table: *const Held<Table>,
    columns: *const ColumnDesc,
    column_count: i32,
    rows: i32,
) -> i64 {
    // SAFETY: the thread owns the driver; the batch stays until its output is read.
    let run = || unsafe {
        let columns = values_at(columns, column_count as i64, "column")?;
        let driver = &mut live_mut(driver, "driver")?.value;
        let table = &live(table, "table")?.value;
        driver.begin_slice(table, columns, batch_rows(rows)?)
    };
    call(CONTEXT, run)
}

/// The slices that the driver reads, which stay where they are as long as it does.
#[no_mangle]
pub extern "C" fn qdb_time_window_slices(driver: *mut Held<WindowDriver>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let slices = unsafe { live_mut(driver, "driver") }.and_then(|driver| driver.value.slices());
        slices.map(|slices| slices as *mut Slices)
    })
}

/// Takes rows of the slice, see [`WindowDriver::push_slice`]. A byte of `lasting` that is not 0
/// promises that the texts of its column last as long as the driver.
#[no_mangle]
pub extern "C" fn qdb_time_push_slice(
    driver: *mut Held<WindowDriver>,
    columns: *const ColumnDesc,
    column_count: i32,
    rows: i32,
    lasting: *const u8,
) -> i64 {
    // SAFETY: the thread owns the driver, and Java describes the columns.
    let run = || unsafe {
        let (columns, lasting) = batch_at(columns, column_count, lasting)?;
        let driver = &mut live_mut(driver, "driver")?.value;
        driver.push_slice(columns, batch_rows(rows)?, lasting)
    };
    call(CONTEXT, run)
}

/// Goes on to bring the rows of the slice in order, see [`WindowDriver::finish_slice`], and returns
/// the [`Progress`].
#[no_mangle]
pub extern "C" fn qdb_time_finish_slice(driver: *mut Held<WindowDriver>) -> i64 {
    // SAFETY: the thread owns the driver; the left batch and the dictionaries are still there.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        Ok(driver.finish_slice()?.code())
    };
    call(CONTEXT, run)
}

/// The number of the first left rows that have the rows of their windows.
#[no_mangle]
pub extern "C" fn qdb_time_slice_ready(driver: *const Held<WindowDriver>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let slices = unsafe { live(driver, "driver") }.and_then(|driver| driver.value.slices_ref());
        slices.map(|slices| slices.ready())
    })
}
