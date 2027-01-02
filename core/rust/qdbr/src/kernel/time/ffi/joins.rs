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

//! ASOF, LT and HORIZON JOIN, whose right sides are collected or tables.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use super::{
    address_of, batch_at, batch_rows, column_of, destroys, optional, output_at, renews, right_spec,
};
use super::{AsofDesc, Keys, OpenFrameDesc, RightDesc, CONTEXT};
use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::boundary::{assert_layout, call, live, live_mut, non_negative, read};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::state::State;
use crate::kernel::group::{GroupReader, GroupSpec};
use crate::kernel::held::{
    excess_of, list_of, make, shared, size, typed, values_at, Held, KeyDesc, Shared, TypedColumn,
};
use crate::kernel::lists::{Excess, Renew};
#[cfg(doc)]
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::symbol_map::SymbolMapDesc;
use crate::kernel::time::asof::AsofDriver;
use crate::kernel::time::horizon::{HorizonDriver, HorizonRight, HorizonSide, HorizonSpec};
use crate::kernel::time::horizon_agg::{HorizonAggDriver, HorizonGrouping, SinkMode, StageSpec};
use crate::kernel::time::right::RightSpec;
use crate::kernel::time::side::{Side, SideDriver};
use crate::kernel::time::splice::store::SpliceStore;
use crate::kernel::time::table::frames::{FrameDesc, Table};
use crate::kernel::time::table::pairs::PairColumns;
use crate::kernel::time::table::ranges::{RangeDriver, RangeJoin};
use crate::kernel::time::table::search::{TableParts, TableSearch, TableSpec};
use crate::kernel::time::table::TableAsofDriver;
use crate::kernel::time::window::WindowSpec;
use crate::kernel::tokens::Tokens;
use std::mem::MaybeUninit;
use std::sync::Arc;

/// Inline stack capacity for HORIZON JOIN right sides before falling back to reusable scratch.
const INLINE_HORIZON_SIDES: usize = 8;

/// Inline stack capacity for post-horizon native expression states per step call.
const INLINE_AGG_STATES: usize = 8;

/// FFI-held HORIZON driver with reusable scratch for plans with more than
/// [`INLINE_HORIZON_SIDES`] right sides.
pub struct HorizonHandle {
    driver: HorizonDriver,
    scratch: AcVec<usize>,
}

impl Renew for HorizonHandle {
    fn renew(&mut self, excess: &mut Excess) {
        self.driver.renew(excess);
        self.scratch.renew(excess);
    }
}

/// FFI-held fused HORIZON + GROUP BY driver with reusable scratch for right-side and expression
/// state resolution.
pub struct HorizonAggHandle {
    driver: HorizonAggDriver,
    scratch: AcVec<usize>,
    state_scratch: AcVec<usize>,
}

/// One post-horizon native expression stage, as Java writes it.
#[repr(C)]
#[derive(Copy, Clone)]
pub struct HorizonAggStageDesc {
    /// `0 = Filter`, `1 = Project`.
    pub kind: i32,
    /// Index into the `states` array passed to `step`, or `-1` for pure column-selection `Project`.
    pub state_slot: i32,
    /// `*const i32` column mapping for `Project` (`>= 0`: input column, `< 0`: `!root`), or 0 for `Filter`.
    pub columns: *const i32,
    /// Number of entries in `columns`.
    pub column_count: i64,
}

// NativeTimeJoins.java writes it at these places.
assert_layout!(
    HorizonAggStageDesc,
    24,
    kind = 0,
    state_slot = 4,
    columns = 8,
    column_count = 16
);

/// The search in a table, as Java writes it. Each `*_count` is that of the values at the
/// address before it.
#[repr(C)]
pub struct TableDesc {
    pub keys: *const KeyDesc,
    pub key_count: i64,
    /// The columns of a frame that the join returns.
    pub output: *const TypedColumn,
    pub output_count: i64,
    pub time: TypedColumn,
    /// The BOOLEAN column of the left side without which a row has no match, or a negative
    /// number.
    pub check: i32,
    pub is_filtered: i32,
}

// NativeTimeJoins.java writes or reads it at these places.
assert_layout!(
    TableDesc,
    48,
    keys = 0,
    key_count = 8,
    output = 16,
    output_count = 24,
    time = 32,
    check = 40,
    is_filtered = 44
);

/// A HORIZON JOIN, as Java writes it.
#[repr(C)]
pub struct HorizonDesc {
    pub offsets: *const i64,
    pub offset_count: i64,
    pub sides: *const SideDesc,
    pub side_count: i64,
    pub time: TypedColumn,
}

// NativeTimeJoins.java writes or reads it at these places.
assert_layout!(
    HorizonDesc,
    40,
    offsets = 0,
    offset_count = 8,
    sides = 16,
    side_count = 24,
    time = 32
);

/// A right side of a HORIZON JOIN, of a plan or of an execution.
#[repr(C)]
#[derive(Copy, Clone)]
pub struct SideDesc {
    /// The address of the specification of the side, or of the side itself.
    pub address: u64,
    pub is_table: i32,
    /// See [`AsofDesc::check`], of a collected side.
    pub check: i32,
}

// NativeTimeJoins.java writes or reads it at these places.
assert_layout!(SideDesc, 16, address = 0, is_table = 8, check = 12);

destroys! {
    qdb_time_destroy_right_spec: Shared<RightSpec>,
    qdb_time_destroy_right: Held<Side>,
    qdb_time_destroy_right_driver: Held<SideDriver>,
    qdb_time_destroy_table_spec: Shared<TableSpec>,
    qdb_time_destroy_table: Held<Table>,
    qdb_time_destroy_asof: Held<AsofDriver>,
    qdb_time_destroy_table_asof: Held<TableAsofDriver>,
    qdb_time_destroy_range_join: Held<RangeJoin>,
    qdb_time_destroy_range_driver: Held<RangeDriver>,
    qdb_time_destroy_horizon_spec: Shared<HorizonSpec>,
    qdb_time_destroy_horizon: Held<HorizonHandle>,
    qdb_time_destroy_horizon_agg_grouping: Held<HorizonGrouping>,
    qdb_time_destroy_horizon_agg_driver: Held<HorizonAggHandle>,
}

renews! {
    qdb_time_renew_table: Table,
    qdb_time_renew_asof: AsofDriver,
    qdb_time_renew_table_asof: TableAsofDriver,
    qdb_time_renew_range_join: RangeJoin,
    qdb_time_renew_range_driver: RangeDriver,
    qdb_time_renew_horizon: HorizonHandle,
}

// ---- right sides ----

#[no_mangle]
pub extern "C" fn qdb_time_create_right_spec(
    desc: *const RightDesc,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: Java passes a live allocator, which outlives the plan, and a description whose
    // addresses hold what their counts say, here and in all calls that make a specification.
    let run = || unsafe {
        make(desc, allocator, |desc, allocator| {
            shared(right_spec(desc, allocator)?, allocator)
        })
    };
    call(CONTEXT, run)
}

/// Makes a right side for `drivers` drivers and about `expected_rows` rows. `window` is the
/// WINDOW JOIN that it is of, or null.
#[no_mangle]
pub extern "C" fn qdb_time_create_right(
    spec: *const Shared<RightSpec>,
    window: *const Shared<WindowSpec>,
    allocator: *const QdbAllocator,
    expected_rows: i64,
    drivers: i32,
) -> i64 {
    // SAFETY: Java passes a live specification and the allocator of the execution, which
    // outlives it, here and in all calls that create an object.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            let rows = non_negative(expected_rows, "expected rows")?;
            let drivers = size(drivers as i64, "drivers")?;
            let window = window.as_ref().map(|window| &window.value);
            Side::new(&spec.value, window, rows, drivers, allocator)
        })
    };
    call(CONTEXT, run)
}

/// Makes the driver `number` of a right side, which count from 0.
#[no_mangle]
pub extern "C" fn qdb_time_create_right_driver(
    spec: *const Shared<RightSpec>,
    window: *const Shared<WindowSpec>,
    allocator: *const QdbAllocator,
    number: i32,
) -> i64 {
    // SAFETY: see `qdb_time_create_right`.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            let number = size(number as i64, "driver")?;
            let window = window.as_ref().map(|window| &*window.value);
            SideDriver::new(&spec.value, window, number, allocator)
        })
    };
    call(CONTEXT, run)
}

/// The tokens of a batch: those at `tokens`, or those from `first` on when it is null.
///
/// # Safety
/// `tokens` is null or has `rows` values.
unsafe fn tokens_at<'a>(tokens: *const u64, first: i64, rows: usize) -> KernelResult<Tokens<'a>> {
    if tokens.is_null() {
        let base = non_negative(first, "first token")?;
        if rows > 0 && base.checked_add((rows - 1) as u64).is_none() {
            return Err(KernelError::invalid("right row token overflow"));
        }
        return Ok(Tokens::From(base));
    }
    // SAFETY: forwarded to the caller.
    Ok(Tokens::Each(unsafe {
        values_at(tokens, rows as i64, "token")
    }?))
}

/// Keeps the rows of a batch, whose tokens order the rows of one time: those at `tokens`, or
/// those from `first_token` on. Returns whether no time and no key failed, see
/// [`qdb_time_right_failure`].
#[no_mangle]
pub extern "C" fn qdb_time_push_right(
    right: *const Held<Side>,
    driver: *mut Held<SideDriver>,
    columns: *const ColumnDesc,
    column_count: i32,
    lasting: *const u8,
    rows: i32,
    tokens: *const u64,
    first_token: i64,
) -> i64 {
    // SAFETY: the thread owns the driver, and Java describes the columns of its batch, here
    // and in all calls with a batch.
    let run = || unsafe {
        let (columns, lasting) = batch_at(columns, column_count, lasting)?;
        let rows = size(rows as i64, "rows")?;
        let tokens = tokens_at(tokens, first_token, rows)?;
        let right = &live(right, "right side")?.value.right;
        let driver = &mut live_mut(driver, "driver")?.value.right;
        driver.push(right, columns, rows, tokens, lasting)
    };
    call(CONTEXT, run)
}

/// The address of the error of the time or key that failed in the last push, or 0.
#[no_mangle]
pub extern "C" fn qdb_time_right_failure(driver: *const Held<SideDriver>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let driver = unsafe { live(driver, "driver") };
        driver.map(|driver| address_of(driver.value.right.failure()))
    })
}

/// Ends the input of a driver of a right side. Threads may do so at once.
#[no_mangle]
pub extern "C" fn qdb_time_finish_right(
    right: *const Held<Side>,
    driver: *mut Held<SideDriver>,
) -> i64 {
    // SAFETY: the thread owns the driver.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value.right;
        live(right, "right side")?.value.right.finish(driver)
    };
    call(CONTEXT, run)
}

/// Whether a row has no time, once every driver finished.
#[no_mangle]
pub extern "C" fn qdb_time_has_null_time(right: *const Held<Side>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes a live side.
        let right = unsafe { live(right, "right side") };
        right.map(|right| right.value.right.has_null_time())
    })
}

/// Plans the next round of a right side, once every task of the last one ended, and returns
/// its number of tasks, or 0 when the side is ready. `symbols` has the address of a
/// dictionary, or 0, for each column of a batch.
#[no_mangle]
pub extern "C" fn qdb_time_next_right_round(
    right: *const Held<Side>,
    symbols: *const u64,
    column_count: i32,
) -> i64 {
    // SAFETY: the dictionaries last as long as the side.
    let run = || unsafe {
        let symbols = values_at(symbols, column_count as i64, "dictionary")?;
        live(right, "right side")?.value.next_round(symbols)
    };
    call(CONTEXT, run)
}

/// Runs a task of the round.
#[no_mangle]
pub extern "C" fn qdb_time_merge_right(
    right: *const Held<Side>,
    driver: *mut Held<SideDriver>,
    task: i32,
) -> i64 {
    // SAFETY: the thread owns the driver.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        let task = size(task as i64, "task")?;
        live(right, "right side")?.value.merge(driver, task)
    };
    call(CONTEXT, run)
}

/// Resets a right side for another execution, freeing `excess` bytes or all it can.
#[no_mangle]
pub extern "C" fn qdb_time_renew_right(
    right: *mut Held<Side>,
    expected_rows: i64,
    drivers: i32,
    excess: i64,
) -> i64 {
    // SAFETY: the execution ended and no other thread reads the right side.
    let run = || unsafe {
        let rows = non_negative(expected_rows, "expected rows")?;
        let drivers = size(drivers as i64, "drivers")?;
        let mut excess = Excess::new(size(excess, "excess")?);
        live_mut(right, "right side")?
            .value
            .renew(rows, drivers, &mut excess)
    };
    call(CONTEXT, run)
}

/// Resets a driver of a right side for another execution of `right`, freeing `excess` bytes.
#[no_mangle]
pub extern "C" fn qdb_time_renew_right_driver(
    driver: *mut Held<SideDriver>,
    right: *mut Held<Side>,
    excess: i64,
) -> i64 {
    // SAFETY: the execution ended and no other thread uses `driver` or `right`.
    let run = || unsafe {
        let mut excess = Excess::new(size(excess, "excess")?);
        let right = &mut live_mut(right, "right side")?.value;
        live_mut(driver, "driver")?.value.renew(right, &mut excess);
        Ok(())
    };
    call(CONTEXT, run)
}

// ---- tables ----

/// # Safety
/// The addresses of `desc` hold what their counts say.
unsafe fn table_spec(desc: &TableDesc, allocator: &QdbAllocator) -> KernelResult<TableSpec> {
    // SAFETY: forwarded to the caller.
    let (keys, output) = unsafe {
        (
            values_at(desc.keys, desc.key_count, "key")?,
            values_at(desc.output, desc.output_count, "output column")?,
        )
    };
    let keys = Keys::new(keys, allocator)?;
    let parts = TableParts {
        output: &typed(output, allocator)?,
        time: column_of(desc.time)?,
        keys: &keys.parts,
        left_keys: &keys.left,
        right_keys: &keys.right,
        check: optional(desc.check),
        is_filtered: desc.is_filtered != 0,
    };
    TableSpec::new(parts, allocator)
}

#[no_mangle]
pub extern "C" fn qdb_time_create_table_spec(
    desc: *const TableDesc,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: see `qdb_time_create_right_spec`.
    let run = || unsafe {
        make(desc, allocator, |desc, allocator| {
            shared(table_spec(desc, allocator)?, allocator)
        })
    };
    call(CONTEXT, run)
}

/// Makes a table of its frames, see [`Table::new`]. `symbols` describes the symbol map of each key
/// column.
#[no_mangle]
pub extern "C" fn qdb_time_create_table(
    spec: *const Shared<TableSpec>,
    allocator: *const QdbAllocator,
    frames: *const FrameDesc,
    frame_count: i32,
    symbols: *const SymbolMapDesc,
    key_count: i32,
) -> i64 {
    // SAFETY: see `qdb_time_create_right`; the symbol maps last as long as the table.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            let frames = values_at(frames, frame_count as i64, "frame")?;
            let symbols = values_at(symbols, key_count as i64, "symbol map")?;
            if symbols.len() != spec.value.keys().parts().len() {
                return Err(KernelError::invalid("a key without its symbol map"));
            }
            Table::new(frames, symbols, allocator)
        })
    };
    call(CONTEXT, run)
}

/// Drops frame metadata and symbol map pointers of `table` while retaining vector capacities.
#[no_mangle]
pub extern "C" fn qdb_time_clear_table(table: *mut Held<Table>) -> i64 {
    // SAFETY: no driver reads `table` during release.
    let run = || unsafe {
        live_mut(table, "table")?.value.clear();
        Ok(())
    };
    call(CONTEXT, run)
}

/// Repopulates `table` for a new execution's `frames` and `symbols`.
#[no_mangle]
pub extern "C" fn qdb_time_reset_table(
    table: *mut Held<Table>,
    spec: *const Shared<TableSpec>,
    frames: *const FrameDesc,
    frame_count: i32,
    symbols: *const SymbolMapDesc,
    key_count: i32,
) -> i64 {
    // SAFETY: no driver reads `table` during reset, and `symbols` last as long as this execution.
    let run = || unsafe {
        let spec = &live(spec, "table specification")?.value;
        let frames = values_at(frames, frame_count as i64, "frame")?;
        let symbols = values_at(symbols, key_count as i64, "symbol map")?;
        if symbols.len() != spec.keys().parts().len() {
            return Err(KernelError::invalid("a key without its symbol map"));
        }
        live_mut(table, "table")?.value.reset(frames, symbols)
    };
    call(CONTEXT, run)
}

// ---- ASOF and LT JOIN ----

/// Makes a driver of an ASOF or LT JOIN over a collected side.
#[no_mangle]
pub extern "C" fn qdb_time_create_asof(
    spec: *const Shared<RightSpec>,
    allocator: *const QdbAllocator,
    desc: *const AsofDesc,
) -> i64 {
    // SAFETY: see `qdb_time_create_right`; the description is there for the call.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            let parts = live(desc, "description")?.parts()?;
            AsofDriver::new(&spec.value, &parts, allocator)
        })
    };
    call(CONTEXT, run)
}

/// Joins a left batch, see [`AsofDriver::join`].
#[no_mangle]
pub extern "C" fn qdb_time_join_asof(
    driver: *mut Held<AsofDriver>,
    right: *const Held<Side>,
    columns: *const ColumnDesc,
    column_count: i32,
    rows: i32,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: see `qdb_time_push_right`; the thread owns the output, here and in all calls
    // with one.
    let run = || unsafe {
        let columns = values_at(columns, column_count as i64, "column")?;
        let driver = &mut live_mut(driver, "driver")?.value;
        let (right, rows) = (&live(right, "right side")?.value, batch_rows(rows)?);
        driver.join(&right.right, columns, rows, output_at(batch)?)
    };
    call(CONTEXT, run)
}

/// Makes a driver of an ASOF or LT JOIN with a table.
#[no_mangle]
pub extern "C" fn qdb_time_create_table_asof(
    spec: *const Shared<TableSpec>,
    allocator: *const QdbAllocator,
    desc: *const AsofDesc,
) -> i64 {
    // SAFETY: see `qdb_time_create_asof`.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            let desc = live(desc, "description")?;
            let pairs = desc.pairs(allocator)?;
            let pairs = pairs
                .as_ref()
                .map(|(left, right)| PairColumns { left, right });
            TableAsofDriver::new(&spec.value, &desc.parts()?, pairs, allocator)
        })
    };
    call(CONTEXT, run)
}

/// Takes a left batch.
#[no_mangle]
pub extern "C" fn qdb_time_begin_table_asof(
    driver: *mut Held<TableAsofDriver>,
    table: *const Held<Table>,
    columns: *const ColumnDesc,
    column_count: i32,
    rows: i32,
) -> i64 {
    // SAFETY: see `qdb_time_push_right`.
    let run = || unsafe {
        let columns = values_at(columns, column_count as i64, "column")?;
        let driver = &mut live_mut(driver, "driver")?.value;
        driver.begin(&live(table, "table")?.value, columns, batch_rows(rows)?)
    };
    call(CONTEXT, run)
}

/// Goes on with the batch, see [`TableAsofDriver::next`], and returns the [`Progress`]:
/// [`Progress::NeedsInput`] asks for the frame [`qdb_time_asof_frame`], and
/// [`Progress::Evaluate`] for the values of the filter for the rows of the output.
#[no_mangle]
pub extern "C" fn qdb_time_next_table_asof(
    driver: *mut Held<TableAsofDriver>,
    table: *const Held<Table>,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns the driver, and the batch and the frame are still there.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        let progress = driver.next(&live(table, "table")?.value, output_at(batch)?)?;
        Ok(progress.code())
    };
    call(CONTEXT, run)
}

/// The number of the frame that the driver asks for.
#[no_mangle]
pub extern "C" fn qdb_time_asof_frame(driver: *const Held<TableAsofDriver>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let driver = unsafe { live(driver, "driver") };
        driver.map(|driver| driver.value.search_ref().wanted())
    })
}

/// Opens the frame that the driver asks for, which has `rows` rows.
#[no_mangle]
pub extern "C" fn qdb_time_open_asof_frame(
    driver: *mut Held<TableAsofDriver>,
    table: *const Held<Table>,
    frame: *const OpenFrameDesc,
) -> i64 {
    // SAFETY: the thread owns the driver, and the frame stays.
    let run = || unsafe {
        let search = live_mut(driver, "driver")?.value.search();
        let frame = live(frame, "frame")?.rows()?;
        search.open_frame(&live(table, "table")?.value, frame)
    };
    call(CONTEXT, run)
}

/// Whether the rows to filter are pairs, see [`TableAsofDriver::has_pairs`].
#[no_mangle]
pub extern "C" fn qdb_time_asof_has_pairs(driver: *const Held<TableAsofDriver>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let driver = unsafe { live(driver, "driver") };
        driver.map(|driver| driver.value.has_pairs())
    })
}

/// Takes the values of the filter, a BOOLEAN column.
#[no_mangle]
pub extern "C" fn qdb_time_resolve_asof(
    driver: *mut Held<TableAsofDriver>,
    values: *const ColumnDesc,
) -> i64 {
    // SAFETY: the thread owns the driver, and Java describes the column.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        driver.resolve(live(values, "values")?)
    };
    call(CONTEXT, run)
}

/// Closes the open frame, between two batches.
#[no_mangle]
pub extern "C" fn qdb_time_close_asof_frame(driver: *mut Held<TableAsofDriver>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let driver = unsafe { live_mut(driver, "driver") };
        driver.map(|driver| driver.value.search().close_frame())
    })
}

/// The rows of the table that the driver has read, for a plan that tells its work.
#[no_mangle]
pub extern "C" fn qdb_time_asof_rows_read(driver: *const Held<TableAsofDriver>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let driver = unsafe { live(driver, "driver") };
        driver.map(|driver| driver.value.search_ref().rows_read() as i64)
    })
}

// ---- Time-Range Partitioned Keyed ASOF and LT JOIN ----

/// Creates a shared time-range-partitioned keyed ASOF/LT join coordinator.
#[no_mangle]
pub extern "C" fn qdb_time_create_range_join(
    spec: *const Shared<TableSpec>,
    desc: *const AsofDesc,
    master_cols: *const TypedColumn,
    master_count: i32,
    max_width: i32,
    is_ordered: i32,
    has_prefix: i32,
    is_store_right: i32,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: Java passes live spec, desc, master columns, and allocator.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            let asof = live(desc, "description")?.parts()?;
            let master_raw = values_at(master_cols, master_count as i64, "master column")?;
            let master = typed(master_raw, allocator)?;
            let max_width = size(max_width as i64, "max width")?;
            RangeJoin::new(
                &spec.value,
                asof,
                &master,
                max_width,
                is_ordered != 0,
                has_prefix != 0,
                is_store_right != 0,
                allocator,
            )
        })
    };
    call(CONTEXT, run)
}

/// Configures `join` for a new execution over a right [`Table`].
#[no_mangle]
pub extern "C" fn qdb_time_reset_range_join_table(
    join: *mut Held<RangeJoin>,
    table: *const Held<Table>,
    is_ordered: i32,
    has_prefix: i32,
    prefix_end: i64,
    round_width: i32,
) -> i64 {
    // SAFETY: called single-threaded before Phase 0; `table` outlives this execution.
    let run = || unsafe {
        let join = &mut live_mut(join, "range join")?.value;
        let table = &live(table, "table")?.value;
        let width = size(round_width as i64, "round width")?;
        join.reset_table(table, is_ordered != 0, has_prefix != 0, prefix_end, width)
    };
    call(CONTEXT, run)
}

/// Configures `join` for a new execution over a finalized right [`SpliceStore`].
#[no_mangle]
pub extern "C" fn qdb_time_reset_range_join_store(
    join: *mut Held<RangeJoin>,
    store: *const Held<SpliceStore>,
    is_ordered: i32,
    has_prefix: i32,
    prefix_end: i64,
    round_width: i32,
) -> i64 {
    // SAFETY: called single-threaded before Phase 0; `store` and its dictionaries outlive execution.
    let run = || unsafe {
        let join = &mut live_mut(join, "range join")?.value;
        let store = &live(store, "splice store")?.value;
        let width = size(round_width as i64, "round width")?;
        join.reset_store(store, is_ordered != 0, has_prefix != 0, prefix_end, width)
    };
    call(CONTEXT, run)
}

/// Folds finished slots into multi-round carry state and prepares the next round.
#[no_mangle]
pub extern "C" fn qdb_time_advance_range_round(
    join: *mut Held<RangeJoin>,
    next_round_width: i32,
) -> i64 {
    // SAFETY: called single-threaded between rounds.
    let run = || unsafe {
        let join = &mut live_mut(join, "range join")?.value;
        let width = size(next_round_width as i64, "next round width")?;
        join.advance_round(width)
    };
    call(CONTEXT, run)
}

/// Creates a per-driver state for a time-range ASOF/LT join.
#[no_mangle]
pub extern "C" fn qdb_time_create_range_driver(
    join: *const Held<RangeJoin>,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: `join` and `allocator` are live.
    let run = || unsafe {
        make(join, allocator, |join, allocator| {
            RangeDriver::new(&join.value, allocator)
        })
    };
    call(CONTEXT, run)
}

/// Begins Phase 0 for one time-range slot.
#[no_mangle]
pub extern "C" fn qdb_time_range_begin_phase0(
    driver: *mut Held<RangeDriver>,
    join: *const Held<RangeJoin>,
    table: *const Held<Table>,
    store: *const Held<SpliceStore>,
    slot_idx: i32,
    right_from_excl: i64,
    right_to_incl: i64,
    is_first_no_prefix: i32,
    is_last_range: i32,
) -> i64 {
    // SAFETY: thread owns `driver`; `join`, `table`/`store` stay live.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "range driver")?.value;
        let join = &live(join, "range join")?.value;
        let table = if table.is_null() {
            None
        } else {
            Some(&live(table, "table")?.value)
        };
        let store = if store.is_null() {
            None
        } else {
            Some(&live(store, "splice store")?.value)
        };
        let slot = size(slot_idx as i64, "slot")?;
        driver.begin_phase0(
            join,
            table,
            store,
            slot,
            right_from_excl,
            right_to_incl,
            is_first_no_prefix != 0,
            is_last_range != 0,
        )
    };
    call(CONTEXT, run)
}

/// Begins a left batch inside Phase 0.
#[no_mangle]
pub extern "C" fn qdb_time_range_begin_batch(
    driver: *mut Held<RangeDriver>,
    join: *const Held<RangeJoin>,
    table: *const Held<Table>,
    columns: *const ColumnDesc,
    column_count: i32,
    rows: i32,
) -> i64 {
    // SAFETY: `columns` stays readable until `qdb_time_range_step_batch` finishes this batch.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "range driver")?.value;
        let join = &live(join, "range join")?.value;
        let table = if table.is_null() {
            None
        } else {
            Some(&live(table, "table")?.value)
        };
        let columns = values_at(columns, column_count as i64, "column")?;
        driver.begin_batch(join, table, columns, batch_rows(rows)?)
    };
    call(CONTEXT, run)
}

/// Steps the current Phase 0 left batch.
#[no_mangle]
pub extern "C" fn qdb_time_range_step_batch(
    driver: *mut Held<RangeDriver>,
    join: *const Held<RangeJoin>,
    table: *const Held<Table>,
    store: *const Held<SpliceStore>,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: open frame (if any), `columns`, `table`/`store`, and `batch` are live.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "range driver")?.value;
        let join = &live(join, "range join")?.value;
        let table = if table.is_null() {
            None
        } else {
            Some(&live(table, "table")?.value)
        };
        let store = if store.is_null() {
            None
        } else {
            Some(&live(store, "splice store")?.value)
        };
        driver.step_batch(join, table, store, output_at(batch)?)
    };
    call(CONTEXT, run)
}

/// Finishes Phase 0 for the driver's slot and publishes it with `Release` ordering.
#[no_mangle]
pub extern "C" fn qdb_time_range_finish_phase0(
    driver: *mut Held<RangeDriver>,
    join: *const Held<RangeJoin>,
    table: *const Held<Table>,
    store: *const Held<SpliceStore>,
) -> i64 {
    // SAFETY: open frame (if any) and `table`/`store` are live.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "range driver")?.value;
        let join = &live(join, "range join")?.value;
        let table = if table.is_null() {
            None
        } else {
            Some(&live(table, "table")?.value)
        };
        let store = if store.is_null() {
            None
        } else {
            Some(&live(store, "splice store")?.value)
        };
        driver.finish_phase0(join, table, store)
    };
    call(CONTEXT, run)
}

/// Begins Phase 1 lock-free resolution and emission for `slot_idx`.
#[no_mangle]
pub extern "C" fn qdb_time_range_begin_phase1(
    driver: *mut Held<RangeDriver>,
    join: *const Held<RangeJoin>,
    slot_idx: i32,
) -> i64 {
    // SAFETY: called after Phase 0 barrier; all slots are published.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "range driver")?.value;
        let join = &live(join, "range join")?.value;
        let slot = size(slot_idx as i64, "slot")?;
        driver.begin_phase1(join, slot)
    };
    call(CONTEXT, run)
}

/// Steps Phase 1 resolution, optional prefix scan, and output batch emission.
#[no_mangle]
pub extern "C" fn qdb_time_range_step_phase1(
    driver: *mut Held<RangeDriver>,
    join: *const Held<RangeJoin>,
    table: *const Held<Table>,
    store: *const Held<SpliceStore>,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: all slots are immutable during Phase 1; `table`/`store` and `batch` are live.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "range driver")?.value;
        let join = &live(join, "range join")?.value;
        let table = if table.is_null() {
            None
        } else {
            Some(&live(table, "table")?.value)
        };
        let store = if store.is_null() {
            None
        } else {
            Some(&live(store, "splice store")?.value)
        };
        driver.step_phase1(join, table, store, output_at(batch)?)
    };
    call(CONTEXT, run)
}

/// The number of the right frame that the range driver asks to open.
#[no_mangle]
pub extern "C" fn qdb_time_range_wanted_frame(driver: *const Held<RangeDriver>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns `driver`.
        let driver = unsafe { live(driver, "range driver") };
        driver.map(|d| d.value.wanted_frame() as i64)
    })
}

/// Opens the right frame requested by `STEP_NEED_FRAME`.
#[no_mangle]
pub extern "C" fn qdb_time_range_open_frame(
    driver: *mut Held<RangeDriver>,
    join: *const Held<RangeJoin>,
    table: *const Held<Table>,
    frame: *const OpenFrameDesc,
) -> i64 {
    // SAFETY: the thread owns `driver`, and the frame stays live while open.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "range driver")?.value;
        let join = &live(join, "range join")?.value;
        let table = &live(table, "table")?.value;
        let frame = live(frame, "frame")?.rows()?;
        driver.open_frame(join, table, frame)
    };
    call(CONTEXT, run)
}

/// Closes any open right frame on `driver`.
#[no_mangle]
pub extern "C" fn qdb_time_range_close_frame(driver: *mut Held<RangeDriver>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns `driver`.
        let driver = unsafe { live_mut(driver, "range driver") };
        driver.map(|d| d.value.close_frame())
    })
}

/// Snapshots any live raw frame indices from the open frame into `slot.kept` and closes the frame.
#[no_mangle]
pub extern "C" fn qdb_time_range_flush_open_frame(
    driver: *mut Held<RangeDriver>,
    join: *const Held<RangeJoin>,
) -> i64 {
    // SAFETY: the thread owns `driver` and its Phase 0 slot, and the open frame is readable.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "range driver")?.value;
        let join = &live(join, "range join")?.value;
        driver.flush_open_frame(join)
    };
    call(CONTEXT, run)
}

/// Total right rows read by `driver` (for `PlanAnalysis.Metric.SEARCHED_ROWS`).
#[no_mangle]
pub extern "C" fn qdb_time_range_rows_read(driver: *const Held<RangeDriver>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns `driver`.
        let driver = unsafe { live(driver, "range driver") };
        driver.map(|d| d.value.rows_read() as i64)
    })
}

// ---- HORIZON JOIN ----

/// # Safety
/// The addresses of `desc` hold what their counts say, and the sides live specifications.
unsafe fn horizon_spec(desc: &HorizonDesc, allocator: &QdbAllocator) -> KernelResult<HorizonSpec> {
    // SAFETY: forwarded to the caller, here and below.
    let (offsets, sides) = unsafe {
        (
            values_at(desc.offsets, desc.offset_count, "offset")?,
            values_at(desc.sides, desc.side_count, "side")?,
        )
    };
    let sides = sides.iter().map(|side| unsafe {
        Ok(if side.is_table != 0 {
            let table = live(side.address as *const Shared<TableSpec>, "table")?;
            HorizonSide::Table(Arc::clone(&table.value))
        } else {
            let right = live(side.address as *const Shared<RightSpec>, "right side")?;
            HorizonSide::Collected(Arc::clone(&right.value), optional(side.check))
        })
    });
    let sides = list_of(sides, allocator)?;
    HorizonSpec::new(column_of(desc.time)?, offsets, &sides, allocator)
}

#[no_mangle]
pub extern "C" fn qdb_time_create_horizon_spec(
    desc: *const HorizonDesc,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: see `qdb_time_create_right_spec`.
    let run = || unsafe {
        make(desc, allocator, |desc, allocator| {
            shared(horizon_spec(desc, allocator)?, allocator)
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_time_create_horizon(
    spec: *const Shared<HorizonSpec>,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: see `qdb_time_create_right`.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            Ok(HorizonHandle {
                driver: HorizonDriver::new(Arc::clone(&spec.value), allocator)?,
                scratch: AcVec::new_in(allocator.clone()),
            })
        })
    };
    call(CONTEXT, run)
}

/// Resolves the right sides of an execution without per-batch heap allocation: uses an inline
/// stack buffer for up to [`INLINE_HORIZON_SIDES`] sides and `scratch` for larger plans.
///
/// # Safety
/// `sides` holds `count` descriptions of live sides valid for the duration of `f`.
unsafe fn with_sides<R>(
    sides: *const SideDesc,
    count: i32,
    scratch: &mut AcVec<usize>,
    f: impl FnOnce(&[HorizonRight<'_>]) -> KernelResult<R>,
) -> KernelResult<R> {
    const {
        assert!(align_of::<HorizonRight<'_>>() <= align_of::<usize>());
    }
    // SAFETY: forwarded to the caller, here and below.
    let descs = unsafe { values_at(sides, count as i64, "side") }?;
    let resolve = |side: &SideDesc| -> KernelResult<HorizonRight<'_>> {
        unsafe {
            Ok(if side.is_table != 0 {
                HorizonRight::Table(&live(side.address as *const Held<Table>, "table")?.value)
            } else {
                let right = live(side.address as *const Held<Side>, "right side")?;
                HorizonRight::Collected(&right.value.right)
            })
        }
    };
    let len = descs.len();
    if len <= INLINE_HORIZON_SIDES {
        let mut inline = [MaybeUninit::<HorizonRight<'_>>::uninit(); INLINE_HORIZON_SIDES];
        for (slot, side) in inline.iter_mut().zip(descs) {
            slot.write(resolve(side)?);
        }
        // SAFETY: `0..len` are initialized `Copy` values.
        let slice = unsafe { std::slice::from_raw_parts(inline.as_ptr().cast(), len) };
        return f(slice);
    }
    let words_per = size_of::<HorizonRight<'_>>().div_ceil(size_of::<usize>());
    scratch.clear();
    scratch.resize(len * words_per, 0)?;
    let ptr = scratch.as_mut_ptr().cast::<HorizonRight<'_>>();
    for (at, side) in descs.iter().enumerate() {
        // SAFETY: `scratch` holds `len * words_per` `usize` words with alignment >= `HorizonRight`.
        unsafe { ptr.add(at).write(resolve(side)?) };
    }
    // SAFETY: `0..len` are initialized `Copy` values valid for the call; cleared immediately after.
    let slice = unsafe { std::slice::from_raw_parts(ptr, len) };
    let result = f(slice);
    scratch.clear();
    result
}

/// Takes a left batch.
#[no_mangle]
pub extern "C" fn qdb_time_begin_horizon(
    driver: *mut Held<HorizonHandle>,
    sides: *const SideDesc,
    side_count: i32,
    columns: *const ColumnDesc,
    column_count: i32,
    rows: i32,
) -> i64 {
    // SAFETY: see `qdb_time_push_right`; the sides are live.
    let run = || unsafe {
        let columns = values_at(columns, column_count as i64, "column")?;
        let rows = batch_rows(rows)?;
        let handle = &mut live_mut(driver, "driver")?.value;
        with_sides(sides, side_count, &mut handle.scratch, |rights| {
            handle.driver.begin(rights, columns, rows)
        })
    };
    call(CONTEXT, run)
}

/// Goes on with the batch, see [`HorizonDriver::next`], and returns the [`Progress`].
/// [`Progress::NeedsInput`] and [`Progress::Evaluate`] are about the side
/// [`qdb_time_horizon_side`], and the batch is done when that is none.
#[no_mangle]
pub extern "C" fn qdb_time_next_horizon(
    driver: *mut Held<HorizonHandle>,
    sides: *const SideDesc,
    side_count: i32,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: see `qdb_time_next_table_asof`; the sides are those that the batch began with.
    let run = || unsafe {
        let handle = &mut live_mut(driver, "driver")?.value;
        let batch = output_at(batch)?;
        with_sides(sides, side_count, &mut handle.scratch, |rights| {
            Ok(handle.driver.next(rights, batch)?.code())
        })
    };
    call(CONTEXT, run)
}

/// The number of the right side whose table the driver searches, or -1 between searches.
#[no_mangle]
pub extern "C" fn qdb_time_horizon_side(driver: *const Held<HorizonHandle>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let driver = unsafe { live(driver, "driver") };
        driver.map(|driver| {
            driver
                .value
                .driver
                .search_ref()
                .map_or(-1, |(side, _)| side as i64)
        })
    })
}

/// The number of the frame that the driver asks for, of the table of this side.
#[no_mangle]
pub extern "C" fn qdb_time_horizon_frame(driver: *const Held<HorizonHandle>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let driver = unsafe { live(driver, "driver") };
        let search = driver.and_then(horizon_search_ref);
        search.map(|search| search.wanted())
    })
}

fn horizon_search(driver: &mut Held<HorizonHandle>) -> KernelResult<&mut TableSearch> {
    let search = driver.value.driver.search().map(|(_, search)| search);
    search.ok_or_else(|| KernelError::invalid("a HORIZON JOIN that searches no table"))
}

fn horizon_search_ref(driver: &Held<HorizonHandle>) -> KernelResult<&TableSearch> {
    let search = driver.value.driver.search_ref().map(|(_, search)| search);
    search.ok_or_else(|| KernelError::invalid("a HORIZON JOIN that searches no table"))
}

/// Opens the frame that the driver asks for, of the table `table`, which has `rows` rows.
#[no_mangle]
pub extern "C" fn qdb_time_open_horizon_frame(
    driver: *mut Held<HorizonHandle>,
    table: *const Held<Table>,
    frame: *const OpenFrameDesc,
) -> i64 {
    // SAFETY: the thread owns the driver, and the frame stays.
    let run = || unsafe {
        let search = horizon_search(live_mut(driver, "driver")?)?;
        let frame = live(frame, "frame")?.rows()?;
        search.open_frame(&live(table, "table")?.value, frame)
    };
    call(CONTEXT, run)
}

/// Takes the values of the filter of the side that the driver asks for, a BOOLEAN column.
#[no_mangle]
pub extern "C" fn qdb_time_resolve_horizon(
    driver: *mut Held<HorizonHandle>,
    values: *const ColumnDesc,
) -> i64 {
    // SAFETY: the thread owns the driver, and Java describes the column.
    let run =
        || unsafe { horizon_search(live_mut(driver, "driver")?)?.resolve(live(values, "values")?) };
    call(CONTEXT, run)
}

/// Closes the open frames of all tables, between two batches.
#[no_mangle]
pub extern "C" fn qdb_time_close_horizon_frames(driver: *mut Held<HorizonHandle>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let driver = unsafe { live_mut(driver, "driver") };
        driver.map(|driver| driver.value.driver.close_frames())
    })
}

/// The rows of the tables that the driver has read, see [`qdb_time_asof_rows_read`].
#[no_mangle]
pub extern "C" fn qdb_time_horizon_rows_read(driver: *const Held<HorizonHandle>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let driver = unsafe { live(driver, "driver") };
        driver.map(|driver| driver.value.driver.rows_read() as i64)
    })
}

// ---- Fused HORIZON JOIN + GROUP BY ----

#[no_mangle]
pub extern "C" fn qdb_time_create_horizon_agg_grouping(
    group_spec: *const Shared<GroupSpec>,
    horizon_spec: *const Shared<HorizonSpec>,
    mode: i32,
    driver_count: i32,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: Java passes live shared specs and allocator.
    let run = || unsafe {
        make(group_spec, allocator, |group_spec, allocator| {
            let horizon_spec = live(horizon_spec, "horizon spec")?;
            let mode = SinkMode::from_code(mode)?;
            let drivers = size(driver_count as i64, "driver count")?.max(1);
            HorizonGrouping::new(
                Arc::clone(&group_spec.value),
                Arc::clone(&horizon_spec.value),
                mode,
                drivers,
                allocator,
            )
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_time_renew_horizon_agg_grouping(
    grouping: *mut Held<HorizonGrouping>,
    driver_count: i32,
    excess: i64,
) -> i64 {
    let run = || {
        // SAFETY: no other call uses `grouping` during renew.
        let grouping = unsafe { live_mut(grouping, "horizon agg grouping") }?;
        let drivers = size(driver_count as i64, "driver count")?.max(1);
        let excess = &mut excess_of(excess)?;
        grouping.value.renew(drivers, excess);
        Ok(())
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_time_create_horizon_agg_driver(
    horizon_spec: *const Shared<HorizonSpec>,
    group_spec: *const Shared<GroupSpec>,
    mode: i32,
    master_output_cols: i32,
    stages: *const HorizonAggStageDesc,
    stage_count: i32,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: Java passes live shared specs, stage descriptions, and allocator.
    let run = || unsafe {
        make(horizon_spec, allocator, |horizon_spec, allocator| {
            let group_spec = live(group_spec, "group spec")?;
            let mode = SinkMode::from_code(mode)?;
            let master_output_cols = size(master_output_cols as i64, "master output columns")?;
            let stage_descs = values_at(stages, stage_count as i64, "stage")?;
            let mut stage_specs = AcVec::with_capacity_in(stage_descs.len(), allocator.clone())?;
            for desc in stage_descs {
                let spec = match desc.kind {
                    0 => {
                        let slot = size(desc.state_slot as i64, "filter state slot")?;
                        StageSpec::Filter { state_slot: slot }
                    }
                    1 => {
                        let state_slot = if desc.state_slot < 0 {
                            None
                        } else {
                            Some(size(desc.state_slot as i64, "project state slot")?)
                        };
                        let columns = values_at(desc.columns, desc.column_count, "project column")?;
                        StageSpec::Project { state_slot, columns }
                    }
                    other => {
                        return Err(KernelError::invalid(format!(
                            "invalid horizon agg stage kind: {other}"
                        )));
                    }
                };
                stage_specs.push(spec)?;
            }
            Ok(HorizonAggHandle {
                driver: HorizonAggDriver::new(
                    Arc::clone(&horizon_spec.value),
                    Arc::clone(&group_spec.value),
                    mode,
                    master_output_cols,
                    &stage_specs,
                    allocator,
                )?,
                scratch: AcVec::new_in(allocator.clone()),
                state_scratch: AcVec::new_in(allocator.clone()),
            })
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_time_renew_horizon_agg_driver(
    driver: *mut Held<HorizonAggHandle>,
    grouping: *mut Held<HorizonGrouping>,
    excess: i64,
) -> i64 {
    let run = || {
        // SAFETY: no other call uses `driver` or `grouping` during renew.
        let driver = unsafe { live_mut(driver, "horizon agg driver") }?;
        let grouping = unsafe { live_mut(grouping, "horizon agg grouping") }?;
        let excess = &mut excess_of(excess)?;
        driver.value.driver.renew(&mut grouping.value, excess);
        driver.value.scratch.renew(excess);
        driver.value.state_scratch.renew(excess);
        Ok(())
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_time_begin_horizon_agg_morsel(
    driver: *mut Held<HorizonAggHandle>,
    morsel_ordinal: i32,
    morsel_order_number: i64,
    is_morsel_ordered: i32,
    is_single_driver: i32,
) -> i64 {
    let run = || {
        // SAFETY: the thread owns `driver`.
        let driver = &mut unsafe { live_mut(driver, "horizon agg driver") }?
            .value
            .driver;
        let ordinal = u32::try_from(morsel_ordinal).map_err(|_| {
            KernelError::invalid(format!("negative morsel ordinal {morsel_ordinal}"))
        })?;
        let order = size(morsel_order_number, "morsel order number")?;
        driver.begin_morsel(
            ordinal,
            order,
            is_morsel_ordered != 0,
            is_single_driver != 0,
        )
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_time_begin_horizon_agg(
    driver: *mut Held<HorizonAggHandle>,
    sides: *const SideDesc,
    side_count: i32,
    columns: *const ColumnDesc,
    column_count: i32,
    rows: i32,
) -> i64 {
    // SAFETY: Java keeps `columns` and `sides` live through `step`.
    let run = || unsafe {
        let columns = values_at(columns, column_count as i64, "column")?;
        let rows = batch_rows(rows)?;
        let handle = &mut live_mut(driver, "horizon agg driver")?.value;
        with_sides(sides, side_count, &mut handle.scratch, |rights| {
            handle.driver.begin(rights, columns, rows)
        })
    };
    call(CONTEXT, run)
}

/// Validates and borrows a slice of distinct mutable [`State`] pointers passed over FFI.
///
/// # Safety
/// Every non-null entry in `raw` points to a live, exclusively owned [`State`] valid for `f`.
unsafe fn with_states<R>(
    raw: *const *mut State,
    count: i32,
    scratch: &mut AcVec<usize>,
    f: impl FnOnce(&mut [&mut State]) -> KernelResult<R>,
) -> KernelResult<R> {
    // SAFETY: forwarded to the caller.
    let ptrs = unsafe { values_at(raw, count as i64, "expression state") }?;
    // Pairwise aliasing guard: Rust forbids aliasing `&mut State` even from hostile FFI input.
    for i in 0..ptrs.len() {
        let p = ptrs[i];
        if p.is_null() || !(p as usize).is_multiple_of(align_of::<State>()) {
            return Err(KernelError::invalid("null or misaligned expression state"));
        }
        for &q in &ptrs[i + 1..] {
            if std::ptr::eq(p, q) {
                return Err(KernelError::invalid(
                    "duplicate expression state pointer in horizon agg step",
                ));
            }
        }
    }
    if ptrs.len() <= INLINE_AGG_STATES {
        let mut inline = [const { MaybeUninit::<&mut State>::uninit() }; INLINE_AGG_STATES];
        for (slot, &ptr) in inline.iter_mut().zip(ptrs.iter()) {
            // SAFETY: non-null, aligned, distinct, and valid for `f` (caller).
            slot.write(unsafe { &mut *ptr });
        }
        // SAFETY: `0..ptrs.len()` are initialized.
        let slice = unsafe {
            std::slice::from_raw_parts_mut(inline.as_mut_ptr().cast::<&mut State>(), ptrs.len())
        };
        return f(slice);
    }
    const {
        assert!(size_of::<&mut State>() == size_of::<usize>());
        assert!(align_of::<&mut State>() == align_of::<usize>());
    }
    scratch.clear();
    scratch.resize(ptrs.len(), 0)?;
    let dst = scratch.as_mut_ptr().cast::<&mut State>();
    for (at, &ptr) in ptrs.iter().enumerate() {
        // SAFETY: `scratch` holds `ptrs.len()` `usize` words with matching size/alignment
        // for `&mut State`; `ptr` is non-null, aligned, distinct, and valid for `f`.
        unsafe { dst.add(at).write(&mut *ptr) };
    }
    // SAFETY: `0..ptrs.len()` are initialized `&mut State` values valid for `f`; cleared after.
    let slice = unsafe { std::slice::from_raw_parts_mut(dst, ptrs.len()) };
    let res = f(slice);
    scratch.clear();
    res
}

#[no_mangle]
pub extern "C" fn qdb_time_step_horizon_agg(
    grouping: *const Held<HorizonGrouping>,
    driver: *mut Held<HorizonAggHandle>,
    sides: *const SideDesc,
    side_count: i32,
    states: *const *mut State,
    state_count: i32,
    scratch_share: i64,
    chunk_batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: Java owns `driver`, `states`, and `chunk_batch` exclusively on this thread and
    // keeps `grouping` and `sides` live.
    let run = || unsafe {
        let grouping = &live(grouping, "horizon agg grouping")?.value;
        let HorizonAggHandle { driver, scratch, state_scratch } =
            &mut live_mut(driver, "horizon agg driver")?.value;
        let share = size(scratch_share, "scratch share")?;
        let batch = output_at(chunk_batch)?;
        with_sides(sides, side_count, scratch, |rights| {
            with_states(states, state_count, state_scratch, |states| {
                let res = driver.step(grouping, rights, states, share, batch)?;
                Ok(res.code())
            })
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_time_horizon_agg_side(driver: *const Held<HorizonAggHandle>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns `driver`.
        let driver = unsafe { live(driver, "horizon agg driver") };
        driver.map(|d| {
            d.value
                .driver
                .search_ref()
                .map_or(-1, |(side, _)| side as i64)
        })
    })
}

fn horizon_agg_search(driver: &mut Held<HorizonAggHandle>) -> KernelResult<&mut TableSearch> {
    driver
        .value
        .driver
        .search()
        .map(|(_, s)| s)
        .ok_or_else(|| KernelError::invalid("a fused HORIZON aggregate that searches no table"))
}

fn horizon_agg_search_ref(driver: &Held<HorizonAggHandle>) -> KernelResult<&TableSearch> {
    driver
        .value
        .driver
        .search_ref()
        .map(|(_, s)| s)
        .ok_or_else(|| KernelError::invalid("a fused HORIZON aggregate that searches no table"))
}

#[no_mangle]
pub extern "C" fn qdb_time_horizon_agg_frame(driver: *const Held<HorizonAggHandle>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns `driver`.
        let driver = unsafe { live(driver, "horizon agg driver") };
        driver
            .and_then(horizon_agg_search_ref)
            .map(TableSearch::wanted)
    })
}

#[no_mangle]
pub extern "C" fn qdb_time_open_horizon_agg_frame(
    driver: *mut Held<HorizonAggHandle>,
    table: *const Held<Table>,
    frame: *const OpenFrameDesc,
) -> i64 {
    // SAFETY: the thread owns `driver`, and `frame` stays live.
    let run = || unsafe {
        let search = horizon_agg_search(live_mut(driver, "horizon agg driver")?)?;
        let frame = live(frame, "frame")?.rows()?;
        search.open_frame(&live(table, "table")?.value, frame)
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_time_resolve_horizon_agg(
    driver: *mut Held<HorizonAggHandle>,
    values: *const ColumnDesc,
) -> i64 {
    // SAFETY: the thread owns `driver`, and Java describes `values`.
    let run = || unsafe {
        horizon_agg_search(live_mut(driver, "horizon agg driver")?)?
            .resolve(live(values, "values")?)
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_time_close_horizon_agg_frames(driver: *mut Held<HorizonAggHandle>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns `driver`.
        let driver = unsafe { live_mut(driver, "horizon agg driver") };
        driver.map(|d| d.value.driver.close_frames())
    })
}

#[no_mangle]
pub extern "C" fn qdb_time_horizon_agg_failure(driver: *const Held<HorizonAggHandle>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns `driver`.
        let driver = unsafe { live(driver, "horizon agg driver") };
        driver.map(|d| address_of(d.value.driver.failure()) as i64)
    })
}

#[no_mangle]
pub extern "C" fn qdb_time_horizon_agg_rows_read(driver: *const Held<HorizonAggHandle>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns `driver`.
        let driver = unsafe { live(driver, "horizon agg driver") };
        driver.map(|d| d.value.driver.rows_read() as i64)
    })
}

#[no_mangle]
pub extern "C" fn qdb_time_horizon_agg_expanded_rows(driver: *const Held<HorizonAggHandle>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns `driver`.
        let driver = unsafe { live(driver, "horizon agg driver") };
        driver.map(|d| d.value.driver.expanded_rows() as i64)
    })
}

#[no_mangle]
pub extern "C" fn qdb_time_horizon_agg_filtered_rows(driver: *const Held<HorizonAggHandle>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns `driver`.
        let driver = unsafe { live(driver, "horizon agg driver") };
        driver.map(|d| d.value.driver.filtered_rows() as i64)
    })
}

#[no_mangle]
pub extern "C" fn qdb_time_finish_horizon_agg(
    grouping: *const Held<HorizonGrouping>,
    driver: *mut Held<HorizonAggHandle>,
) -> i64 {
    // SAFETY: `grouping` is shared across threads; `driver` is owned by this thread.
    let run = || unsafe {
        let grouping = &live(grouping, "horizon agg grouping")?.value;
        let driver = &mut live_mut(driver, "horizon agg driver")?.value.driver;
        grouping.finish(driver).map(|n| n as i64)
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_time_next_horizon_agg_round(grouping: *const Held<HorizonGrouping>) -> i64 {
    // SAFETY: `next_round` runs alone between rounds.
    let run = || unsafe {
        let grouping = &live(grouping, "horizon agg grouping")?.value;
        grouping.next_round().map(|n| n as i64)
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_time_merge_horizon_agg(
    grouping: *const Held<HorizonGrouping>,
    driver: *mut Held<HorizonAggHandle>,
    task: i64,
) -> i64 {
    // SAFETY: each task runs once on a driver owned by this thread.
    let run = || unsafe {
        let grouping = &live(grouping, "horizon agg grouping")?.value;
        let driver = &mut live_mut(driver, "horizon agg driver")?.value.driver;
        let task = size(task, "task")?;
        grouping.merge(driver, task)
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_time_horizon_agg_parts(grouping: *const Held<HorizonGrouping>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the grouping is complete.
        let grouping = unsafe { live(grouping, "horizon agg grouping") }?;
        grouping.value.parts().map(|n| n as i64)
    })
}

#[no_mangle]
pub extern "C" fn qdb_time_horizon_agg_reader_next(
    reader: *mut Held<GroupReader>,
    grouping: *const Held<HorizonGrouping>,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns `reader` and `batch`, and `grouping` is complete.
    let run = || unsafe {
        let reader = &mut live_mut(reader, "group reader")?.value;
        let grouping = &live(grouping, "horizon agg grouping")?.value;
        let batch = output_at(batch)?;
        grouping.read_next(reader, batch).map(|p| p.code())
    };
    call(CONTEXT, run)
}
