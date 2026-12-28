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

//! The joins that keep the rows of both sides until their times have passed: ASOF and LT JOIN
//! on one thread, SPLICE JOIN and MARKOUT JOIN.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use super::{address_of, batch_at, batch_rows, column_of, destroys, output_at, renews};
use super::{AsofDesc, Keys, CONTEXT};
use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::boundary::{assert_layout, call, live, live_mut, read};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::held::{make, size, typed, values_at, Held, KeyDesc, TypedColumn};
#[cfg(doc)]
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::time::markout::{Markout, MarkoutDriver, MarkoutParts};
use crate::kernel::time::splice::ranges::{RangeDriver, Ranges, RangesParts, SideSource};
use crate::kernel::time::splice::store::{SpliceStore, SpliceStoreDriver};
use crate::kernel::time::splice::{Side, SideParts};
use crate::kernel::time::streamed::{StreamParts, StreamedAsof};
use crate::kernel::time::table::frames::Table;
use crate::kernel::time::table::slices::Slices;
use std::ptr::NonNull;

/// Both sides of a join, as Java writes them. Each `*_count` is that of the values at the
/// address before it.
#[repr(C)]
pub struct SweepDesc {
    pub keys: *const KeyDesc,
    pub key_count: i64,
    /// The columns of the sides that the join returns.
    pub left: *const TypedColumn,
    pub left_count: i64,
    pub right: *const TypedColumn,
    pub right_count: i64,
    /// The times of the sides. The one of the right side of a MARKOUT JOIN has the offsets.
    pub left_time: TypedColumn,
    pub right_time: TypedColumn,
}

// NativeSweepJoins.java writes or reads it at these places.
assert_layout!(
    SweepDesc,
    64,
    keys = 0,
    key_count = 8,
    left = 16,
    left_count = 24,
    right = 32,
    right_count = 40,
    left_time = 48,
    right_time = 56
);

/// What a [`SweepDesc`] describes.
struct Sides {
    keys: Keys,
    left: AcVec<(u32, SqlType)>,
    right: AcVec<(u32, SqlType)>,
    left_time: (u32, SqlType),
    right_time: (u32, SqlType),
}

impl SweepDesc {
    /// # Safety
    /// The addresses hold what their counts say.
    unsafe fn sides(&self, allocator: &QdbAllocator) -> KernelResult<Sides> {
        // SAFETY: forwarded to the caller.
        let (keys, left, right) = unsafe {
            (
                values_at(self.keys, self.key_count, "key")?,
                values_at(self.left, self.left_count, "left column")?,
                values_at(self.right, self.right_count, "right column")?,
            )
        };
        Ok(Sides {
            keys: Keys::new(keys, allocator)?,
            left: typed(left, allocator)?,
            right: typed(right, allocator)?,
            left_time: column_of(self.left_time)?,
            right_time: column_of(self.right_time)?,
        })
    }
}

destroys! {
    qdb_time_destroy_streamed: Held<StreamedAsof>,
    qdb_time_destroy_splice: Held<Ranges>,
    qdb_time_destroy_splice_driver: Held<RangeDriver>,
    qdb_time_destroy_splice_store: Held<SpliceStore>,
    qdb_time_destroy_splice_store_driver: Held<SpliceStoreDriver>,
    qdb_time_destroy_markout: Held<Markout>,
    qdb_time_destroy_markout_driver: Held<MarkoutDriver>,
}

// ---- ASOF and LT JOIN on one thread ----

#[no_mangle]
pub extern "C" fn qdb_time_create_streamed(
    desc: *const SweepDesc,
    allocator: *const QdbAllocator,
    asof: *const AsofDesc,
) -> i64 {
    // SAFETY: Java passes the allocator of the execution, which outlives the join, and
    // descriptions whose addresses hold what their counts say, here and in all calls that
    // create a join.
    let run = || unsafe {
        make(desc, allocator, |desc, allocator| {
            let sides = desc.sides(allocator)?;
            let parts = StreamParts {
                keys: &sides.keys.parts,
                left_keys: &sides.keys.left,
                right_keys: &sides.keys.right,
                output: &sides.right,
                right_time: sides.right_time,
            };
            StreamedAsof::new(live(asof, "description")?.parts()?, parts, allocator)
        })
    };
    call(CONTEXT, run)
}

/// Takes a right batch.
#[no_mangle]
pub extern "C" fn qdb_time_push_streamed(
    join: *mut Held<StreamedAsof>,
    columns: *const ColumnDesc,
    column_count: i32,
    lasting: *const u8,
    rows: i32,
) -> i64 {
    // SAFETY: the thread owns the join, and Java describes the columns of its batch, here and
    // in all calls with a batch.
    let run = || unsafe {
        let (columns, lasting) = batch_at(columns, column_count, lasting)?;
        let join = &mut live_mut(join, "join")?.value;
        join.push(columns, batch_rows(rows)?, lasting)
    };
    call(CONTEXT, run)
}

/// Tells that the right side has no more rows.
#[no_mangle]
pub extern "C" fn qdb_time_finish_streamed(join: *mut Held<StreamedAsof>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the join.
        let join = unsafe { live_mut(join, "join") };
        join.map(|join| join.value.finish())
    })
}

/// Whether a row of the right side has no time.
#[no_mangle]
pub extern "C" fn qdb_time_streamed_has_null_time(join: *const Held<StreamedAsof>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the join.
        let join = unsafe { live(join, "join") };
        join.map(|join| join.value.has_null_time())
    })
}

/// Takes a left batch.
#[no_mangle]
pub extern "C" fn qdb_time_begin_streamed(
    join: *mut Held<StreamedAsof>,
    columns: *const ColumnDesc,
    column_count: i32,
    rows: i32,
) -> i64 {
    // SAFETY: see `qdb_time_push_streamed`; the batch stays until its output is read.
    let run = || unsafe {
        let columns = values_at(columns, column_count as i64, "column")?;
        let join = &mut live_mut(join, "join")?.value;
        join.begin(columns, batch_rows(rows)?)
    };
    call(CONTEXT, run)
}

/// Goes on with the left batch, see [`StreamedAsof::next`], and returns the [`Progress`].
#[no_mangle]
pub extern "C" fn qdb_time_next_streamed(
    join: *mut Held<StreamedAsof>,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns the join and the output, here and in all calls with one, and the
    // left batch is still there.
    let run = || unsafe {
        let join = &mut live_mut(join, "join")?.value;
        Ok(join.next(output_at(batch)?)?.code())
    };
    call(CONTEXT, run)
}

/// How many rows of the left batch have their match.
#[no_mangle]
pub extern "C" fn qdb_time_streamed_matched(join: *const Held<StreamedAsof>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the join.
        let join = unsafe { live(join, "join") };
        join.map(|join| join.value.matched())
    })
}

/// Ends the left batch with the rows that have their match, see [`StreamedAsof::cut`].
#[no_mangle]
pub extern "C" fn qdb_time_cut_streamed(
    join: *mut Held<StreamedAsof>,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: see `qdb_time_next_streamed`.
    let run = || unsafe { live_mut(join, "join")?.value.cut(output_at(batch)?) };
    call(CONTEXT, run)
}

// ---- SPLICE JOIN ----

/// Side source kinds in [`RangesDesc`].
pub const SIDE_STREAM: i32 = 0;
pub const SIDE_TABLE: i32 = 1;
pub const SIDE_STORE: i32 = 2;

/// A materialized side of a SPLICE JOIN, as Java writes it.
#[repr(C)]
pub struct StoreDesc {
    /// Columns that the store keeps (output, keys, and time).
    pub columns: *const TypedColumn,
    pub column_count: i64,
    /// Timestamp column `(index, type)` in upstream batches.
    pub time: TypedColumn,
    /// Total column count of upstream batches.
    pub batch_columns: i32,
}

// NativeSweepJoins.java writes or reads it at these places.
assert_layout!(
    StoreDesc,
    32,
    columns = 0,
    column_count = 8,
    time = 16,
    batch_columns = 24
);

/// How the drivers share a SPLICE JOIN, as Java writes it.
#[repr(C)]
pub struct RangesDesc {
    /// The right table when both sides are tables (for static symbol maps), or null.
    pub table: *const Held<Table>,
    /// Finalized left [`SpliceStore`] when `left_kind == SIDE_STORE`, or null.
    pub left_store: *const Held<SpliceStore>,
    /// Finalized right [`SpliceStore`] when `right_kind == SIDE_STORE`, or null.
    pub right_store: *const Held<SpliceStore>,
    /// Source kind of each side: [`SIDE_STREAM`], [`SIDE_TABLE`], or [`SIDE_STORE`].
    pub left_kind: i32,
    pub right_kind: i32,
    /// Timestamp column in frames of each side when [`SIDE_TABLE`].
    pub left_time: i32,
    pub right_time: i32,
    /// The number of ranges, and how many of them drivers sweep at once.
    pub count: i64,
    pub width: i64,
    pub is_ordered: i64,
}

// NativeSweepJoins.java writes or reads it at these places.
assert_layout!(
    RangesDesc,
    64,
    table = 0,
    left_store = 8,
    right_store = 16,
    left_kind = 24,
    right_kind = 28,
    left_time = 32,
    right_time = 36,
    count = 40,
    width = 48,
    is_ordered = 56
);

unsafe fn parse_splice_sources(ranges: Option<&RangesDesc>) -> KernelResult<[SideSource; 2]> {
    match ranges {
        None => Ok([SideSource::Stream, SideSource::Stream]),
        Some(ranges) => {
            let left = match ranges.left_kind {
                SIDE_STREAM => SideSource::Stream,
                SIDE_TABLE => SideSource::Table {
                    time: size(ranges.left_time as i64, "column")? as u32,
                    symbols: None,
                },
                SIDE_STORE => {
                    SideSource::Store(&live(ranges.left_store, "left splice store")?.value)
                }
                _ => return Err(KernelError::invalid("unknown left splice side kind")),
            };
            let right = match ranges.right_kind {
                SIDE_STREAM => SideSource::Stream,
                SIDE_TABLE => {
                    let symbols = if ranges.left_kind == SIDE_TABLE && !ranges.table.is_null() {
                        Some(NonNull::from(live(ranges.table, "table")?.value.symbols()))
                    } else {
                        None
                    };
                    SideSource::Table {
                        time: size(ranges.right_time as i64, "column")? as u32,
                        symbols,
                    }
                }
                SIDE_STORE => {
                    SideSource::Store(&live(ranges.right_store, "right splice store")?.value)
                }
                _ => return Err(KernelError::invalid("unknown right splice side kind")),
            };
            Ok([left, right])
        }
    }
}

/// Makes a join, of one range whose sides may have any dictionaries when `ranges` is null.
#[no_mangle]
pub extern "C" fn qdb_time_create_splice(
    desc: *const SweepDesc,
    allocator: *const QdbAllocator,
    ranges: *const RangesDesc,
) -> i64 {
    // SAFETY: see `qdb_time_create_streamed`. Any table or store outlives the join.
    let run = || unsafe {
        make(desc, allocator, |desc, allocator| {
            let ranges = (!ranges.is_null())
                .then(|| live(ranges, "ranges"))
                .transpose()?;
            let sides = desc.sides(allocator)?;
            let sources = parse_splice_sources(ranges)?;
            let count = |count: fn(&RangesDesc) -> i64| size(ranges.map_or(1, count), "ranges");
            let parts = RangesParts {
                keys: &sides.keys.parts,
                left: SideParts {
                    output: &sides.left,
                    time: sides.left_time,
                    keys: &sides.keys.left,
                },
                right: SideParts {
                    output: &sides.right,
                    time: sides.right_time,
                    keys: &sides.keys.right,
                },
                count: count(|ranges| ranges.count)?,
                width: count(|ranges| ranges.width)?,
                is_ordered: ranges.is_some_and(|ranges| ranges.is_ordered != 0),
                sources,
            };
            Ranges::new(parts, allocator)
        })
    };
    call(CONTEXT, run)
}

/// Plans the next round, see [`Ranges::next_round`], and returns its number of tasks.
#[no_mangle]
pub extern "C" fn qdb_time_next_splice_round(join: *const Held<Ranges>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: every task of the last round ended, and no driver goes on with one.
        let join = unsafe { live(join, "join") };
        join.and_then(|join| join.value.next_round())
    })
}

/// How many of the ranges, from the first one on, tasks took so far.
#[no_mangle]
pub extern "C" fn qdb_time_splice_ranges(join: *const Held<Ranges>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the join is alive.
        let join = unsafe { live(join, "join") };
        join.and_then(|join| join.value.planned())
    })
}

#[no_mangle]
pub extern "C" fn qdb_time_create_splice_driver(allocator: *const QdbAllocator) -> i64 {
    // SAFETY: Java passes an allocator that outlives the driver.
    let run = || unsafe {
        make(allocator, allocator, |_, allocator| {
            Ok(RangeDriver::new(allocator))
        })
    };
    call(CONTEXT, run)
}

renews! {
    qdb_time_renew_splice: Ranges,
    qdb_time_renew_splice_driver: RangeDriver,
    qdb_time_renew_splice_store: SpliceStore,
    qdb_time_renew_splice_store_driver: SpliceStoreDriver,
    qdb_time_renew_markout: Markout,
    qdb_time_renew_markout_driver: MarkoutDriver,
}

/// Clears table references and round state of `join` before releasing its tables.
#[no_mangle]
pub extern "C" fn qdb_time_clear_splice(join: *mut Held<Ranges>) -> i64 {
    // SAFETY: no driver uses `join` during release.
    let run = || unsafe {
        live_mut(join, "join")?.value.clear_tables();
        Ok(())
    };
    call(CONTEXT, run)
}

/// Reconfigures `join` for a new execution's `ranges` (or a single non-table range when null).
#[no_mangle]
pub extern "C" fn qdb_time_reset_splice(join: *mut Held<Ranges>, ranges: *const RangesDesc) -> i64 {
    // SAFETY: no driver uses `join` during reset, and any described table/store outlives this execution.
    let run = || unsafe {
        let join = live_mut(join, "join")?;
        let ranges = (!ranges.is_null())
            .then(|| live(ranges, "ranges"))
            .transpose()?;
        let sources = parse_splice_sources(ranges)?;
        let count = |count: fn(&RangesDesc) -> i64| size(ranges.map_or(1, count), "ranges");
        join.value.reset(
            count(|r| r.count)?,
            count(|r| r.width)?,
            ranges.is_some_and(|r| r.is_ordered != 0),
            sources,
        )
    };
    call(CONTEXT, run)
}

/// Begins a task of the round, and returns the number of the range whose rows it takes, or -1.
#[no_mangle]
pub extern "C" fn qdb_time_begin_splice(
    driver: *mut Held<RangeDriver>,
    join: *const Held<Ranges>,
    task: i32,
) -> i64 {
    // SAFETY: the thread owns the driver, here and in all calls with one, and it alone has the
    // task until the round ends.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        let (join, task) = (&live(join, "join")?.value, size(task as i64, "task")?);
        Ok(driver.begin(join, task)?.map_or(-1, |range| range as i64))
    };
    call(CONTEXT, run)
}

/// Begins to read the rows of the range from the tables or stores of each side, see
/// [`RangeDriver::begin_rows`].
#[no_mangle]
pub extern "C" fn qdb_time_begin_splice_rows(
    driver: *mut Held<RangeDriver>,
    join: *const Held<Ranges>,
    left_from: i64,
    left_to: i64,
    right_from: i64,
    right_to: i64,
    include_nulls: i32,
) -> i64 {
    // SAFETY: the thread owns the driver.
    let run = || unsafe {
        let (driver, join) = (live_mut(driver, "driver")?, live(join, "join")?);
        let times = [(left_from, left_to), (right_from, right_to)];
        driver
            .value
            .begin_rows(&join.value, times, include_nulls != 0)
    };
    call(CONTEXT, run)
}

/// Pulls the next batch from a materialized [`SpliceStore`] side into the active sweep, returning
/// 1 if a batch was pushed or 0 after finishing the exhausted side.
#[no_mangle]
pub extern "C" fn qdb_time_push_splice_from_store(
    driver: *mut Held<RangeDriver>,
    join: *const Held<Ranges>,
    is_right: i32,
) -> i64 {
    // SAFETY: the thread owns the driver and the join outlives the call.
    let run = || unsafe {
        let (driver, join) = (live_mut(driver, "driver")?, live(join, "join")?);
        driver.value.push_from_store(&join.value, side_of(is_right))
    };
    call(CONTEXT, run)
}

/// The slices by which the driver reads the table of a side. They stay where they are as long as
/// the driver does.
#[no_mangle]
pub extern "C" fn qdb_time_splice_slices(
    driver: *mut Held<RangeDriver>,
    join: *const Held<Ranges>,
    is_right: i32,
) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver and reads the shared join.
        let (driver, join) = unsafe { (live_mut(driver, "driver")?, live(join, "join")?) };
        driver
            .value
            .slices(&join.value, side_of(is_right))
            .map(|slices| slices as *mut Slices)
    })
}

/// Takes a batch of a side of the range.
#[no_mangle]
pub extern "C" fn qdb_time_push_splice(
    driver: *mut Held<RangeDriver>,
    join: *const Held<Ranges>,
    is_right: i32,
    columns: *const ColumnDesc,
    column_count: i32,
    lasting: *const u8,
    rows: i32,
) -> i64 {
    // SAFETY: see `qdb_time_push_streamed`.
    let run = || unsafe {
        let (columns, lasting) = batch_at(columns, column_count, lasting)?;
        let (join, rows) = (&live(join, "join")?.value, batch_rows(rows)?);
        let driver = &mut live_mut(driver, "driver")?.value;
        driver.push(join, side_of(is_right), columns, rows, lasting)
    };
    call(CONTEXT, run)
}

/// Tells that the range has no more rows of a side: it has none, or the next one failed.
#[no_mangle]
pub extern "C" fn qdb_time_finish_splice(
    driver: *mut Held<RangeDriver>,
    join: *const Held<Ranges>,
    is_right: i32,
    is_failed: i32,
) -> i64 {
    let run = || {
        // SAFETY: the thread owns the driver and `join` is live.
        let driver = unsafe { &mut live_mut(driver, "driver")?.value };
        let join = unsafe { &live(join, "join")?.value };
        if is_failed != 0 {
            driver.fail(join, side_of(is_right))
        } else {
            driver.finish(join, side_of(is_right))
        }
    };
    call(CONTEXT, run)
}

/// Ends the last stage of the task and begins the next one, see [`RangeDriver::begin_stage`].
/// Returns the number of its batches. Without one the task waits for the side
/// [`qdb_time_splice_side`], or is over when that is none.
#[no_mangle]
pub extern "C" fn qdb_time_begin_splice_stage(
    driver: *mut Held<RangeDriver>,
    join: *const Held<Ranges>,
    wanted: i64,
) -> i64 {
    // SAFETY: the thread owns the driver.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        driver.begin_stage(&live(join, "join")?.value, size(wanted, "rows")?)
    };
    call(CONTEXT, run)
}

/// The side that the task waits for: 0 for the left one, 1 for the right one, or -1.
#[no_mangle]
pub extern "C" fn qdb_time_splice_side(driver: *const Held<RangeDriver>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let driver = unsafe { live(driver, "driver") };
        driver.map(|driver| driver.value.waits_for().map_or(-1, |side| side as i64))
    })
}

/// The address of the error at which the join is over, or 0, once the task is over.
#[no_mangle]
pub extern "C" fn qdb_time_splice_failure(driver: *const Held<RangeDriver>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let driver = unsafe { live(driver, "driver") };
        driver.map(|driver| address_of(driver.value.failure()))
    })
}

/// The side whose error ended the join: 0 for left, 1 for right, or -1 for none.
#[no_mangle]
pub extern "C" fn qdb_time_splice_failed_side(driver: *const Held<RangeDriver>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let driver = unsafe { live(driver, "driver") };
        driver.map(|driver| driver.value.failed_side().map_or(-1, |side| side as i64))
    })
}

/// Writes the batch `at` of the stage to `batch`.
#[no_mangle]
pub extern "C" fn qdb_time_read_splice(
    driver: *mut Held<RangeDriver>,
    join: *const Held<Ranges>,
    at: i32,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns the driver, `join` is live, and the lasting texts and the
    // dictionaries are still there.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        let join = &live(join, "join")?.value;
        driver.read(join, size(at as i64, "batch")?, output_at(batch)?)
    };
    call(CONTEXT, run)
}

fn side_of(is_right: i32) -> Side {
    if is_right != 0 {
        Side::Right
    } else {
        Side::Left
    }
}

// ---- SPLICE STORE ----

#[no_mangle]
pub extern "C" fn qdb_time_create_splice_store(
    desc: *const StoreDesc,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: Java passes a valid `StoreDesc` and an allocator outliving the store.
    let run = || unsafe {
        make(desc, allocator, |desc, allocator| {
            let columns = values_at(desc.columns, desc.column_count, "column")?;
            let columns = typed(columns, allocator)?;
            let time = column_of(desc.time)?;
            let batch_columns = size(desc.batch_columns as i64, "column count")?;
            SpliceStore::new(&columns, time, batch_columns, allocator)
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_time_create_splice_store_driver(
    store: *const Held<SpliceStore>,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: `store` is live for the call and `allocator` outlives the driver.
    let run = || unsafe {
        make(store, allocator, |store, allocator| {
            SpliceStoreDriver::new(&store.value, allocator)
        })
    };
    call(CONTEXT, run)
}

/// Appends one upstream batch tagged with `morsel_ordinal` into the build driver's local chunks.
#[no_mangle]
pub extern "C" fn qdb_time_push_splice_store(
    driver: *mut Held<SpliceStoreDriver>,
    store: *const Held<SpliceStore>,
    morsel_ordinal: i64,
    columns: *const ColumnDesc,
    column_count: i32,
    rows: i32,
) -> i64 {
    // SAFETY: the thread owns `driver`; `columns` describes `rows` readable rows.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "splice store driver")?.value;
        let store = &live(store, "splice store")?.value;
        let ordinal = size(morsel_ordinal, "morsel ordinal")? as u64;
        let columns = values_at(columns, column_count as i64, "column")?;
        let rows = batch_rows(rows)?;
        driver.push(store, ordinal, columns, rows)
    };
    call(CONTEXT, run)
}

/// Transfers the build driver's chunks into `store` under `store`'s mutex.
#[no_mangle]
pub extern "C" fn qdb_time_finish_splice_store(
    driver: *mut Held<SpliceStoreDriver>,
    store: *const Held<SpliceStore>,
) -> i64 {
    // SAFETY: the thread owns `driver` and `store` is alive.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "splice store driver")?.value;
        let store = &live(store, "splice store")?.value;
        store.finish(driver)
    };
    call(CONTEXT, run)
}

/// Finalizes `store` once every build driver has finished, recording optional widest `SYMBOL`
/// dictionaries (`dictionaries` may be null when `dictionary_count == 0`). When `failed_morsel >= 0`,
/// truncates chunks after `failed_morsel` and marks a deferred row failure after the last retained row.
#[no_mangle]
pub extern "C" fn qdb_time_finalize_splice_store(
    store: *mut Held<SpliceStore>,
    dictionaries: *const u64,
    dictionary_count: i32,
    failed_morsel: i64,
) -> i64 {
    // SAFETY: no driver is mutating or reading `store` during finalization.
    let run = || unsafe {
        let store = &mut live_mut(store, "splice store")?.value;
        let dicts = if dictionary_count == 0 {
            &[]
        } else {
            values_at(dictionaries, dictionary_count as i64, "dictionary")?
        };
        let failure_morsel = if failed_morsel < 0 {
            None
        } else {
            Some(failed_morsel as u64)
        };
        store.finalize_with_failure(dicts, failure_morsel)
    };
    call(CONTEXT, run)
}

/// Returns the total row count of a finalized [`SpliceStore`].
#[no_mangle]
pub extern "C" fn qdb_time_splice_store_rows(store: *const Held<SpliceStore>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: `store` is alive.
        let store = unsafe { live(store, "splice store") }?;
        if !store.value.is_finalized() {
            return Err(KernelError::invalid("splice store is not finalized"));
        }
        i64::try_from(store.value.total_rows())
            .map_err(|_| KernelError::query("splice store row count overflow"))
    })
}

/// Writes the timestamp of `row` in finalized `store` into `*out_time`.
/// Uses an out-parameter because `NULL_TIME` (`i64::MIN`) collides with `FAILED`.
#[no_mangle]
pub extern "C" fn qdb_time_splice_store_time_at(
    store: *const Held<SpliceStore>,
    row: i64,
    out_time: *mut i64,
) -> i64 {
    read(CONTEXT, || {
        // SAFETY: finalized `store` is immutable; `out_time` points to a writable `i64`.
        let store = unsafe { live(store, "splice store") }?;
        let out = unsafe { live_mut(out_time, "out time") }?;
        let row = size(row, "row")? as u64;
        *out = store.value.time_at_row(row)?;
        Ok(())
    })
}

// ---- MARKOUT JOIN ----

#[no_mangle]
pub extern "C" fn qdb_time_create_markout(
    desc: *const SweepDesc,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: see `qdb_time_create_streamed`.
    let run = || unsafe {
        make(desc, allocator, |desc, allocator| {
            let sides = desc.sides(allocator)?;
            let parts = MarkoutParts {
                left: &sides.left,
                right: &sides.right,
                time: sides.left_time,
                offset: sides.right_time,
            };
            Markout::new(parts, allocator)
        })
    };
    call(CONTEXT, run)
}

/// Takes a batch of the offsets, all of which come before the first left row, and returns
/// whether the join ended due to an offset cell error.
#[no_mangle]
pub extern "C" fn qdb_time_push_markout_offsets(
    join: *mut Held<Markout>,
    columns: *const ColumnDesc,
    column_count: i32,
    lasting: *const u8,
    rows: i32,
) -> i64 {
    // SAFETY: see `qdb_time_push_streamed`.
    let run = || unsafe {
        let (columns, lasting) = batch_at(columns, column_count, lasting)?;
        let join = &mut live_mut(join, "join")?.value;
        join.push_offsets(columns, batch_rows(rows)?, lasting)
    };
    call(CONTEXT, run)
}

/// Takes a left batch, while no driver has a task, and returns whether the join takes more.
#[no_mangle]
pub extern "C" fn qdb_time_push_markout(
    join: *mut Held<Markout>,
    columns: *const ColumnDesc,
    column_count: i32,
    lasting: *const u8,
    rows: i32,
) -> i64 {
    // SAFETY: see `qdb_time_push_streamed`.
    let run = || unsafe {
        let (columns, lasting) = batch_at(columns, column_count, lasting)?;
        let join = &mut live_mut(join, "join")?.value;
        join.push(columns, batch_rows(rows)?, lasting)
    };
    call(CONTEXT, run)
}

/// Tells that the left side has no more rows.
#[no_mangle]
pub extern "C" fn qdb_time_finish_markout(join: *mut Held<Markout>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the join.
        let join = unsafe { live_mut(join, "join") };
        join.map(|join| join.value.finish())
    })
}

/// Ends the last stage, once every driver is done with its tasks, and begins the next one,
/// see [`Markout::begin_stage`]. Returns the number of its tasks: with none the join needs more
/// left rows, or is over once the left side ended.
#[no_mangle]
pub extern "C" fn qdb_time_begin_markout_stage(join: *mut Held<Markout>, wanted: i64) -> i64 {
    // SAFETY: the thread owns the join, and no driver has a task.
    let run = || unsafe {
        let join = &mut live_mut(join, "join")?.value;
        join.begin_stage(size(wanted, "rows")?)
    };
    call(CONTEXT, run)
}

/// The address of the error at which the join is over, or 0, see [`Markout::failure`].
#[no_mangle]
pub extern "C" fn qdb_time_markout_failure(join: *const Held<Markout>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the join.
        let join = unsafe { live(join, "join") };
        join.map(|join| address_of(join.value.failure()))
    })
}

#[no_mangle]
pub extern "C" fn qdb_time_create_markout_driver(allocator: *const QdbAllocator) -> i64 {
    // SAFETY: Java passes the allocator of the execution, which outlives the driver.
    let run = || unsafe {
        make(allocator, allocator, |_, allocator| {
            Ok(MarkoutDriver::new(allocator))
        })
    };
    call(CONTEXT, run)
}

/// Begins with a task of the stage. Drivers may do so at once.
#[no_mangle]
pub extern "C" fn qdb_time_begin_markout(
    driver: *mut Held<MarkoutDriver>,
    join: *const Held<Markout>,
    task: i32,
) -> i64 {
    // SAFETY: the thread owns the driver.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        driver.begin(&live(join, "join")?.value, size(task as i64, "task")?)
    };
    call(CONTEXT, run)
}

/// Writes the next rows of the task to `batch`, see [`MarkoutDriver::next`], and returns the
/// [`Progress`].
#[no_mangle]
pub extern "C" fn qdb_time_next_markout(
    driver: *mut Held<MarkoutDriver>,
    join: *const Held<Markout>,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: see `qdb_time_read_splice`.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        let progress = driver.next(&live(join, "join")?.value, output_at(batch)?)?;
        Ok(progress.code())
    };
    call(CONTEXT, run)
}
