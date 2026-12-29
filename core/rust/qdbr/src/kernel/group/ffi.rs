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

//! The entry points of GROUP BY and DISTINCT, bound through `java.lang.foreign` (see
//! [`crate::kernel::boundary`]).
//!
//! Every address is an `i64` in Java. The calls and what may run at once are those of
//! [`crate::kernel::group`]; what Rust relies on beyond it:
//!
//! - *Specifications.* One per plan. What is made from one may outlive it. The
//!   description that makes one is read during the call alone.
//! - *Groupings, drivers and readers.* One grouping per execution, from its allocator, or one
//!   that Java renewed after the last execution. Java destroys it after the last call of any
//!   driver or reader that uses it.
//! - *Input.* The columns of a batch and its tokens stay for the call. The dictionaries stay as
//!   long as the execution.
//! - *Output.* A call that returns rows writes them to a
//!   [`RowBatch`](crate::kernel::row_store::RowBatch), which no other thread uses during the
//!   call. It stays valid until a call writes it again, for as long as the grouping of a
//!   hash GROUP BY is there. A DISTINCT writes numbers of its input's rows.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::create::Function;
use crate::kernel::boundary::{
    assert_layout, call, free_handle, live, live_mut, non_negative, read, slice_at, slice_at_mut,
};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::state::State;
use crate::kernel::expr::types::SqlType;
use crate::kernel::group::hash::MergeTaskStep;
use crate::kernel::group::{
    AggregateCall, Distinct, GroupDriver, GroupInput, GroupReader, GroupSpec, Grouping, RoundStep,
    StreamDriver, StreamGrouping, StreamSpec,
};
use crate::kernel::held::{
    excess_of, list_of, make, shared, size, typed, values_at, Held, Shared, TypedColumn,
};
use crate::kernel::lists::Renew;
use crate::kernel::order_by::ffi::{spec_of as order_spec_of, OrderByDesc};
#[cfg(doc)]
use crate::kernel::progress::Progress;
use crate::kernel::row_store::{RowBatch, RowFetch};
use crate::kernel::sample_by::Sampler;
use crate::kernel::tokens::Tokens;
use std::mem::MaybeUninit;
use std::sync::Arc;

const CONTEXT: &str = "native GROUP BY";

/// A call of an aggregate function, as Java writes it.
#[repr(C)]
#[derive(Copy, Clone)]
pub struct CallDesc {
    /// The place of the function in [`Function::ALL`].
    pub function: i32,
    pub result: i32,
    pub args: *const TypedColumn,
    pub arg_count: i64,
    pub params: *const i64,
    pub param_count: i64,
    /// The BOOLEAN column of a batch with the condition of a FILTER, or a negative number.
    pub condition: i32,
    /// The place of the call in the text of the query.
    pub position: i32,
}

// NativeGroups.java writes or reads it at these places.
assert_layout!(
    CallDesc,
    48,
    function = 0,
    result = 4,
    args = 8,
    arg_count = 16,
    params = 24,
    param_count = 32,
    condition = 40,
    position = 44
);

/// The keys and the aggregates of a GROUP BY.
#[repr(C)]
#[derive(Copy, Clone)]
pub struct SpecDesc {
    pub keys: *const TypedColumn,
    pub key_count: i64,
    /// The first keys, by which the input of a stream is ordered.
    pub ordered_count: i64,
    pub calls: *const CallDesc,
    pub call_count: i64,
    /// 1 when the input of a stream comes from the last row of its table on, else 0.
    pub is_backward: i64,
}

// NativeGroups.java writes or reads it at these places.
assert_layout!(
    SpecDesc,
    48,
    keys = 0,
    key_count = 8,
    ordered_count = 16,
    calls = 24,
    call_count = 32,
    is_backward = 40
);

/// A batch of rows to group.
#[repr(C)]
pub struct InputDesc {
    pub columns: *const ColumnDesc,
    pub column_count: i64,
    pub rows: i64,
    /// The order token of each row, or null when they count up from `first_token`, or down
    /// from a negative one.
    pub tokens: *const u64,
    pub first_token: i64,
    /// A byte for each column: whether its texts last, see [`GroupInput::lasting`]. Null when none
    /// do.
    pub lasting: *const u8,
}

// NativeGroups.java writes or reads it at these places.
assert_layout!(
    InputDesc,
    48,
    columns = 0,
    column_count = 8,
    rows = 16,
    tokens = 24,
    first_token = 32,
    lasting = 40
);

/// The address of `error`, or null.
fn error_address(error: Option<&CellError>) -> *const CellError {
    error.map_or(std::ptr::null(), std::ptr::from_ref)
}

/// Runs `make` with the keys and the calls of a description.
///
/// # Safety
/// `desc` is null or a description whose addresses hold what their counts say.
unsafe fn with_spec<T>(
    desc: &SpecDesc,
    allocator: &QdbAllocator,
    make: impl FnOnce(&[(u32, SqlType)], &[AggregateCall]) -> KernelResult<T>,
) -> KernelResult<T> {
    // SAFETY: forwarded to the caller, in this block.
    let (keys, descs) = unsafe {
        (
            typed(values_at(desc.keys, desc.key_count, "key")?, allocator)?,
            values_at(desc.calls, desc.call_count, "aggregate")?,
        )
    };
    let args = descs.iter().map(|desc| {
        // SAFETY: as above.
        typed(
            unsafe { values_at(desc.args, desc.arg_count, "argument") }?,
            allocator,
        )
    });
    let args: AcVec<AcVec<(u32, SqlType)>> = list_of(args, allocator)?;
    let calls = descs.iter().zip(args.iter()).map(|(desc, args)| {
        let code = desc.function;
        let function = Function::of_code(code)
            .ok_or_else(|| KernelError::invalid(format!("no aggregate function {code}")))?;
        Ok(AggregateCall {
            function,
            args,
            result: SqlType::of(desc.result),
            // SAFETY: as above.
            params: unsafe { values_at(desc.params, desc.param_count, "parameter") }?,
            condition: u32::try_from(desc.condition).ok(),
            position: desc.position,
        })
    });
    let calls = list_of(calls, allocator)?;
    make(&keys, &calls)
}

/// # Safety
/// `desc` is null or a description whose addresses hold what their counts say.
unsafe fn input_of<'a>(desc: *const InputDesc) -> KernelResult<GroupInput<'a>> {
    // SAFETY: forwarded to the caller, in this block.
    unsafe {
        let desc = live(desc, "input")?;
        let rows = size(desc.rows, "row count")?;
        Ok(GroupInput {
            columns: values_at(desc.columns, desc.column_count, "column")?,
            rows,
            tokens: if !desc.tokens.is_null() {
                Tokens::Each(values_at(desc.tokens, desc.rows, "token")?)
            } else if desc.first_token < 0 {
                Tokens::Down(desc.first_token as u64)
            } else {
                Tokens::From(desc.first_token as u64)
            },
            lasting: if desc.lasting.is_null() {
                &[]
            } else {
                values_at(desc.lasting, desc.column_count, "lasting column")?
            },
        })
    }
}

// ---- the hash GROUP BY, and DISTINCT without a LIMIT ----

#[no_mangle]
pub extern "C" fn qdb_group_create_spec(
    desc: *const SpecDesc,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: Java passes a live allocator, which outlives the plan, and a description
    // whose addresses hold what their counts say.
    let run = || unsafe {
        make(desc, allocator, |desc, allocator| {
            let spec = with_spec(desc, allocator, |keys, calls| {
                GroupSpec::new(keys, calls, allocator)
            })?;
            shared(spec, allocator)
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_group_destroy_spec(spec: *mut Shared<GroupSpec>) {
    // SAFETY: Java destroys an object once, after its last call, here and in all others.
    unsafe { free_handle(spec) }
}

/// See [`Grouping::new`].
#[no_mangle]
pub extern "C" fn qdb_group_create(
    spec: *const Shared<GroupSpec>,
    allocator: *const QdbAllocator,
    drivers: i32,
    expected_groups: i64,
    prior_bits: i32,
) -> i64 {
    // SAFETY: Java passes a live specification and the allocator of the execution, which
    // outlives it, here and in all calls that create an object.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            Grouping::new(
                Arc::clone(&spec.value),
                size(drivers as i64, "driver count")?,
                non_negative(expected_groups, "expected groups")?,
                non_negative(prior_bits as i64, "prior bits")? as u32,
                allocator,
            )
        })
    };
    call(CONTEXT, run)
}

/// See [`Grouping::new_count_only`].
#[no_mangle]
pub extern "C" fn qdb_group_create_count_only(
    spec: *const Shared<GroupSpec>,
    allocator: *const QdbAllocator,
    drivers: i32,
    expected_groups: i64,
    prior_bits: i32,
) -> i64 {
    // SAFETY: see `qdb_group_create`.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            Grouping::new_count_only(
                Arc::clone(&spec.value),
                size(drivers as i64, "driver count")?,
                non_negative(expected_groups, "expected groups")?,
                non_negative(prior_bits as i64, "prior bits")? as u32,
                allocator,
            )
        })
    };
    call(CONTEXT, run)
}

/// See [`Grouping::new_topn`].
#[no_mangle]
pub extern "C" fn qdb_group_create_topn(
    spec: *const Shared<GroupSpec>,
    order_desc: *const OrderByDesc,
    col_dicts: *const u64,
    col_dict_count: i64,
    allocator: *const QdbAllocator,
    drivers: i32,
    expected_groups: i64,
    prior_bits: i32,
) -> i64 {
    // SAFETY: Java passes a live spec, order description, column dictionaries, and allocator.
    let run = || unsafe {
        let order_spec = order_spec_of(order_desc)?;
        let dicts = if col_dicts.is_null() {
            &[]
        } else {
            values_at(col_dicts, col_dict_count, "column dictionary")?
        };
        make(spec, allocator, |spec, allocator| {
            Grouping::new_topn(
                Arc::clone(&spec.value),
                &order_spec,
                dicts,
                size(drivers as i64, "driver count")?,
                non_negative(expected_groups, "expected groups")?,
                non_negative(prior_bits as i64, "prior bits")? as u32,
                allocator,
            )
        })
    };
    call(CONTEXT, run)
}

/// See [`Grouping::renew_topn`].
#[no_mangle]
pub extern "C" fn qdb_group_renew_topn(
    grouping: *mut Held<Grouping>,
    drivers: i32,
    excess: i64,
    order_desc: *const OrderByDesc,
    col_dicts: *const u64,
    col_dict_count: i64,
) -> i64 {
    // SAFETY: no other call uses the grouping, and descriptions stay live for the call.
    let run = || unsafe {
        let grouping = &mut live_mut(grouping, "grouping")?.value;
        let drivers = size(drivers as i64, "driver count")?;
        let order_spec = order_spec_of(order_desc)?;
        let dicts = if col_dicts.is_null() {
            &[]
        } else {
            values_at(col_dicts, col_dict_count, "column dictionary")?
        };
        grouping.renew_topn(drivers, &mut excess_of(excess)?, &order_spec, dicts)
    };
    call(CONTEXT, run)
}

/// See [`Grouping::new_outer_agg`].
#[no_mangle]
pub extern "C" fn qdb_group_create_outer_agg(
    spec: *const Shared<GroupSpec>,
    outer_spec: *const Shared<GroupSpec>,
    input_map: *const u32,
    input_map_count: i64,
    col_dicts: *const u64,
    col_dict_count: i64,
    allocator: *const QdbAllocator,
    drivers: i32,
    expected_groups: i64,
    prior_bits: i32,
) -> i64 {
    // SAFETY: Java passes live specs, input map, column dictionaries, and allocator.
    let run = || unsafe {
        let outer_spec = live(outer_spec, "outer spec")?;
        let map = if input_map.is_null() {
            &[]
        } else {
            values_at(input_map, input_map_count, "input map")?
        };
        let dicts = if col_dicts.is_null() {
            &[]
        } else {
            values_at(col_dicts, col_dict_count, "column dictionary")?
        };
        make(spec, allocator, |spec, allocator| {
            Grouping::new_outer_agg(
                Arc::clone(&spec.value),
                Arc::clone(&outer_spec.value),
                map,
                dicts,
                size(drivers as i64, "driver count")?,
                non_negative(expected_groups, "expected groups")?,
                non_negative(prior_bits as i64, "prior bits")? as u32,
                allocator,
            )
        })
    };
    call(CONTEXT, run)
}

/// See [`Grouping::renew_outer_agg`].
#[no_mangle]
pub extern "C" fn qdb_group_renew_outer_agg(
    grouping: *mut Held<Grouping>,
    drivers: i32,
    excess: i64,
    col_dicts: *const u64,
    col_dict_count: i64,
) -> i64 {
    // SAFETY: no other call uses the grouping, and dictionaries stay live for the execution.
    let run = || unsafe {
        let grouping = &mut live_mut(grouping, "grouping")?.value;
        let drivers = size(drivers as i64, "driver count")?;
        let dicts = if col_dicts.is_null() {
            &[]
        } else {
            values_at(col_dicts, col_dict_count, "column dictionary")?
        };
        grouping.renew_outer_agg(drivers, &mut excess_of(excess)?, dicts)
    };
    call(CONTEXT, run)
}

/// Supplies the estimated total input rows across all drivers (0 when unknown), see
/// [`Grouping::set_expected_rows`].
#[no_mangle]
pub extern "C" fn qdb_group_set_expected_rows(
    grouping: *const Held<Grouping>,
    expected_rows: i64,
) -> i64 {
    // SAFETY: Java passes a live grouping.
    let run = || unsafe {
        let rows = non_negative(expected_rows, "expected rows")?;
        live(grouping, "grouping")?.value.set_expected_rows(rows);
        Ok(())
    };
    call(CONTEXT, run)
}

/// Supplies the estimated total input rows across all drivers and notes whether `expected_rows`
/// is an unfiltered scan bound above a filter stage, see [`Grouping::set_expected_rows_filtered`].
#[no_mangle]
pub extern "C" fn qdb_group_set_expected_rows_filtered(
    grouping: *const Held<Grouping>,
    expected_rows: i64,
    is_filtered: i32,
) -> i64 {
    // SAFETY: Java passes a live grouping.
    let run = || unsafe {
        let rows = non_negative(expected_rows, "expected rows")?;
        live(grouping, "grouping")?
            .value
            .set_expected_rows_filtered(rows, is_filtered != 0);
        Ok(())
    };
    call(CONTEXT, run)
}

/// Supplies a known upper bound on distinct group keys (e.g., static `SYMBOL` dictionary size
/// plus one for `NULL`), see [`Grouping::set_key_cardinality_bound`].
#[no_mangle]
pub extern "C" fn qdb_group_set_key_cardinality_bound(
    grouping: *const Held<Grouping>,
    bound: i64,
) -> i64 {
    // SAFETY: Java passes a live grouping.
    let run = || unsafe {
        let bound = non_negative(bound, "key cardinality bound")?;
        live(grouping, "grouping")?
            .value
            .set_key_cardinality_bound(bound);
        Ok(())
    };
    call(CONTEXT, run)
}

/// Configures the probe-only admission cap (`0` disables, `1..=4_096` enables), see
/// [`Grouping::set_admission_cap`].
#[no_mangle]
pub extern "C" fn qdb_group_set_admission_cap(grouping: *mut Held<Grouping>, cap: i64) -> i64 {
    // SAFETY: called during open before any driver pushes rows.
    let run = || unsafe {
        let cap = size(cap, "admission cap")?;
        live_mut(grouping, "grouping")?.value.set_admission_cap(cap)
    };
    call(CONTEXT, run)
}

/// Returns `1` when Phase 1 admission has decided (frozen or disabled) or `0` while Driver 0 is
/// still admitting, see [`Grouping::is_admission_decided`].
#[no_mangle]
pub extern "C" fn qdb_group_is_admission_decided(grouping: *const Held<Grouping>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes a live grouping; reads an atomic state.
        let grouping = unsafe { live(grouping, "grouping") }?;
        Ok(i64::from(grouping.value.is_admission_decided()))
    })
}

/// Ends Phase 1 admission early (transitioning `ADMITTING -> DISABLED` while leaving `FROZEN`
/// untouched), see [`Grouping::end_admission`].
#[no_mangle]
pub extern "C" fn qdb_group_end_admission(grouping: *const Held<Grouping>) -> i64 {
    // SAFETY: Java passes a live grouping.
    let run = || unsafe {
        live(grouping, "grouping")?.value.end_admission();
        Ok(())
    };
    call(CONTEXT, run)
}

/// Returns the input batch column index of the active frozen SIMD prefilter, or `-1` when not
/// frozen or no fixed-width prefilter is active, see [`Grouping::frozen_prefilter_column`].
#[no_mangle]
pub extern "C" fn qdb_group_frozen_prefilter_col(grouping: *const Held<Grouping>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes a live grouping; reads atomic state and immutable frozen prefilter.
        let grouping = unsafe { live(grouping, "grouping") }?;
        Ok(grouping.value.frozen_prefilter_column())
    })
}

/// Scans `rows` contiguous fixed-width values at `data` (or canonical NULL when `is_absent != 0`)
/// through the immutable frozen SIMD prefilter, writing strictly ascending matching row offsets
/// `0..rows` into `out_rows`, see [`Grouping::scan_frozen_prefilter`].
#[no_mangle]
pub extern "C" fn qdb_group_frozen_prefilter_scan(
    grouping: *const Held<Grouping>,
    data: *const u8,
    data_size: i64,
    col_type: i32,
    rows: i64,
    is_absent: i32,
    out_rows: *mut u32,
    out_cap: i64,
) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes a live grouping, readable `data` of `data_size` bytes when present,
        // and writable `out_rows` of `out_cap` `u32` elements (at least `rows + 64`).
        let grouping = unsafe { live(grouping, "grouping") }?;
        let row_count = size(rows, "row count")?;
        let absent = is_absent != 0;
        let bytes: &[u8] = if absent || row_count == 0 {
            &[]
        } else {
            let len = size(data_size, "data size")?;
            unsafe { slice_at(data, len, "prefilter data") }?
        };
        let out: &mut [u32] = if absent || row_count == 0 {
            &mut []
        } else {
            let cap = size(out_cap, "output capacity")?;
            unsafe { slice_at_mut(out_rows, cap, "prefilter output") }?
        };
        grouping
            .value
            .scan_frozen_prefilter(bytes, col_type, row_count, absent, out)
    })
}

#[no_mangle]
pub extern "C" fn qdb_group_destroy(grouping: *mut Held<Grouping>) {
    // SAFETY: see `qdb_group_destroy_spec`.
    unsafe { free_handle(grouping) }
}

#[no_mangle]
pub extern "C" fn qdb_group_create_driver(
    spec: *const Shared<GroupSpec>,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: see `qdb_group_create`.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            GroupDriver::new(Arc::clone(&spec.value), allocator)
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_group_destroy_driver(driver: *mut Held<GroupDriver>) {
    // SAFETY: see `qdb_group_destroy_spec`.
    unsafe { free_handle(driver) }
}

/// See [`GroupDriver::begin`].
#[no_mangle]
pub extern "C" fn qdb_group_begin(driver: *mut Held<GroupDriver>, morsel: i64) -> i64 {
    // SAFETY: the thread owns the driver.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        driver.begin(size(morsel, "morsel")?)
    };
    call(CONTEXT, run)
}

/// Groups a batch and returns the [`Progress`]: [`Progress::NeedsInput`],
/// [`Progress::NotDone`] while compacting spilled partitions in bounded quanta, or
/// [`Progress::Failed`], see [`qdb_group_failure`].
#[no_mangle]
pub extern "C" fn qdb_group_push(
    grouping: *const Held<Grouping>,
    driver: *mut Held<GroupDriver>,
    input: *const InputDesc,
) -> i64 {
    // SAFETY: the thread owns the driver, and Java describes its batch.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        let progress = driver.push_step(&live(grouping, "grouping")?.value, &input_of(input)?)?;
        Ok(progress.code())
    };
    call(CONTEXT, run)
}

/// The address of the [`CellError`] of the cell that failed in the last push, or 0.
#[no_mangle]
pub extern "C" fn qdb_group_failure(driver: *const Held<GroupDriver>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let result = unsafe { live(driver, "driver") };
        result.map(|driver| error_address(driver.value.failure()))
    })
}

/// Ends the input of a driver, and returns the number of its groups, see
/// [`Grouping::finish`]. Threads may do so at once.
#[no_mangle]
pub extern "C" fn qdb_group_finish(
    grouping: *const Held<Grouping>,
    driver: *mut Held<GroupDriver>,
) -> i64 {
    // SAFETY: the thread owns the driver.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        live(grouping, "grouping")?.value.finish(driver)
    };
    call(CONTEXT, run)
}

/// Plans the next round of the merge, once every driver finished and every task of the last
/// round ended, and returns its number of tasks, or 0 when the result is ready.
#[no_mangle]
pub extern "C" fn qdb_group_next_round(grouping: *const Held<Grouping>) -> i64 {
    // SAFETY: Java passes a live grouping.
    let run = || unsafe { live(grouping, "grouping") }.and_then(|it| it.value.next_round());
    call(CONTEXT, run)
}

/// Bounded cooperative step of [`qdb_group_next_round`]: returns `-1` when a single-threaded
/// merge step yielded for cancellation checks, `-2` when a fused consumer recorded a [`CellError`]
/// (see [`qdb_group_fused_failure`]), `0` when the result is ready, or `tasks > 0`.
#[no_mangle]
pub extern "C" fn qdb_group_next_round_step(grouping: *const Held<Grouping>) -> i64 {
    // SAFETY: Java passes a live grouping.
    let run = || {
        unsafe { live(grouping, "grouping") }?
            .value
            .next_round_step()
            .map(|step| match step {
                RoundStep::NotDone => -1i64,
                RoundStep::CellFailed => -2i64,
                RoundStep::Tasks(tasks) => tasks as i64,
            })
    };
    call(CONTEXT, run)
}

/// The address of the first [`CellError`] recorded by a fused consumer, or 0.
#[no_mangle]
pub extern "C" fn qdb_group_fused_failure(grouping: *const Held<Grouping>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: Java passes a live grouping.
        let ptr = unsafe { live(grouping, "grouping") }?
            .value
            .fused_failure()?;
        Ok(ptr.unwrap_or(std::ptr::null()))
    })
}

/// Runs a task of the round to its end, with the memory of a driver that no other thread uses.
/// The tasks of a round run in any order, each once.
#[no_mangle]
pub extern "C" fn qdb_group_merge(
    grouping: *const Held<Grouping>,
    driver: *mut Held<GroupDriver>,
    task: i64,
) -> i64 {
    // SAFETY: the thread owns the driver.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        live(grouping, "grouping")?
            .value
            .merge(driver, size(task, "task")?)
    };
    call(CONTEXT, run)
}

/// Runs one cooperative step of a task of the round on worker slot `worker_id`, with the memory
/// of a driver that no other thread uses. Returns `0` when done, `1` when a fused consumer
/// recorded a [`CellError`] (see [`qdb_group_fused_failure`]), or `2` when a bounded merge or
/// fused-finish quantum yielded for cancellation checks.
#[no_mangle]
pub extern "C" fn qdb_group_merge_worker(
    grouping: *const Held<Grouping>,
    driver: *mut Held<GroupDriver>,
    task: i64,
    worker_id: i32,
) -> i64 {
    // SAFETY: the thread owns the driver.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        let step = live(grouping, "grouping")?.value.merge_worker_step(
            driver,
            size(task, "task")?,
            size(worker_id as i64, "worker id")?,
        )?;
        Ok(match step {
            MergeTaskStep::Done => 0i64,
            MergeTaskStep::CellFailed => 1i64,
            MergeTaskStep::NotDone => 2i64,
        })
    };
    call(CONTEXT, run)
}

/// The number of surviving rows in a fused Top-N result, once it is ready.
#[no_mangle]
pub extern "C" fn qdb_group_topn_rows(grouping: *const Held<Grouping>) -> i64 {
    // SAFETY: Java passes a live grouping.
    let run = || unsafe { live(grouping, "grouping") }.and_then(|it| it.value.topn_rows());
    read(CONTEXT, run)
}

/// Writes `rows` sorted rows starting at `from` of a fused Top-N result into `batch`.
#[no_mangle]
pub extern "C" fn qdb_group_topn_read(
    grouping: *const Held<Grouping>,
    from: i64,
    rows: i64,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: Java passes a live grouping after completion and a batch owned by the caller.
    let run = || unsafe {
        let grouping = &live(grouping, "grouping")?.value;
        let batch = &mut live_mut(batch, "batch")?.value;
        grouping.topn_read(size(from, "first row")?, size(rows, "rows")?, batch)
    };
    call(CONTEXT, run)
}

/// Writes the single-row result of a fused unkeyed outer aggregate into `batch`. Aggregate
/// finalization errors travel on per-column `ColumnDesc.errors` in `batch`.
#[no_mangle]
pub extern "C" fn qdb_group_outer_read(
    grouping: *const Held<Grouping>,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: Java passes a live grouping after completion and a batch owned by the caller.
    let run = || unsafe {
        let grouping = &live(grouping, "grouping")?.value;
        let batch = &mut live_mut(batch, "batch")?.value;
        grouping.outer_read(batch)
    };
    call(CONTEXT, run)
}

/// The total number of distinct groups in the result, once it is ready.
#[no_mangle]
pub extern "C" fn qdb_group_count(grouping: *const Held<Grouping>) -> i64 {
    // SAFETY: Java passes a live grouping.
    let run = || unsafe { live(grouping, "grouping") }.and_then(|it| it.value.count());
    call(CONTEXT, run)
}

/// Total rows across finished drivers that bypassed local pre-aggregation in `Pass::Skip`.
#[no_mangle]
pub extern "C" fn qdb_group_bypassed_rows(grouping: *const Held<Grouping>) -> i64 {
    // SAFETY: Java passes a live grouping.
    read(CONTEXT, || {
        let rows = unsafe { live(grouping, "grouping") }?.value.bypassed_rows();
        Ok(i64::try_from(rows).unwrap_or(i64::MAX))
    })
}

/// The number of parts of the result, once it is ready.
#[no_mangle]
pub extern "C" fn qdb_group_parts(grouping: *const Held<Grouping>) -> i64 {
    // SAFETY: Java passes a live grouping.
    let run = || unsafe { live(grouping, "grouping") }.and_then(|it| it.value.parts());
    call(CONTEXT, run)
}

/// See [`Grouping::part_bytes`].
#[no_mangle]
pub extern "C" fn qdb_group_part_bytes(grouping: *const Held<Grouping>) -> i64 {
    // SAFETY: Java passes a live grouping.
    let run = || unsafe { live(grouping, "grouping") }.and_then(|it| it.value.part_bytes());
    read(CONTEXT, run)
}

/// See [`Grouping::free_part`].
#[no_mangle]
pub extern "C" fn qdb_group_free_part(grouping: *const Held<Grouping>, part: i64) -> i64 {
    // SAFETY: Java passes a live grouping, and a part whose groups no one reads any longer.
    let run = || unsafe {
        let grouping = &live(grouping, "grouping")?.value;
        grouping.free_part(size(part, "part")?)
    };
    call(CONTEXT, run)
}

/// See [`Grouping::text_bytes`].
#[no_mangle]
pub extern "C" fn qdb_group_text_bytes(grouping: *const Held<Grouping>, index: i64) -> i64 {
    let run = || {
        // SAFETY: Java passes a live grouping.
        let grouping = unsafe { live(grouping, "grouping") }?;
        grouping.value.text_bytes(size(index, "call")?)
    };
    call(CONTEXT, run)
}

/// `picked`: the places of `picked_count` columns, ints, among those of the result, or null for a
/// reader of all of them.
#[no_mangle]
pub extern "C" fn qdb_group_create_reader(
    spec: *const Shared<GroupSpec>,
    picked: *const u32,
    picked_count: i64,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: see `qdb_group_create`.
    let run = || unsafe {
        let columns = values_at(picked, picked_count, "column")?;
        let picked = (!picked.is_null()).then_some(columns);
        make(spec, allocator, |spec, allocator| {
            GroupReader::new(Arc::clone(&spec.value), picked, allocator)
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_group_destroy_reader(reader: *mut Held<GroupReader>) {
    // SAFETY: see `qdb_group_destroy_spec`.
    unsafe { free_handle(reader) }
}

/// See [`Grouping::renew`]. `excess`: the bytes to free, as for the other objects, see
/// [`Excess`](crate::kernel::lists::Excess).
#[no_mangle]
pub extern "C" fn qdb_group_renew(grouping: *mut Held<Grouping>, drivers: i32, excess: i64) -> i64 {
    // SAFETY: no other call uses the objects of an execution that ended, here and below.
    let run = || unsafe {
        let grouping = &mut live_mut(grouping, "grouping")?.value;
        let drivers = size(drivers as i64, "driver count")?;
        grouping.renew(drivers, &mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

/// See [`GroupDriver::renew`].
#[no_mangle]
pub extern "C" fn qdb_group_renew_driver(
    driver: *mut Held<GroupDriver>,
    grouping: *mut Held<Grouping>,
    excess: i64,
) -> i64 {
    // SAFETY: as above.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        let grouping = &mut live_mut(grouping, "grouping")?.value;
        driver.renew(grouping, &mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

/// Makes a reader as it was when it was new.
#[no_mangle]
pub extern "C" fn qdb_group_renew_reader(reader: *mut Held<GroupReader>, excess: i64) -> i64 {
    // SAFETY: as above.
    let run = || unsafe {
        let reader = &mut live_mut(reader, "reader")?.value;
        reader.renew(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

/// Starts to read a part of the result.
#[no_mangle]
pub extern "C" fn qdb_group_reader_begin(reader: *mut Held<GroupReader>, part: i64) -> i64 {
    // SAFETY: the thread owns the reader.
    let run = || unsafe {
        let reader = &mut live_mut(reader, "reader")?.value;
        reader.begin(size(part, "part")?);
        Ok(())
    };
    call(CONTEXT, run)
}

/// Configures whether output batches copy external VARCHAR texts into their own arena.
#[no_mangle]
pub extern "C" fn qdb_group_reader_keep_texts(
    reader: *mut Held<GroupReader>,
    keep_texts: i32,
) -> i64 {
    // SAFETY: the thread owns the reader.
    let run = || unsafe {
        let reader = &mut live_mut(reader, "reader")?.value;
        reader.set_keep_texts(keep_texts != 0);
        Ok(())
    };
    call(CONTEXT, run)
}

/// Writes the next groups of the part to `batch`, and returns the [`Progress`] (including
/// [`Progress::NotDone`] while finalizing large aggregate states such as `mode()`).
#[no_mangle]
pub extern "C" fn qdb_group_reader_next(
    reader: *mut Held<GroupReader>,
    grouping: *const Held<Grouping>,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns the reader and the batch.
    let run = || unsafe {
        let reader = &mut live_mut(reader, "reader")?.value;
        let batch = &mut live_mut(batch, "batch")?.value;
        let progress = reader.next_step(&live(grouping, "grouping")?.value, batch)?;
        Ok(progress.code())
    };
    call(CONTEXT, run)
}

/// Writes the groups added to `fetch` to `batch`, see [`GroupReader::fetch`].
#[no_mangle]
pub extern "C" fn qdb_group_reader_fetch(
    reader: *mut Held<GroupReader>,
    grouping: *const Held<Grouping>,
    fetch: *mut Held<RowFetch>,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns the reader, the fetch and the batch.
    let run = || unsafe {
        let reader = &mut live_mut(reader, "reader")?.value;
        let fetch = &mut live_mut(fetch, "fetch")?.value;
        let batch = &mut live_mut(batch, "batch")?.value;
        reader.fetch(&live(grouping, "grouping")?.value, fetch, batch)
    };
    call(CONTEXT, run)
}

// ---- the stream GROUP BY ----

#[no_mangle]
pub extern "C" fn qdb_stream_group_create_spec(
    desc: *const SpecDesc,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: see `qdb_group_create_spec`.
    let run = || unsafe {
        make(desc, allocator, |desc, allocator| {
            let ordered = size(desc.ordered_count, "ordered key count")?;
            if ordered == 0 {
                return Err(KernelError::invalid("a key without a column"));
            }
            let spec = with_spec(desc, allocator, |keys, calls| {
                let (ordered, others) = keys.split_at_checked(ordered).ok_or_else(|| {
                    KernelError::invalid(format!("{ordered} ordered keys of {}", keys.len()))
                })?;
                StreamSpec::new(ordered, others, calls, desc.is_backward != 0, allocator)
            })?;
            shared(spec, allocator)
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_stream_group_destroy_spec(spec: *mut Shared<StreamSpec>) {
    // SAFETY: see `qdb_group_destroy_spec`.
    unsafe { free_handle(spec) }
}

#[no_mangle]
pub extern "C" fn qdb_stream_group_create(
    spec: *const Shared<StreamSpec>,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: see `qdb_group_create`.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            Ok(StreamGrouping::new(Arc::clone(&spec.value), allocator))
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_stream_group_destroy(grouping: *mut Held<StreamGrouping>) {
    // SAFETY: see `qdb_group_destroy_spec`.
    unsafe { free_handle(grouping) }
}

/// Makes a grouping as it was when it was new.
#[no_mangle]
pub extern "C" fn qdb_stream_group_renew(grouping: *mut Held<StreamGrouping>, excess: i64) -> i64 {
    // SAFETY: no other call uses the objects of an execution that ended, here and below.
    let run = || unsafe {
        let grouping = &mut live_mut(grouping, "grouping")?.value;
        grouping.renew(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_stream_group_create_driver(
    spec: *const Shared<StreamSpec>,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: see `qdb_group_create`.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            StreamDriver::new(Arc::clone(&spec.value), allocator)
        })
    };
    call(CONTEXT, run)
}

/// Makes a driver as it was when it was new.
#[no_mangle]
pub extern "C" fn qdb_stream_group_renew_driver(
    driver: *mut Held<StreamDriver>,
    excess: i64,
) -> i64 {
    // SAFETY: as above.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        driver.renew(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

/// See [`StreamDriver::compute_key`].
#[no_mangle]
pub extern "C" fn qdb_stream_group_compute_key(
    driver: *mut Held<StreamDriver>,
    key: *mut State,
) -> i64 {
    // SAFETY: the thread owns the driver, and uses the state with it, which stays open for the
    // execution.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        driver.compute_key(live_mut(key, "key")?)
    };
    call(CONTEXT, run)
}

/// See [`StreamDriver::sample_key`].
#[no_mangle]
pub extern "C" fn qdb_stream_group_sample_key(
    driver: *mut Held<StreamDriver>,
    sampler: *mut Held<Sampler>,
) -> i64 {
    // SAFETY: the thread owns the driver and the sampler, which stays for the execution.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        driver.sample_key(&mut live_mut(sampler, "sampler")?.value)
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_stream_group_destroy_driver(driver: *mut Held<StreamDriver>) {
    // SAFETY: see `qdb_group_destroy_spec`.
    unsafe { free_handle(driver) }
}

/// See [`StreamDriver::begin`].
#[no_mangle]
pub extern "C" fn qdb_stream_group_begin(driver: *mut Held<StreamDriver>, morsel: i64) -> i64 {
    // SAFETY: the thread owns the driver.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        driver.begin(size(morsel, "morsel")?)
    };
    call(CONTEXT, run)
}

/// See [`StreamDriver::push_mode`]. Returns the [`Progress`].
#[no_mangle]
pub extern "C" fn qdb_stream_group_push(
    driver: *mut Held<StreamDriver>,
    grouping: *const Held<StreamGrouping>,
    input: *const InputDesc,
    batch: *mut Held<RowBatch>,
    full_batch: i32,
) -> i64 {
    // SAFETY: the thread owns the driver and the batch, and Java describes its input.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        let batch = &mut live_mut(batch, "batch")?.value;
        let grouping = &live(grouping, "grouping")?.value;
        Ok(driver
            .push_mode(grouping, &input_of(input)?, batch, full_batch != 0)?
            .code())
    };
    call(CONTEXT, run)
}

/// Writes the next output to `batch`, and returns the [`Progress`].
#[no_mangle]
pub extern "C" fn qdb_stream_group_next(
    driver: *mut Held<StreamDriver>,
    grouping: *const Held<StreamGrouping>,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns the driver and the batch.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        let batch = &mut live_mut(batch, "batch")?.value;
        Ok(driver
            .next(&live(grouping, "grouping")?.value, batch)?
            .code())
    };
    call(CONTEXT, run)
}

/// See [`StreamDriver::drain_before_error`]. Returns the [`Progress`].
#[no_mangle]
pub extern "C" fn qdb_stream_group_drain_before_error(
    driver: *mut Held<StreamDriver>,
    grouping: *const Held<StreamGrouping>,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns the driver and the batch.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        let batch = &mut live_mut(batch, "batch")?.value;
        Ok(driver
            .drain_before_error(&live(grouping, "grouping")?.value, batch)?
            .code())
    };
    call(CONTEXT, run)
}

/// See [`StreamDriver::end`]. `next` is 0 when no morsel follows.
#[no_mangle]
pub extern "C" fn qdb_stream_group_end(driver: *mut Held<StreamDriver>, next: i64) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let driver = &mut unsafe { live_mut(driver, "driver") }?.value;
        let next = size(next, "morsel")?;
        driver.end((next > 0).then_some(next))
    })
}

/// See [`StreamDriver::leave`].
#[no_mangle]
pub extern "C" fn qdb_stream_group_leave(
    driver: *mut Held<StreamDriver>,
    grouping: *const Held<StreamGrouping>,
    next: i64,
) -> i64 {
    // SAFETY: the thread owns the driver.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        driver.leave(&live(grouping, "grouping")?.value, size(next, "morsel")?)
    };
    call(CONTEXT, run)
}

/// See [`StreamDriver::seal`].
#[no_mangle]
pub extern "C" fn qdb_stream_group_seal(
    driver: *mut Held<StreamDriver>,
    grouping: *const Held<StreamGrouping>,
    morsels: i64,
) -> i64 {
    // SAFETY: the thread owns the driver.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "driver")?.value;
        let morsels = size(morsels, "morsel count")?;
        driver.seal(&live(grouping, "grouping")?.value, morsels)
    };
    call(CONTEXT, run)
}

// ---- DISTINCT ----

#[no_mangle]
pub extern "C" fn qdb_distinct_create(
    keys: *const TypedColumn,
    key_count: i32,
    limit: i64,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: see `qdb_group_create`; Java describes the keys.
    let run = || unsafe {
        make(allocator, allocator, |_, allocator| {
            let keys = typed(values_at(keys, key_count as i64, "key")?, allocator)?;
            Distinct::new(&keys, size(limit, "limit")?, allocator)
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_distinct_destroy(distinct: *mut Held<Distinct>) {
    // SAFETY: see `qdb_group_destroy_spec`.
    unsafe { free_handle(distinct) }
}

/// The address of the error of a key that the last push met before the limit, or 0.
#[no_mangle]
pub extern "C" fn qdb_distinct_failure(distinct: *const Held<Distinct>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the DISTINCT.
        let result = unsafe { live(distinct, "DISTINCT") };
        result.map(|distinct| error_address(distinct.value.failure()))
    })
}

/// Writes the numbers of the rows that belong to the result to `selected`, which has room
/// for all rows of the input, and returns how many there are.
#[no_mangle]
pub extern "C" fn qdb_distinct_push(
    distinct: *mut Held<Distinct>,
    columns: *const ColumnDesc,
    column_count: i32,
    rows: i64,
    selected: *mut MaybeUninit<u32>,
) -> i64 {
    // SAFETY: the thread owns the DISTINCT, and Java describes its input and has the memory
    // for the rows, which no one else reads or writes.
    let run = || unsafe {
        let distinct = &mut live_mut(distinct, "DISTINCT")?.value;
        let columns = values_at(columns, column_count as i64, "column")?;
        let selected = slice_at_mut(selected, size(rows, "row count")?, "row")?;
        Ok(distinct.push(columns, selected)? as i64)
    };
    call(CONTEXT, run)
}
