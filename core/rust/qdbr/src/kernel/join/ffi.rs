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

//! The entry points of the joins, bound through `java.lang.foreign` (see
//! [`crate::kernel::boundary`]).
//!
//! Every address is an `i64` in Java. The calls and what may run at once are those of
//! [`crate::kernel::join`]; what Rust relies on beyond it:
//!
//! - *Specifications.* One per plan. What is made from one may outlive it. The
//!   description that makes one is read during the call alone.
//! - *Builds and drivers.* One per execution, from its allocator, or one that Java renewed after
//!   the last execution: first the build, then its drivers. Java destroys a build after the last
//!   call of any driver that read it.
//! - *Input.* The columns of a probing batch, and what they point at, stay until the call
//!   that returns [`Progress::NeedsInput`] or [`Progress::Failed`], and until Java has read
//!   its output. Those of a build batch stay for the call, but for the texts of a column
//!   that Java says are lasting: these stay as long as the build.
//! - *Output.* A call that returns rows writes them to a
//!   [`RowBatch`](crate::kernel::row_store::RowBatch), which no other thread uses during the
//!   call. It stays valid until a call writes it again, for as long as its input and the
//!   build are there.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::boundary::{
    assert_layout, call, free_handle, live, live_mut, non_negative, read,
};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::state::State;
use crate::kernel::expr::types::SqlType;
use crate::kernel::held::{
    excess_of, list_of, make, size, typed, values_at, Held, KeyDesc, TypedColumn,
};
use crate::kernel::join::{
    Deferred, EitherBuild, EitherBuildDriver, EitherProbe, EitherReader, EitherSpec, Extension,
    JoinKind, KeyColumn, NumberedReader, PairColumn, ResidualReads, SpecParts,
};
use crate::kernel::lists::Renew;
#[cfg(doc)]
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
#[cfg(doc)]
use crate::kernel::row_store::RowBatchDesc;
use crate::kernel::symbol_map::SymbolMapDesc;

const CONTEXT: &str = "native join";

/// A column that a residual reads: of the probing batch, or with `is_build` one of those
/// that the build side keeps.
#[repr(C)]
#[derive(Copy, Clone)]
pub struct PairColumnDesc {
    pub is_build: i32,
    pub column: i32,
}

// NativeJoins.java writes or reads it at these places.
assert_layout!(PairColumnDesc, 8, is_build = 0, column = 4);

/// The parts of a join, as Java writes them: one by keys, or without a key one without an
/// equality. Each `*_count` is that of the values at the address before it.
#[repr(C)]
pub struct SpecDesc {
    /// See [`kind_of`].
    pub kind: i32,
    /// 0 to extend rows by their keys, or by the residual, which reads both sides (1), the
    /// probing side (2) or the build side (3).
    pub extension: i32,
    pub is_marked: i32,
    pub is_counting: i32,
    pub keys: *const KeyDesc,
    pub key_count: i64,
    pub stored: *const TypedColumn,
    pub stored_count: i64,
    pub output: *const u32,
    pub output_count: i64,
    pub residual: *const PairColumnDesc,
    /// Negative for a join without a residual.
    pub residual_count: i64,
    /// The BOOLEAN column that tells which rows of a join without an equality pair, or a
    /// negative number.
    pub paired: i64,
    /// The index in `stored` of the only build column that the residual of a SEMI or ANTI
    /// join with keys compares, see [`SpecParts::extremes`], or a negative number.
    pub extremes: i64,
    /// Whether the output of a join without an equality follows the rows of the batch, as
    /// that of one with keys does.
    pub is_ordered: i64,
    /// See [`SpecParts::deferred`]. A count of -1 for an output without a number.
    pub deferred: *const u32,
    pub deferred_count: i64,
    /// See [`Deferred::numbers_near_keys`].
    pub numbers_near_keys: i64,
}

// NativeJoins.java writes or reads it at these places.
assert_layout!(
    SpecDesc,
    128,
    kind = 0,
    extension = 4,
    is_marked = 8,
    is_counting = 12,
    keys = 16,
    key_count = 24,
    stored = 32,
    stored_count = 40,
    output = 48,
    output_count = 56,
    residual = 64,
    residual_count = 72,
    paired = 80,
    extremes = 88,
    is_ordered = 96,
    deferred = 104,
    deferred_count = 112,
    numbers_near_keys = 120
);

/// 0 INNER, 1 LEFT, 2 RIGHT, 3 FULL, 4 SEMI, 5 ANTI, and 7 SEMI and 8 ANTI joins
/// that return build rows.
fn kind_of(kind: i32) -> KernelResult<JoinKind> {
    let pairs = |keeps_probe, keeps_build| JoinKind::Pairs { keeps_probe, keeps_build };
    Ok(match kind {
        0 => JoinKind::INNER,
        1 => pairs(true, false),
        2 => pairs(false, true),
        3 => pairs(true, true),
        4 => JoinKind::Semi,
        5 => JoinKind::Anti,
        7 => JoinKind::BuildSemi,
        8 => JoinKind::BuildAnti,
        _ => return Err(KernelError::invalid(format!("no join kind {kind}"))),
    })
}

fn extension_of(extension: i32) -> KernelResult<Extension> {
    Ok(match extension {
        0 => Extension::ByKeys,
        1 => Extension::ByResidual(ResidualReads::Both),
        2 => Extension::ByResidual(ResidualReads::Probe),
        3 => Extension::ByResidual(ResidualReads::Build),
        _ => return Err(KernelError::invalid(format!("no extension {extension}"))),
    })
}

/// The columns of the residual of `desc`.
///
/// # Safety
/// The address of `desc` holds what its count says.
unsafe fn residual_of(
    desc: &SpecDesc,
    allocator: &QdbAllocator,
) -> KernelResult<Option<AcVec<PairColumn>>> {
    if desc.residual_count < 0 {
        return Ok(None);
    }
    // SAFETY: forwarded to the caller.
    let columns = unsafe { values_at(desc.residual, desc.residual_count, "residual column") }?;
    let columns = columns.iter().map(|desc| {
        let column = non_negative(desc.column as i64, "column")? as u32;
        Ok(if desc.is_build != 0 {
            PairColumn::Build(column)
        } else {
            PairColumn::Probe(column)
        })
    });
    list_of(columns, allocator).map(Some)
}

/// # Safety
/// The addresses of `desc` hold what their counts say.
unsafe fn spec_of(desc: &SpecDesc, allocator: &QdbAllocator) -> KernelResult<EitherSpec> {
    // SAFETY: forwarded to the caller, in this block.
    let (keys, stored, output, deferred, residual) = unsafe {
        (
            values_at(desc.keys, desc.key_count, "key")?,
            values_at(desc.stored, desc.stored_count, "stored column")?,
            values_at(desc.output, desc.output_count, "output column")?,
            (desc.deferred_count != -1)
                .then(|| values_at(desc.deferred, desc.deferred_count, "deferred column"))
                .transpose()?
                .map(|columns| Deferred {
                    columns,
                    numbers_near_keys: desc.numbers_near_keys != 0,
                }),
            residual_of(desc, allocator)?,
        )
    };
    let keys = keys.iter().map(|key| {
        Ok(KeyColumn {
            ty: SqlType::of(key.ty),
            build: non_negative(key.build as i64, "column")? as u32,
            probe: non_negative(key.probe as i64, "column")? as u32,
            is_null_equal: key.is_null_equal != 0,
        })
    });
    let parts = SpecParts {
        kind: kind_of(desc.kind)?,
        keys: &list_of(keys, allocator)?,
        stored: &typed(stored, allocator)?,
        output,
        deferred,
        residual: residual.as_deref(),
        extension: extension_of(desc.extension)?,
        is_marked: desc.is_marked != 0,
        is_counting: desc.is_counting != 0,
        extremes: u32::try_from(desc.extremes).ok(),
    };
    let paired = u32::try_from(desc.paired).ok();
    EitherSpec::new(parts, paired, desc.is_ordered != 0, allocator)
}

#[no_mangle]
pub extern "C" fn qdb_join_create_spec(
    desc: *const SpecDesc,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: Java passes a live allocator, which outlives the plan, and a description
    // whose addresses hold what their counts say.
    let run = || unsafe { make(desc, allocator, |desc, allocator| spec_of(desc, allocator)) };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_join_destroy_spec(spec: *mut Held<EitherSpec>) {
    // SAFETY: Java destroys an object once, after its last call, here and in all others.
    unsafe { free_handle(spec) }
}

#[no_mangle]
pub extern "C" fn qdb_join_create_build(
    spec: *const Held<EitherSpec>,
    allocator: *const QdbAllocator,
    expected_rows: i64,
    prior_bits: i32,
) -> i64 {
    // SAFETY: Java passes a live specification and the allocator of the execution, which
    // outlives it, here and in all calls that create an object.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            let expected_rows = non_negative(expected_rows, "expected rows")?;
            let prior_bits = non_negative(prior_bits as i64, "prior bits")? as u32;
            EitherBuild::new(&spec.value, expected_rows, prior_bits, allocator)
        })
    };
    call(CONTEXT, run)
}

/// See [`EitherBuild::renew`]. `excess`: the bytes to free, as for the other objects, see
/// [`Excess`](crate::kernel::lists::Excess).
#[no_mangle]
pub extern "C" fn qdb_join_renew_build(
    build: *mut Held<EitherBuild>,
    expected_rows: i64,
    excess: i64,
) -> i64 {
    // SAFETY: no other call uses the objects of an execution that ended, here and below.
    let run = || unsafe {
        let build = &mut live_mut(build, "build")?.value;
        let expected_rows = non_negative(expected_rows, "expected rows")?;
        build.renew(expected_rows, &mut excess_of(excess)?)
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_join_destroy_build(build: *mut Held<EitherBuild>) {
    // SAFETY: see `qdb_join_destroy_spec`.
    unsafe { free_handle(build) }
}

#[no_mangle]
pub extern "C" fn qdb_join_create_build_driver(
    spec: *const Held<EitherSpec>,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: see `qdb_join_create_build`.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            EitherBuildDriver::new(&spec.value, allocator)
        })
    };
    call(CONTEXT, run)
}

/// Makes a driver as it was when it was new, once its build is.
#[no_mangle]
pub extern "C" fn qdb_join_renew_build_driver(
    driver: *mut Held<EitherBuildDriver>,
    build: *mut Held<EitherBuild>,
    excess: i64,
) -> i64 {
    // SAFETY: see `qdb_join_renew_build`.
    let run = || unsafe {
        let driver = &mut live_mut(driver, "build driver")?.value;
        let build = &mut live_mut(build, "build")?.value;
        driver.renew(build, &mut excess_of(excess)?)
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_join_destroy_build_driver(driver: *mut Held<EitherBuildDriver>) {
    // SAFETY: see `qdb_join_destroy_spec`.
    unsafe { free_handle(driver) }
}

/// Keeps the rows of a batch of the build side, and returns whether no key failed, see
/// [`qdb_join_build_failure`]. `lasting` has a byte per column, not 0 for one whose texts
/// stay as long as the build.
#[no_mangle]
pub extern "C" fn qdb_join_push(
    build: *const Held<EitherBuild>,
    driver: *mut Held<EitherBuildDriver>,
    columns: *const ColumnDesc,
    column_count: i32,
    rows: i64,
    lasting: *const u8,
) -> i64 {
    // SAFETY: the thread owns the driver, and Java describes the columns of its batch and
    // their `lasting` bytes.
    let run = || unsafe {
        let build = live(build, "build")?;
        let columns = values_at(columns, column_count as i64, "column")?;
        let lasting = values_at(lasting, column_count as i64, "lasting")?;
        let driver = &mut live_mut(driver, "build driver")?.value;
        driver.push(&build.value, columns, size(rows, "row count")?, lasting)
    };
    call(CONTEXT, run)
}

/// The address of the [`CellError`] of the key that failed in the last push, or 0.
#[no_mangle]
pub extern "C" fn qdb_join_build_failure(driver: *const Held<EitherBuildDriver>) -> i64 {
    // SAFETY: the thread owns the driver.
    let run = || {
        unsafe { live(driver, "build driver") }.map(|driver| {
            let error = driver.value.failure();
            error.map_or(std::ptr::null(), |error| &raw const *error)
        })
    };
    call(CONTEXT, run)
}

/// Ends the input of a driver of the build side. Threads may do so at once.
#[no_mangle]
pub extern "C" fn qdb_join_finish(
    build: *const Held<EitherBuild>,
    driver: *mut Held<EitherBuildDriver>,
) -> i64 {
    // SAFETY: the thread owns the driver.
    let run = || unsafe {
        let build = live(build, "build")?;
        build
            .value
            .finish(&mut live_mut(driver, "build driver")?.value)
    };
    call(CONTEXT, run)
}

/// Plans the next round of the build, once every driver finished and every task of the last
/// round ended, and returns its number of tasks, or 0 when the table is ready. `symbols` has
/// an address of a dictionary, or 0, for each column of a build batch. `symbol_maps` has an
/// optional [`SymbolMapDesc`] per key column, or null when `key_count == 0`.
#[no_mangle]
pub extern "C" fn qdb_join_next_round(
    build: *const Held<EitherBuild>,
    symbols: *const u64,
    column_count: i32,
    symbol_maps: *const SymbolMapDesc,
    key_count: i32,
    drivers: i32,
) -> i64 {
    // SAFETY: the dictionaries and symbol maps last as long as the build.
    let run = || unsafe {
        let symbols = values_at(symbols, column_count as i64, "dictionary")?;
        let symbol_maps = values_at(symbol_maps, key_count as i64, "symbol map")?;
        let drivers = size(drivers as i64, "driver count")?;
        live(build, "build")?
            .value
            .next_round_with_maps(symbols, symbol_maps, drivers)
    };
    call(CONTEXT, run)
}

/// Bounded cooperative step of [`qdb_join_next_round`]: returns `-1` when a planning quantum
/// yielded for cancellation checks, `0` when the table is ready, or `tasks > 0`.
#[no_mangle]
pub extern "C" fn qdb_join_next_round_step(
    build: *const Held<EitherBuild>,
    symbols: *const u64,
    column_count: i32,
    symbol_maps: *const SymbolMapDesc,
    key_count: i32,
    drivers: i32,
) -> i64 {
    // SAFETY: the dictionaries and symbol maps last as long as the build.
    let run = || unsafe {
        let symbols = values_at(symbols, column_count as i64, "dictionary")?;
        let symbol_maps = values_at(symbol_maps, key_count as i64, "symbol map")?;
        let drivers = size(drivers as i64, "driver count")?;
        live(build, "build")?
            .value
            .next_round_with_maps_step(symbols, symbol_maps, drivers)
            .map(|step| step.map_or(-1i64, |tasks| tasks as i64))
    };
    call(CONTEXT, run)
}

/// Runs a task of the round to its end, with the memory of a driver of the build side that no
/// other thread uses. The tasks of a round run in any order, each once.
#[no_mangle]
pub extern "C" fn qdb_join_merge(
    build: *const Held<EitherBuild>,
    driver: *mut Held<EitherBuildDriver>,
    task: i64,
) -> i64 {
    // SAFETY: the thread owns the driver.
    let run = || unsafe {
        let build = live(build, "build")?;
        let driver = &mut live_mut(driver, "build driver")?.value;
        build.value.merge(driver, size(task, "task")?)
    };
    call(CONTEXT, run)
}

/// The rows of the table.
#[no_mangle]
pub extern "C" fn qdb_join_build_rows(build: *const Held<EitherBuild>) -> i64 {
    // SAFETY: Java passes a live build.
    let run = || unsafe { live(build, "build") }.and_then(|build| build.value.rows());
    call(CONTEXT, run)
}

/// Whether the join returns nothing, whatever probes the table.
#[no_mangle]
pub extern "C" fn qdb_join_is_done_early(build: *const Held<EitherBuild>) -> i64 {
    // SAFETY: Java passes a live build.
    let run = || unsafe { live(build, "build") }.and_then(|build| build.value.is_done_early());
    call(CONTEXT, run)
}

/// The number after the last one of a build row, or 0 when the output has the deferred columns
/// and not the number, see [`SpecParts::deferred`].
#[no_mangle]
pub extern "C" fn qdb_join_row_numbers(build: *const Held<EitherBuild>) -> i64 {
    // SAFETY: Java passes a live build.
    let run = || {
        let numbers = unsafe { live(build, "build") }?.value.row_numbers()?;
        Ok(numbers.map_or(0, i64::from))
    };
    call(CONTEXT, run)
}

/// 1 when no two build rows have equal keys, and 0 otherwise.
#[no_mangle]
pub extern "C" fn qdb_join_has_unique_keys(build: *const Held<EitherBuild>) -> i64 {
    // SAFETY: Java passes a live build.
    let run = || {
        unsafe { live(build, "build") }?
            .value
            .has_unique_keys()
            .map(i64::from)
    };
    call(CONTEXT, run)
}

/// See [`Build::drop_row_numbers`](crate::kernel::join::Build::drop_row_numbers).
#[no_mangle]
pub extern "C" fn qdb_join_drop_row_numbers(build: *const Held<EitherBuild>) -> i64 {
    // SAFETY: Java passes a live build.
    let run = || {
        unsafe { live(build, "build") }?
            .value
            .drop_row_numbers()
            .map(|()| 0)
    };
    call(CONTEXT, run)
}

/// The number of units in which readers take the build rows.
#[no_mangle]
pub extern "C" fn qdb_join_units(build: *const Held<EitherBuild>) -> i64 {
    // SAFETY: Java passes a live build.
    let run = || unsafe { live(build, "build") }.and_then(|build| build.value.units());
    call(CONTEXT, run)
}

/// Number of independently freeable bulk parts in a completed build (0 before completion).
#[no_mangle]
pub extern "C" fn qdb_join_free_parts(build: *const Held<EitherBuild>) -> i64 {
    // SAFETY: Java passes a live build.
    let run = || Ok(unsafe { live(build, "build") }?.value.free_parts());
    read(CONTEXT, run)
}

/// Total bulk native bytes held across all freeable parts of a completed build.
#[no_mangle]
pub extern "C" fn qdb_join_part_bytes(build: *const Held<EitherBuild>) -> i64 {
    // SAFETY: Java passes a live build.
    let run = || Ok(unsafe { live(build, "build") }?.value.part_bytes());
    read(CONTEXT, run)
}

/// Frees part `part` of a completed build once all probes and readers have finished.
/// Threads may call this concurrently for distinct `part` indices.
#[no_mangle]
pub extern "C" fn qdb_join_free_part(build: *const Held<EitherBuild>, part: i64) -> i64 {
    // SAFETY: Java calls this during teardown once all probes and readers stopped,
    // with distinct `part` indices per thread.
    let run = || unsafe { live(build, "build")?.value.free_part(size(part, "part")?) };
    call(CONTEXT, run)
}

/// `is_observed`: 1 for a residual that Java tests and whose tests others observe, else 0.
#[no_mangle]
pub extern "C" fn qdb_join_create_probe(
    spec: *const Held<EitherSpec>,
    is_observed: i32,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: see `qdb_join_create_build`.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            let mut probe = EitherProbe::new(&spec.value, allocator)?;
            if is_observed != 0 {
                probe.limit_tests();
            }
            Ok(probe)
        })
    };
    call(CONTEXT, run)
}

/// Makes a probe as it was when it was new.
#[no_mangle]
pub extern "C" fn qdb_join_renew_probe(probe: *mut Held<EitherProbe>, excess: i64) -> i64 {
    // SAFETY: see `qdb_join_renew_build`.
    let run = || unsafe {
        let probe = &mut live_mut(probe, "probe driver")?.value;
        probe.renew(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_join_destroy_probe(probe: *mut Held<EitherProbe>) {
    // SAFETY: see `qdb_join_destroy_spec`.
    unsafe { free_handle(probe) }
}

/// Takes a batch of the probing side.
#[no_mangle]
pub extern "C" fn qdb_join_begin(
    probe: *mut Held<EitherProbe>,
    build: *const Held<EitherBuild>,
    columns: *const ColumnDesc,
    column_count: i32,
    rows: i32,
) -> i64 {
    // SAFETY: the thread owns the driver, and Java describes the columns of its batch.
    let run = || unsafe {
        let columns = values_at(columns, column_count as i64, "column")?;
        let build = &live(build, "build")?.value;
        let probe = &mut live_mut(probe, "probe driver")?.value;
        probe.begin(build, columns, size(rows as i64, "row count")?)
    };
    call(CONTEXT, run)
}

/// Goes on with the input, writes the next output to `batch`, and returns the [`Progress`].
/// `residual` is the state of the residual, or null when Java tests the pairs. Java has enough
/// with `wanted_rows` rows.
#[no_mangle]
pub extern "C" fn qdb_join_next(
    probe: *mut Held<EitherProbe>,
    build: *const Held<EitherBuild>,
    residual: *mut State,
    wanted_rows: i64,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns the driver, the state and the batch, and the input is still
    // there.
    let run = || unsafe {
        let probe = &mut live_mut(probe, "probe driver")?.value;
        let batch = &mut live_mut(batch, "batch")?.value;
        let build = &live(build, "build")?.value;
        let wanted = if wanted_rows == i64::MAX {
            usize::MAX
        } else {
            size(wanted_rows, "wanted row count")?
        };
        let progress = probe.next(build, residual.as_mut(), wanted, batch)?;
        Ok(progress.code())
    };
    call(CONTEXT, run)
}

/// The address of the [`RowBatchDesc`] of the pairs that [`Progress::Evaluate`] asks Java
/// to test. It stays the same for the life of the driver.
#[no_mangle]
pub extern "C" fn qdb_join_pairs(probe: *const Held<EitherProbe>) -> i64 {
    read(CONTEXT, || {
        // SAFETY: the thread owns the driver.
        let result = unsafe { live(probe, "probe driver") };
        result.map(|probe| probe.value.pairs().desc())
    })
}

/// Tells the outcome of the test that [`Progress::Evaluate`] asked for: the positions of the
/// pairs that pass, in ascending order, and the errors of those that fail.
#[no_mangle]
pub extern "C" fn qdb_join_resolve(
    probe: *mut Held<EitherProbe>,
    build: *const Held<EitherBuild>,
    passing: *const u32,
    passing_count: i32,
    errors: *const CellError,
    error_count: i64,
) -> i64 {
    // SAFETY: the thread owns the driver, and the batch is still there.
    let run = || unsafe {
        let passing = values_at(passing, passing_count as i64, "pair")?;
        let errors = values_at(errors, error_count, "error")?;
        let probe = &mut live_mut(probe, "probe driver")?.value;
        probe.resolve(&live(build, "build")?.value, passing, errors)
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_join_create_reader(
    spec: *const Held<EitherSpec>,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: see `qdb_join_create_build`.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            EitherReader::new(&spec.value, allocator)
        })
    };
    call(CONTEXT, run)
}

/// Makes a reader as it was when it was new, see [`qdb_join_renew_build`].
#[no_mangle]
pub extern "C" fn qdb_join_renew_reader(reader: *mut Held<EitherReader>, excess: i64) -> i64 {
    // SAFETY: see `qdb_join_renew_build`.
    let run = || unsafe {
        live_mut(reader, "reader")?
            .value
            .renew(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_join_destroy_reader(reader: *mut Held<EitherReader>) {
    // SAFETY: see `qdb_join_destroy_spec`.
    unsafe { free_handle(reader) }
}

/// Starts to read a unit of the build rows, once every probe ended.
#[no_mangle]
pub extern "C" fn qdb_join_reader_begin(
    reader: *mut Held<EitherReader>,
    build: *const Held<EitherBuild>,
    unit: i64,
) -> i64 {
    // SAFETY: the thread owns the reader.
    let run = || unsafe {
        let reader = &mut live_mut(reader, "reader")?.value;
        reader.begin(&live(build, "build")?.value, size(unit, "unit")?)
    };
    call(CONTEXT, run)
}

/// Writes the build columns of the next rows of the unit to `batch`, and returns the
/// [`Progress`].
#[no_mangle]
pub extern "C" fn qdb_join_reader_next(
    reader: *mut Held<EitherReader>,
    build: *const Held<EitherBuild>,
    batch: *mut Held<RowBatch>,
) -> i64 {
    // SAFETY: the thread owns the reader and the batch, and every probe ended.
    let run = || unsafe {
        let reader = &mut live_mut(reader, "reader")?.value;
        let batch = &mut live_mut(batch, "batch")?.value;
        let progress = reader.next(&live(build, "build")?.value, batch)?;
        Ok(progress.code())
    };
    call(CONTEXT, run)
}

/// A [`NumberedReader`] of `count` columns, which one thread uses.
#[no_mangle]
pub extern "C" fn qdb_join_create_numbered_reader(
    spec: *const Held<EitherSpec>,
    columns: *const u32,
    count: i64,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: see `qdb_join_create_build`.
    let run = || unsafe {
        make(spec, allocator, |spec, allocator| {
            let columns = values_at(columns, count, "column")?;
            spec.value.numbered_reader(columns, allocator)
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_join_destroy_numbered_reader(reader: *mut Held<NumberedReader>) {
    // SAFETY: see `qdb_join_destroy_spec`.
    unsafe { free_handle(reader) }
}

/// Adds the columns of the reader to `batch`, for the build rows whose numbers the column
/// `column` of the batch holds.
#[no_mangle]
pub extern "C" fn qdb_join_read_numbered(
    reader: *mut Held<NumberedReader>,
    build: *const Held<EitherBuild>,
    batch: *mut Held<RowBatch>,
    column: i32,
) -> i64 {
    // SAFETY: the thread owns the reader and the batch.
    let run = || unsafe {
        let column = non_negative(column as i64, "column")? as usize;
        let reader = &mut live_mut(reader, "numbered reader")?.value;
        let batch = &mut live_mut(batch, "batch")?.value;
        live(build, "build")?
            .value
            .read_numbered(reader, batch, column)
    };
    call(CONTEXT, run)
}
