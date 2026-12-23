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

//! The entry points of the expression engine, which
//! `io.questdb.griffin.batch.kernel.NativeExpressions` binds through
//! `java.lang.foreign` (see [`crate::kernel::boundary`]).
//!
//! The Javadoc of the method of the same name is the contract of each call.
//! Every address is an `i64` in Java, and what Rust relies on beyond it:
//!
//! - *Programs.* A program shares no memory with the bytes it is made from. The
//!   states made from it may outlive its destruction.
//! - *States.* One state per driver; the states of one program evaluate
//!   concurrently. A state keeps no reference to the values its slots are set
//!   from.
//! - *Values.* The outputs of an evaluation, of any program. The address of
//!   their description never changes.
//! - *Addresses into a state or values*, such as those of its errors, are valid
//!   until its next evaluation.
//!
//! A program that names an operation or a conversion the engine does not
//! implement fails `createProgram`.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::allocator::QdbAllocator;
use crate::kernel::boundary::{
    free_handle, into_handle, live, live_mut, non_negative, returned, slice_at, slice_at_mut,
    Handle,
};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::{ColumnDesc, COLUMN_DESC_SIZE};
use crate::kernel::expr::ops::json;
use crate::kernel::expr::ops::time::locale;
use crate::kernel::expr::output::{Lifetime, Values, OUTPUT_DESC_SIZE, VALUES_DESC_SIZE};
use crate::kernel::expr::program::Program;
use crate::kernel::expr::state::{Options, State};
use crate::kernel::expr::symbols::SymbolsDesc;
use crate::kernel::simd::Tier;
use std::mem::size_of;
use std::sync::Arc;

const CONTEXT: &str = "native expression";

/// The length of a NULL value.
const NULL_LENGTH: i32 = -1;

/// The program Java holds. The states made from it share the program, which
/// nothing changes once it is parsed, so their drivers read it concurrently.
pub struct ProgramHandle {
    program: Arc<Program, QdbAllocator>,
}

impl Handle for ProgramHandle {
    fn allocator(&self) -> &QdbAllocator {
        Arc::allocator(&self.program)
    }
}

impl Handle for State {
    fn allocator(&self) -> &QdbAllocator {
        self.program().allocator()
    }
}

impl Handle for CellErrors {
    fn allocator(&self) -> &QdbAllocator {
        self.allocator()
    }
}

impl Handle for Values {
    fn allocator(&self) -> &QdbAllocator {
        self.allocator()
    }
}

/// The `count` values at `ptr`, a count Java passes as an int.
///
/// # Safety
/// As for [`slice_at`].
unsafe fn values_at<'a, T>(ptr: *const T, count: i32, what: &str) -> KernelResult<&'a [T]> {
    let count = non_negative(count as i64, format_args!("{what} count"))? as usize;
    // SAFETY: forwarded to the caller.
    unsafe { slice_at(ptr, count, what) }
}

/// # Safety
/// `allocator` is null or a live `QdbAllocator` that outlives the program and
/// its states; `bytes` holds `length` bytes.
unsafe fn create_program(
    allocator: *const QdbAllocator,
    bytes: *const u8,
    length: i32,
) -> KernelResult<*mut ProgramHandle> {
    // SAFETY: forwarded to the caller.
    let allocator = unsafe { live(allocator, "allocator") }?.clone();
    // SAFETY: forwarded to the caller.
    let bytes = unsafe { values_at(bytes, length, "program") }?;
    let program = Program::parse(bytes, allocator.clone())?;
    into_handle(ProgramHandle { program: Arc::try_new_in(program, allocator)? })
}

/// # Safety
/// `program` is null or a live handle; `allocator` is null or a live
/// `QdbAllocator` that outlives the state, or its use until it is renewed.
unsafe fn create_state(
    program: *const ProgramHandle,
    allocator: *const QdbAllocator,
) -> KernelResult<*mut State> {
    // SAFETY: forwarded to the caller.
    let program = Arc::clone(&unsafe { live(program, "program") }?.program);
    // SAFETY: forwarded to the caller.
    let allocator = unsafe { live(allocator, "allocator") }?.clone();
    // the CPU decides the tier once per state, so every batch of a query
    // computes with the same instructions
    into_handle(State::new(program, Tier::detect(), allocator)?)
}

/// # Safety
/// `state` is a live state no other call uses; `value` holds `length` bytes.
unsafe fn set_bind(
    state: *mut State,
    slot: i32,
    value: *const u8,
    length: i32,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let state = unsafe { live_mut(state, "state") }?;
    let slot = non_negative(slot as i64, "slot")? as u32;
    let value = if length == NULL_LENGTH {
        None
    } else {
        // SAFETY: forwarded to the caller.
        Some(unsafe { values_at(value, length, "value") }?)
    };
    state.set_bind(slot, value)
}

/// # Safety
/// `state` is a live state no other call uses; `values` is null or describes
/// a column of at least `count` rows that stays valid for the call.
unsafe fn set_bind_list(
    state: *mut State,
    slot: i32,
    values: *const ColumnDesc,
    count: i32,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let state = unsafe { live_mut(state, "state") }?;
    let slot = non_negative(slot as i64, "slot")? as u32;
    // SAFETY: forwarded to the caller.
    let values = unsafe { live(values, "list") }?;
    let count = non_negative(count as i64, "value count")? as usize;
    // SAFETY: forwarded to the caller.
    unsafe { state.set_bind_list(slot, values, count) }
}

#[no_mangle]
pub extern "C" fn qdb_expr_create_program(
    allocator: *const QdbAllocator,
    program: *const u8,
    length: i32,
) -> i64 {
    // SAFETY: Java passes a live allocator and `length` bytes at `program`.
    let result = unsafe { create_program(allocator, program, length) };
    returned(CONTEXT, result)
}

#[no_mangle]
pub extern "C" fn qdb_expr_can_fail(program: *const ProgramHandle) -> i64 {
    // SAFETY: Java passes a live program.
    let result = unsafe { live(program, "program") }.map(|handle| handle.program.can_fail());
    returned(CONTEXT, result)
}

#[no_mangle]
pub extern "C" fn qdb_expr_idle_state_size(program: *const ProgramHandle) -> i64 {
    // SAFETY: Java passes a live program.
    let result =
        unsafe { live(program, "program") }.map(|handle| State::idle_size(&handle.program));
    returned(CONTEXT, result)
}

#[no_mangle]
pub extern "C" fn qdb_expr_destroy_program(program: *mut ProgramHandle) {
    // SAFETY: Java destroys a program once.
    unsafe { free_handle(program) }
}

#[no_mangle]
pub extern "C" fn qdb_expr_create_state(
    program: *const ProgramHandle,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: Java passes a live program and allocator.
    let result = unsafe { create_state(program, allocator) };
    returned(CONTEXT, result)
}

#[no_mangle]
pub extern "C" fn qdb_expr_renew_state(state: *mut State, allocator: *const QdbAllocator) -> i64 {
    let run = || -> KernelResult<()> {
        // SAFETY: Java's driver owns the state, and passes a live allocator, which
        // outlives the state or its next execution.
        let (state, allocator) =
            unsafe { (live_mut(state, "state")?, live(allocator, "allocator")?) };
        state.renew(allocator.clone());
        Ok(())
    };
    returned(CONTEXT, run())
}

#[no_mangle]
pub extern "C" fn qdb_expr_destroy_state(state: *mut State) {
    // SAFETY: Java destroys a state once, after its last evaluation.
    unsafe { free_handle(state) }
}

#[no_mangle]
pub extern "C" fn qdb_expr_set_bind(
    state: *mut State,
    slot: i32,
    value: *const u8,
    length: i32,
) -> i64 {
    // SAFETY: Java's driver owns the state and passes `length` bytes.
    let result = unsafe { set_bind(state, slot, value, length) };
    returned(CONTEXT, result)
}

#[no_mangle]
pub extern "C" fn qdb_expr_set_bind_list(
    state: *mut State,
    slot: i32,
    values: *const ColumnDesc,
    count: i32,
) -> i64 {
    // SAFETY: Java's driver owns the state and the column it describes.
    let result = unsafe { set_bind_list(state, slot, values, count) };
    returned(CONTEXT, result)
}

/// Gives the patterns of the state the character of a name, `length` UTF-16
/// units, or a negative number for a name of none, see
/// [`crate::kernel::expr::errors::ErrorKind::RegexName`].
#[no_mangle]
pub extern "C" fn qdb_expr_name_character(
    state: *mut State,
    name: *const u8,
    length: i32,
    character: i32,
) -> i64 {
    let run = || -> KernelResult<()> {
        // SAFETY: Java's driver owns the state.
        let state = unsafe { live_mut(state, "state") }?;
        // SAFETY: Java passes `length` units.
        let name = unsafe { values_at(name as *const [u8; 2], length, "name") }?;
        state.name_character(name, u32::try_from(character).ok());
        Ok(())
    };
    returned(CONTEXT, run())
}

#[no_mangle]
pub extern "C" fn qdb_expr_open(state: *mut State) -> i64 {
    // SAFETY: Java's driver owns the state.
    let result = unsafe { live_mut(state, "state") }.and_then(State::open);
    returned(CONTEXT, result)
}

#[no_mangle]
pub extern "C" fn qdb_expr_evaluate(
    state: *mut State,
    values: *mut Values,
    columns: *const ColumnDesc,
    column_count: i32,
    rows: i32,
    is_kept: i8,
    share: i64,
) -> i64 {
    let run = || -> KernelResult<i32> {
        // SAFETY: Java's driver owns the state.
        let state = unsafe { live_mut(state, "state") }?;
        // SAFETY: Java describes the columns of its batch, `column_count`.
        let columns = unsafe { values_at(columns, column_count, "column") }?;
        let rows = non_negative(rows as i64, "row count")? as usize;
        let options = Options {
            share: non_negative(share, "share")? as usize,
            lifetime: if is_kept != 0 {
                Lifetime::Values
            } else {
                Lifetime::Batch
            },
        };
        // SAFETY: Java's driver owns the values, if any, which no batch reads,
        // and the batch the columns describe.
        let values = unsafe {
            match values.as_mut() {
                Some(values) => {
                    state.evaluate_into(values, columns, rows, options)?;
                    &*values
                }
                None => {
                    state.evaluate_own(columns, rows, options)?;
                    state.values()
                }
            }
        };
        Ok(values.completed_rows(rows) as i32)
    };
    let result = run();
    returned(CONTEXT, result)
}

#[no_mangle]
pub extern "C" fn qdb_expr_to_top(state: *mut State) -> i64 {
    // SAFETY: Java's driver owns the state.
    let result = unsafe { live_mut(state, "state") }.and_then(State::to_top);
    returned(CONTEXT, result)
}

#[no_mangle]
pub extern "C" fn qdb_expr_random(state: *const State) -> i64 {
    // SAFETY: Java's driver owns the state, which never moves.
    let result = unsafe { live(state, "state") }.map(State::random_ptr);
    returned(CONTEXT, result)
}

/// The values of the state, which its evaluations without values write. They
/// stay where they are.
#[no_mangle]
pub extern "C" fn qdb_expr_values(state: *const State) -> i64 {
    // SAFETY: Java's driver owns the state, which never moves.
    let result = unsafe { live(state, "state") }.map(|state| &raw const *state.values());
    returned(CONTEXT, result)
}

#[no_mangle]
pub extern "C" fn qdb_expr_select(
    state: *const State,
    root: i32,
    rows: i32,
    target: *mut u32,
) -> i64 {
    let run = || -> KernelResult<i32> {
        // SAFETY: Java's driver owns the state.
        let state = unsafe { live(state, "state") }?;
        let rows = non_negative(rows as i64, "row count")? as usize;
        // SAFETY: Java passes room for `rows` rows, which nothing else uses;
        // an INT holds anything.
        let target = unsafe { slice_at_mut(target, rows, "selected rows") }?;
        let root = non_negative(root as i64, "root")? as usize;
        Ok(state.select(root, target)? as i32)
    };
    returned(CONTEXT, run())
}

#[no_mangle]
pub extern "C" fn qdb_expr_variable_bytes(state: *const State) -> i64 {
    // SAFETY: Java's driver owns the state.
    let result = unsafe { live(state, "state") }.map(|state| state.variable_bytes() as i64);
    returned(CONTEXT, result)
}

#[no_mangle]
pub extern "C" fn qdb_expr_create_values(allocator: *const QdbAllocator) -> i64 {
    // SAFETY: Java passes a live allocator, which outlives the values.
    let result = unsafe { live(allocator, "allocator") }.and_then(|a| into_handle(Values::new(a)));
    returned(CONTEXT, result)
}

#[no_mangle]
pub extern "C" fn qdb_expr_destroy_values(values: *mut Values) {
    // SAFETY: Java destroys values once, after their last reader.
    unsafe { free_handle(values) }
}

#[no_mangle]
pub extern "C" fn qdb_expr_create_errors(allocator: *const QdbAllocator) -> i64 {
    // SAFETY: Java passes a live allocator, which outlives the errors.
    let result = unsafe { live(allocator, "allocator") }
        .and_then(|allocator| into_handle(CellErrors::new(allocator.clone())));
    returned(CONTEXT, result)
}

#[no_mangle]
pub extern "C" fn qdb_expr_destroy_errors(errors: *mut CellErrors) {
    // SAFETY: Java destroys errors once, after their last reader.
    unsafe { free_handle(errors) }
}

/// Adds an error of `row`, which follows the rows of the other errors, and
/// returns the address where Java writes its `data_size` bytes of data.
#[no_mangle]
pub extern "C" fn qdb_expr_add_error(
    errors: *mut CellErrors,
    row: i32,
    kind: i32,
    argument: i64,
    position: i32,
    data_size: i32,
) -> i64 {
    let run = || -> KernelResult<i64> {
        // SAFETY: Java's column owns the errors.
        let errors = unsafe { live_mut(errors, "errors") }?;
        let data = errors.push_unwritten(CellError {
            row: non_negative(row as i64, "row")? as u32,
            kind: kind as u16,
            position,
            data_size: non_negative(data_size as i64, "data size")? as u32,
            a: argument,
            ..CellError::default()
        })?;
        Ok(data as i64)
    };
    returned(CONTEXT, run())
}

/// Adds a copy of `error` as that of `row`, which follows the rows of the other
/// errors.
#[no_mangle]
pub extern "C" fn qdb_expr_copy_error(
    errors: *mut CellErrors,
    row: i32,
    error: *const CellError,
) -> i64 {
    let run = || -> KernelResult<()> {
        // SAFETY: Java's column owns the errors.
        let errors = unsafe { live_mut(errors, "errors") }?;
        // SAFETY: Java passes an error of a column it reads.
        let error = *unsafe { live(error, "error") }?;
        let row = non_negative(row as i64, "row")? as u32;
        // SAFETY: the data of an error lasts as long as its column.
        unsafe { errors.push(CellError { row, root: 0, ..error }) }
    };
    returned(CONTEXT, run())
}

/// Forgets the errors of the rows from `row` on.
#[no_mangle]
pub extern "C" fn qdb_expr_truncate_errors(errors: *mut CellErrors, row: i32) -> i64 {
    let run = || -> KernelResult<()> {
        // SAFETY: Java's column owns the errors.
        let errors = unsafe { live_mut(errors, "errors") }?;
        errors.truncate(non_negative(row as i64, "row")? as u32);
        Ok(())
    };
    returned(CONTEXT, run())
}

#[no_mangle]
pub extern "C" fn qdb_expr_link_json(api: *const json::ParserApi) -> i64 {
    // SAFETY: Java passes the address `SimdJsonParser.getNativeApi` returned.
    let result = unsafe { json::link(api) };
    returned(CONTEXT, result)
}

#[no_mangle]
pub extern "C" fn qdb_expr_column_desc_size() -> i64 {
    COLUMN_DESC_SIZE as i64
}

#[no_mangle]
pub extern "C" fn qdb_expr_output_desc_size() -> i64 {
    OUTPUT_DESC_SIZE as i64
}

#[no_mangle]
pub extern "C" fn qdb_expr_values_desc_size() -> i64 {
    VALUES_DESC_SIZE as i64
}

#[no_mangle]
pub extern "C" fn qdb_expr_cell_error_size() -> i64 {
    size_of::<CellError>() as i64
}

#[no_mangle]
pub extern "C" fn qdb_expr_symbols_desc_size() -> i64 {
    size_of::<SymbolsDesc>() as i64
}

/// The `size` bytes of a registration.
///
/// # Safety
/// As for [`slice_at`].
unsafe fn registration<'a>(address: *const u8, size: i64) -> KernelResult<&'a [u8]> {
    let size = non_negative(size, "registration size")? as usize;
    // SAFETY: forwarded to the caller.
    unsafe { slice_at(address, size, "registration") }
}

#[no_mangle]
pub extern "C" fn qdb_expr_register_time_zones(address: *const u8, size: i64) -> i64 {
    // SAFETY: Java passes `size` bytes.
    let result = unsafe { registration(address, size) }.and_then(locale::register_time_zones);
    returned(CONTEXT, result)
}

#[no_mangle]
pub extern "C" fn qdb_expr_register_date_locale(address: *const u8, size: i64) -> i64 {
    // SAFETY: Java passes `size` bytes.
    let result = unsafe { registration(address, size) }.and_then(locale::register_date_locale);
    returned(CONTEXT, result)
}

#[no_mangle]
pub extern "C" fn qdb_expr_register_tick_calendars(address: *const u8, size: i64) -> i64 {
    // SAFETY: Java passes `size` bytes.
    let result = unsafe { registration(address, size) }.and_then(locale::register_tick_calendars);
    returned(CONTEXT, result)
}
