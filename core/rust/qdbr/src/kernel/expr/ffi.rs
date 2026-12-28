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
//!   concurrently. The slots a state receives stay where they are, with the values
//!   they describe, until it receives others or is renewed or destroyed.
//! - *Dictionaries.* Those of the computed symbols of one execution, which its
//!   states share: each of them keeps the dictionaries until it is renewed or
//!   destroyed, so Java may let go of them while states go on.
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
    call, free_handle, into_handle, live, live_mut, non_negative, slice_at, slice_at_mut, Handle,
};
use crate::kernel::dictionary::Dictionary;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::filter::{testable_columns, Candidates};
use crate::kernel::expr::input::{ColumnDesc, COLUMN_DESC_SIZE};
use crate::kernel::expr::ops::json;
use crate::kernel::expr::ops::time::locale;
use crate::kernel::expr::output::{Lifetime, Values, OUTPUT_DESC_SIZE, VALUES_DESC_SIZE};
use crate::kernel::expr::program::Program;
use crate::kernel::expr::slots::{SlotDesc, SLOT_DESC_SIZE};
use crate::kernel::expr::state::{Filtered, Known, Options, State};
use crate::kernel::expr::symbols::{Dictionaries, LookupDesc, SymbolsDesc};
use crate::kernel::held::excess_of;
use crate::kernel::lists::Renew;
use crate::kernel::simd::Tier;
use std::mem::size_of;
use std::sync::Arc;

const CONTEXT: &str = "native expression";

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

/// The dictionaries Java holds, see [`State::share`].
pub struct DictionariesHandle {
    dictionaries: Arc<Dictionaries, QdbAllocator>,
}

impl Handle for DictionariesHandle {
    fn allocator(&self) -> &QdbAllocator {
        Arc::allocator(&self.dictionaries)
    }
}

/// A dictionary Java holds, for the casts of several programs, see
/// [`Dictionaries::give`].
pub struct DictionaryHandle {
    dictionary: Arc<Dictionary, QdbAllocator>,
}

impl Handle for DictionaryHandle {
    fn allocator(&self) -> &QdbAllocator {
        Arc::allocator(&self.dictionary)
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
/// `QdbAllocator` that outlives the state.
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
/// `program` is null or a live handle; `allocator` is null or a live
/// `QdbAllocator` that outlives the dictionaries.
unsafe fn create_dictionaries(
    program: *const ProgramHandle,
    allocator: *const QdbAllocator,
) -> KernelResult<*mut DictionariesHandle> {
    // SAFETY: forwarded to the caller.
    let (program, allocator) =
        unsafe { (live(program, "program")?, live(allocator, "allocator")?) };
    let dictionaries = Dictionaries::new(&program.program, allocator)?;
    into_handle(DictionariesHandle {
        dictionaries: Arc::try_new_in(dictionaries, allocator.clone())?,
    })
}

#[no_mangle]
pub extern "C" fn qdb_expr_create_program(
    allocator: *const QdbAllocator,
    program: *const u8,
    length: i32,
) -> i64 {
    // SAFETY: Java passes a live allocator and `length` bytes at `program`.
    let run = || unsafe { create_program(allocator, program, length) };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_expr_can_fail(program: *const ProgramHandle) -> i64 {
    // SAFETY: Java passes a live program.
    let run = || unsafe { live(program, "program") }.map(|handle| handle.program.can_fail());
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_expr_can_fail_row(program: *const ProgramHandle) -> i64 {
    // SAFETY: Java passes a live program.
    let run = || unsafe { live(program, "program") }.map(|handle| handle.program.can_fail_row());
    call(CONTEXT, run)
}

/// Writes the column of the scan whose distinct values decide each operand of the ANDs at
/// the top of the program, or -1, see [`testable_columns`], to `target`, `count` operands.
#[no_mangle]
pub extern "C" fn qdb_expr_testable_columns(
    program: *const ProgramHandle,
    columns: i32,
    target: *mut i32,
    count: i32,
) -> i64 {
    let run = || {
        // SAFETY: Java passes a live program.
        let handle = unsafe { live(program, "program") }?;
        let columns = non_negative(columns as i64, "column count")? as u32;
        let count = non_negative(count as i64, "operand count")? as usize;
        // SAFETY: Java passes room for `count` operands, which nothing else uses;
        // an INT holds anything.
        let target = unsafe { slice_at_mut(target, count, "columns") }?;
        testable_columns(&handle.program, columns, target).map(|()| 0i32)
    };
    call(CONTEXT, run)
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
    let run = || unsafe { create_state(program, allocator) };
    call(CONTEXT, run)
}

/// Ends the execution of a state, which is to free `excess` bytes, see [`Renew`].
#[no_mangle]
pub extern "C" fn qdb_expr_renew_state(state: *mut State, excess: i64) -> i64 {
    let run = || -> KernelResult<()> {
        // SAFETY: Java's driver owns the state.
        let state = unsafe { live_mut(state, "state") }?;
        state.renew(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_expr_destroy_state(state: *mut State) {
    // SAFETY: Java destroys a state once, after its last evaluation.
    unsafe { free_handle(state) }
}

#[no_mangle]
pub extern "C" fn qdb_expr_create_dictionaries(
    program: *const ProgramHandle,
    allocator: *const QdbAllocator,
) -> i64 {
    // SAFETY: Java passes a live program and allocator.
    let run = || unsafe { create_dictionaries(program, allocator) };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_expr_destroy_dictionaries(dictionaries: *mut DictionariesHandle) {
    // SAFETY: Java destroys dictionaries once.
    unsafe { free_handle(dictionaries) }
}

/// A dictionary without a text, for [`qdb_expr_give_dictionary`].
#[no_mangle]
pub extern "C" fn qdb_expr_create_dictionary(allocator: *const QdbAllocator) -> i64 {
    let run = || -> KernelResult<*mut DictionaryHandle> {
        // SAFETY: Java passes a live allocator, which outlives the dictionary.
        let allocator = unsafe { live(allocator, "allocator") }?;
        into_handle(DictionaryHandle { dictionary: Dictionary::new(allocator)? })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_expr_destroy_dictionary(dictionary: *mut DictionaryHandle) {
    // SAFETY: Java destroys a dictionary once.
    unsafe { free_handle(dictionary) }
}

/// Has root `root`, a cast to SYMBOL, take its keys from `dictionary`. Java calls
/// this before any state shares the dictionaries.
#[no_mangle]
pub extern "C" fn qdb_expr_give_dictionary(
    dictionaries: *mut DictionariesHandle,
    root: i32,
    dictionary: *const DictionaryHandle,
) -> i64 {
    let run = || -> KernelResult<()> {
        // SAFETY: Java passes live handles, and no other call uses the dictionaries.
        let (handle, given) = unsafe {
            (
                live_mut(dictionaries, "dictionaries")?,
                live(dictionary, "dictionary")?,
            )
        };
        let root = non_negative(root as i64, "root")? as usize;
        Arc::get_mut(&mut handle.dictionaries)
            .ok_or_else(|| KernelError::invalid("the dictionaries are in use"))?
            .give(root, Arc::clone(&given.dictionary))
    };
    call(CONTEXT, run)
}

/// The address of the [`SymbolsDesc`] of root `root`, which stays valid as long
/// as the dictionaries live, or 0 for a root without a dictionary there.
#[no_mangle]
pub extern "C" fn qdb_expr_dictionary(dictionaries: *const DictionariesHandle, root: i32) -> i64 {
    let run = || -> KernelResult<*const SymbolsDesc> {
        // SAFETY: Java passes live dictionaries.
        let handle = unsafe { live(dictionaries, "dictionaries") }?;
        let root = non_negative(root as i64, "root")? as usize;
        let desc = handle.dictionaries.of_root(root);
        Ok(desc.map_or(std::ptr::null(), std::ptr::from_ref))
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_expr_share_dictionaries(
    state: *mut State,
    dictionaries: *const DictionariesHandle,
) -> i64 {
    let run = || -> KernelResult<()> {
        // SAFETY: Java's driver owns the state, and passes live dictionaries.
        let (state, handle) = unsafe {
            (
                live_mut(state, "state")?,
                live(dictionaries, "dictionaries")?,
            )
        };
        state.share(Arc::clone(&handle.dictionaries));
        Ok(())
    };
    call(CONTEXT, run)
}

/// Gives the state the `count` slots of its execution.
#[no_mangle]
pub extern "C" fn qdb_expr_bind(state: *mut State, slots: *const SlotDesc, count: i32) -> i64 {
    let run = || -> KernelResult<()> {
        // SAFETY: Java's driver owns the state, and `count` slots, which last as long
        // as their execution.
        unsafe {
            let state = live_mut(state, "state")?;
            state.bind(values_at(slots, count, "slot")?);
        }
        Ok(())
    };
    call(CONTEXT, run)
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
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_expr_open(state: *mut State) -> i64 {
    // SAFETY: Java's driver owns the state.
    let run = || unsafe { live_mut(state, "state") }.and_then(State::open);
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_expr_evaluate(
    state: *mut State,
    values: *mut Values,
    columns: *const ColumnDesc,
    column_count: i32,
    rows: i32,
    first: i32,
    is_kept: i8,
    share: i64,
) -> i64 {
    let run = || -> KernelResult<i64> {
        // SAFETY: Java's driver owns the state.
        let state = unsafe { live_mut(state, "state") }?;
        // SAFETY: Java describes the columns of its batch, `column_count`.
        let columns = unsafe { values_at(columns, column_count, "column") }?;
        let rows = non_negative(rows as i64, "row count")? as usize;
        let first = non_negative(first as i64, "first row")? as usize;
        if first > rows {
            return Err(KernelError::invalid(format!(
                "first row {first} is past the batch [rows={rows}]"
            )));
        }
        let options = Options {
            share: non_negative(share, "share")? as usize,
            lifetime: if is_kept != 0 {
                Lifetime::Values
            } else {
                Lifetime::Batch
            },
            first,
        };
        // SAFETY: Java's driver owns the values, if any, which no batch reads,
        // and the batch the columns describe.
        let (next, values) = unsafe {
            if values.is_null() {
                let next = state.evaluate_own(columns, rows, options)?;
                (next, state.values())
            } else {
                let values = live_mut(values, "values")?;
                let next = state.evaluate_into(values, columns, rows, options)?;
                (next, &*values)
            }
        };
        Ok(if next < rows {
            // the complement tells it from the rows that completed
            !(next as i64)
        } else {
            values.completed_rows(rows) as i64
        })
    };
    let run = || run();
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_expr_filter(
    state: *mut State,
    columns: *const ColumnDesc,
    column_count: i32,
    rows: i32,
    share: i64,
    proven: i64,
    candidates: *const u64,
    first_candidate: i64,
    is_backward: i8,
    is_from_tail: i8,
    tested: i32,
    passed: i32,
    target: *mut u32,
) -> i64 {
    let run = || -> KernelResult<i64> {
        // SAFETY: Java's driver owns the state.
        let state = unsafe { live_mut(state, "state") }?;
        // SAFETY: Java describes the columns of its batch, `column_count`.
        let columns = unsafe { values_at(columns, column_count, "column") }?;
        let rows = non_negative(rows as i64, "row count")? as usize;
        let share = non_negative(share, "share")? as usize;
        let candidates = if candidates.is_null() {
            None
        } else {
            let first = non_negative(first_candidate, "first candidate")? as usize;
            let is_backward = is_backward != 0;
            if is_backward && rows > 0 && first < rows - 1 {
                return Err(KernelError::invalid(format!(
                    "first candidate {first} is before a backward batch [rows={rows}]"
                )));
            }
            let bits = first
                .checked_add(if is_backward { 1 } else { rows })
                .ok_or_else(|| KernelError::invalid("candidates bit count overflows"))?;
            // SAFETY: Java passes the bits of the rows of the batch, which no call
            // writes meanwhile.
            let words = unsafe { slice_at(candidates, bits.div_ceil(64), "candidates") }?;
            Some(Candidates::new(words, first, is_backward))
        };
        let known = Known { proven: proven as u64, candidates, first: 0 };
        let done = Filtered {
            tested: non_negative(tested as i64, "tested rows")? as usize,
            passed: non_negative(passed as i64, "passed rows")? as usize,
        };
        if done.passed > done.tested || done.tested > rows {
            return Err(KernelError::invalid(format!(
                "invalid filter progress [tested={}, passed={}, rows={rows}]",
                done.tested, done.passed
            )));
        }
        // SAFETY: Java passes room for `rows` rows, which nothing else uses;
        // an INT holds anything.
        let target = unsafe { slice_at_mut(target, rows, "selected rows") }?;
        // SAFETY: the columns describe the batch of Java's driver.
        let Filtered { tested, passed } = unsafe {
            if is_from_tail == 0 {
                state.filter_next::<false>(columns, rows, share, known, done, target)
            } else {
                state.filter_next::<true>(columns, rows, share, known, done, target)
            }
        }?;
        Ok((tested as i64) << 32 | passed as i64)
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_expr_to_top(state: *mut State) -> i64 {
    // SAFETY: Java's driver owns the state.
    let run = || unsafe { live_mut(state, "state") }.and_then(State::to_top);
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_expr_random(state: *const State) -> i64 {
    // SAFETY: Java's driver owns the state, which never moves.
    let run = || unsafe { live(state, "state") }.map(State::random_ptr);
    call(CONTEXT, run)
}

/// See [`State::is_by_row`].
#[no_mangle]
pub extern "C" fn qdb_expr_is_by_row(state: *const State) -> i64 {
    // SAFETY: Java's driver owns the state.
    let run = || unsafe { live(state, "state") }.map(|state| state.is_by_row() as i64);
    call(CONTEXT, run)
}

/// The values of the state, which its evaluations without values write. They
/// stay where they are.
#[no_mangle]
pub extern "C" fn qdb_expr_values(state: *const State) -> i64 {
    // SAFETY: Java's driver owns the state, which never moves.
    let run = || unsafe { live(state, "state") }.map(|state| &raw const *state.values());
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_expr_variable_bytes(state: *const State) -> i64 {
    // SAFETY: Java's driver owns the state.
    let run = || unsafe { live(state, "state") }.map(|state| state.variable_bytes() as i64);
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_expr_create_values(allocator: *const QdbAllocator) -> i64 {
    // SAFETY: Java passes a live allocator, which outlives the values.
    let run = || unsafe { live(allocator, "allocator") }.and_then(|a| into_handle(Values::new(a)));
    call(CONTEXT, run)
}

/// Forgets values, which are to free `excess` bytes, see [`Renew`].
#[no_mangle]
pub extern "C" fn qdb_expr_renew_values(values: *mut Values, excess: i64) -> i64 {
    let run = || -> KernelResult<()> {
        // SAFETY: Java's driver owns the values, which no one reads any more.
        let values = unsafe { live_mut(values, "values") }?;
        values.renew(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_expr_destroy_values(values: *mut Values) {
    // SAFETY: Java destroys values once, after their last reader.
    unsafe { free_handle(values) }
}

#[no_mangle]
pub extern "C" fn qdb_expr_create_errors(allocator: *const QdbAllocator) -> i64 {
    // SAFETY: Java passes a live allocator, which outlives the errors.
    let run = || {
        unsafe { live(allocator, "allocator") }
            .and_then(|allocator| into_handle(CellErrors::new(allocator.clone())))
    };
    call(CONTEXT, run)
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
    call(CONTEXT, run)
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
    call(CONTEXT, run)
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
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_expr_link_json(api: *const json::ParserApi) -> i64 {
    // SAFETY: Java passes the address `SimdJsonParser.getNativeApi` returned.
    let run = || unsafe { json::link(api) };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_expr_column_desc_size() -> i64 {
    COLUMN_DESC_SIZE as i64
}

#[no_mangle]
pub extern "C" fn qdb_expr_slot_desc_size() -> i64 {
    SLOT_DESC_SIZE as i64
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

#[no_mangle]
pub extern "C" fn qdb_expr_lookup_desc_size() -> i64 {
    size_of::<LookupDesc>() as i64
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
    let run = || unsafe { registration(address, size) }.and_then(locale::register_time_zones);
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_expr_register_date_locale(address: *const u8, size: i64) -> i64 {
    // SAFETY: Java passes `size` bytes.
    let run = || unsafe { registration(address, size) }.and_then(locale::register_date_locale);
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_expr_register_tick_calendars(address: *const u8, size: i64) -> i64 {
    // SAFETY: Java passes `size` bytes.
    let run = || unsafe { registration(address, size) }.and_then(locale::register_tick_calendars);
    call(CONTEXT, run)
}
