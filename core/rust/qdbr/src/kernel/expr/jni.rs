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

//! JNI entry points of the expression engine.
//!
//! # `io.questdb.griffin.batch.kernel.NativeExpressions`
//!
//! Every address is a `long`; every method is `static native`:
//!
//! ```java
//! // allocator: the address of a QdbAllocator; program: `length` bytes of
//! //   the wire format of kernel/expr/program.rs. The program shares no
//! //   memory with `program` after the call.
//! static native long createProgram(long allocator, long program, int length);
//! static native void destroyProgram(long program);
//! // One state per driver; states of one program evaluate concurrently and
//! //   may outlive its destruction.
//! // tracker: the MemoryTracker of the allocator, here and in every call that
//! //   allocates, whose method `void reclaim(long bytes)` frees memory when an
//! //   allocation would pass a limit, or null.
//! static native long createState(long program, long allocator, Object tracker);
//! static native void destroyState(long state);
//! // value: `length` bytes, the little-endian value of the slot's type, the
//! //   units of a text or the data entry of an array; a length of -1 is NULL.
//! //   The state keeps no reference to the memory, here and in setBindList.
//! static native void setBind(long state, int slot, long value, int length, Object tracker);
//! // values: the ColumnDesc of a column whose first `count` rows are the
//! //   values of the list in the slot.
//! static native void setBindList(long state, int slot, long values, int count, Object tracker);
//! // Prepares the kernels that depend on the slots, once an execution has set
//! //   them and before it evaluates. A value of a slot that no kernel can be
//! //   prepared from leaves an error of row 0 for errors().
//! static native void open(long state, Object tracker);
//! // Goes back to the first row, whose batches evaluate again.
//! static native void toTop(long state);
//! // The address of the random sequence of the execution, two longs, which
//! //   Java writes before a call of open() or evaluate() and reads after it.
//! static native long random(long state);
//! // Memory for the outputs of evaluations, of any program.
//! static native long createValues(long allocator, Object tracker);
//! static native void destroyValues(long values);
//! // The ValuesDesc of the last evaluation into the values, at an address that
//! //   never changes. It holds the address of the outputs.
//! static native long describeValues(long values);
//! // columns: `columnCount` ColumnDesc of columnDescSize() bytes each.
//! // values: receives the outputs, or 0 for those of the state.
//! // isKept: the outputs may last longer than the columns, so they point at none
//! //   of their memory.
//! // share: the bytes the values between the columns and the outputs may take,
//! //   or 0 without a memory limit.
//! // host: receives the calls of the program through its method
//! //   `void call(long hostCall)`, which must not throw, see kernel/expr/host.rs;
//! //   null for a program without any.
//! // returns: the number of errors, see errors().
//! private static native int evaluate0(long state, long values, long columns, int columnCount, int rows,
//!                                      boolean isKept, long share, Object host, Object tracker);
//! // One OutputDesc of outputDescSize() bytes per root, of the last evaluation
//! //   into the values of the state, valid until the next.
//! static native long outputs(long state);
//! // cellErrorSize() bytes each, valid until the next evaluate.
//! static native long errors(long state);
//! static native int errorCount(long state);
//! // Hands over the entry points of the JSON parser, the address
//! //   SimdJsonParser.getNativeApi returns, before the first program with
//! //   JSON_EXTRACT. Another call changes nothing.
//! static native void linkJson0(long api);
//! static native long columnDescSize();
//! static native long outputDescSize();
//! static native long valuesDescSize();
//! static native long cellErrorSize();
//! static native long symbolsDescSize();
//! static native long hostCallSize();
//! // address: `size` bytes as ops/time/locale.rs reads them. The rules of the
//! //   JVM's time zones, once per process and before any locale.
//! static native void registerTimeZones(long address, long size);
//! // The names of a DateLocale; returns the number programs name it by.
//! static native int registerDateLocale(long address, long size);
//! // The sessions of the exchanges a server knows; returns the number programs
//! //   name them by, the same one for the same bytes.
//! static native int registerTickCalendars(long address, long size);
//! ```
//!
//! A failed call throws `CairoException`, flagged out of memory when the
//! allocator refused, and returns 0. A program that names an operation or a
//! conversion the engine does not implement fails `createProgram`.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::allocator::QdbAllocator;
use crate::kernel::boundary::{
    free_handle, into_handle, live, live_mut, non_negative, or_throw, slice_at, slice_at_mut,
    with_tracker, Calls, Handle,
};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::host::{Host, HostCall, HOST_CALL_SIZE};
use crate::kernel::expr::input::{ColumnDesc, COLUMN_DESC_SIZE};
use crate::kernel::expr::ops::time::locale;
use crate::kernel::expr::ops::{json, regex};
use crate::kernel::expr::output::{
    Lifetime, OutputDesc, Values, ValuesDesc, OUTPUT_DESC_SIZE, VALUES_DESC_SIZE,
};
use crate::kernel::expr::program::Program;
use crate::kernel::expr::random::Rnd;
use crate::kernel::expr::state::{Options, State};
use crate::kernel::expr::symbols::SymbolsDesc;
use crate::kernel::simd::Tier;
use jni::objects::{JClass, JObject};
use jni::sys::{jboolean, jint, jlong};
use jni::{JNIEnv, JavaVM};
use std::cell::Cell;
use std::mem::size_of;
use std::sync::{Arc, OnceLock};

const CONTEXT: &str = "native expression";

/// The length of a NULL value.
const NULL_LENGTH: jint = -1;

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
unsafe fn values_at<'a, T>(ptr: *const T, count: jint, what: &str) -> KernelResult<&'a [T]> {
    let count = non_negative(count as i64, &format!("{what} count"))? as usize;
    // SAFETY: forwarded to the caller.
    unsafe { slice_at(ptr, count, what) }
}

/// # Safety
/// `allocator` is null or a live `QdbAllocator` that outlives the program and
/// its states; `bytes` holds `length` bytes.
unsafe fn create_program(
    allocator: *const QdbAllocator,
    bytes: *const u8,
    length: jint,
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
/// `state` is a live state no other call uses; `value` holds `length` bytes.
unsafe fn set_bind(
    state: *mut State,
    slot: jint,
    value: *const u8,
    length: jint,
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
    slot: jint,
    values: *const ColumnDesc,
    count: jint,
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

/// The Java object that answers the calls of a program during one evaluation.
struct JniHost<'a, 'e, 'o> {
    calls: &'a Calls<'e, 'o>,
    object: JObject<'o>,
    /// The error of the call that threw. Java would evaluate no further row,
    /// so every later call fails like it and reaches no host.
    thrown: Cell<Option<i64>>,
}

impl Host for JniHost<'_, '_, '_> {
    fn call(&self, call: &mut HostCall) -> KernelResult<()> {
        if let Some(error) = self.thrown.get() {
            call.computed = 0;
            call.error = error;
            return Ok(());
        }
        let address = call as *mut HostCall as jlong;
        self.calls.call(&self.object, "call", address)?;
        if call.computed < call.count as i64 {
            self.thrown.set(Some(call.error));
        }
        Ok(())
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_createProgram(
    mut env: JNIEnv,
    _class: JClass,
    allocator: *const QdbAllocator,
    program: *const u8,
    length: jint,
) -> *mut ProgramHandle {
    link_character_names(&env);
    // SAFETY: Java passes a live allocator and `length` bytes at `program`.
    let result = unsafe { create_program(allocator, program, length) };
    or_throw(&mut env, CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_canFail(
    mut env: JNIEnv,
    _class: JClass,
    program: *const ProgramHandle,
) -> jboolean {
    // SAFETY: Java passes a live program.
    let result =
        unsafe { live(program, "program") }.map(|handle| handle.program.can_fail() as jboolean);
    or_throw(&mut env, CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_destroyProgram(
    _env: JNIEnv,
    _class: JClass,
    program: *mut ProgramHandle,
) {
    // SAFETY: Java destroys a program once.
    unsafe { free_handle(program) }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_createState<'o>(
    mut env: JNIEnv<'o>,
    _class: JClass<'o>,
    program: *const ProgramHandle,
    allocator: *const QdbAllocator,
    tracker: JObject<'o>,
) -> *mut State {
    // SAFETY: Java passes a live program and allocator.
    let result = with_tracker(&Calls::new(&mut env), tracker, || unsafe {
        create_state(program, allocator)
    });
    or_throw(&mut env, CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_destroyState(
    _env: JNIEnv,
    _class: JClass,
    state: *mut State,
) {
    // SAFETY: Java destroys a state once, after its last evaluation.
    unsafe { free_handle(state) }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_setBind<'o>(
    mut env: JNIEnv<'o>,
    _class: JClass<'o>,
    state: *mut State,
    slot: jint,
    value: *const u8,
    length: jint,
    tracker: JObject<'o>,
) {
    // SAFETY: Java's driver owns the state and passes `length` bytes.
    let result = with_tracker(&Calls::new(&mut env), tracker, || unsafe {
        set_bind(state, slot, value, length)
    });
    or_throw(&mut env, CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_setBindList<'o>(
    mut env: JNIEnv<'o>,
    _class: JClass<'o>,
    state: *mut State,
    slot: jint,
    values: *const ColumnDesc,
    count: jint,
    tracker: JObject<'o>,
) {
    // SAFETY: Java's driver owns the state and the column it describes.
    let result = with_tracker(&Calls::new(&mut env), tracker, || unsafe {
        set_bind_list(state, slot, values, count)
    });
    or_throw(&mut env, CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_open<'o>(
    mut env: JNIEnv<'o>,
    _class: JClass<'o>,
    state: *mut State,
    tracker: JObject<'o>,
) {
    // SAFETY: Java's driver owns the state.
    let result = with_tracker(&Calls::new(&mut env), tracker, || {
        unsafe { live_mut(state, "state") }.and_then(State::open)
    });
    or_throw(&mut env, CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_evaluate0<'o>(
    mut env: JNIEnv<'o>,
    _class: JClass<'o>,
    state: *mut State,
    values: *mut Values,
    columns: *const ColumnDesc,
    column_count: jint,
    rows: jint,
    is_kept: jboolean,
    share: jlong,
    host: JObject<'o>,
    tracker: JObject<'o>,
) -> jint {
    let calls = Calls::new(&mut env);
    let has_host = !host.is_null();
    let host = JniHost {
        calls: &calls,
        object: host,
        thrown: Cell::new(None),
    };
    let run = || -> KernelResult<jint> {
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
            host: has_host.then_some(&host),
        };
        // SAFETY: Java's driver owns the values, if any, which no batch reads,
        // and the batch the columns describe.
        unsafe {
            match values.as_mut() {
                Some(values) => state.evaluate_into(values, columns, rows, options),
                None => state.evaluate_own(columns, rows, options),
            }
        }?;
        Ok(state.errors().len() as jint)
    };
    let result = with_tracker(&calls, tracker, run);
    or_throw(&mut env, CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_toTop(
    mut env: JNIEnv,
    _class: JClass,
    state: *mut State,
) {
    // SAFETY: Java's driver owns the state.
    let result = unsafe { live_mut(state, "state") }.and_then(State::to_top);
    or_throw(&mut env, CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_random(
    mut env: JNIEnv,
    _class: JClass,
    state: *const State,
) -> *const Rnd {
    // SAFETY: Java's driver owns the state, which never moves.
    let result = unsafe { live(state, "state") }.map(State::random_ptr);
    or_throw(&mut env, CONTEXT, result.map(Ptr)).0
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_outputs(
    mut env: JNIEnv,
    _class: JClass,
    state: *const State,
) -> *const OutputDesc {
    // SAFETY: Java's driver owns the state.
    let result = unsafe { live(state, "state") }.map(|state| state.outputs().as_ptr());
    or_throw(&mut env, CONTEXT, result.map(Ptr)).0
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_errors(
    mut env: JNIEnv,
    _class: JClass,
    state: *const State,
) -> *const CellError {
    // SAFETY: Java's driver owns the state.
    let result = unsafe { live(state, "state") }.map(|state| state.errors().as_ptr());
    or_throw(&mut env, CONTEXT, result.map(Ptr)).0
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_errorCount(
    mut env: JNIEnv,
    _class: JClass,
    state: *const State,
) -> jint {
    // SAFETY: Java's driver owns the state.
    let result = unsafe { live(state, "state") }.map(|state| state.errors().len() as jint);
    or_throw(&mut env, CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_select(
    mut env: JNIEnv,
    _class: JClass,
    state: *const State,
    root: jint,
    rows: jint,
    target: *mut u32,
) -> jint {
    let run = || -> KernelResult<jint> {
        // SAFETY: Java's driver owns the state.
        let state = unsafe { live(state, "state") }?;
        let rows = non_negative(rows as i64, "row count")? as usize;
        // SAFETY: Java passes room for `rows` rows, which nothing else uses;
        // an INT holds anything.
        let target = unsafe { slice_at_mut(target, rows, "selected rows") }?;
        let root = non_negative(root as i64, "root")? as usize;
        Ok(state.select(root, target)? as jint)
    };
    or_throw(&mut env, CONTEXT, run())
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_variableBytes(
    mut env: JNIEnv,
    _class: JClass,
    state: *const State,
) -> jlong {
    // SAFETY: Java's driver owns the state.
    let result = unsafe { live(state, "state") }.map(|state| state.variable_bytes() as jlong);
    or_throw(&mut env, CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_createValues<'o>(
    mut env: JNIEnv<'o>,
    _class: JClass<'o>,
    allocator: *const QdbAllocator,
    tracker: JObject<'o>,
) -> *mut Values {
    // SAFETY: Java passes a live allocator, which outlives the values.
    let result = with_tracker(&Calls::new(&mut env), tracker, || {
        unsafe { live(allocator, "allocator") }.and_then(|a| into_handle(Values::new(a)))
    });
    or_throw(&mut env, CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_destroyValues(
    _env: JNIEnv,
    _class: JClass,
    values: *mut Values,
) {
    // SAFETY: Java destroys values once, after their last reader.
    unsafe { free_handle(values) }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_describeValues(
    mut env: JNIEnv,
    _class: JClass,
    values: *const Values,
) -> *const ValuesDesc {
    // SAFETY: Java passes live values, which never move.
    let result = unsafe { live(values, "values") }.map(|values| values.desc() as *const _);
    or_throw(&mut env, CONTEXT, result.map(Ptr)).0
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_linkJson0(
    mut env: JNIEnv,
    _class: JClass,
    api: *const json::ParserApi,
) {
    // SAFETY: Java passes the address `SimdJsonParser.getNativeApi` returned.
    let result = unsafe { json::link(api) };
    or_throw(&mut env, CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_columnDescSize(
    _env: JNIEnv,
    _class: JClass,
) -> jlong {
    COLUMN_DESC_SIZE as jlong
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_outputDescSize(
    _env: JNIEnv,
    _class: JClass,
) -> jlong {
    OUTPUT_DESC_SIZE as jlong
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_valuesDescSize(
    _env: JNIEnv,
    _class: JClass,
) -> jlong {
    VALUES_DESC_SIZE as jlong
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_cellErrorSize(
    _env: JNIEnv,
    _class: JClass,
) -> jlong {
    size_of::<CellError>() as jlong
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_symbolsDescSize(
    _env: JNIEnv,
    _class: JClass,
) -> jlong {
    size_of::<SymbolsDesc>() as jlong
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_hostCallSize(
    _env: JNIEnv,
    _class: JClass,
) -> jlong {
    HOST_CALL_SIZE as jlong
}

/// The `size` bytes of a registration.
///
/// # Safety
/// As for [`slice_at`].
unsafe fn registration<'a>(address: *const u8, size: jlong) -> KernelResult<&'a [u8]> {
    let size = non_negative(size, "registration size")? as usize;
    // SAFETY: forwarded to the caller.
    unsafe { slice_at(address, size, "registration") }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_registerTimeZones(
    mut env: JNIEnv,
    _class: JClass,
    address: *const u8,
    size: jlong,
) {
    // SAFETY: Java passes `size` bytes.
    let result = unsafe { registration(address, size) }.and_then(locale::register_time_zones);
    or_throw(&mut env, CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_registerDateLocale(
    mut env: JNIEnv,
    _class: JClass,
    address: *const u8,
    size: jlong,
) -> jint {
    // SAFETY: Java passes `size` bytes.
    let result = unsafe { registration(address, size) }.and_then(locale::register_date_locale);
    or_throw(&mut env, CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_registerTickCalendars(
    mut env: JNIEnv,
    _class: JClass,
    address: *const u8,
    size: jlong,
) -> jint {
    // SAFETY: Java passes `size` bytes.
    let result = unsafe { registration(address, size) }.and_then(locale::register_tick_calendars);
    or_throw(&mut env, CONTEXT, result)
}

/// Gives the regular expressions the names of characters, which the JVM has.
fn link_character_names(env: &JNIEnv) {
    static JVM: OnceLock<JavaVM> = OnceLock::new();
    if JVM.get().is_some() {
        return;
    }
    // without the names, a pattern with one fails
    if let Ok(jvm) = env.get_java_vm() {
        _ = JVM.set(jvm);
        regex::syntax::link_character_names(|name| {
            let mut env = JVM.get()?.get_env().ok()?;
            let name = env.new_string(name).ok()?;
            let code = env.call_static_method(
                "java/lang/Character",
                "codePointOf",
                "(Ljava/lang/String;)I",
                &[(&name).into()],
            );
            if code.is_err() {
                // an exception, that no character has the name
                env.exception_clear().ok()?;
            }
            u32::try_from(code.ok()?.i().ok()?).ok()
        });
    }
}

/// A pointer that defaults to null, the value a failed call returns.
struct Ptr<T>(*const T);

impl<T> Default for Ptr<T> {
    fn default() -> Self {
        Ptr(std::ptr::null())
    }
}
