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
//! static native long createState(long program, long allocator);
//! static native void destroyState(long state);
//! // value: `length` bytes, the little-endian value of the slot's type.
//! static native void setBind(long state, int slot, long value, int length);
//! // columns: `columnCount` ColumnDesc of columnDescSize() bytes each.
//! static native void evaluate(long state, long columns, int columnCount, int rows);
//! // One OutputDesc of outputDescSize() bytes per root, valid until the
//! //   next evaluate or release.
//! static native long outputs(long state);
//! // cellErrorSize() bytes each, valid until the next evaluate.
//! static native long errors(long state);
//! static native int errorCount(long state);
//! // Forgets the batch memory the state borrowed.
//! static native void release(long state);
//! static native long columnDescSize();
//! static native long outputDescSize();
//! static native long cellErrorSize();
//! ```
//!
//! A failed call throws `CairoException`, flagged out of memory when the
//! allocator refused, and returns 0. A program that names an operation or a
//! conversion the engine does not implement fails `createProgram`.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::allocator::QdbAllocator;
use crate::kernel::boundary::{
    free_handle, into_handle, live, live_mut, non_negative, or_throw, slice_at, Handle,
};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::{ColumnDesc, COLUMN_DESC_SIZE};
use crate::kernel::expr::output::{OutputDesc, OUTPUT_DESC_SIZE};
use crate::kernel::expr::program::Program;
use crate::kernel::expr::state::State;
use crate::kernel::simd::Tier;
use jni::objects::JClass;
use jni::sys::{jint, jlong};
use jni::JNIEnv;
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

impl Handle for State {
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
    let slot = non_negative(slot as i64, "bind slot")? as u32;
    // SAFETY: forwarded to the caller.
    let value = unsafe { values_at(value, length, "bind value") }?;
    state.set_bind(slot, value)
}

/// # Safety
/// `state` is a live state no other call uses; `columns` holds
/// `column_count` descriptors of memory that stays valid and unchanged for
/// the call.
unsafe fn evaluate(
    state: *mut State,
    columns: *const ColumnDesc,
    column_count: jint,
    rows: jint,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let state = unsafe { live_mut(state, "state") }?;
    // SAFETY: forwarded to the caller.
    let columns = unsafe { values_at(columns, column_count, "column") }?;
    let rows = non_negative(rows as i64, "row count")? as usize;
    // SAFETY: forwarded to the caller.
    unsafe { state.evaluate(columns, rows) }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_createProgram(
    mut env: JNIEnv,
    _class: JClass,
    allocator: *const QdbAllocator,
    program: *const u8,
    length: jint,
) -> *mut ProgramHandle {
    // SAFETY: Java passes a live allocator and `length` bytes at `program`.
    let result = unsafe { create_program(allocator, program, length) };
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
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_createState(
    mut env: JNIEnv,
    _class: JClass,
    program: *const ProgramHandle,
    allocator: *const QdbAllocator,
) -> *mut State {
    // SAFETY: Java passes a live program and allocator.
    let result = unsafe { create_state(program, allocator) };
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
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_setBind(
    mut env: JNIEnv,
    _class: JClass,
    state: *mut State,
    slot: jint,
    value: *const u8,
    length: jint,
) {
    // SAFETY: Java's driver owns the state and passes `length` bytes.
    let result = unsafe { set_bind(state, slot, value, length) };
    or_throw(&mut env, CONTEXT, result)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_evaluate(
    mut env: JNIEnv,
    _class: JClass,
    state: *mut State,
    columns: *const ColumnDesc,
    column_count: jint,
    rows: jint,
) {
    // SAFETY: Java's driver owns the state and the batch it describes.
    let result = unsafe { evaluate(state, columns, column_count, rows) };
    or_throw(&mut env, CONTEXT, result)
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
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_release(
    mut env: JNIEnv,
    _class: JClass,
    state: *mut State,
) {
    // SAFETY: Java's driver owns the state.
    let result = unsafe { live_mut(state, "state") }.map(State::release);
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
pub extern "system" fn Java_io_questdb_griffin_batch_kernel_NativeExpressions_cellErrorSize(
    _env: JNIEnv,
    _class: JClass,
) -> jlong {
    size_of::<CellError>() as jlong
}

/// A pointer that defaults to null, the value a failed call returns.
struct Ptr<T>(*const T);

impl<T> Default for Ptr<T> {
    fn default() -> Self {
        Ptr(std::ptr::null())
    }
}
