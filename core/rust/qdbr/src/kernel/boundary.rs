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

//! What the JNI entry points of the kernels share: the checks of the
//! addresses and counts Java passes, the boxes Java holds by address, and
//! the exceptions. Each entry point is a thin wrapper over an `unsafe fn`
//! that checks Java's arguments and returns a [`KernelResult`], so the checks
//! run under Rust unit tests without a JVM.

use crate::allocator::QdbAllocator;
use crate::kernel::error::{KernelError, KernelResult};
use jni::JNIEnv;
use std::mem::align_of;
use std::slice;

/// A kernel object that Java holds by address, in a box from the object's own
/// allocator.
pub trait Handle: Sized {
    fn allocator(&self) -> &QdbAllocator;
}

/// The value of `result`, or the type's default after it threw the error of
/// the kernel `context` as a `CairoException`.
pub fn or_throw<T: Default>(env: &mut JNIEnv, context: &str, result: KernelResult<T>) -> T {
    match result {
        Ok(value) => value,
        Err(error) => error
            .with_context(context)
            .into_cairo_exception()
            .throw(env),
    }
}

/// Moves `value` into a box that Java holds until it passes the address to
/// [`free_handle`].
pub fn into_handle<T: Handle>(value: T) -> KernelResult<*mut T> {
    let allocator = value.allocator().clone();
    let boxed = Box::try_new_in(value, allocator)?;
    Ok(Box::into_raw_with_allocator(boxed).0)
}

/// Frees the object at `handle`, if any.
///
/// # Safety
/// `handle` is null or came from [`into_handle`], and no other call uses it.
pub unsafe fn free_handle<T: Handle>(handle: *mut T) {
    if handle.is_null() {
        return;
    }
    // SAFETY: the box is live (caller) and lives in the object's own allocator.
    unsafe {
        let allocator = (*handle).allocator().clone();
        drop(Box::from_raw_in(handle, allocator));
    }
}

/// # Safety
/// `ptr` is null or the address of a live `T` that nobody mutates for `'a`.
pub unsafe fn live<'a, T>(ptr: *const T, what: &str) -> KernelResult<&'a T> {
    // SAFETY: forwarded to the caller.
    unsafe { ptr.as_ref() }.ok_or_else(|| null_pointer(what))
}

/// # Safety
/// `ptr` is null or the address of a live `T` that nobody else uses for `'a`.
pub unsafe fn live_mut<'a, T>(ptr: *mut T, what: &str) -> KernelResult<&'a mut T> {
    // SAFETY: forwarded to the caller.
    unsafe { ptr.as_mut() }.ok_or_else(|| null_pointer(what))
}

/// The `len` values at `ptr`, none for a `len` of 0.
///
/// # Safety
/// For a positive `len`, `ptr` is null or points at `len` values that nobody
/// mutates for `'a`.
pub unsafe fn slice_at<'a, T>(ptr: *const T, len: usize, what: &str) -> KernelResult<&'a [T]> {
    if len == 0 {
        return Ok(&[]);
    }
    check_address(ptr, what)?;
    // SAFETY: `len` values at `ptr` (caller), non-null and aligned (checked).
    Ok(unsafe { slice::from_raw_parts(ptr, len) })
}

/// The room for `len` values at `ptr`, none for a `len` of 0.
///
/// # Safety
/// For a positive `len`, `ptr` is null or points at `len` initialized values
/// that nobody else uses for `'a`.
pub unsafe fn slice_at_mut<'a, T>(
    ptr: *mut T,
    len: usize,
    what: &str,
) -> KernelResult<&'a mut [T]> {
    if len == 0 {
        return Ok(&mut []);
    }
    check_address(ptr, what)?;
    // SAFETY: `len` values at `ptr` (caller), non-null and aligned (checked).
    Ok(unsafe { slice::from_raw_parts_mut(ptr, len) })
}

/// The count or width a Java int or long holds. A value from a Java int fits
/// in a `u32`.
pub fn non_negative(value: i64, what: &str) -> KernelResult<u64> {
    u64::try_from(value)
        .map_err(|_| KernelError::invalid(format!("{what} must not be negative [value={value}]")))
}

pub fn check_aligned<T>(ptr: *const T, what: &str) -> KernelResult<()> {
    if !(ptr as usize).is_multiple_of(align_of::<T>()) {
        return Err(KernelError::invalid(format!(
            "misaligned {what} pointer [address={ptr:p}]"
        )));
    }
    Ok(())
}

fn check_address<T>(ptr: *const T, what: &str) -> KernelResult<()> {
    if ptr.is_null() {
        return Err(null_pointer(what));
    }
    check_aligned(ptr, what)
}

#[cold]
fn null_pointer(what: &str) -> KernelError {
    KernelError::invalid(format!("{what} pointer is null"))
}
