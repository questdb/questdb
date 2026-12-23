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

//! What the entry points of the kernels share: the checks of the addresses and
//! counts Java passes, the boxes Java holds by address, and the result of a
//! call.
//!
//! Java binds the entry points through `java.lang.foreign`, see `NativeCalls`:
//! each is an `extern "C"` function named `qdb_*` of numbers and addresses. A
//! function that can fail returns an `i64`, see [`returned`]. Each is a thin
//! wrapper over an `unsafe fn` that checks Java's arguments and returns a
//! [`KernelResult`], so the checks run under Rust unit tests without a JVM.
//!
//! Calls go one way: no kernel calls Java. Java passes what a kernel needs of
//! it before the call, and acts on what the call returns.

use crate::allocator::QdbAllocator;
use crate::kernel::error::{KernelError, KernelResult};
use std::backtrace::BacktraceStatus;
use std::cell::RefCell;
use std::fmt::Display;
use std::mem::align_of;
use std::slice;

/// What a call that failed returns, which is the result of no other.
const FAILED: i64 = i64::MIN;

/// The error of the last call of a thread that failed, as Java reads it.
#[repr(C)]
struct FailureDesc {
    message: *const u8,
    message_size: i64,
    backtrace: *const u8,
    /// 0 without a backtrace.
    backtrace_size: i64,
    is_out_of_memory: i64,
}

struct Failure {
    desc: FailureDesc,
    message: String,
    backtrace: String,
}

thread_local! {
    static FAILURE: RefCell<Failure> = const {
        RefCell::new(Failure {
            desc: FailureDesc {
                message: std::ptr::null(),
                message_size: 0,
                backtrace: std::ptr::null(),
                backtrace_size: 0,
                is_out_of_memory: 0,
            },
            message: String::new(),
            backtrace: String::new(),
        })
    };
}

/// The address of the [`FailureDesc`] of the last call of the thread that
/// failed, which the next one that fails writes again.
#[no_mangle]
extern "C" fn qdb_kernel_failure() -> *const FailureDesc {
    // SAFETY: the cell is live, and only its address is taken.
    FAILURE.with(|failure| unsafe { &raw const (*failure.as_ptr()).desc })
}

/// A kernel object that Java holds by address, in a box from the object's own
/// allocator.
pub trait Handle: Sized {
    fn allocator(&self) -> &QdbAllocator;
}

/// The result of a call, as an entry point returns it.
pub trait Returned {
    fn into_long(self) -> i64;
}

impl Returned for () {
    fn into_long(self) -> i64 {
        0
    }
}

impl Returned for bool {
    fn into_long(self) -> i64 {
        self as i64
    }
}

impl Returned for i32 {
    fn into_long(self) -> i64 {
        self as i64
    }
}

impl Returned for i64 {
    fn into_long(self) -> i64 {
        self
    }
}

impl Returned for usize {
    fn into_long(self) -> i64 {
        self as i64
    }
}

impl<T> Returned for *const T {
    fn into_long(self) -> i64 {
        self as i64
    }
}

impl<T> Returned for *mut T {
    fn into_long(self) -> i64 {
        self as i64
    }
}

/// The value of `result`, or [`FAILED`] once the error of the kernel `context`
/// waits for `qdb_kernel_failure`, from which Java makes a `CairoException`.
pub fn returned<T: Returned>(context: &str, result: KernelResult<T>) -> i64 {
    match result {
        Ok(value) => value.into_long(),
        Err(error) => {
            fail(error.with_context(context));
            FAILED
        }
    }
}

#[cold]
fn fail(error: KernelError) {
    FAILURE.with_borrow_mut(|failure| {
        failure.message.clear();
        failure.message.push_str(error.message());
        failure.backtrace = match error.backtrace().status() {
            BacktraceStatus::Captured => error.backtrace().to_string(),
            _ => String::new(),
        };
        failure.desc = FailureDesc {
            message: failure.message.as_ptr(),
            message_size: failure.message.len() as i64,
            backtrace: failure.backtrace.as_ptr(),
            backtrace_size: failure.backtrace.len() as i64,
            is_out_of_memory: error.is_out_of_memory() as i64,
        };
    });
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
pub fn non_negative(value: i64, what: impl Display) -> KernelResult<u64> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::{AcVec, TestAllocatorState};

    /// What Java reads after a failed call.
    fn failure() -> (String, bool) {
        // SAFETY: the description is the thread's, and no call fails meanwhile.
        unsafe {
            let desc = &*qdb_kernel_failure();
            let message = slice::from_raw_parts(desc.message, desc.message_size as usize);
            (
                String::from_utf8(message.to_vec()).unwrap(),
                desc.is_out_of_memory != 0,
            )
        }
    }

    #[test]
    fn a_call_returns_its_value() {
        assert_eq!(returned("test", Ok(())), 0);
        assert_eq!(returned("test", Ok(true)), 1);
        assert_eq!(returned("test", Ok(-1)), -1);
        assert_eq!(returned("test", Ok(5usize)), 5);
        let value = 7u64;
        assert_eq!(
            returned("test", Ok(&raw const value)),
            &raw const value as i64
        );
    }

    #[test]
    fn a_failed_call_leaves_its_error_to_its_thread() {
        let error = |message: &str| Err::<(), _>(KernelError::invalid(message));
        assert_eq!(returned("first", error("bad [é]")), FAILED);
        assert_eq!(failure(), ("first: bad [é]".to_string(), false));
        std::thread::spawn(move || {
            assert_eq!(returned("other", error("worse")), FAILED);
            assert_eq!(failure(), ("other: worse".to_string(), false));
        })
        .join()
        .unwrap();
        assert_eq!(failure(), ("first: bad [é]".to_string(), false));

        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(1024);
        let mut bytes: AcVec<u8> = AcVec::new_in(tas.allocator());
        let result = bytes.reserve(4096).map_err(KernelError::from);
        assert_eq!(returned("second", result), FAILED);
        let (message, is_out_of_memory) = failure();
        assert!(
            message.starts_with("second: query memory limit exceeded when allocating 4096"),
            "{message}"
        );
        assert!(is_out_of_memory);
    }
}
