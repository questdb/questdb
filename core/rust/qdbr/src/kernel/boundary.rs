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
//! function that can fail returns an `i64`, see [`call`] and [`read`]. Each is a thin
//! wrapper over an `unsafe fn` that checks Java's arguments and returns a
//! [`KernelResult`], so the checks run under Rust unit tests without a JVM.
//!
//! A panic that left such a function would end the process, so it fails the call like any
//! error. The object that the call worked on may be half changed then: Java destroys what a
//! failed execution leaves, and gives none of it to the next one.
//!
//! Calls go one way: no kernel calls Java. Java passes what a kernel needs of
//! it before the call, and acts on what the call returns.

use crate::allocator::{CountedCall, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use std::any::Any;
use std::backtrace::BacktraceStatus;
use std::cell::RefCell;
use std::fmt::Display;
use std::mem::align_of;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::slice;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

/// Checks as it compiles that a description has the size and the offsets of the constants of the
/// Java class that writes or reads it. Whoever changes one side changes the other with it.
macro_rules! assert_layout {
    ($ty:ty, $size:literal, $($field:ident = $offset:literal),+ $(,)?) => {
        const _: () = {
            assert!(size_of::<$ty>() == $size);
            $(assert!(std::mem::offset_of!($ty, $field) == $offset, stringify!($field));)+
        };
    };
}
pub(crate) use assert_layout;

/// What a call that failed returns, which is the result of no other.
pub const FAILED: i64 = i64::MIN;

/// The error of the last call of a thread that failed, as Java reads it.
#[repr(C)]
struct FailureDesc {
    message: *const u8,
    message_size: i64,
    backtrace: *const u8,
    /// 0 without a backtrace.
    backtrace_size: i64,
    is_out_of_memory: i64,
    position: i64,
    /// Whether the data of the query is at fault: its user reads the message as it is.
    is_query_error: i64,
}

// NativeCalls.java writes or reads it at these places.
assert_layout!(
    FailureDesc,
    56,
    message = 0,
    message_size = 8,
    backtrace = 16,
    backtrace_size = 24,
    is_out_of_memory = 32,
    position = 40,
    is_query_error = 48
);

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
                position: 0,
                is_query_error: 0,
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

/// As [`read`], for an entry point that takes or frees memory. The thread counts the memory for
/// itself until the end of the call, see [`CountedCall`].
pub fn call<T: Returned>(context: &str, run: impl FnOnce() -> KernelResult<T>) -> i64 {
    read(context, || {
        let _counted = CountedCall::begin();
        run()
    })
}

/// Runs an entry point, and returns its value, or [`FAILED`] once the error of the kernel
/// `context` waits for `qdb_kernel_failure`, from which Java makes a `CairoException`.
pub fn read<T: Returned>(context: &str, run: impl FnOnce() -> KernelResult<T>) -> i64 {
    read_inner(context, true, run)
}

fn read_inner<T: Returned>(
    context: &str,
    is_hooked: bool,
    run: impl FnOnce() -> KernelResult<T>,
) -> i64 {
    let result = catch_unwind(AssertUnwindSafe(|| {
        if is_hooked {
            check_test_panic(context);
        }
        run()
    }));
    match result.unwrap_or_else(|payload| Err(panicked(&*payload))) {
        Ok(value) => value.into_long(),
        Err(error) => {
            fail(if error.is_query() {
                error
            } else {
                error.with_context(context)
            });
            FAILED
        }
    }
}

struct TestPanic {
    context: String,
    skip: usize,
    is_armed: bool,
}

impl TestPanic {
    const fn new() -> Self {
        Self { context: String::new(), skip: 0, is_armed: false }
    }
}

static TEST_PANIC_ARMED: AtomicBool = AtomicBool::new(false);
static TEST_PANIC_FIRED: AtomicBool = AtomicBool::new(false);
static TEST_PANIC: Mutex<TestPanic> = Mutex::new(TestPanic::new());

/// Panics once if a test armed a panic at `point`.
///
/// Costs a single relaxed atomic load when disarmed.
#[inline(always)]
pub(crate) fn check_test_panic(point: &str) {
    if TEST_PANIC_ARMED.load(Ordering::Relaxed) {
        trigger_test_panic(point);
    }
}

#[cold]
#[inline(never)]
fn trigger_test_panic(point: &str) {
    let should_panic = {
        let mut state = TEST_PANIC.lock().unwrap_or_else(|e| e.into_inner());
        if state.is_armed && state.context == point {
            if state.skip > 0 {
                state.skip -= 1;
                false
            } else {
                state.is_armed = false;
                TEST_PANIC_ARMED.store(false, Ordering::Release);
                TEST_PANIC_FIRED.store(true, Ordering::Release);
                true
            }
        } else {
            false
        }
    };
    if should_panic {
        panic!("injected test panic at {point}");
    }
}

/// Test-only entry point exercising each failure classification across the FFM boundary.
#[no_mangle]
extern "C" fn qdb_kernel_test_fail(kind: i32, position: i32) -> i64 {
    read("native test", || match kind {
        0 => Err(KernelError::query("test query failure").at(position)),
        1 => Err(KernelError::invalid("test invalid failure").at(position)),
        2 => Err(KernelError::out_of_memory().at(position)),
        3 => panic!("test kernel panic"),
        _ => Ok(()),
    })
}

/// Test-only entry point arming (when `len > 0`) or disarming a one-shot panic at `context`.
#[no_mangle]
unsafe extern "C" fn qdb_kernel_test_arm_panic(context: *const u8, len: i64, skip: i64) -> i64 {
    if len == 0 {
        let mut state = TEST_PANIC.lock().unwrap_or_else(|e| e.into_inner());
        state.is_armed = false;
        state.context.clear();
        state.skip = 0;
        TEST_PANIC_ARMED.store(false, Ordering::Release);
        TEST_PANIC_FIRED.store(false, Ordering::Release);
        return 0;
    }
    read_inner("native test arm", false, || {
        let len = usize::try_from(non_negative(len, "context length")?)
            .map_err(|_| KernelError::invalid("context length overflows usize"))?;
        let skip = usize::try_from(non_negative(skip, "skip count")?)
            .map_err(|_| KernelError::invalid("skip count overflows usize"))?;
        // SAFETY: the caller passes `len` UTF-8 bytes at `context`.
        let bytes = unsafe { slice_at(context, len, "context") }?;
        let text = std::str::from_utf8(bytes)
            .map_err(|_| KernelError::invalid("context is not valid UTF-8"))?;
        let mut state = TEST_PANIC.lock().unwrap_or_else(|e| e.into_inner());
        state.context.clear();
        state.context.push_str(text);
        state.skip = skip;
        state.is_armed = true;
        TEST_PANIC_FIRED.store(false, Ordering::Release);
        TEST_PANIC_ARMED.store(true, Ordering::Release);
        Ok(())
    })
}

/// Test-only entry point returning 1 if the last armed panic triggered, else 0.
#[no_mangle]
extern "C" fn qdb_kernel_test_panic_triggered() -> i64 {
    TEST_PANIC_FIRED.load(Ordering::Acquire) as i64
}

/// The error of a call that panicked. The panic hook wrote the place to the standard error.
#[cold]
fn panicked(payload: &(dyn Any + Send)) -> KernelError {
    let message = match payload.downcast_ref::<String>() {
        Some(message) => message,
        None => payload.downcast_ref::<&str>().map_or("", |message| message),
    };
    KernelError::invalid(format!("panicked: {message}"))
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
            position: error.position() as i64,
            is_query_error: error.is_query() as i64,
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

/// Frees the object at `handle`, if any. One whose drop panics leaves the rest of its memory
/// behind, which the panic hook reports: Java expects no failure here.
///
/// # Safety
/// `handle` is null or came from [`into_handle`], and no other call uses it.
pub unsafe fn free_handle<T: Handle>(handle: *mut T) {
    if handle.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let _counted = CountedCall::begin();
        // SAFETY: the box is live (caller) and lives in the object's own allocator.
        unsafe {
            let allocator = (*handle).allocator().clone();
            drop(Box::from_raw_in(handle, allocator));
        }
    }));
}

/// # Safety
/// `ptr` is null or the address of a live `T` that nobody mutates for `'a`.
pub unsafe fn live<'a, T>(ptr: *const T, what: &str) -> KernelResult<&'a T> {
    check_address(ptr, what)?;
    // SAFETY: forwarded to the caller; non-null and aligned (checked).
    Ok(unsafe { &*ptr })
}

/// # Safety
/// `ptr` is null or the address of a live `T` that nobody else uses for `'a`.
pub unsafe fn live_mut<'a, T>(ptr: *mut T, what: &str) -> KernelResult<&'a mut T> {
    check_address(ptr, what)?;
    // SAFETY: forwarded to the caller; non-null and aligned (checked).
    Ok(unsafe { &mut *ptr })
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
    check_slice_bounds(ptr, len, what)?;
    // SAFETY: `len` values at `ptr` (caller), non-null, aligned, bounded, and non-wrapping (checked).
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
    check_slice_bounds(ptr, len, what)?;
    // SAFETY: `len` values at `ptr` (caller), non-null, aligned, bounded, and non-wrapping (checked).
    Ok(unsafe { slice::from_raw_parts_mut(ptr, len) })
}

/// Checks that `ptr` is non-null, aligned for `T`, and `[ptr, ptr + len * size_of::<T>())`
/// fits within `isize::MAX` bytes without wrapping the address space.
pub fn check_slice_bounds<T>(ptr: *const T, len: usize, what: &str) -> KernelResult<()> {
    check_address(ptr, what)?;
    let bytes = len
        .checked_mul(size_of::<T>())
        .filter(|&bytes| bytes <= isize::MAX as usize)
        .ok_or_else(|| KernelError::invalid(format!("{what} length overflows [len={len}]")))?;
    if (ptr as usize).checked_add(bytes).is_none() {
        return Err(KernelError::invalid(format!(
            "{what} slice wraps address space [address={ptr:p}, len={len}]"
        )));
    }
    Ok(())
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

pub fn check_address<T>(ptr: *const T, what: &str) -> KernelResult<()> {
    if ptr.is_null() {
        return Err(null_pointer(what));
    }
    check_aligned(ptr, what)
}

#[cold]
fn null_pointer(what: &str) -> KernelError {
    KernelError::invalid(format!("{what} pointer is null"))
}

/// The message of the last call of the thread that failed.
#[cfg(test)]
pub fn failure_message() -> String {
    FAILURE.with_borrow(|failure| failure.message.clone())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::allocator::{AcVec, TestAllocatorState};

    /// What Java reads after a failed call.
    pub(crate) fn failure() -> (String, bool) {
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
        assert_eq!(read("test", || Ok(())), 0);
        assert_eq!(read("test", || Ok(true)), 1);
        assert_eq!(read("test", || Ok(-1)), -1);
        assert_eq!(read("test", || Ok(5usize)), 5);
        let value = 7u64;
        assert_eq!(
            read("test", || Ok(&raw const value)),
            &raw const value as i64
        );
    }

    #[test]
    fn a_failed_call_leaves_its_error_to_its_thread() {
        let error = |message: &str| Err::<(), _>(KernelError::invalid(message));
        assert_eq!(read("first", || error("bad [é]")), FAILED);
        assert_eq!(failure(), ("first: bad [é]".to_string(), false));
        std::thread::spawn(move || {
            assert_eq!(read("other", || error("worse")), FAILED);
            assert_eq!(failure(), ("other: worse".to_string(), false));
        })
        .join()
        .unwrap();
        assert_eq!(failure(), ("first: bad [é]".to_string(), false));

        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(1024);
        let mut bytes: AcVec<u8> = AcVec::new_in(tas.allocator());
        let result = bytes.reserve(4096).map_err(KernelError::from);
        assert_eq!(read("second", || result), FAILED);
        let (message, is_out_of_memory) = failure();
        assert!(
            message.starts_with("second: query memory limit exceeded [workload=QUERY"),
            "{message}"
        );
        assert!(is_out_of_memory);

        let blamed = error("too long").map_err(|error| error.at(9));
        assert_eq!(read("third", || blamed), FAILED);
        // SAFETY: the description is the thread's.
        assert_eq!(unsafe { (*qdb_kernel_failure()).position }, 9);
    }

    #[test]
    fn a_panic_fails_its_call_alone() {
        let tas = TestAllocatorState::new();
        let kept = std::cell::Cell::new(0);
        let grow = |rows: usize| {
            let mut bytes: AcVec<u8> = AcVec::new_in(tas.allocator());
            bytes.reserve(4096)?;
            kept.set(kept.get() + 1);
            Ok(bytes.get(rows..).map(|_| rows).expect("no row"))
        };
        assert_eq!(call("group", || grow(1)), FAILED);
        assert_eq!(failure(), ("group: panicked: no row".to_string(), false));
        assert_eq!(
            read("group", || -> KernelResult<()> { panic!("row {}", 7) }),
            FAILED
        );
        assert_eq!(failure(), ("group: panicked: row 7".to_string(), false));
        // the memory of the call is free and counted, and the thread goes on
        assert_eq!(tas.rss_mem_used(), 0);
        assert_eq!(call("group", || grow(0)), 0);
        assert_eq!((kept.get(), tas.rss_mem_used()), (2, 0));
    }

    #[test]
    fn a_panic_of_a_drop_stays_in_the_call() {
        struct Broken(QdbAllocator);
        impl Handle for Broken {
            fn allocator(&self) -> &QdbAllocator {
                &self.0
            }
        }
        impl Drop for Broken {
            fn drop(&mut self) {
                panic!("a broken object");
            }
        }
        let tas = TestAllocatorState::new();
        let handle = into_handle(Broken(tas.allocator())).unwrap();
        // SAFETY: the handle is fresh, and freed once.
        unsafe { free_handle(handle) };
        assert_eq!(read("next", || Ok(3usize)), 3);
    }

    /// The user of the query reads what its data did wrong, not where the engine met it.
    #[test]
    fn an_error_of_the_data_reaches_java_as_it_is() {
        // SAFETY: the description is the thread's, and no call fails meanwhile.
        let is_query_error = || unsafe { (*qdb_kernel_failure()).is_query_error };
        let error = KernelError::query("the sum overflows");
        assert_eq!(read("native group", || Err::<(), _>(error)), FAILED);
        assert_eq!(failure(), ("the sum overflows".to_string(), false));
        assert_eq!(is_query_error(), 1);
        let error = KernelError::invalid("no column 7");
        assert_eq!(read("native group", || Err::<(), _>(error)), FAILED);
        assert_eq!(failure(), ("native group: no column 7".to_string(), false));
        assert_eq!(is_query_error(), 0);
    }

    #[test]
    fn test_panic_hooks_arm_skip_trigger_and_disarm() {
        assert_eq!(qdb_kernel_test_fail(0, 5), FAILED);
        assert_eq!(failure(), ("test query failure".to_string(), false));
        assert_eq!(qdb_kernel_test_fail(1, 6), FAILED);
        assert_eq!(
            failure(),
            ("native test: test invalid failure".to_string(), false)
        );
        assert_eq!(qdb_kernel_test_fail(2, 7), FAILED);
        assert!(failure().1);
        assert_eq!(qdb_kernel_test_fail(3, 0), FAILED);
        assert_eq!(
            failure(),
            (
                "native test: panicked: test kernel panic".to_string(),
                false
            )
        );

        let point = "native hook test";
        // SAFETY: `point` is valid UTF-8 for its length.
        unsafe {
            assert_eq!(
                qdb_kernel_test_arm_panic(point.as_ptr(), point.len() as i64, 1),
                0
            );
        }
        assert_eq!(qdb_kernel_test_panic_triggered(), 0);
        assert_eq!(read(point, || Ok(11i64)), 11);
        assert_eq!(qdb_kernel_test_panic_triggered(), 0);
        assert_eq!(read(point, || Ok(12i64)), FAILED);
        assert_eq!(qdb_kernel_test_panic_triggered(), 1);
        assert_eq!(
            failure(),
            (
                "native hook test: panicked: injected test panic at native hook test".to_string(),
                false
            )
        );
        // One-shot: next call succeeds.
        assert_eq!(read(point, || Ok(13i64)), 13);
        // SAFETY: len=0 disarms without reading pointer and resets triggered state.
        unsafe {
            assert_eq!(qdb_kernel_test_arm_panic(std::ptr::null(), 0, 0), 0);
        }
        assert_eq!(qdb_kernel_test_panic_triggered(), 0);
        // Arming with the arm-hook's own context name must not self-panic when re-armed.
        let arm_ctx = "native test arm";
        // SAFETY: `arm_ctx` is valid UTF-8 for its length.
        unsafe {
            assert_eq!(
                qdb_kernel_test_arm_panic(arm_ctx.as_ptr(), arm_ctx.len() as i64, 0),
                0
            );
            assert_eq!(
                qdb_kernel_test_arm_panic(arm_ctx.as_ptr(), arm_ctx.len() as i64, 0),
                0
            );
            assert_eq!(qdb_kernel_test_arm_panic(std::ptr::null(), 0, 0), 0);
        }
        assert_eq!(qdb_kernel_test_panic_triggered(), 0);
    }

    #[test]
    fn slice_at_rejects_overflow_wrap_null_and_misaligned() {
        let mut values = [1u64, 2, 3, 4];
        // Zero length allows null pointer.
        // SAFETY: zero-length slice never dereferences pointer.
        assert!(unsafe { slice_at::<u64>(std::ptr::null(), 0, "empty") }
            .unwrap()
            .is_empty());
        // SAFETY: zero-length slice never dereferences pointer.
        assert!(
            unsafe { slice_at_mut::<u64>(std::ptr::null_mut(), 0, "empty") }
                .unwrap()
                .is_empty()
        );

        // Valid slice succeeds.
        // SAFETY: `values` holds 4 valid u64s.
        assert_eq!(
            unsafe { slice_at(values.as_ptr(), values.len(), "vals") }.unwrap(),
            &[1, 2, 3, 4]
        );

        // Null and misaligned pointers fail for len > 0.
        // SAFETY: rejected before forming any slice.
        assert!(unsafe { slice_at::<u64>(std::ptr::null(), 1, "null") }.is_err());
        // SAFETY: rejected before forming any slice.
        assert!(unsafe { slice_at_mut::<u64>(std::ptr::null_mut(), 1, "null") }.is_err());
        let misaligned = (values.as_ptr() as usize + 1) as *mut u64;
        // SAFETY: rejected before forming any slice.
        assert!(unsafe { slice_at(misaligned, 1, "misaligned") }.is_err());
        // SAFETY: rejected before forming any slice.
        assert!(unsafe { slice_at_mut(misaligned, 1, "misaligned") }.is_err());

        // Byte-length overflow (> isize::MAX or len * size_of::<T>() overflow) fails.
        let too_many_u64 = (isize::MAX as usize / size_of::<u64>()) + 1;
        let too_many_u8 = (isize::MAX as usize) + 1;
        for bad_len in [too_many_u64, usize::MAX] {
            // SAFETY: rejected before forming any slice.
            assert!(
                unsafe { slice_at(values.as_ptr(), bad_len, "u64s") }.is_err(),
                "len={bad_len}"
            );
            // SAFETY: rejected before forming any slice.
            assert!(
                unsafe { slice_at_mut(values.as_mut_ptr(), bad_len, "u64s") }.is_err(),
                "len={bad_len}"
            );
        }
        let mut bytes = [0u8; 4];
        // SAFETY: rejected before forming any slice.
        assert!(unsafe { slice_at(bytes.as_ptr(), too_many_u8, "u8s") }.is_err());
        // SAFETY: rejected before forming any slice.
        assert!(unsafe { slice_at_mut(bytes.as_mut_ptr(), too_many_u8, "u8s") }.is_err());

        // Address-space wrap fails even when byte length <= isize::MAX.
        let high_u64 = (usize::MAX & !(align_of::<u64>() - 1)) as *mut u64;
        // SAFETY: rejected before forming any slice.
        assert!(unsafe { slice_at(high_u64, 2, "wrap_u64") }.is_err());
        // SAFETY: rejected before forming any slice.
        assert!(unsafe { slice_at_mut(high_u64, 2, "wrap_u64") }.is_err());
        let high_u8 = (usize::MAX - 3) as *mut u8;
        // SAFETY: rejected before forming any slice.
        assert!(unsafe { slice_at(high_u8, 5, "wrap_u8") }.is_err());
        // SAFETY: rejected before forming any slice.
        assert!(unsafe { slice_at_mut(high_u8, 5, "wrap_u8") }.is_err());
    }
}
