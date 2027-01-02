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

#![feature(allocator_api)]
#![cfg_attr(feature = "batch-engine", feature(maybe_uninit_fill))]
#![feature(portable_simd)]
#![feature(stmt_expr_attributes)]
// Enterprise links the crate without the entry points, which are the only users of some of it.
#![cfg_attr(not(feature = "jni-exports"), allow(dead_code, unused_imports))]
extern crate core;
pub extern crate jni;

pub mod allocator;
#[cfg(feature = "batch-engine")]
pub mod csv_read;
#[cfg(feature = "jni-exports")]
pub mod ffi;
#[cfg(feature = "jni-exports")]
pub mod files;
pub mod kernel;
pub mod parquet;
pub mod parquet_metadata;
pub mod parquet_read;
pub mod parquet_write;
#[cfg(feature = "jni-exports")]
pub mod qwp_zstd;
#[cfg(feature = "batch-engine")]
pub mod spill;
#[cfg(feature = "jni-exports")]
mod wal_lock;

#[cfg(feature = "jni-exports")]
use jni::sys::jlong;
#[cfg(feature = "jni-exports")]
use jni::{objects::JClass, JNIEnv};
use rayon::{ThreadPool, ThreadPoolBuilder};
use std::sync::LazyLock;

pub static POOL: LazyLock<ThreadPool> = LazyLock::new(|| {
    let num_threads = std::env::var("QUESTDB_MAX_THREADS") // TODO: Use a proper config system
        .map(|s| s.parse::<usize>().expect("max_threads"))
        .unwrap_or_else(|_| {
            std::thread::available_parallelism()
                .unwrap_or(std::num::NonZeroUsize::new(1).unwrap())
                .get()
        });
    ThreadPoolBuilder::new()
        .num_threads(num_threads)
        .thread_name(|i| format!("qdb-parq-{i}"))
        .build()
        .expect("could not spawn threads")
});

// Static size eq assertion: Ensures we can write pointers in place of jlong in our signatures.
#[cfg(feature = "jni-exports")]
const _: fn() = || {
    let _ = core::mem::transmute::<jlong, *const i32>;
};

#[no_mangle]
#[cfg(feature = "jni-exports")]
pub extern "system" fn Java_io_questdb_std_Os_initRust(_env: JNIEnv, _class: JClass) {
    if std::env::var("RUST_BACKTRACE").is_err() {
        std::env::set_var("RUST_BACKTRACE", "1");
    }
}

#[no_mangle]
#[cfg(feature = "jni-exports")]
pub extern "system" fn Java_io_questdb_std_Os_smokeTest(
    _env: JNIEnv,
    _class: JClass,
    a: i64,
    b: i64,
) -> i64 {
    a + b
}

#[no_mangle]
#[cfg(feature = "jni-exports")]
pub extern "system" fn Java_io_questdb_std_Os_isRustReleaseBuild(
    _env: JNIEnv,
    _class: JClass,
) -> bool {
    !cfg!(debug_assertions)
}

#[cfg(test)]
mod tests {
    /// Verify that release builds retain function name symbols so that panic
    /// backtraces remain readable. This test catches accidental `strip = true`
    /// in the release profile — use `strip = "debuginfo"` instead.
    ///
    /// Run with `cargo test --release` for a meaningful check;
    /// in debug builds symbols are always present.
    #[test]
    fn backtrace_contains_function_names() {
        backtrace_probe();
    }

    #[inline(never)]
    fn backtrace_probe() {
        let bt = std::backtrace::Backtrace::force_capture();
        let bt_str = bt.to_string();
        assert!(
            bt_str.contains("backtrace_probe"),
            "Backtrace missing function names. The binary is likely \
             compiled with `strip = true`. Use `strip = \"debuginfo\"` \
             to keep symbol names for panic diagnostics.\n\
             Backtrace:\n{bt_str}"
        );
    }
}
