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

//! Compute kernels of the batch query engine.
//!
//! A kernel is a piece of per-batch computation that Java's batch engine
//! hands to Rust because Rust does it faster: hashing, probing, comparing
//! many rows at once over columnar memory. Every kernel in this module
//! follows one contract, so that the next kernel can copy the shape of the
//! first one instead of inventing its own.
//!
//! # The kernel contract
//!
//! - **Java schedules.** Rust owns no threads and never uses the crate's
//!   rayon pool. Java's workers call a kernel, one call per unit of work, and
//!   decide which calls run concurrently. A kernel documents which of its
//!   calls may overlap (for example: many probes of one finished table, or
//!   the build of distinct partitions) and makes exactly those overlaps
//!   data-race free.
//! - **Java cancels.** A kernel call is short and bounded by the batch it was
//!   given; cancellation happens between calls, in Java. Kernels never block
//!   on anything but each other's short critical work: a call may wait for
//!   another call to finish a step every call needs (see
//!   [`unchained::KeySet::finalize_partition`]), never for Java.
//! - **Java limits memory.** Every allocation goes through the
//!   [`QdbAllocator`](crate::allocator::QdbAllocator) Java passed at creation,
//!   so the per-query memory limit and the global RSS limit see it. That
//!   includes the boxes of the kernel objects themselves. A call over a batch
//!   allocates nothing per row; growth is amortised over many rows.
//! - **Rust computes over memory Java passes by address.** Inputs are
//!   `#[repr(C)]` descriptors (see [`keys::KeyBatch`]) that point at Java's
//!   reusable native buffers. Rust validates a descriptor once per call
//!   (null pointers, widths, counts, offsets, row indexes) and then works on
//!   borrowed slices. Raw pointers become slices only in `unsafe`
//!   constructors at the boundary; the kernels themselves are safe Rust,
//!   apart from documented, proven-in-bounds hot-loop reads.
//! - **No panics.** A panic in Rust that Java called aborts the JVM. Kernels
//!   use no `unwrap`/`expect` and no indexing that input could push out of
//!   bounds. Bad input is an error, not a crash.
//! - **Errors are values.** Kernels return [`error::KernelResult`]. Only an
//!   entry point hands a [`error::KernelError`] to Java, which throws it as a
//!   `CairoException` with the out-of-memory flag, so it can tell a
//!   memory-limit breach from a bug.
//! - **Java binds the entry points through `java.lang.foreign`.** They are
//!   `extern "C"` functions in the `ffi` module of each kernel, over what
//!   `boundary` shares. Java's `NativeCalls` has the other side.
//!
//! # Kernels
//!
//! - [`unchained`]: the key set behind SEMI and ANTI joins
//!   (`EXISTS`, `IN (subquery)`, `NOT EXISTS`), built in parallel and probed
//!   concurrently: distinct keys alone, every build row's key with a row
//!   reference for a residual Java evaluates, or a per-key summary for a
//!   residual `build_value OP probe_value`.
//!
//! - [`expr`]: the expression engine, which evaluates the projections, the
//!   join residuals and the computed keys of a batch.
//!
//! [`simd`] holds the SIMD tiers the kernels run on, and [`hash`] the hash
//! functions they share.

#[cfg(feature = "jni-exports")]
mod boundary;
pub mod error;
pub mod expr;
pub mod hash;
pub mod keys;
pub mod prefetch;
pub mod simd;
pub mod unchained;

/// The seed of a randomized kernel test: `QDB_KERNEL_TEST_SEED`, or the
/// clock. Printed, so that every failure reproduces.
#[cfg(test)]
pub(crate) fn test_seed() -> u64 {
    let seed = std::env::var("QDB_KERNEL_TEST_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(0)
        });
    println!("seed: {seed} (rerun with QDB_KERNEL_TEST_SEED={seed})");
    seed
}
