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
//!   on anything: work that needs another call to finish belongs to a later
//!   round of calls (see [`rounds`]).
//! - **Java limits memory.** Every allocation goes through the
//!   [`QdbAllocator`](crate::allocator::QdbAllocator) Java passed at creation,
//!   so the per-query memory limit and the global RSS limit see it. That
//!   includes the boxes of the kernel objects themselves. A call over a batch
//!   allocates nothing per row; growth is amortised over many rows.
//! - **Rust computes over memory Java passes by address.** Inputs are
//!   `#[repr(C)]` descriptors (see [`boundary::ColumnDesc`]) that point at Java's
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
//! - [`join`]: the hash join, whose build side keeps whole rows, their distinct
//!   keys alone, or a summary per key where a SEMI or ANTI join needs no more,
//!   and the join without an equality.
//!
//! - [`group`]: GROUP BY and DISTINCT, for rows in any order and for those already ordered
//!   by the keys.
//!
//! - [`sample_by`]: the buckets of a SAMPLE BY that its rows start.
//! - [`fill`]: the FILL of a SAMPLE BY, which adds the buckets that have no rows.
//! - [`latest`]: LATEST ON, the newest row of each key.
//!
//! - [`expr`]: the expression engine, which evaluates the projections, the
//!   join residuals and the computed keys of a batch.
//!
//! - [`sort`]: ORDER BY, with a LIMIT only the best rows: drivers encode the keys
//!   of their rows, and tasks sort a range of the keys each; and a merge of inputs that
//!   are in order already.
//!
//! - [`pipeline`]: neighbouring steps of a pipeline, which one call takes a batch through.
//!
//! - `series`: the rows of `long_sequence` and `generate_series`.
//!
//! - [`time`]: the joins that pair rows by time: ASOF, LT, HORIZON, WINDOW, SPLICE and
//!   MARKOUT.
//!
//! - [`dictionary`]: the texts and keys of a computed SYMBOL, which all threads
//!   of an execution read and extend without a lock.
//!
//! - [`agg`]: the aggregate functions, over the states of groups wherever they
//!   live.
//!
//! - [`window`]: the window functions and SUBSAMPLE, over the rows of a window in
//!   its order, a range of positions at a time.
//!
//! # What they share
//!
//! [`key_columns`] turns the columns of a key into the word that kernels compare and the
//! hash that places it, [`key_map`] numbers the keys that a driver meets, [`partition`]
//! spreads the rows of a driver by that hash, and [`row_store`] keeps rows past their
//! batch, for the kernels that read them again. [`tokens`] are the places of rows in the
//! order of the input, for functions that depend on it. [`levels`] covers a range of blocks
//! with few nodes of a tree over them.
//! [`progress`] says what a call left, and [`rounds`] are the tasks in which threads merge
//! what the drivers of a blocking kernel collected. [`simd`] holds the SIMD tiers the kernels run on,
//! and [`hash`] the hash functions. `held` is how an entry point keeps a kernel object, with
//! its error, between the calls of Java. [`bitmap_index`] reads the index of a SYMBOL column,
//! [`symbol_map`] finds the key of a text in a table's dictionary, and [`key_rows`] the rows of a
//! frame that have one of some symbols, by an index or by the column.

#[cfg(feature = "batch-engine")]
pub mod agg;
#[cfg(feature = "batch-engine")]
pub mod bitmap_index;
#[cfg(feature = "batch-engine")]
mod boundary;
#[cfg(feature = "batch-engine")]
pub mod covering;
#[cfg(feature = "batch-engine")]
pub mod dictionary;
#[cfg(feature = "batch-engine")]
pub mod encode;
pub mod error;
#[cfg(feature = "batch-engine")]
pub mod expr;
#[cfg(feature = "batch-engine")]
pub mod fill;
#[cfg(all(test, feature = "batch-engine"))]
mod fixtures;
#[cfg(feature = "batch-engine")]
pub mod group;
pub mod hash;
#[cfg(feature = "batch-engine")]
pub mod held;
#[cfg(feature = "batch-engine")]
pub mod join;
#[cfg(feature = "batch-engine")]
pub mod key_columns;
#[cfg(feature = "batch-engine")]
pub mod key_map;
#[cfg(feature = "batch-engine")]
pub mod key_rows;
#[cfg(feature = "batch-engine")]
mod key_runs;
#[cfg(feature = "batch-engine")]
pub mod key_spec;
#[cfg(feature = "batch-engine")]
pub mod latest;
#[cfg(feature = "batch-engine")]
pub mod levels;
pub mod lists;
#[cfg(feature = "batch-engine")]
pub mod order_by;
#[cfg(feature = "batch-engine")]
pub mod partition;
#[cfg(feature = "batch-engine")]
mod per_driver;
#[cfg(feature = "batch-engine")]
pub mod pipeline;
#[cfg(feature = "batch-engine")]
pub mod prefetch;
#[cfg(feature = "batch-engine")]
pub mod progress;
#[cfg(feature = "batch-engine")]
pub mod rounds;
#[cfg(feature = "batch-engine")]
pub mod row_store;
#[cfg(feature = "batch-engine")]
pub mod runtime_filter;
#[cfg(feature = "batch-engine")]
pub mod sample_by;
#[cfg(feature = "jni-exports")]
mod series;
pub mod simd;
#[cfg(feature = "batch-engine")]
pub mod sort;
#[cfg(feature = "batch-engine")]
pub mod symbol_map;
#[cfg(feature = "batch-engine")]
pub mod text_words;
#[cfg(feature = "batch-engine")]
pub mod time;
#[cfg(feature = "batch-engine")]
pub mod tokens;
#[cfg(feature = "batch-engine")]
pub mod unnest;
#[cfg(feature = "batch-engine")]
pub mod window;

/// The most rows of a batch between two steps.
pub const BATCH_ROWS: usize = 2048;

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
