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

//! Window functions, over the rows of a window in its order.
//!
//! A [`Function`] writes one value per row. It knows rows by their *position*: their place
//! in the order of the window, partition after partition. [`Rows`] tells which row is at a
//! position and where partitions and groups of peers begin, however the caller brought the
//! rows into that order.
//!
//! # Tasks
//!
//! The positions are cut into tasks of [`TASK`] each, wherever partitions begin and end,
//! so a partition of any size keeps any number of threads busy. A function works in three
//! steps:
//!
//! 1. [`Function::prepare`] sums a task up: its aggregates, its values that are not NULL.
//! 2. [`Function::link`] adds up what the tasks have of each other. It costs a few words
//!    per task, so one thread does it.
//! 3. [`Function::evaluate`] writes the results of a task, whose first row starts from
//!    what the second step says of the rows before it.
//!
//! The functions over an order take turns in the third step, for [`PIECE`] positions each, see
//! [`evaluate`]. So they find the rows in the caches of the core, and have in common what they
//! know of their frames.
//!
//! The calls for the tasks of one step may overlap. A task depends on nothing but its
//! positions, so the results are the same for any number of threads.
//!
//! A function whose results depend on no later row also runs over input that comes in the
//! order of the window, a batch in and a batch out, see [`stream`].
//!
//! # One thread per partition
//!
//! `min` of DOUBLE over all rows but the current one takes a partition of any size as one
//! task, because its tolerance makes the result depend on the order of the comparisons.
//! Percentiles and whole-partition aggregates parallelize spanning partitions across all
//! workers while running small or single-worker partitions directly on one thread.
//!
//! In `lttb` and `sdt` each point depends on the one kept before it, so one thread at a time
//! follows the points of a partition. It does so in rounds of no more than [`MOST_FOLLOWED`]
//! rows, see [`Function::rest`], between which the query may be cancelled. What `lttb` chooses
//! the points among, the tasks of the first steps find together.
//!
//! # x86
//!
//! What the loops cost there, per row, in instructions and in cycles of a core with AVX2
//! (Zen 3) and of one with AVX-512 (Zen 4). These are estimates of llvm-mca for data in the
//! nearest cache, not measurements. Sliding frames have 100 rows, bounds of RANGE regular
//! timestamps, and 1 value in 8 is NULL. The last column is what the work needs at least.
//!
//! | loop                              | SSE2 | AVX2        | AVX-512     | least |
//! |-----------------------------------|------|-------------|-------------|-------|
//! | row number                        | 1.0  | 0.5 (0.25)  | 0.25 (0.13) | 0.25  |
//! | `lag`, rows in their order        | 2.0  | 0.5 (0.25)  | 0.25 (0.13) | 0.25  |
//! | `lag`, rows by their number       | 3.0  | 3.0 (1.3)   | 0.6 (0.2)   | 0.6   |
//! | first or nth row of a frame       | 9.5  | 3.0 (0.6)   | 0.6 (0.3)   | 0.6   |
//! | last row of a frame               | 12.1 | 2.0 (0.4)   | 0.6 (0.3)   | 0.6   |
//! | first of a frame that is not NULL | byte LUT + 8-lane SIMD (see [`values`])          |       |
//! | last of a frame that is not NULL  | byte LUT + 8-lane SIMD (see [`values`])          |       |
//! | the value of a row that is found  | 13   | 13 (2.3)    | 13 (2.3)    | 7     |
//! | borders in a sorted LONG          | 2.6  | 1.1 (0.3)   | 0.6 (0.2)   | 0.6   |
//! | which DOUBLEs are not NULL        | 2.6  | 1.1 (0.3)   | 0.6 (0.2)   | 0.6   |
//! | `rank`                            | 5.0  | 2.6 (1.1)   | 1.3 (0.5)   | 1.3   |
//! | `dense_rank`                      | 2.8  | 1.6 (0.7)   | 1.0 (0.9)   | 1     |
//! | `percent_rank`, `cume_dist`       | 9.0  | 4.5 (2.0)   | 1.3 (1.5)   | 1.3   |
//! | bounds of ROWS                    | 11.3 | 2.6 (0.9)   | 1.1 (0.6)   | 1.1   |
//! | bounds of RANGE                   | 8-lane tiered SIMD + gallop (see [`frame`])      |       |
//! | gather from the rows of a store   | 3.0  | 3.0 (1.3)   | 3.0 (1.3)   | 3     |
//! | scatter to the rows of a store    | 3.0  | 3.0 (1.3)   | 3.0 (1.3)   | 3     |
//! | running `count`                   | 9.1  | 6.9 (1.2)   | 6.1 (1.0)   | 1.3   |
//! | running `max` of LONGs            | 10.3 | 3.0 (1.0)   | 1.3 (0.6)   | 1.3   |
//! | running `max` of DOUBLEs          | 19.4 | 5.4 (1.7)   | 2.9 (1.6)   | 2.6   |
//! | running sum                       | 16.3 | 9.9 (3.2)   | 10.5 (3.0)  | 6     |
//! | sliding `max` of LONGs            | 15   | 6.8 (2.0)   | 2.6 (1.3)   | 2.6   |
//! | sliding `max` of DOUBLEs          | 44   | 12.8 (3.7)  | 6.6 (3.7)   | 6     |
//! | sliding sum of DOUBLEs            | SoA 8-lane SIMD prefix sums (see [`sums`])       |       |
//! | sliding count, undone             | 11   | 11 (2.4)    | 11 (2.4)    | 7     |
//! | sliding DECIMAL sum, undone       | 34   | 34 (7.5)    | 34 (7.5)    | 16    |
//! | count the rows of partitions      | 2.1  | 2.1 (1.0)   | 2.1 (1.0)   | 2     |
//! | place the rows of partitions      | 5.0  | 5.0 (2.0)   | 5.0 (2.0)   | 5     |
//! | the same for one of few, count    | 0.8  | 0.25 (0.13) | 0.25 (0.13) | 0.25  |
//! | the same for one of few, place    | 8.0  | 7.1 (1.4)   | 6.9 (1.2)   | 2     |
//! | stream: the state of each row     | 3.2  | 1.0 (0.5)   | 0.5 (0.3)   | 0.5   |
//! | stream with keys: row number      | 5.0  | 5.0 (2.0)   | 5.0 (2.0)   | 4     |
//! | stream with keys: `rank`          | 10.0 | 10.0 (3.2)  | 10.0 (3.2)  | 7     |
//! | stream with keys: the last value  | 10.0 | 10.0 (2.0)  | 10.0 (2.0)  | 6     |
//! | stream with keys: other `lag`     | 12.0 | 12.0 (3.2)  | 12.0 (3.2)  | 7     |
//! | stream with keys: running sum     | 18.3 | 13.0 (2.6)  | 18.1 (4.5)  | 10    |
//! | stream with keys: 4 rows a frame  | 74   | 61 (13.6)   | 67 (12.2)   | 17    |
//! | late reading: the locators        | 1.0  | 0.5 (0.25)  | 0.25 (0.13) | 0.25  |
//! | totals: the entry of each row     | 5.0  | 5.0 (2.0)   | 5.0 (2.0)   | 5     |
//! | totals: the address of an entry   | 3.0  | 3.0 (1.3)   | 3.0 (1.3)   | 3     |
//! | totals: the first of a partition  | 7.9  | 8.0 (1.3)   | 8.0 (1.3)   | 3     |
//! | downsampling: all rows points?    | 8.5  | 1.8 (0.4)   | 0.6 (0.2)   | 0.5   |
//! | downsampling: drop other rows     | 16   | 16.6 (3.8)  | 14.0 (3.4)  | 6     |
//! | downsampling: ascending times?    | 6.9  | 0.75 (0.25) | 0.38 (0.13) | 0.38  |
//! | downsampling: find an extreme     | 1.7  | 0.8 (0.2)   | 0.4 (0.13)  | 0.4   |
//! | `lttb`: mean of a bucket          | 16   | 15 (3.1)    | 11 (3.1)    | 2     |
//! | `lttb`: areas of a bucket         | 29   | 28 (5.1)    | 24 (4.5)    | 1.3   |
//!
//! A stream without a PARTITION BY goes through the loops of the first rows. Why some loops do
//! not reach their least:
//!
//! - A running sum adds one value after another, so that its digits are those of a sum over
//!   the rows in their order. A prefix sum in a register takes 3.6 instructions (1.1), but
//!   rounds each result in a different way.
//! - SSE2 cannot compare LONGs, so a maximum goes row by row there. A comparison of DOUBLEs that
//!   orders the zeros takes three instructions.
//! - The bounds of RANGE advance 8 rows at a time through a tiered SIMD dispatcher (fast paths
//!   for no-leave, ties, exact 1-to-1 stride, +/-1 jitter, and gallop + tie-skipping SIMD block
//!   counting, see [`frame`]).
//! - The frames of IGNORE NULLS pack non-NULL bits with SIMD into a 3-level O(1) [`Marks`]
//!   bitset, short-circuit `Frame::WHOLE` in O(1) per partition, and evaluate contiguous runs
//!   through L1-resident `FIRST_IN_BYTE` / `LAST_IN_BYTE` lookup tables with 8-lane SIMD select
//!   (falling back to monotone word-cached O(1) queries on irregular RANGE chunks, see [`values`]).
//! - Sliding sums of DOUBLEs keep a structure-of-arrays front stack (`SumsFront` in [`sums`])
//!   for contiguous 8-lane SIMD loads and stores without AoS deinterleave shuffles.
//! - Tables for a running count save 0.06 nanoseconds on ARM and 0.3 to 0.7 cycles on x86. The
//!   count and the DECIMAL sum of a sliding frame take 0.4 and 0.9 nanoseconds on ARM without
//!   its bounds; the sum has 128 bits, which vectors do not add.
//! - The vectors' own gathers and scatters save no cycle where the estimate is one to trust:
//!   a gather in AVX2 takes 2.1 cycles per row. The rows of a store come and go one by one.
//! - A frame of 4 rows with keys copies the last rows of the partition of each row and adds
//!   them up. It costs less than the two stacks of longer frames, see [`stream::frames`].
//! - The loops of totals over the first of a partition see an entry per key, not the rows.
//! - Dropping rows that are no points by a table of places takes longer on an ARM core, see
//!   [`subsample`].
//! - The buckets of `lttb` are too small for vectors, see [`subsample::lttb`].
//! - The other loops pick NULLs out of a scalar value, and check one state per row for whether
//!   it has a value at all.

pub(crate) mod aggregate;
mod arguments;
mod create;
mod decimal;
mod failures;
#[cfg(feature = "jni-exports")]
pub mod ffi;
mod folds;
mod frame;
mod least;
mod marks;
mod memory;
mod moving;
mod operator;
pub(crate) mod percentile;
mod ranking;
mod running;
mod shared;
pub(crate) mod stream;
mod subsample;
mod sums;
mod totals;
mod tree;
mod values;
mod whole;

#[cfg(test)]
mod tests;

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::types::SqlType;
use crate::kernel::row_store::FailedCells;
use crate::kernel::simd::Tier;
use failures::Failures;
use frame::Frames;
use marks::Marks;
use memory::{Cells, Order};
use std::ops::Range;

/// The positions of a task, and of a part of the result, which `NativeWindow` of Java knows.
/// The values of a task fit the L2 cache of a core.
pub const TASK: usize = if cfg!(test) { 1 << 8 } else { 1 << 16 };

/// The positions a function evaluates between two writes of results, which stay in the L1
/// cache with their arguments.
pub const PIECE: usize = if cfg!(test) { 1 << 6 } else { 1 << 11 };

/// The most rows that a call takes from one to the next: a query that is cancelled waits for its
/// calls to end.
pub const MOST_FOLLOWED: usize = if cfg!(test) { TASK / 2 } else { 16 * TASK };

/// The tasks of `len` positions.
pub fn tasks_of(len: usize) -> usize {
    len.div_ceil(TASK)
}

/// The positions of task `task` of `len` positions.
pub fn task_positions(task: usize, len: usize) -> Range<usize> {
    let start = task.saturating_mul(TASK).min(len);
    start..start.saturating_add(TASK).min(len)
}

/// The pieces of `positions`, of [`PIECE`] each but the last.
pub fn pieces(positions: Range<usize>) -> impl Iterator<Item = Range<usize>> {
    let end = positions.end;
    positions
        .step_by(PIECE)
        .map(move |start| start..(start + PIECE).min(end))
}

/// The part of a task, or of a piece of one, that lies in one partition.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Run {
    /// The positions of the partition.
    pub start: usize,
    pub end: usize,
    /// The positions of the part.
    pub lo: usize,
    pub hi: usize,
}

/// The single ORDER BY column backing a SQL:2011 value-offset `RANGE` frame.
#[derive(Copy, Clone, Debug)]
pub struct RangeColumn {
    pub cells: Cells,
    pub ty: SqlType,
    pub is_desc: bool,
    /// Effective NULL placement in the sorted order: `true` if NULLs appear at `[run.start, ...)`,
    /// `false` if NULLs appear at `(..., run.end)`.
    pub is_nulls_first: bool,
}

/// The rows of a window in its order.
#[derive(Copy, Clone)]
pub struct Rows<'a> {
    pub order: Order<'a>,
    /// The first position of each partition.
    pub partitions: &'a Marks,
    /// The first position of each group of peers, for the functions that ask for them.
    pub peers: Option<&'a Marks>,
    /// The designated timestamps, for legacy RANGE frames and time-based functions.
    pub times: Option<Cells>,
    /// Explicit timestamp sort direction (`Some(true)` for DESC, `Some(false)` for ASC) from the
    /// window's `Order` spec, or `None` when not specified (direct kernel tests).
    pub is_time_descending: Option<bool>,
    /// The single ORDER BY column when any call on this order uses a SQL:2011 value-offset
    /// `RANGE` frame.
    pub range: Option<RangeColumn>,
    /// The values that failed, for a call that [takes](create::Call::takes) them, if there
    /// are any, see [`Cells::error`].
    pub failed: Option<&'a FailedCells>,
    /// Whether functions write results contiguously by position (`Order::Same`) for a subsequent
    /// radix pre-scatter pass over an `Order::Narrow` permutation.
    pub is_output_staged: bool,
}

impl<'a> Rows<'a> {
    pub fn len(&self) -> usize {
        self.order.len()
    }

    pub fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    /// Order used when writing function outputs: contiguous `Order::Same` while staged for radix
    /// scatter, else [`Self::order`].
    #[inline(always)]
    pub fn output_order(&self) -> Order<'a> {
        if self.is_output_staged {
            Order::Same(self.order.len())
        } else {
            self.order
        }
    }
}

/// Writes the results of the next piece of a task.
pub type Pass<'a> = Box<dyn FnMut(&Range<usize>, &mut Frames) -> KernelResult<()> + 'a>;

/// One window function, or several that share what they compute.
pub trait Function: Send + Sync {
    /// Whether the function has the first two steps, which otherwise nobody calls.
    fn is_prepared(&self) -> bool {
        false
    }

    fn prepare(&self, _rows: &Rows, _task: usize) -> KernelResult<()> {
        Ok(())
    }

    fn link(&mut self, _rows: &Rows) -> KernelResult<()> {
        Ok(())
    }

    /// Writes the results of `task`, or returns what writes them for one piece after another.
    fn evaluate<'a>(&'a self, rows: &'a Rows<'a>, task: usize) -> KernelResult<Option<Pass<'a>>>;

    /// How many calls of [`Function::go_on`] the next round has, once all of the last one ended:
    /// for what one thread does from row to row through a partition of any size.
    fn rest(&mut self) -> KernelResult<usize> {
        Ok(0)
    }

    /// Runs call `call` of such a round, for no more than about [`MOST_FOLLOWED`] rows.
    fn go_on(&self, _rows: &Rows, _call: usize) -> KernelResult<()> {
        Ok(())
    }

    /// The rows whose result failed, for a function that has such rows.
    fn failures(&mut self) -> Option<&mut Failures> {
        None
    }
}

/// Writes the results of all `functions` for the rows of `task`.
pub fn evaluate<'a>(
    functions: impl Iterator<Item = &'a dyn Function>,
    rows: &'a Rows<'a>,
    task: usize,
    tier: Tier,
    allocator: &QdbAllocator,
) -> KernelResult<()> {
    let mut passes = AcVec::new_in(allocator.clone());
    for function in functions {
        if let Some(pass) = function.evaluate(rows, task)? {
            passes.push(pass)?;
        }
    }
    let mut frames = Frames::new(rows, tier, allocator);
    for piece in pieces(task_positions(task, rows.len())) {
        for pass in passes.iter_mut() {
            pass(&piece, &mut frames)?;
        }
    }
    Ok(())
}
