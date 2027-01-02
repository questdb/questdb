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

//! Window functions over a stream: input that comes in the order of the window.
//!
//! A [`Step`] keeps a *state* per partition, with all that later rows need of those before
//! them. It takes a batch, writes the result of each row, and leaves the states for the next
//! batch. The rows of partitions may come in any mix: a row finds the state of its partition
//! by an address, so a batch costs the same with one partition or with one per row.
//!
//! The state of a running sum is the sum. A frame that slides keeps the rows it may still
//! lose in a [`Queue`](queue::Queue), which grows with them. No function ever goes back to a
//! row of an earlier batch.
//!
//! # Where a stream is slower
//!
//! The drivers that read a stream run it together: one after another while the states are few, and
//! in lanes, each with some of the partitions, once those of a lane miss its cache. Nanoseconds per
//! row of a query over 10 million rows and 4 drivers that takes the maximum of the results, the
//! best of 26 runs on an M4 Pro under load:
//!
//! | call, partitions                | one driver | drivers together | rows stored |
//! |---------------------------------|-----------:|-----------------:|------------:|
//! | `row_number`, 10                |        2.1 |              1.7 |         8.8 |
//! | `row_number`, 10,000            |        4.9 |              3.0 |        23.6 |
//! | `row_number`, 1 million         |       16.0 |             11.8 |        13.4 |
//! | `lag`, 10                       |        2.9 |              1.8 |        11.1 |
//! | `lag`, 10,000                   |        3.4 |              2.9 |        12.7 |
//! | `lag`, 1 million                |       19.7 |             17.4 |        15.4 |
//! | running sum, 10                 |        2.7 |              2.8 |        10.4 |
//! | running sum, 10,000             |        2.8 |              2.8 |        13.6 |
//! | running sum, 1 million          |       12.5 |             10.3 |        11.5 |
//! | `rank`, 10                      |        3.0 |              2.6 |         7.9 |
//! | `rank`, 10,000                  |        3.7 |              3.2 |        10.8 |
//! | `rank`, 1 million               |       15.2 |             11.6 |        11.1 |
//! | average of 10 rows, 10          |        7.2 |              6.0 |        10.3 |
//! | average of 10 rows, 10,000      |       11.4 |              8.3 |        12.5 |
//! | average of 10 rows, 1 million   |       30.2 |             15.6 |        13.6 |
//!
//! So a stream wins, but for a million partitions, where both take about the same. The states of
//! frames that slide are the largest, in a ring for a few rows and in a queue for more. A row
//! misses the caches for its state, and again for its queue, as the rows of a partition come far
//! from each other, where stored rows are read partition by partition. Milliseconds of a query
//! over the same table, and those that all drivers compute:
//!
//! | call, partitions                | drivers together | rows stored |
//! |---------------------------------|-----------------:|------------:|
//! | sum of 10 rows, 10,000          |         112, 174 |    146, 315 |
//! | sum of 10 rows, 100,000         |         125, 204 |    119, 309 |
//! | sum of 10 rows, 300,000         |         157, 307 |    133, 328 |
//! | sum of 10 rows, 1 million       |         152, 363 |    162, 383 |
//! | sum of 100 rows, 10,000         |         124, 277 |    107, 275 |
//! | sum of 100 rows, 100,000        |         222, 401 |    134, 297 |
//! | sum of 100 rows, 1 million      |         840, 594 |    288, 388 |
//!
//! Without a PARTITION BY one driver runs a stream: a sum of 100 rows takes it 6.1 ns per row,
//! against 2.6 over stored rows and 4 drivers. So the plan stores the rows of frames that slide,
//! unless a LIMIT or a client takes the results one after another: a stream holds few rows and
//! stops early.

pub(super) mod frames;
pub(crate) mod limit;
pub(super) mod near;
pub(super) mod places;
mod queue;
pub(super) mod single;
pub(super) mod values;

use crate::kernel::error::KernelResult;
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::FailedCells;
use crate::kernel::window::failures::Failures;
use crate::kernel::window::memory::Cells;

/// A window function over a stream.
pub trait Step {
    /// The bytes of the state of a partition, a multiple of 8.
    fn state_size(&self) -> usize;

    /// Writes the state of a partition without rows.
    ///
    /// # Safety
    /// `state` has room for it.
    unsafe fn begin(&self, state: *mut u8);

    /// Writes the results of the rows of `batch`, and takes them into the states of their
    /// partitions.
    ///
    /// # Safety
    /// Each row has the state of its partition, a readable value in the cells of every
    /// argument, a cell for its result, and a timestamp when the function counts time. Nothing
    /// else uses the states and the results.
    unsafe fn run(&mut self, batch: &Batch) -> KernelResult<()>;

    /// The rows whose result failed, for a function that has such rows.
    fn failures(&mut self) -> Option<&mut Failures> {
        None
    }

    /// Ends all states, for a stream that begins anew. None of their results failed.
    fn clear(&mut self) {}

    /// Whether partition states may hold raw pointers into step-owned heap allocations that must
    /// remain alive across a mid-stream lane split.
    fn has_heap_state(&self) -> bool {
        false
    }
}

/// The rows of a batch, in the order in which they came.
#[derive(Copy, Clone)]
pub struct Batch<'a> {
    /// At most [`BATCH_ROWS`](crate::kernel::BATCH_ROWS).
    pub rows: usize,
    pub states: States<'a>,
    /// A bit for each row, whether its ORDER BY differs from that of the row before in its
    /// partition, in words of 64 rows, for the functions that ask. The bit of the first row of a
    /// partition says nothing.
    pub is_first_peer: &'a [u64],
    /// The designated timestamps, for functions that count time.
    pub times: Option<Cells>,
    pub arguments: &'a [Cells],
    pub results: Cells,
    /// The values that failed, see [`Rows::failed`](crate::kernel::window::Rows::failed).
    pub failed: Option<&'a FailedCells>,
}

/// Rolling lookahead distance for [`States::EachFar`] cache-line prefetching.
pub(crate) const STATE_PREFETCH_DISTANCE: usize = 16;

/// The states of a function that the rows of a batch find.
#[derive(Copy, Clone)]
pub enum States<'a> {
    /// The one of a window without a PARTITION BY.
    One(usize),
    /// By row: where the states of its partition are, and the place of that of the function
    /// among them.
    Each(&'a [u64], usize),
    /// Same as [`States::Each`], with rolling distance-16 prefetching for state tables exceeding
    /// cache capacity.
    EachFar(&'a [u64], usize),
}

/// A state that lies at any multiple of 8.
#[derive(Copy, Clone)]
#[repr(C, packed(8))]
pub struct Packed<S>(pub S);

impl<'a> States<'a> {
    /// The states `offset` bytes behind these.
    pub fn at(self, offset: usize) -> Self {
        match self {
            States::One(address) => States::One(address + offset),
            States::Each(addresses, before) => States::Each(addresses, before + offset),
            States::EachFar(addresses, before) => States::EachFar(addresses, before + offset),
        }
    }

    /// The address of the state of the partition of `row`.
    #[inline(always)]
    pub fn address(self, row: usize) -> usize {
        match self {
            States::One(address) => address,
            States::Each(addresses, offset) | States::EachFar(addresses, offset) => {
                addresses[row] as usize + offset
            }
        }
    }

    /// Prefetches the state at `row + STATE_PREFETCH_DISTANCE` when backed by [`States::EachFar`].
    #[inline(always)]
    pub fn prefetch_ahead(self, row: usize, rows: usize, bytes: usize) {
        if let States::EachFar(addresses, offset) = self {
            let ahead = row + STATE_PREFETCH_DISTANCE;
            if ahead < rows {
                let base = addresses[ahead] as usize + offset;
                let mut line = 0;
                while line < bytes {
                    prefetch_read((base + line) as *const u8);
                    line += 64;
                }
            }
        }
    }

    /// Calls `step` for each of `rows` rows with the state of its partition.
    ///
    /// # Safety
    /// The rows have an `S` as their state, at a multiple of 8, which nothing else uses.
    #[inline(always)]
    pub unsafe fn for_each<S: Copy>(
        self,
        rows: usize,
        mut step: impl FnMut(usize, &mut S) -> KernelResult<()>,
    ) -> KernelResult<()> {
        const { assert!(align_of::<S>() <= 8) };
        match self {
            States::One(address) => {
                // SAFETY: forwarded to the caller, here and below.
                let kept = unsafe { &mut *(address as *mut S) };
                // a copy, which the loop keeps in registers
                let mut state = *kept;
                let mut result = Ok(());
                for row in 0..rows {
                    result = step(row, &mut state);
                    if result.is_err() {
                        break;
                    }
                }
                *kept = state;
                result
            }
            States::Each(addresses, offset) => {
                for (row, &address) in addresses.iter().take(rows).enumerate() {
                    step(row, unsafe {
                        &mut *((address as usize + offset) as *mut S)
                    })?;
                }
                Ok(())
            }
            States::EachFar(addresses, offset) => {
                let slice = &addresses[..rows];
                for (row, &address) in slice.iter().enumerate() {
                    if let Some(&ahead) = slice.get(row + STATE_PREFETCH_DISTANCE) {
                        let base = ahead as usize + offset;
                        let mut line = 0;
                        while line < size_of::<S>() {
                            prefetch_read((base + line) as *const u8);
                            line += 64;
                        }
                    }
                    step(row, unsafe {
                        &mut *((address as usize + offset) as *mut S)
                    })?;
                }
                Ok(())
            }
        }
    }
}

/// The bytes of a state `S` among those of other functions.
const fn size_of_state<S>() -> usize {
    size_of::<S>().next_multiple_of(8)
}

/// Writes the state `state` to `to`.
///
/// # Safety
/// `to` has room for it, at a multiple of 8.
unsafe fn put<S: Copy>(to: *mut u8, state: S) {
    const { assert!(align_of::<S>() <= 8) };
    // SAFETY: forwarded to the caller.
    unsafe { (to as *mut S).write(state) }
}
