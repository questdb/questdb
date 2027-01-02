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

//! The window operator: from the batches of many threads to the batches of their rows with
//! the results of window functions.
//!
//! All windows of an operator have the same PARTITION BY, and may have several ORDER BYs.
//!
//! 1. **Push**. Each thread has a [`WindowDriver`], which keeps its batches. What the functions
//!    read goes into rows with a PARTITION BY, spread by the hash of their key and with room
//!    for the results; without one it stays in columns. [`WindowExecution::finish`] hands them
//!    over.
//! 2. **Rounds**. [`WindowExecution::next_round`] tells how many calls the next round has, any
//!    of which [`WindowExecution::run`] runs next to the others. The first ones spread the
//!    rows of drivers that had few, or copy columns together. Then come the *groups*, one for
//!    each range of hashes: a small one takes a single call, which orders its rows and computes
//!    all functions. A large one, such as all rows without a PARTITION BY, or a partition with
//!    more than a thread's share of them, goes through its rounds with all threads: they order
//!    its rows together, and share the evaluation by row ranges, see
//!    [`Function`](crate::kernel::window::Function).
//! 3. **Read** ([`WindowReader`]). Each thread reads parts of the rows in the order of the
//!    input, batch by batch as they came, with the results. The columns that no function reads
//!    never move.
//!
//! Input that comes in the order of the window, for functions that need no later rows, runs
//! through a [`WindowStream`] instead: a batch in, a batch out.
//!
//! The partitions of a group get numbers first, and their rows are counted. A window in the
//! order of the input then needs no sort: each row goes to the next place of its partition.
//! For another order, a sort goes by the number and the ORDER BY. Rows of equal keys keep the
//! order of the input, whichever thread took them: the rows of all threads merge by their
//! tokens first, or, where those of a thread do not rise, the token is the last key. Without
//! a PARTITION BY, rows that are in the order of a window stay where they are.
//!
//! Where the entries of a sort hold the PARTITION BY and the only ORDER BY together, nobody hashes
//! or numbers a row: they stay in columns, as without a PARTITION BY, and one sort of all rows by
//! both finds the partitions, which begin where the front of the key changes.

mod arrived;
mod batches;
mod collect;
mod columns;
mod counted;
mod execution;
mod group;
mod lane;
mod lanes;
mod number;
mod order;
mod reorder;
mod rows;
mod spec;
mod stream;
#[cfg(test)]
mod tests;
mod totals;

pub use collect::{WindowDriver, WindowInput};
#[cfg(test)]
pub(crate) use counted::prefix_sum_with_tier;
pub use execution::{WindowExecution, WindowReader};
#[cfg(test)]
pub(crate) use group::radix_prefix_sum_with_tier;
pub use lane::FAR_BYTES;
pub use spec::{CallOver, Kept, Order, WindowSpec};
pub use stream::WindowStream;
