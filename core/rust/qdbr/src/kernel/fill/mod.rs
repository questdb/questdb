/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

//! The FILL of a SAMPLE BY: its input has the rows of the buckets with data, one for each
//! bucket and key, and its output every bucket of a grid.
//!
//! # Calls
//!
//! A [`FillSpec`] is what the plan knows, and every execution shares it.
//!
//! - **Streaming without a key** (single-threaded or small-LIMIT plans): the input comes ordered
//!   by bucket, and one thread streams it through a [`FillStream`]. It holds the rows of one
//!   batch, and of those before only the last one, which the next buckets read. A batch that
//!   leaves no bucket out passes through as it is.
//! - **Parallel or keyed** (`spec.key.is_some()` or parallel unkeyed): an execution has one
//!   [`Filling`]. Each driver calls [`FillDriver::push`] for its batches and [`Filling::finish`]
//!   at its end; threads run the tasks of each round, see [`rounds`](crate::kernel::rounds); then
//!   [`Filling::lay_grid`] lays the grid, [`Filling::parts`] tells the number of parts of the
//!   output, and any thread reads any part with a [`FillReader`]. Single-block parallel fills
//!   precompute lock-free boundary states so readers emit parts without mutex contention.
//!
//! # What a FILL with a key keeps
//!
//! All rows of data until the last one came: the first bucket has a row for every key. Of the
//! rows that it adds it keeps none. The rounds give the keys their numbers in the order of their
//! first rows, take the rows of data to ranges of the output that fit into the caches, and order
//! each range, by column. The readers free a range with its last part, so from then on the memory
//! falls. What later rows read of the ranges before is the last row of each key, which goes along
//! from range to range, with a copy of its texts. A batch that points at texts holds them.
//!
//! # A row is found once
//!
//! For each row of the output a reader notes the number of the one value that it takes: that of
//! the state before the batch, or of a row of data in it. Then each column is one copy of these
//! values, which the rows of the output share, or a loop over the two ends of its lines. The
//! buckets come from the calendar of the [expression engine](crate::kernel::expr).
//!
//! # Other databases
//!
//! - TimescaleDB's `time_bucket_gapfill` fills key after key in the order of time and sorts the
//!   whole output again. Here each part has the order of the buckets.
//! - ClickHouse's `WITH FILL` goes row by row on one thread, behind a sort by key and time.
//! - DuckDB's `fill()` is a window function, which moves a cursor for each cell.

mod columns;
#[cfg(feature = "jni-exports")]
mod ffi;
mod keyed;
mod keys;
mod line;
mod link;
mod merge;
mod order;
mod output;
mod picks;
mod ranges;
mod reader;
mod rows;
mod shape;
mod spec;
mod stream;
#[cfg(test)]
mod tests;

pub use keyed::{FillDriver, Filling};
pub use reader::FillReader;
pub use spec::{Fill, FillSpec};
pub use stream::FillStream;
