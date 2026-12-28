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

//! LATEST ON: the newest row of each key.
//!
//! # Calls
//!
//! A [`LatestSpec`] is what the plan knows, and every execution shares it. An execution has
//! one [`Latest`].
//!
//! 1. Each driver calls [`LatestDriver::push`] for its batches, and [`LatestDriver::finish`] at
//!    its end. [`Progress::DoneEarly`](crate::kernel::progress::Progress::DoneEarly) says that the
//!    input can end.
//! 2. [`Latest::next_round`] plans a round and returns its number of tasks, and threads run
//!    [`Latest::merge`] once for each, until a round has no task. See
//!    [`rounds`](crate::kernel::rounds).
//! 3. Threads read the parts of the output with a [`LatestReader`], in any order. The parts
//!    follow each other in the order of the rows.
//!
//! # Two ways to find the rows
//!
//! - **Symbols of a table that comes newest first.** The first row of a key is its newest, so
//!   the read ends once each of [`Keys::count`] keys has one. The drivers share an array with
//!   the newest morsel of each symbol, and a morsel wins a key with one atomic `max`: no hash,
//!   and no key that two drivers keep. Drivers read different morsels, so an older row may win
//!   first; the merge drops it.
//! - **Any other keys.** Each driver keeps the latest row of each of its keys, by a
//!   [`KeyMap`](crate::kernel::key_map::KeyMap) of its own. The rounds spread the keys, not the
//!   rows, by hash, and pick the latest row of each.
//!
//!   A query with a memory limit cannot always hold a row of each key for each driver. A driver
//!   asks for the memory of a batch before it takes any. When what is free could not hold the
//!   tables of all drivers twice more, as they grow, and the one that takes their rows, all of
//!   them share that one from then on, also when only one has come yet. It has a few partitions
//!   for each driver, by the hash of the key and with a lock each, and a driver takes the rows
//!   of many batches to one of them at once, so that the drivers seldom wait for each other. No
//!   row goes there before all rows of the drivers have, and it leaves memory for their batches
//!   when it grows. So the query needs the memory of one table and these batches, whenever the
//!   drivers come and however they share the rows. The merge only orders what the partitions
//!   have.
//!
//! A kept row starts with what compares it, so a batch finds its winners with no other memory
//! than theirs, and each row that wins is written once per batch, however many rows of its key
//! the batch has. Over a table the caller keeps only the ids of the rows, and reads the other
//! columns of the winners alone. An id tells the place of the row among the others too, so that a
//! row takes 8 bytes when the table comes in the order of time.
//!
//! [`IndexRead`] finds the rows of symbols in a bitmap index, 64 keys at a time.
//!
//! # Other databases
//!
//! - DuckDB plans `DISTINCT ON` as a hash aggregate with an ordered `first()` for each column,
//!   so each column compares again. Here one comparison decides for the whole row.
//! - ClickHouse's `LIMIT 1 BY` hashes every row on one thread after a full sort. Its state of an
//!   `argMax` over strings reuses the memory of the value before, which the kept texts do here.
//! - The backward scan of the C++ library reads an index key by key. Here a block of keys goes
//!   through each step together, so the cache misses of its keys overlap.
//!
//! # Not a GROUP BY
//!
//! A GROUP BY with a `last()` for each column by the token of its row returns the same rows. It
//! cannot tell rows by time first, needs a token for each column, and leaves the order of the
//! output to a sort. Milliseconds for 16.7 million rows of a time, a LONG key and two LONG
//! values on an Apple M4 Pro with a load of about 14, medians, 1, 4 and 8 threads:
//!
//! | Keys | LATEST ON | GROUP BY, no order |
//! |---|---|---|
//! | 1,000 | 93, 26, 16 | 74, 20, 17 |
//! | 100,000 | 162, 66, 53 | 119, 49, 49 |
//! | 1,000,000 | 308, 185, 206 | 251, 193, 121 |
//! | 5,000,000 | 675, 382, 354 | 548, 209, 159 |
//!
//! The rest at millions of keys is that a GROUP BY that finds few repeated keys spreads its
//! rows without a map. A LATEST ON would then keep every row of its input.
//!
//! # Hot loops
//!
//! Instructions for each row, and the estimated cycles on Zen 3 and Zen 4, for data in the L1
//! cache:
//!
//! | Loop | SSE2 | AVX2 | AVX-512 | Least | Cycles |
//! |---|---|---|---|---|---|
//! | the place of a symbol | 1.4 | 0.6 | 0.4 | 5 for a vector | 0.2, 0.1 |
//! | is a symbol new | 4.9 | 3.6 | 3.4 | 3: load, compare, add | 1.0, 1.0 |
//! | keep the later row | 8.9 | 8.9 | 8.9 | 8: 3 loads, a compare, 2 selects, 2 stores | 2.7, 2.7 |
//! | find the winners | 9 | 9 | 9 | 7: 2 loads, 2 stores, a compare, 2 adds | 2.0, 2.0 |
//!
//! The last three go through an address for each row, for which no x86 has a faster gather; two
//! rows of a vector may also have the same key.

mod driver;
#[cfg(feature = "jni-exports")]
mod ffi;
mod index;
mod merge;
mod order;
mod shared;
mod spec;
mod symbols;
mod table;
#[cfg(test)]
mod tests;

pub use driver::LatestDriver;
pub use index::{IndexRead, IndexRows};
pub use merge::{Latest, LatestReader};
pub use spec::{Input, LatestSpec, Newness, Order, Rank};
pub use symbols::{Keys, Listed};
