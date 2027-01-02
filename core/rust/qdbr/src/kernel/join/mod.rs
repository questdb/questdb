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

//! The join: every row of one side, the build side, goes into a table, and the rows of
//! the other side probe it.
//!
//! # Calls
//!
//! A [`JoinSpec`] is what the plan knows, and every execution shares it. An execution
//! has one [`Build`], or one for each part when both inputs come partitioned by the
//! hash of the key.
//!
//! 1. Each driver of the build side calls [`BuildDriver::push`] for its batches, and
//!    [`Build::finish`] at its end. Drivers share nothing but the short lock of the
//!    latter.
//! 2. [`Build::next_round`] plans a round and returns its number of tasks, and threads run
//!    [`Build::merge`] once for each, in any order. When all of them ended, the next round
//!    follows, until one has no task: then the table is ready. See
//!    [`rounds`](crate::kernel::rounds).
//! 3. Each driver of the probing side calls [`ProbeDriver::begin`] for a batch and
//!    [`ProbeDriver::next`] until it needs another. When [`Build::is_done_early`], no
//!    probe has a row to return.
//! 4. Once every probe ended, threads read the build rows that the join returns by
//!    whether they matched, unit by unit, with a [`BuildReader`].
//!
//! # The table
//!
//! [`index`] describes how a key finds its rows,
//! [`key_columns`](crate::kernel::key_columns) how columns become a key, and
//! [`row_store`](crate::kernel::row_store) how a row holds its values. A join that needs
//! only some rows of a key keeps no others, see [`fold`].
//!
//! # Output
//!
//! A probe writes the rows it returns to a [`RowBatch`](crate::kernel::row_store::RowBatch)
//! of its caller, which stays as it is when the driver goes on. They follow the rows of the
//! probing batch.
//!
//! # Rows by number
//!
//! A GROUP BY over a join by values of the build side needs these once per group, and not once
//! per pair. [`SpecParts::deferred`] names them: when every key has one row, the output has the
//! number of the build row and not these, and a [`NumberedReader`] turns numbers into values.
//!
//! # A join without an equality
//!
//! [`block`] pairs every row of one side with every row of the other, and [`EitherSpec`]
//! puts both kinds of joins behind one set of calls.

pub mod block;
mod build;
mod by_symbol;
mod collect;
mod dict_cache;
mod either;
#[cfg(feature = "jni-exports")]
pub(crate) mod ffi;
mod fold;
mod found;
mod heavy;
mod index;
mod lay;
mod lists;
mod numbers;
pub mod ordered;
mod places;
mod probe;
mod spec;
mod table;
#[cfg(test)]
mod tests;

pub use build::Build;
pub use collect::BuildDriver;
pub use either::{EitherBuild, EitherBuildDriver, EitherProbe, EitherReader, EitherSpec};
pub use numbers::NumberedReader;
pub use probe::{BuildReader, ProbeDriver};
pub use spec::{
    Deferred, Extension, JoinKind, JoinSpec, KeyColumn, PairColumn, ResidualReads, SpecParts,
};
