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
//! GROUP BY and DISTINCT: rows with equal keys become a group, which has a state for each
//! aggregate. NULL is a key like any other.
//!
//! # Which one
//!
//! - [`Grouping`] takes rows in any order, with any keys or none. Without an aggregate the
//!   groups are the distinct keys.
//! - [`StreamGrouping`] needs rows ordered by the first keys, such as those of a table by
//!   the hour of its timestamp. It keeps no more than the groups that can still get rows,
//!   and returns the others in the order of the input while it reads. `DISTINCT ts` is one
//!   without other keys and aggregates.
//! - [`Distinct`] selects the first row of each key as it reads them, up to a LIMIT.
//!
//! Several GROUPING SETS are a kernel each, over the same batches.
//!
//! # Calls of a hash GROUP BY
//!
//! A [`GroupSpec`] is what the plan knows, and every execution shares it. An execution has
//! one [`Grouping`], or one for each part of an input that is partitioned by the hash of
//! the keys.
//!
//! 1. Each driver calls [`GroupDriver::push`] for its batches, and [`Grouping::finish`] at
//!    its end. Without a key, [`GroupDriver::begin`] tells the morsels apart when a result
//!    depends on the order in which states merge. Drivers share nothing but the short lock of
//!    the latter.
//! 2. [`Grouping::next_round`] plans a round and returns its number of tasks, and threads run
//!    [`Grouping::merge`] once for each, in any order. When all of them ended, the next round
//!    follows, until one has no task: then the result is ready. See
//!    [`rounds`](crate::kernel::rounds).
//! 3. Threads read the parts of the result, any thread any part, with a [`GroupReader`].
//! 4. The next execution may use the same objects once [`Grouping::renew`] and, for each
//!    driver, [`GroupDriver::renew`] made them as new. They keep short lists only, which are
//!    all that a query of few rows allocates.
//!
//! # What a driver does with its rows
//!
//! It numbers the keys with a [`KeyMap`](crate::kernel::key_map::KeyMap) and adds each row
//! to the states of its group, which lie in an array by that number. When only one driver
//! has rows and its groups stay in that table, the table is the result, and nothing is
//! merged.
//!
//! A table that outgrew the caches has to pay for itself. Once it has as many groups as the
//! second-level cache holds, the driver watches a few batches: if one row in ten finds a
//! group from before them, the table doubles before the next such look. Else its groups go to
//! their partitions, a row for each with key and states, and the driver starts with an empty
//! table. If nine rows in ten were new, the next million rows go to the partitions without a
//! search, each as a group of its own, and then the driver tries again.
//!
//! One of several drivers looks far earlier, at some thousand groups. The groups in its table are
//! not the result: they go through a partition as well, and to fill the table, to double it a
//! dozen times and to empty it takes longer than the rest. Keys that come again after more rows
//! than it looked at, such as those of 50,000 sensors in turn, look new to it. So it takes a
//! [`Sample`](sample::Sample) of the keys that it does not look up, and goes back to a table as
//! soon as they repeat and one that fits the cache holds them.
//!
//! Neighbouring rows with one key, a *run*, count as one row in this: they get one group, in the
//! table or in a partition, and find it once. An input in the order of its keys has runs whose
//! keys never come again, so its driver looks far earlier, at some thousand groups, whether
//! nearly every run is new. A run of two rows or more costs less without the table than in it,
//! however small the table is.
//!
//! A driver that collects a million such rows merges those of a key into a table for each
//! partition, so its memory grows with the keys and not with the rows. These tables stay: a group
//! moves once to its partition and once to its table.
//!
//! A task of the merge takes the rows of one partition from all drivers, which fit a cache
//! with a table over them, and adds them to the largest table that a driver has for it. Without
//! one, a new table gets the size at once that the last partition tells, as each is a sample of
//! the keys, or the first two thousand rows of the first one. When all drivers together have few
//! rows, a task takes several neighbouring partitions, two thousand rows or more. The partitions
//! are the parts of the result, by the next bits of the hash that all kernels share, so a step on
//! the same keys goes on without a new partitioning.
//!
//! # Numbers
//!
//! Nanoseconds per input row of the whole GROUP BY with a `sum` and a `count(*)`, medians of
//! 5 runs of 16 million rows on an M4 Pro under load, for 1, 4 and 8 threads:
//!
//! | keys | 1 | 4 | 8 |
//! |---|---|---|---|
//! | few, SYMBOL | 2.5 | 0.7 | 0.6 |
//! | few, LONG | 3.0 | 0.9 | 0.6 |
//! | few, (LONG, LONG) | 4.2 | 1.5 | 0.8 |
//! | few, VARCHAR | 10.9 | 3.1 | 2.0 |
//! | 100,000, SYMBOL | 4.8 | 1.8 | 1.5 |
//! | 100,000, LONG | 6.2 | 2.6 | 2.2 |
//! | 100,000, VARCHAR | 18.9 | 8.0 | 6.7 |
//! | a million, LONG | 14.6 | 9.1 | 4.2 |
//! | 5 million, (LONG, LONG) | 35.6 | 10.5 | 7.5 |
//! | 10,000 hours, hash | 3.9 | 1.1 | 0.7 |
//! | 10,000 hours, stream | 2.6 | 0.7 | 0.5 |
//! | a million hours, hash | 10.4 | 3.0 | 2.0 |
//! | a million hours, stream | 4.4 | 1.2 | 0.8 |
//!
//! What lost, or was left out:
//!
//! - **One table that all threads share**, with states that each thread keeps or atomic ones
//!   (Xue and Marcus, *Global Hash Tables Strike Back!*). A prototype for one LONG key, with
//!   a table of the final size, took at 8 threads 1.1 ns for 100,000 keys, 3.3 for a million,
//!   3.5 for 5 million and 6.9 for a key per row: at best twice as fast, between those
//!   100,000 and a million keys. But the size must be known, atomic states exist for few
//!   aggregates, and with 10 keys they take 49 ns.
//! - **A table that grows for ever**, or one that never outgrows the first-level cache: the
//!   limits above are the best of 32,768 to 4 million groups. Several threads that let the
//!   table grow to a million groups take twice as long for 5 million keys, as each merges
//!   what the others found too. One thread alone gains by growing longer.
//! - **A table without room for the expected groups** in the merge: growing took two thirds
//!   of its time when every row has a key of its own.
//!
//! What the loops cost on x86 is in [`KeyMap`](crate::kernel::key_map) for the search. The
//! rest of a row, by instructions of the whole loop (estimates from the compiled code, not
//! measured):
//!
//! | loop | SSE2 | AVX2 | AVX-512 |
//! |---|---|---|---|
//! | address of the states from the number | 4.0 | 1.0 | 0.5 |
//! | stream: a chunk inside of one bucket | 2.1 | 0.9 | 0.5 |
//! | stream: a chunk where buckets begin | 11 | 11 | 11 |
//! | stream: the known groups of a chunk with other keys | 5.6 | 3.3 | 1.2 |
//! | stream: the end of a time bucket, for each bucket whose guess was wrong | 216 | 30 | 19 |
//!
//! A row touches a cache line of the states, besides those of the search.

mod apart;
mod array_merge;
mod bucket;
mod capped;
mod clusters;
pub(crate) mod dict_cache;
mod distinct;
mod edges;
#[cfg(feature = "jni-exports")]
mod ffi;
mod fused;
mod hash;
mod inplace;
mod inputs;
mod part_distinct;
mod read;
mod sample;
mod spec;
mod stream;
mod swwc;
mod table;
#[cfg(test)]
mod tests;
mod values;

pub use distinct::Distinct;
pub use edges::StreamGrouping;
pub use hash::{GroupDriver, Grouping, RoundStep};
pub use inputs::GroupInput;
pub use read::GroupReader;
pub use spec::{AggregateCall, GroupSpec};
pub use stream::{StreamDriver, StreamSpec};

pub(crate) use table::{add_empty, merge_states, GroupPart, GroupRun};

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::types::SqlType;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::RowArray;
use crate::kernel::simd::Tier;
use std::sync::Arc;

/// Thin crate-internal bridge over `group::inputs::Inputs` for direct-indexed sinks such as
/// fused `HORIZON JOIN + GROUP BY h.offset`.
pub(crate) struct DirectInputs {
    inner: inputs::Inputs,
}

impl Renew for DirectInputs {
    fn renew(&mut self, excess: &mut Excess) {
        self.inner.renew(excess);
    }
}

impl DirectInputs {
    pub(crate) fn new(
        spec: &GroupSpec,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Ok(Self { inner: inputs::Inputs::new(spec, tier, allocator)? })
    }

    /// Reads the columns of `input` for `spec`; returns the first failing condition cell error.
    ///
    /// # Safety
    /// As for `Inputs::read`.
    pub(crate) unsafe fn read(
        &mut self,
        spec: &GroupSpec,
        input: &GroupInput,
    ) -> KernelResult<Option<CellError>> {
        // SAFETY: forwarded to the caller.
        unsafe { self.inner.read(spec, input) }
    }

    /// Adds all rows of the batch to a single group state at `group`.
    ///
    /// # Safety
    /// As for `Inputs::add`.
    pub(crate) unsafe fn add_one(
        &mut self,
        spec: &GroupSpec,
        input: &GroupInput,
        group: u64,
        heaps: &mut [Heap],
    ) -> KernelResult<Option<CellError>> {
        // SAFETY: forwarded to the caller.
        unsafe {
            self.inner
                .add(spec, input, inputs::Target::One(group), heaps)
        }
    }

    /// Adds each row of the batch to the group state indexed by `numbers[row]` in `states`.
    ///
    /// # Safety
    /// As for `Inputs::add`, and every number in `numbers` is `< states.len()`.
    pub(crate) unsafe fn add_numbered(
        &mut self,
        spec: &GroupSpec,
        input: &GroupInput,
        numbers: &[u32],
        states: &RowArray,
        heaps: &mut [Heap],
    ) -> KernelResult<Option<CellError>> {
        // SAFETY: forwarded to the caller.
        unsafe {
            self.inner.add(
                spec,
                input,
                inputs::Target::Numbered { numbers, states },
                heaps,
            )
        }
    }
}

pub(crate) fn spec_state_size(spec: &GroupSpec) -> usize {
    spec.state_size
}

pub(crate) fn spec_aggregation_count(spec: &GroupSpec) -> usize {
    spec.aggregations.len()
}

pub(crate) fn spec_merges_in_order(spec: &GroupSpec) -> bool {
    spec.merges_in_order
}

pub(crate) fn spec_reads_tokens(spec: &GroupSpec) -> bool {
    spec.aggregations.iter().any(|agg| agg.reads_tokens)
}

pub(crate) fn spec_has_keys(spec: &GroupSpec) -> bool {
    spec.keys.is_some()
}

/// Validates that `spec` has exactly one `LONG` key column and returns `(key_stride, field_offset)`.
pub(crate) fn spec_single_long_key_layout(spec: &GroupSpec) -> KernelResult<(usize, usize)> {
    let key = spec.key()?;
    let fields = key.layout.fields();
    if key.columns.len() != 1 || fields.len() != 1 || fields[0].ty != SqlType::LONG {
        return Err(KernelError::invalid(
            "direct offset sink requires a GroupSpec with exactly one LONG key",
        ));
    }
    Ok((key.layout.stride(), fields[0].offset))
}

/// Checks text-byte limits across all aggregations in `spec`.
pub(crate) fn spec_check_texts(spec: &GroupSpec, bytes_per_agg: &[i64]) -> KernelResult<()> {
    for (at, call) in spec.aggregations.iter().enumerate() {
        let bytes = bytes_per_agg.get(at).copied().unwrap_or(0);
        call.located(call.aggregate.check_texts(bytes))?;
    }
    Ok(())
}

pub(crate) fn new_heaps(count: usize, allocator: &QdbAllocator) -> KernelResult<AcVec<Heap>> {
    let mut heaps = AcVec::with_capacity_in(count, allocator.clone())?;
    for _ in 0..count {
        heaps.push(Heap::new(allocator.clone()))?;
    }
    Ok(heaps)
}

pub(crate) fn grouping_spec(grouping: &Grouping) -> &Arc<GroupSpec, QdbAllocator> {
    &grouping.spec
}
