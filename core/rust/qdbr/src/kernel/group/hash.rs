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
//! Hash GROUP BY: what a driver does with the rows of its batches, and how the groups of
//! all drivers become one result.
//!
//! # Output order
//!
//! The order of groups across partitions and drivers is unspecified and may vary between parallel
//! executions depending on which driver merges a partition or finishes first (matching QuestDB's
//! legacy parallel `AsyncGroupByRecordCursor` shard order). Queries that paginate over an
//! `ORDER BY` on aggregate results must include a deterministic tie-breaker (such as the group
//! key) when stable tie ordering is required.
//!
//! # The texts of the keys
//!
//! No text moves with its group. Keys point at texts of two kinds:
//!
//! - Those of a [lasting](GroupInput::lasting) column stay where the input has them. Its owner keeps
//!   them until it dropped the groups, long after the last batch.
//! - The table of the driver has a copy of any other one, from its first group on, for the groups
//!   that go to partitions as well. It drops them once the driver merged all of these, as the merged
//!   groups then have copies of their own, and otherwise with the result.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::union::Waiting;
use crate::kernel::agg::{MergeStep, SharedState, State};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::layout;
use crate::kernel::group::apart::Apart;
use crate::kernel::group::array_merge::{
    count_array_slice, merge_array_slice, plan_array_slices, ArrayDriverView, ArraySliceSpec,
    MAX_ARRAY_SLICE_KEYS,
};
use crate::kernel::group::capped;
use crate::kernel::group::fused::{
    ConsumeCursor, ConsumeStep, ConsumerKind, FinishProgress, FusedConsumer, FusedOuterAgg,
    FusedTopN,
};
use crate::kernel::group::inplace::{
    count_distinct_inplace, is_inplace_eligible, is_retained_compaction_needed,
    merge_arg_buffers_inplace, merge_state_buffers_inplace, InPlaceArgGroups, InPlaceScratch,
    InPlaceStateGroups, MAX_INPLACE_ROWS,
};
use crate::kernel::group::inputs::{GroupInput, Inputs, Target};
use crate::kernel::group::part_distinct::{
    self, ActiveDistinctTask, DirectDistinctMerge, DistinctMergeTarget, DistinctStepOutcome,
    KeySource, L1PairFilter, PartDistinctScratch, PartDistinctSource, SpreadDistinctMerge,
};
use crate::kernel::group::spec::{GroupSpec, PartDistinctSpec};
use crate::kernel::group::swwc::{SwwcBuffer, HAS_FULL_LINE_64_NT};
use crate::kernel::group::table::{
    add_empty, arg_merge_chunk_rows, merge_states, GroupMergeState, GroupRun, Groups, Merging,
    StoredGroups,
};
use crate::kernel::key_columns::{
    hash_compact_pair_rows, hash_rows, KeyForm, KeyReader, SymbolKeys,
};
use crate::kernel::key_map::{ArrayView, NO_NUMBER};
use crate::kernel::key_spec::KeySpec;
use crate::kernel::lists::{pop, Excess, Renew};
use crate::kernel::order_by;
use crate::kernel::partition::{Partitioning, Spread};
use crate::kernel::prefetch::l2_cache_bytes;
use crate::kernel::progress::Progress;
use crate::kernel::rounds::{lock, Next, Rounds};
use crate::kernel::row_store::{copy_stride_to_targets, RowArray, RowBatch, RowBuffer, RowRun};
use crate::kernel::simd::{Tier, CHUNK};
use crate::kernel::BATCH_ROWS;
use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};

/// When the drivers of a GROUP BY change how they treat their rows.
#[derive(Copy, Clone, Debug)]
pub(super) struct Limits {
    /// The groups from which on a driver looks for keys that do not come again: a lone one for runs
    /// of several rows with such a key, one of several for any row.
    pub run_groups: usize,
    /// The groups from which on a driver watches whether its table still saves rows.
    pub watched_groups: usize,
    /// The L2-bounded cap on a driver's own table before spilling to partitions.
    pub max_groups: usize,
    /// The rows that tell.
    pub watched_rows: usize,
    /// The rows that go to their partitions without a search, before the next try.
    pub skipped_rows: usize,
    /// The rows by partition from which on the driver merges those of one key.
    pub compacted_rows: usize,
}

impl Limits {
    /// Several drivers keep their own tables near L2 cache so high cardinality or hot-key skew
    /// does not multiply table memory by the thread count or spill into L3/RAM misses. A lone
    /// driver has the shared cache to itself and nothing to merge, so it keeps a larger cap.
    #[cfg(test)]
    pub fn of(drivers: usize) -> Self {
        Self::for_row_size(drivers, 0)
    }

    #[cfg(test)]
    pub fn for_row_size(drivers: usize, row_size: usize) -> Self {
        Self::for_row_size_with_limit(drivers, row_size, None)
    }

    pub fn for_row_size_with_limit(
        drivers: usize,
        row_size: usize,
        query_limit: Option<usize>,
    ) -> Self {
        let effective_row = row_size.max(8);
        let compacted_rows = match query_limit {
            // Divide by 8 so power-of-2 `RowBuffer` rounding across partitions keeps total
            // uncompacted spill buffers within ~1/4 of the query memory limit.
            Some(limit) => (limit / 8 / drivers.max(1) / effective_row).clamp(256, 1 << 20),
            None => 1 << 20,
        };
        // Keep `skipped_rows` at `1 << 20`: `Sample::finds_repeats()` already recaptures cyclic
        // keys as soon as they fit the memory budget, whereas shrinking `skipped_rows` forces
        // high-cardinality drivers to exit `Pass::Skip` and allocate a redundant `groups` table
        // alongside `own.merged`.
        let skipped_rows = 1 << 20;
        if drivers <= 1 {
            // A lone driver has no cross-driver merge to save, so avoid an artificial L2 cap
            // unless a query memory limit bounds the table.
            if let Some(limit) = query_limit {
                let by_bytes = (limit / 4 / 16usize.saturating_add(row_size)).max(1 << 10);
                let max_groups = by_bytes;
                return Self {
                    run_groups: (1 << 12).min(max_groups),
                    watched_groups: (1 << 18).min(max_groups),
                    max_groups,
                    watched_rows: 1 << 14,
                    skipped_rows,
                    compacted_rows,
                };
            }
            return Self {
                run_groups: 1 << 12,
                watched_groups: 1 << 18,
                max_groups: usize::MAX,
                watched_rows: 1 << 14,
                skipped_rows,
                compacted_rows,
            };
        }
        let l2 = merge_l2_bytes();
        let (base_watched, base_max, base_l2) = if drivers == 2 {
            (1 << 17, 1 << 18, l2.saturating_mul(4))
        } else {
            let cap_groups = if l2 <= (1 << 20) { 1 << 15 } else { 1 << 16 };
            (cap_groups, cap_groups, l2)
        };
        let (l2_bytes, floor_groups) = match query_limit {
            Some(limit) => (base_l2.min(limit / 4 / drivers), 1 << 10),
            None => (base_l2, if l2 <= (2 << 20) { 1 << 13 } else { 1 << 14 }),
        };
        let by_bytes = (l2_bytes / 16usize.saturating_add(row_size)).max(floor_groups);
        let max_groups = base_max.min(by_bytes);
        Self {
            run_groups: (1 << 12).min(max_groups),
            watched_groups: base_watched.min(max_groups),
            max_groups,
            watched_rows: 1 << 14,
            skipped_rows,
            compacted_rows,
        }
    }
}

/// How many times more groups than at the first look a table gets before the next one, after the
/// driver took the keys for ones that do not come again: they may do so after more others.
const LATER: usize = 8;

/// The rows of the first partition that tell how many groups its others have.
const SAMPLED_ROWS: usize = 2_048;

/// The groups in the tables of all drivers from which on several threads merge them, a
/// partition each. Of fewer, the thread that plans has merged all before others woke up.
const PARALLEL_GROUPS: usize = 1 << 14;
/// Maximum extra groups merged directly into the largest warm `Array` table (for fixed-size
/// aggregates with zero spills and >= 2x per-driver reduction) instead of paying `Spread` +
/// `Lines` re-hashing.
const ARRAY_MERGE_GROUPS: usize = 1 << 19;
/// And how many bytes the states of fewer groups have in the heaps, from which on many threads
/// merge those as well.
const PARALLEL_BYTES: usize = 1 << 22;

/// The rows of a part of a result that is not partitioned.
const PART_GROUPS: usize = 1 << 16;

/// Keep base scatter at <= 256 partitions for small/medium queries so drivers stay dTLB-friendly.
/// Adaptive G-4 Guard 1 scales up to 1,024 (`bits = 10`) or 2,048 (`bits = 11`) only when expected
/// input exceeds per-partition merge residency (`256 * target_per_part`) within memory bounds;
/// larger partitions still re-split dynamically during merge.
const SCATTER_MAX_BITS: u32 = 8;
/// Guard 1: partition bits for medium-large or filtered high-row-count inputs (`1,024` partitions).
const SCATTER_MEDIUM_BITS: u32 = 10;
/// Guard 1: partition bits for very large inputs exceeding `1,024 * target_per_part` (`2,048` parts).
const SCATTER_LARGE_BITS: u32 = 11;
/// Guard 1: filtered row threshold for scaling up to 1,024 partitions.
const SCATTER_FILTERED_MIN_ROWS: u64 = 20_000_000;
/// Guard 2: fixed 64B-aligned 8 KiB chunk cap on `RowBuffer` when `bits >= 10` under a query limit.
const SCATTER_FIXED_CHUNK_BYTES: u32 = 8 << 10;
/// Unlimited chunk cap for narrow (`stride <= 16`) rows when `bits >= 10` (`16 KiB`).
const SCATTER_FIXED_CHUNK_NARROW_BYTES: u32 = 16 << 10;
/// Unlimited chunk cap for wide (`stride >= 24`) rows when `bits >= 10` (`32 KiB`, matching
/// jemalloc's default 32 KiB tcache ceiling so cross-thread chunks recycle without extent contention).
const SCATTER_FIXED_CHUNK_WIDE_BYTES: u32 = 32 << 10;

/// Returns the Guard 2 fixed chunk byte size (`0` when `bits < 10`).
/// Under a query memory limit, stays at `8 KiB` to preserve tight-memory Guard 2 bounds.
/// When unlimited (`query_limit.is_none()`), scales to `16 KiB` for `stride <= 16` and `32 KiB`
/// for `stride >= 24` to cut jemalloc extent-heap contention across parallel workers.
#[inline(always)]
pub(super) fn fixed_chunk_for(
    partitioning: Partitioning,
    stride: usize,
    query_limit: Option<usize>,
) -> u32 {
    if partitioning.bits < 10 {
        return 0;
    }
    if query_limit.is_some() {
        return SCATTER_FIXED_CHUNK_BYTES;
    }
    if stride <= 16 {
        SCATTER_FIXED_CHUNK_NARROW_BYTES
    } else {
        SCATTER_FIXED_CHUNK_WIDE_BYTES
    }
}

/// CPU-aware L2 target for Stage-1 local hash tables and Stage-2 partition merge residency
/// (clamped to `[1 MiB, 4 MiB]`: 1-2 MiB on x86-64, 4 MiB on Apple Silicon aarch64).
#[inline(always)]
pub(super) fn merge_l2_bytes() -> usize {
    l2_cache_bytes().clamp(1 << 20, 4 << 20)
}

/// Minimum per-driver `rows / groups` reduction ratio required before keeping a Stage-1 local
/// hash table above the L2 cap instead of bypassing into partitioned Stage-2.
///
/// - Dense `Array` tables avoid hashing in both Stage-1 and parallel slice merge, so a low
///   threshold (`2` for growing or `<= 32B` states, `4` for wider fixed states) keeps 100K-250K
///   dense keys in direct arrays across 4-8+ drivers while letting very wide low-reduction tables
///   bypass.
/// - `Lines` tables with growing aggregates, multi-column keys, or no compact `arg_row` bypass
///   use `5`; single-column fixed `arg_row` `Lines` tables use width-scaled ratios (`9..=17`,
///   tripled in `adapt()` once the table exceeds `2 * L2`) because branch-free `arg_rows` +
///   in-place Stage-2 merge beats out-of-L2 local hashing.
#[inline(always)]
pub(super) fn min_ratio_for(spec: &GroupSpec, is_array: bool) -> usize {
    if is_array {
        if spec.has_growing_aggs || spec.state_size <= 32 {
            2
        } else {
            4
        }
    } else if spec.has_growing_aggs
        || spec.arg_row.is_none()
        || spec.keys.as_ref().is_some_and(|k| k.columns.len() > 1)
    {
        5
    } else {
        let row_size = spec.row_size();
        if row_size <= 16 {
            5
        } else if row_size <= 24 {
            10
        } else if row_size <= 40 {
            12
        } else if row_size <= 64 {
            15
        } else {
            17
        }
    }
}

const RESPLIT_MIN_GROUPS: usize = 32_768;
const RESPLIT_MAX_GROUPS: usize = 65_536;
const RESPLIT_SAMPLE_ROWS: usize = 4_096;
const RESPLIT_MIN_SAMPLE_RUNS: usize = 1_024;
const RESPLIT_MIN_BITS: u32 = 3;
const RESPLIT_MAX_BITS: u32 = 5;

/// Default total memory budget across all drivers' hash tables when no query memory limit is set.
const DEFAULT_DRIVERS_TABLE_BUDGET: usize = 256 << 20;
/// Maximum per-driver table budget even with few drivers.
const MAX_DRIVER_TABLE_BUDGET: usize = 128 << 20;
const MAX_DYNAMIC_LINE_GROUPS: usize = 2 << 20;
const MAX_DYNAMIC_ARRAY_GROUPS: usize = 8 << 20;
/// Minimum hits into `known` required at a small watch checkpoint before trusting the
/// mark-recapture distinct-group estimate.
const MIN_RECAPTURE_HITS: usize = 16;

/// The number of runs of one group among the rows with `numbers`, and of those of one of the first
/// `known` groups.
fn count_runs(numbers: &[u32], known: u32) -> (usize, usize) {
    let (mut runs, mut old) = (0u32, 0u32);
    let mut count = |number: u32, is_start: bool| {
        runs += is_start as u32;
        old += (is_start & (number < known)) as u32;
    };
    if let Some(&first) = numbers.first() {
        count(first, true);
    }
    for pair in numbers.windows(2) {
        if let &[before, number] = pair {
            count(number, before != number);
        }
    }
    (runs as usize, old as usize)
}

/// What a driver does with the next batch.
#[derive(Copy, Clone, Debug)]
enum Pass {
    /// Finds the group of each row. From `limit` groups on, and not before
    /// [`Limits::run_groups`], it watches whether that pays.
    Group { limit: usize },
    /// As before, and counts how many of the `runs` of one key that `rows` rows have belong to one
    /// of the first `known` groups.
    Watch {
        known: usize,
        rows: usize,
        runs: usize,
        old: usize,
    },
    /// Makes a group of each run in the next `rows` rows, for its partition: see [`Apart`].
    /// `limit` records the dynamic table size cap to restore when [`Sample::finds_repeats`] fires.
    Skip { rows: usize, limit: usize },
}

/// Spilled per-partition rows of a driver that left its local table. Boxed lazily on [`Collected`]
/// so queries that stay in the local table pay only a single nullable pointer instead of inline
/// [`Spread`] / [`SwwcBuffer`] structs.
pub(super) struct Spilled {
    /// Packed `(key, state)` rows by partition.
    rows: Option<Spread>,
    /// Optional SWWC write-combining buffer for `rows` (Guards 3 & 4, active at `bits >= 10`).
    rows_swwc: Option<SwwcBuffer>,
    /// Whether `rows_swwc` allocation has already been attempted for this execution.
    has_tried_rows_swwc: bool,
    /// Compact `(key, deduplicated fixed-width args [+ conditions])` rows written during
    /// `Pass::Skip` when [`GroupSpec::arg_row`] is `Some`.
    arg_rows: Option<Spread>,
    /// Optional SWWC write-combining buffer for `arg_rows` (Guards 3 & 4, active at `bits >= 10`).
    arg_swwc: Option<SwwcBuffer>,
    /// Whether `arg_swwc` allocation has already been attempted for this execution.
    has_tried_arg_swwc: bool,
    /// Total bytes spilled by this driver across `rows` and `arg_rows` (Guard 4 adaptive NT threshold).
    spilled_bytes: usize,
    /// Radix-partitioned `(group_key, distinct_val)` pairs when single-stage partitioned distinct
    /// activated on this driver.
    part_distinct: Option<Box<PartDistinctSource, QdbAllocator>>,
}

impl Spilled {
    fn new() -> Self {
        Self {
            rows: None,
            rows_swwc: None,
            has_tried_rows_swwc: false,
            arg_rows: None,
            arg_swwc: None,
            has_tried_arg_swwc: false,
            spilled_bytes: 0,
            part_distinct: None,
        }
    }

    fn rows(&self) -> usize {
        self.rows.as_ref().map_or(0, Spread::rows)
            + self.rows_swwc.as_ref().map_or(0, SwwcBuffer::pending_rows)
            + self.arg_rows.as_ref().map_or(0, Spread::rows)
            + self.arg_swwc.as_ref().map_or(0, SwwcBuffer::pending_rows)
    }

    fn has_rows(&self) -> bool {
        self.rows.is_some() || self.arg_rows.is_some()
    }

    /// Flushes all pending SWWC lines into their backing [`Spread`] buffers and issues the
    /// streaming store fence if any non-temporal stores ran.
    fn flush_all(&mut self, tier: Tier) -> KernelResult<()> {
        if let (Some(swwc), Some(rows)) = (&mut self.rows_swwc, &mut self.rows) {
            swwc.flush_all(tier, rows, &mut self.spilled_bytes)?;
        }
        if let (Some(swwc), Some(arg_rows)) = (&mut self.arg_swwc, &mut self.arg_rows) {
            swwc.flush_all(tier, arg_rows, &mut self.spilled_bytes)?;
        }
        Ok(())
    }

    pub(super) fn ensure_rows(
        &mut self,
        partitioning: Partitioning,
        stride: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<&mut Spread> {
        Ok(match &mut self.rows {
            Some(rows) => rows,
            none => none.insert(Spread::of_partitions_fixed_chunk(
                partitioning,
                fixed_chunk_for(partitioning, stride, allocator.query_limit()),
                allocator,
            )?),
        })
    }

    pub(super) fn ensure_rows_with_swwc(
        &mut self,
        partitioning: Partitioning,
        stride: usize,
        has_swwc_support: bool,
        allocator: &QdbAllocator,
    ) -> KernelResult<(&mut Spread, Option<&mut SwwcBuffer>, &mut usize)> {
        if self.rows.is_none() {
            self.rows = Some(Spread::of_partitions_fixed_chunk(
                partitioning,
                fixed_chunk_for(partitioning, stride, allocator.query_limit()),
                allocator,
            )?);
        }
        let is_swwc_active = has_swwc_support
            && (partitioning.bits >= SCATTER_MEDIUM_BITS
                || (HAS_FULL_LINE_64_NT
                    && partitioning.bits >= SCATTER_MAX_BITS
                    && self.spilled_bytes >= merge_l2_bytes()));
        if is_swwc_active && !self.has_tried_rows_swwc {
            self.has_tried_rows_swwc = true;
            self.rows_swwc = SwwcBuffer::try_new(partitioning, stride, allocator)?;
        }
        let swwc = if is_swwc_active {
            self.rows_swwc
                .as_mut()
                .filter(|s| s.stride() == stride && s.part_count() == partitioning.count())
        } else {
            None
        };
        let rows = self
            .rows
            .as_mut()
            .ok_or_else(|| KernelError::invalid("missing spilled rows spread"))?;
        Ok((rows, swwc, &mut self.spilled_bytes))
    }

    pub(super) fn ensure_arg_rows_with_swwc(
        &mut self,
        partitioning: Partitioning,
        stride: usize,
        has_swwc_support: bool,
        allocator: &QdbAllocator,
    ) -> KernelResult<(&mut Spread, Option<&mut SwwcBuffer>, &mut usize)> {
        if self.arg_rows.is_none() {
            self.arg_rows = Some(Spread::of_partitions_fixed_chunk(
                partitioning,
                fixed_chunk_for(partitioning, stride, allocator.query_limit()),
                allocator,
            )?);
        }
        let is_swwc_active = has_swwc_support
            && (partitioning.bits >= SCATTER_MEDIUM_BITS
                || (HAS_FULL_LINE_64_NT
                    && partitioning.bits >= SCATTER_MAX_BITS
                    && self.spilled_bytes >= merge_l2_bytes()));
        if is_swwc_active && !self.has_tried_arg_swwc {
            self.has_tried_arg_swwc = true;
            self.arg_swwc = SwwcBuffer::try_new(partitioning, stride, allocator)?;
        }
        let swwc = if is_swwc_active {
            self.arg_swwc
                .as_mut()
                .filter(|s| s.stride() == stride && s.part_count() == partitioning.count())
        } else {
            None
        };
        let arg_rows = self
            .arg_rows
            .as_mut()
            .ok_or_else(|| KernelError::invalid("missing spilled arg rows spread"))?;
        Ok((arg_rows, swwc, &mut self.spilled_bytes))
    }
}

/// The groups of a driver that left its table, and the memory of its states.
struct Collected {
    /// Spilled state rows and/or compact arg rows by partition. `None` before the driver leaves
    /// its local table.
    spilled: Option<Box<Spilled, QdbAllocator>>,
    /// The groups of the rows that the driver merged, by partition. Empty before it did, and
    /// without those that a merge of all drivers took.
    merged: AcVec<Option<Groups>>,
    /// The memory of the states that grow, one for each aggregate.
    heaps: AcVec<Heap>,
}

/// The states of each morsel of a GROUP BY without a key, see [`GroupDriver::begin`]. All rows
/// of a driver are one morsel when it begins none.
struct Morsels {
    /// Which morsels they are.
    numbers: AcVec<usize>,
    states: RowArray,
    /// The number of morsels, from the first one on, whose states the first ones hold when
    /// they are those of morsel 0.
    leading: usize,
}

impl Renew for Morsels {
    fn renew(&mut self, excess: &mut Excess) {
        self.numbers.renew(excess);
        self.states.renew(excess);
        self.leading = 1;
    }
}

impl Morsels {
    fn new(spec: &GroupSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            numbers: AcVec::new_in(allocator.clone()),
            states: RowArray::new(spec.state_size, allocator)?,
            leading: 1,
        })
    }

    /// Begins the morsel `number`, whose states are the last.
    fn begin(&mut self, spec: &GroupSpec, number: usize, heaps: &mut [Heap]) -> KernelResult<()> {
        self.fold(spec, heaps)?;
        add_empty(&mut self.states, spec, 1)?;
        self.numbers.push(number)?;
        Ok(())
    }

    /// Merges the states of a morsel into the first ones when it is the next one. So a driver
    /// that reads the morsels one after the other from the first one on, as a single driver
    /// does, never keeps the states of more than two.
    fn fold(&mut self, spec: &GroupSpec, heaps: &mut [Heap]) -> KernelResult<()> {
        if let &[0, last] = self.numbers.as_slice() {
            if last == self.leading {
                let [into, from] = [0, 1].map(|row| [self.states.row(row)]);
                // SAFETY: both are states of the driver, and no one reads the second ones again.
                unsafe { merge_states(spec, &into, &from, heaps) }?;
                self.leading += 1;
                self.states.truncate(1);
                self.numbers.truncate(1);
            }
        }
        Ok(())
    }
}

/// What a driver finds.
pub(super) struct Source {
    /// The groups in its table, until a merge takes them. Boxed so partial `renew` can release
    /// `Groups` and `Source` in separate steps below the 2 KiB excess granularity bound.
    groups: Option<Box<Groups, QdbAllocator>>,
    collected: Collected,
    morsels: Morsels,
}

/// It goes from its driver to the merge, and from there to a driver of the next execution.
pub(super) type Found = Box<Source, QdbAllocator>;

impl Renew for Source {
    fn renew(&mut self, excess: &mut Excess) {
        if let Some(groups) = &mut self.groups {
            groups.renew(excess);
            if excess.takes(size_of::<Groups>()) {
                self.groups = None;
            }
        }
        self.collected.renew(excess);
        self.morsels.renew(excess);
    }
}

impl Source {
    fn boxed(
        spec: &GroupSpec,
        tier: Tier,
        hash_seed: u64,
        allocator: &QdbAllocator,
    ) -> KernelResult<Found> {
        let new_groups = |_| -> KernelResult<Box<Groups, QdbAllocator>> {
            let groups = Groups::new(spec, tier, allocator)?;
            Ok(Box::try_new_in(groups, allocator.clone())?)
        };
        let source = Self {
            groups: spec.keys.as_ref().map(new_groups).transpose()?,
            collected: Collected {
                spilled: None,
                merged: AcVec::new_in(allocator.clone()),
                heaps: new_heaps_seeded(spec.aggregations.len(), hash_seed, allocator)?,
            },
            morsels: Morsels::new(spec, allocator)?,
        };
        Ok(Box::try_new_in(source, allocator.clone())?)
    }

    fn ensure_groups(
        &mut self,
        spec: &GroupSpec,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<()> {
        if spec.keys.is_some() && self.groups.is_none() {
            let groups = Groups::new(spec, tier, allocator)?;
            self.groups = Some(Box::try_new_in(groups, allocator.clone())?);
        }
        Ok(())
    }

    fn set_hash_seed(&mut self, seed: u64) {
        for heap in self.collected.heaps.iter_mut() {
            heap.set_hash_seed(seed);
        }
    }

    fn part_distinct(&self) -> Option<&PartDistinctSource> {
        self.collected
            .spilled
            .as_deref()
            .and_then(|spilled| spilled.part_distinct.as_deref())
    }

    fn part_distinct_mut(&mut self) -> Option<&mut PartDistinctSource> {
        self.collected
            .spilled
            .as_deref_mut()
            .and_then(|spilled| spilled.part_distinct.as_deref_mut())
    }

    /// Counts total distinct elements held in `Set<S>` states across local, spilled, and merged
    /// groups before activating radix-partitioned distinct mode.
    fn count_distinct_pairs(
        &mut self,
        spec: &GroupSpec,
        pd: PartDistinctSpec,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<usize> {
        let mut total = 0usize;
        if let Some(groups) = self.groups.as_ref() {
            // SAFETY: this driver exclusively owns `groups` and all `Set<S>` states are valid.
            total = total
                .saturating_add(unsafe { part_distinct::count_run_sets(pd, groups.run(), tier) });
        }
        if let Some(spilled) = self.collected.spilled.as_deref_mut() {
            spilled.flush_all(tier)?;
            if let Some(rows) = spilled.rows.as_mut() {
                // SAFETY: `rows` holds valid packed `(key, state)` rows of `spec`.
                total = total.saturating_add(unsafe {
                    part_distinct::count_spilled_sets(spec, pd, rows, tier, allocator)
                }?);
            }
        }
        for table in self.collected.merged.iter().flatten() {
            // SAFETY: this driver exclusively owns `table` and all `Set<S>` states are valid.
            total = total
                .saturating_add(unsafe { part_distinct::count_run_sets(pd, table.run(), tier) });
        }
        Ok(total)
    }

    /// Transitions this source into partitioned distinct mode, draining all existing `Set<S>`
    /// states across `groups`, `collected.spilled`, and `collected.merged` into `part_distinct`
    /// and releasing the per-driver distinct heap.
    fn activate_part_distinct(
        &mut self,
        spec: &GroupSpec,
        pd: PartDistinctSpec,
        partitioning: Partitioning,
        hash_seed: u64,
        allocator: &QdbAllocator,
    ) -> KernelResult<()> {
        debug_assert!(self.part_distinct().is_none());
        let mut target = PartDistinctSource::new(partitioning, hash_seed, allocator)?;
        if let Some(groups) = self.groups.as_ref() {
            // SAFETY: this driver exclusively owns `groups` and all `Set<S>` states are valid.
            unsafe { part_distinct::drain_run_sets(pd, groups.run(), &mut target) }?;
        }
        if let Some(spilled) = self.collected.spilled.as_deref_mut() {
            spilled.flush_all(Tier::detect())?;
            if let Some(rows) = spilled.rows.as_mut() {
                // SAFETY: `rows` holds valid packed `(key, state)` rows of `spec`.
                unsafe {
                    part_distinct::drain_spilled_sets(spec, pd, rows, &mut target, allocator)
                }?;
            }
        }
        for table in self.collected.merged.iter().flatten() {
            // SAFETY: this driver exclusively owns `table` and all `Set<S>` states are valid.
            unsafe { part_distinct::drain_run_sets(pd, table.run(), &mut target) }?;
        }
        part_distinct::clear_distinct_heap(&mut self.collected.heaps, pd);
        self.collected.spilled_mut()?.part_distinct =
            Some(Box::try_new_in(target, allocator.clone())?);
        Ok(())
    }

    /// The fixed memory of a renewed source, which dropping it frees.
    fn base_bytes(&self) -> usize {
        size_of::<Self>()
            + self.groups.as_ref().map_or(0, |_| size_of::<Groups>())
            + self.collected.heaps.capacity() * size_of::<Heap>()
    }

    /// The number of groups in the table.
    fn table_groups(&self) -> usize {
        self.groups.as_deref().map_or(0, Groups::len)
    }

    /// The bytes of the states that grow with their groups.
    pub(super) fn state_bytes(&self) -> usize {
        self.collected.heaps.iter().map(Heap::allocated).sum()
    }

    /// The number of groups, in which a key counts as often as the driver gave up its table.
    fn groups(&self) -> usize {
        self.table_groups()
            + self.collected.rows()
            + self.collected.merged()
            + self.morsels.numbers.len().min(1)
    }

    pub(super) fn groups_ref(&self) -> Option<&Groups> {
        self.groups.as_deref()
    }

    pub(super) fn heaps_mut(&mut self) -> &mut [Heap] {
        &mut self.collected.heaps
    }

    pub(super) fn defer_large_merges(&mut self) {
        self.collected
            .heaps
            .iter_mut()
            .for_each(Heap::defer_large_merges);
    }
}

/// Resumable state for a bounded `Progress::NotDone` compaction step across partitions and
/// mid-partition inside a large state/arg-row merge.
#[derive(Copy, Clone, Debug)]
struct CompactState {
    partition: usize,
    /// `Some((known_groups, partition_rows))` while mid-partition inside `MergeInput::merge_into_step`.
    in_partition: Option<(usize, usize)>,
    /// Whether this compaction pass is deduplicating `part_distinct` partitions instead of `collected` rows.
    is_part_distinct: bool,
    /// Whether the first non-empty `part_distinct` partition has been checked for deduplication yield.
    checked_probe: bool,
}

/// The state of one driver of a hash GROUP BY.
pub struct GroupDriver {
    spec: Arc<GroupSpec, QdbAllocator>,
    tier: Tier,
    keys: Option<KeyReader>,
    inputs: Inputs,
    pass: Pass,
    /// None before the first row, and once the grouping has it.
    source: Option<Found>,
    apart: Apart,
    /// The rows in `collected` from which the driver merges those of one key, and not before
    /// [`Limits::compacted_rows`].
    compact_at: usize,
    /// Next `part_distinct` row watermark at which partition-by-partition deduplication triggers.
    part_distinct_compact_at: usize,
    /// Unique pairs retained in partition 0 after the previous `part_distinct` compaction probe,
    /// so subsequent probes measure duplicate ratio strictly on newly added rows.
    part_distinct_p0_unique: usize,
    /// Per-execution hash seed synced from [`Grouping::distinct_seed`] for this driver's heaps.
    hash_seed: u64,
    /// Next `COUNT(DISTINCT)` heap byte watermark at which pair repetition is re-evaluated before
    /// switching from per-group `Set<S>` states to `part_distinct`.
    distinct_check_bytes: usize,
    /// Total rows pushed to this driver in the current execution.
    seen_rows: usize,
    /// Rows routed directly to partition buffers while in `Pass::Skip` (local table bypassed).
    bypassed_rows: usize,
    /// Estimated pre-filter scanned rows across pushed batches when `expected_rows` is filtered.
    scanned_rows: usize,
    /// Distinct-group estimate recorded at the previous dynamic-growth checkpoint above `cap`.
    prev_est_groups: usize,
    /// Resumable cursor when yielding `Progress::NotDone` mid-compaction.
    compact_state: Option<CompactState>,
    merger: Option<Box<Merger, QdbAllocator>>,
    /// What the tasks of large merges work in, see [`Waiting::run`].
    counted: AcVec<u64>,
    /// Whether the input ended, or a push failed half way, which leaves rows out.
    is_ended: bool,
    failure: CellErrors,
    /// Lazily allocated scratch for Wave 5E capped probe-only admission.
    capped_scratch: Option<Box<capped::CappedScratch, QdbAllocator>>,
    /// Lazily allocated L1 direct-mapped pre-filter for single-stage partitioned distinct.
    distinct_filter: Option<Box<L1PairFilter, QdbAllocator>>,
    /// Lazily allocated reusable dedup scratch for distinct-partition merge tasks.
    distinct_scratch: Option<Box<PartDistinctScratch, QdbAllocator>>,
}

/// What a thread needs to merge groups by a key.
struct Merger {
    /// Takes the groups of a partition of which no driver merged any. The next one finds the
    /// memory of its index.
    groups: Groups,
    input: MergeInput,
    /// Reusable worker-local scratch for G-1 in-place partition merges.
    inplace: InPlaceScratch,
}

/// Resumable progress of merging a single partition's state buffers and arg buffers.
#[derive(Copy, Clone, Debug)]
struct PartitionMergeState {
    total_rows: usize,
    merged: usize,
    is_new: bool,
    is_sampled: bool,
    state_run_idx: usize,
    state_row_off: usize,
    state_active_take: usize,
    arg_run_idx: usize,
    arg_row_off: usize,
}

/// The rows of a partition, and what their merge works in.
struct MergeInput {
    buffers: AcVec<RowBuffer>,
    arg_buffers: AcVec<RowBuffer>,
    /// Buffer currently being drained in chunks (kept alive while `runs` / `arg_runs` point into it).
    active_state: Option<RowBuffer>,
    active_arg: Option<RowBuffer>,
    runs: AcVec<RowRun>,
    arg_runs: AcVec<RowRun>,
    state: Option<PartitionMergeState>,
    group_merge: Option<GroupMergeState>,
    work: Merging,
    /// The rows of the last partition whose groups got a new table, and the number of these.
    last: Option<(usize, usize)>,
    /// The rows of all merges.
    #[cfg(test)]
    merged_rows: usize,
}

impl Renew for MergeInput {
    fn renew(&mut self, excess: &mut Excess) {
        self.reset_partition();
        self.buffers.renew(excess);
        self.arg_buffers.renew(excess);
        self.runs.renew(excess);
        self.arg_runs.renew(excess);
        self.work.renew(excess);
        self.last = None;
        #[cfg(test)]
        {
            self.merged_rows = 0;
        }
    }
}

impl Renew for Merger {
    fn renew(&mut self, excess: &mut Excess) {
        self.groups.renew(excess);
        self.input.renew(excess);
        self.inplace.renew(excess);
    }
}

impl Merger {
    fn new(spec: &GroupSpec, tier: Tier, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            groups: Groups::of_partition(spec, tier, allocator)?,
            input: MergeInput {
                buffers: AcVec::new_in(allocator.clone()),
                arg_buffers: AcVec::new_in(allocator.clone()),
                active_state: None,
                active_arg: None,
                runs: AcVec::new_in(allocator.clone()),
                arg_runs: AcVec::new_in(allocator.clone()),
                state: None,
                group_merge: None,
                work: Merging::new(spec, allocator),
                last: None,
                #[cfg(test)]
                merged_rows: 0,
            },
            inplace: InPlaceScratch::new(spec, allocator)?,
        })
    }

    /// The merger in `place`, which gets one when it has none.
    fn of<'a>(
        place: &'a mut Option<Box<Self, QdbAllocator>>,
        spec: &GroupSpec,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<&'a mut Self> {
        Ok(match place {
            Some(merger) => merger,
            none => none.insert(Box::try_new_in(
                Self::new(spec, tier, allocator)?,
                allocator.clone(),
            )?),
        })
    }
}

impl MergeInput {
    fn reset_partition(&mut self) {
        self.state = None;
        self.group_merge = None;
        self.active_state = None;
        self.active_arg = None;
        self.runs.clear();
        self.arg_runs.clear();
        self.buffers.clear();
        self.arg_buffers.clear();
    }

    /// Adds the rows to `groups`, see [`Groups::merge`] and [`Groups::merge_arg_chunk`], and
    /// frees their buffers.
    fn merge_into(
        &mut self,
        groups: &mut Groups,
        spec: &GroupSpec,
        keeps_texts: bool,
        heaps: &mut [Heap],
    ) -> KernelResult<()> {
        let (_, is_done) = self.merge_into_step(groups, spec, keeps_texts, heaps, usize::MAX)?;
        debug_assert!(is_done);
        Ok(())
    }

    /// Bounded cooperative version of [`MergeInput::merge_into`]: merges up to `max_rows` rows
    /// across `self.buffers` (state rows) and `self.arg_buffers` (compact argument rows),
    /// freeing each finished [`RowBuffer`] promptly. Returns `(merged_in_step, is_partition_done)`.
    fn merge_into_step(
        &mut self,
        groups: &mut Groups,
        spec: &GroupSpec,
        keeps_texts: bool,
        heaps: &mut [Heap],
        max_rows: usize,
    ) -> KernelResult<(usize, bool)> {
        let result = (|| -> KernelResult<(usize, bool)> {
            let row_size = spec.row_size();
            let arg_row_size = spec.arg_row.as_ref().map_or(0, |a| a.row_size);
            if self.state.is_none() {
                let state_rows: usize = self.buffers.iter().map(|b| b.count(row_size)).sum();
                let arg_rows: usize = if arg_row_size > 0 {
                    self.arg_buffers.iter().map(|b| b.count(arg_row_size)).sum()
                } else {
                    0
                };
                let total_rows = state_rows.saturating_add(arg_rows);
                // the last partition tells the size of a new table, or else the first rows
                let is_new = groups.len() == 0;
                let mut is_sampled = !is_new;
                if is_new {
                    let room = self.last.map(|last| room_like(last, total_rows));
                    if room.is_some() {
                        is_sampled = true;
                    }
                    groups.reserve(room.unwrap_or(total_rows.min(SAMPLED_ROWS)))?;
                }
                self.state = Some(PartitionMergeState {
                    total_rows,
                    merged: 0,
                    is_new,
                    is_sampled,
                    state_run_idx: 0,
                    state_row_off: 0,
                    state_active_take: 0,
                    arg_run_idx: 0,
                    arg_row_off: 0,
                });
            }
            let Some(mut st) = self.state else {
                return Ok((0, true));
            };
            let mut step_rows = 0usize;

            // Phase A: merge packed state rows from `self.buffers`.
            while step_rows < max_rows {
                if self.active_state.is_none() {
                    let Some(mut buffer) = pop(&mut self.buffers) else {
                        break;
                    };
                    self.runs.clear();
                    buffer.runs(row_size, &mut self.runs)?;
                    self.active_state = Some(buffer);
                    st.state_run_idx = 0;
                    st.state_row_off = 0;
                    st.state_active_take = 0;
                }
                while st.state_run_idx < self.runs.len() && step_rows < max_rows {
                    let run = self.runs[st.state_run_idx];
                    let rem = run.rows - st.state_row_off;
                    let take = if self.group_merge.is_some() {
                        st.state_active_take
                    } else if max_rows == usize::MAX {
                        rem
                    } else {
                        rem.min(max_rows - step_rows).min(BATCH_ROWS)
                    };
                    let start = run.start as u64 + (st.state_row_off * row_size) as u64;
                    let grun = GroupRun::of_rows(spec, start, take);
                    if max_rows != usize::MAX && spec.has_growing_aggs {
                        st.state_active_take = take;
                        // SAFETY: the buffers hold groups that `spread` or a skipping driver
                        // wrote, and this is their only merge. The table of the driver has their
                        // texts, or they last.
                        let done = unsafe {
                            groups.merge_step(
                                spec,
                                &grun,
                                keeps_texts,
                                &mut self.work,
                                heaps,
                                &mut self.group_merge,
                            )
                        }?;
                        if !done {
                            self.state = Some(st);
                            return Ok((step_rows, false));
                        }
                        st.state_active_take = 0;
                    } else {
                        // SAFETY: as above.
                        unsafe { groups.merge(spec, &grun, keeps_texts, &mut self.work, heaps) }?;
                    }
                    st.state_row_off += take;
                    step_rows += take;
                    st.merged += take;
                    #[cfg(test)]
                    {
                        self.merged_rows += take;
                    }
                    if !st.is_sampled && st.merged >= SAMPLED_ROWS && st.merged < st.total_rows {
                        groups
                            .reserve(expected_groups(st.merged, groups.len()).min(st.total_rows))?;
                        st.is_sampled = true;
                    }
                    if st.state_row_off >= run.rows {
                        st.state_run_idx += 1;
                        st.state_row_off = 0;
                    }
                }
                if st.state_run_idx >= self.runs.len() {
                    self.runs.clear();
                    self.active_state = None;
                }
            }
            if step_rows >= max_rows
                && (self.active_state.is_some()
                    || !self.buffers.is_empty()
                    || self.active_arg.is_some()
                    || !self.arg_buffers.is_empty())
            {
                self.state = Some(st);
                return Ok((step_rows, false));
            }

            // Phase B: stream compact argument rows in L1-resident chunks from `self.arg_buffers`.
            if let Some(arg_row) = spec.arg_row.as_ref() {
                let chunk_rows = arg_merge_chunk_rows(spec);
                while step_rows < max_rows {
                    if self.active_arg.is_none() {
                        let Some(mut buffer) = pop(&mut self.arg_buffers) else {
                            break;
                        };
                        self.arg_runs.clear();
                        buffer.runs(arg_row.row_size, &mut self.arg_runs)?;
                        self.active_arg = Some(buffer);
                        st.arg_run_idx = 0;
                        st.arg_row_off = 0;
                    }
                    while st.arg_run_idx < self.arg_runs.len() && step_rows < max_rows {
                        let run = self.arg_runs[st.arg_run_idx];
                        let rem = run.rows - st.arg_row_off;
                        let take = rem.min(chunk_rows).min(max_rows - step_rows);
                        let start = run.start as u64 + (st.arg_row_off * arg_row.row_size) as u64;
                        // SAFETY: the arg buffers hold packed `(key, args)` rows written during
                        // `Pass::Skip`, and their key texts stay live in driver tables or input.
                        unsafe {
                            groups.merge_arg_chunk(
                                spec,
                                arg_row,
                                start,
                                take,
                                keeps_texts,
                                &mut self.work,
                                heaps,
                            )?;
                        }
                        st.arg_row_off += take;
                        step_rows += take;
                        st.merged += take;
                        #[cfg(test)]
                        {
                            self.merged_rows += take;
                        }
                        if !st.is_sampled && st.merged >= SAMPLED_ROWS && st.merged < st.total_rows
                        {
                            groups.reserve(
                                expected_groups(st.merged, groups.len()).min(st.total_rows),
                            )?;
                            st.is_sampled = true;
                        }
                        if st.arg_row_off >= run.rows {
                            st.arg_run_idx += 1;
                            st.arg_row_off = 0;
                        }
                    }
                    if st.arg_run_idx >= self.arg_runs.len() {
                        self.arg_runs.clear();
                        self.active_arg = None;
                    }
                }
                if step_rows >= max_rows
                    && (self.active_arg.is_some() || !self.arg_buffers.is_empty())
                {
                    self.state = Some(st);
                    return Ok((step_rows, false));
                }
            }

            if st.is_new && st.total_rows > 0 {
                self.last = Some((st.total_rows, groups.len()));
            }
            self.reset_partition();
            Ok((step_rows, true))
        })();
        if result.is_err() {
            self.reset_partition();
        }
        result
    }
}

/// The room for the groups of `rows` rows of a partition, when so many rows of another one have so
/// many groups. Partitions are samples of the keys, whose sizes differ by the root of their mean.
pub(super) fn room_like((other_rows, others): (usize, usize), rows: usize) -> usize {
    if other_rows == 0 {
        return 0;
    }
    let groups =
        (rows as u128 * others as u128 / other_rows as u128).min(usize::MAX as u128) as usize;
    groups
        .saturating_add(4usize.saturating_mul(groups.isqrt()))
        .min(rows)
}

/// The number of groups from which `rows` random rows find `found`, when most of them find
/// one of their own: of `n` rows, `n * n / 2` pairs share one of so many groups.
fn expected_groups(rows: usize, found: usize) -> usize {
    rows * rows / (2 * (rows - found).max(1))
}

#[cfg(test)]
pub(super) fn new_heaps(count: usize, allocator: &QdbAllocator) -> KernelResult<AcVec<Heap>> {
    let mut heaps = AcVec::with_capacity_in(count, allocator.clone())?;
    heaps.resize_with(count, || Heap::new(allocator.clone()))?;
    Ok(heaps)
}

pub(super) fn new_heaps_seeded(
    count: usize,
    seed: u64,
    allocator: &QdbAllocator,
) -> KernelResult<AcVec<Heap>> {
    let mut heaps = AcVec::with_capacity_in(count, allocator.clone())?;
    heaps.resize_with(count, || Heap::with_seed(allocator.clone(), seed))?;
    Ok(heaps)
}

impl Renew for Collected {
    fn renew(&mut self, excess: &mut Excess) {
        self.spilled = None;
        self.merged = AcVec::new_in(self.heaps.allocator().clone());
        self.heaps.iter_mut().for_each(|own| own.renew(excess));
    }
}

impl Collected {
    fn spilled_mut(&mut self) -> KernelResult<&mut Spilled> {
        let allocator = self.heaps.allocator();
        Ok(match &mut self.spilled {
            Some(spilled) => spilled,
            none => none.insert(Box::try_new_in(Spilled::new(), allocator.clone())?),
        })
    }

    /// Whether this driver has any unmerged state rows or compact argument rows.
    fn has_rows(&self) -> bool {
        self.spilled.as_deref().is_some_and(Spilled::has_rows)
    }

    /// The number of rows by partition that the driver did not merge (both state and arg rows).
    fn rows(&self) -> usize {
        self.spilled.as_deref().map_or(0, Spilled::rows)
    }

    /// The number of groups that it merged.
    fn merged(&self) -> usize {
        self.merged.iter().flatten().map(Groups::len).sum()
    }

    /// Adds the groups of a table and empties it, for at most about `most` others.
    fn add(
        &mut self,
        spec: &GroupSpec,
        partitioning: Partitioning,
        most: usize,
        groups: &mut Groups,
    ) -> KernelResult<()> {
        let allocator = self.heaps.allocator().clone();
        let spilled = self.spilled_mut()?;
        let row_count = groups.len();
        let rows = spilled.ensure_rows(partitioning, spec.row_size(), &allocator)?;
        groups.spread(spec, partitioning, most, rows)?;
        spilled.spilled_bytes = spilled
            .spilled_bytes
            .saturating_add(row_count.saturating_mul(spec.row_size()));
        Ok(())
    }
}

impl GroupDriver {
    pub fn new(spec: Arc<GroupSpec, QdbAllocator>, allocator: &QdbAllocator) -> KernelResult<Self> {
        Self::new_with_tier(spec, Tier::detect(), allocator)
    }

    pub(super) fn new_with_tier(
        spec: Arc<GroupSpec, QdbAllocator>,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let new_keys = |key: &KeySpec| KeyReader::new(&key.shape, allocator);
        Ok(Self {
            tier,
            keys: spec.keys.as_ref().map(new_keys).transpose()?,
            inputs: Inputs::new(&spec, tier, allocator)?,
            pass: Pass::Group { limit: 0 },
            source: None,
            apart: Apart::new(tier, allocator),
            compact_at: 0,
            part_distinct_compact_at: 0,
            part_distinct_p0_unique: 0,
            hash_seed: crate::kernel::hash::process_seed(),
            distinct_check_bytes: part_distinct::SWITCH_HEAP_BYTES,
            seen_rows: 0,
            bypassed_rows: 0,
            scanned_rows: 0,
            prev_est_groups: 0,
            compact_state: None,
            merger: None,
            counted: AcVec::new_in(allocator.clone()),
            is_ended: false,
            failure: CellErrors::new(allocator.clone()),
            capped_scratch: None,
            distinct_filter: None,
            distinct_scratch: None,
            spec,
        })
    }

    /// Makes the driver as it was when it was new, for the next execution of `grouping`, which
    /// was [renewed](Grouping::renew) before.
    pub fn renew(&mut self, grouping: &mut Grouping, excess: &mut Excess) {
        match &mut self.source {
            Some(source) => {
                source.renew(excess);
                if excess.takes(source.base_bytes()) {
                    self.source = None;
                }
            }
            none => *none = pop(&mut grouping.spare),
        }
        if let Some(keys) = &mut self.keys {
            keys.renew(excess);
        }
        self.inputs.renew(excess);
        self.pass = Pass::Group { limit: 0 };
        self.apart.renew(excess);
        self.compact_at = 0;
        self.part_distinct_compact_at = 0;
        self.part_distinct_p0_unique = 0;
        self.hash_seed = grouping.distinct_seed;
        if let Some(source) = &mut self.source {
            source.set_hash_seed(self.hash_seed);
        }
        self.distinct_check_bytes = part_distinct::SWITCH_HEAP_BYTES;
        self.seen_rows = 0;
        self.bypassed_rows = 0;
        self.scanned_rows = 0;
        self.prev_est_groups = 0;
        self.compact_state = None;
        if let Some(merger) = &mut self.merger {
            merger.renew(excess);
            if excess.takes(size_of::<Merger>()) {
                self.merger = None;
            }
        }
        self.counted.renew(excess);
        self.is_ended = false;
        self.failure.renew(excess);
        if let Some(scratch) = &mut self.capped_scratch {
            scratch.renew(excess);
            if excess.takes(size_of::<capped::CappedScratch>()) {
                self.capped_scratch = None;
            }
        }
        if let Some(filter) = &mut self.distinct_filter {
            if excess.takes(size_of::<L1PairFilter>()) {
                self.distinct_filter = None;
            } else if let Some(pd) = self.spec.part_distinct {
                filter.reset(pd.value_kind.free_val());
            }
        }
        if let Some(scratch) = &mut self.distinct_scratch {
            scratch.renew(excess);
            if excess.takes(size_of::<PartDistinctScratch>()) {
                self.distinct_scratch = None;
            }
        }
    }

    /// Makes what the driver finds its groups in, before the first ones.
    fn open(&mut self) -> KernelResult<(&GroupSpec, &mut Source)> {
        if self.is_ended {
            return Err(ended());
        }
        let allocator = self.counted.allocator();
        let source = match &mut self.source {
            Some(source) => {
                source.ensure_groups(&self.spec, self.tier, allocator)?;
                source
            }
            none => none.insert(Source::boxed(
                &self.spec,
                self.tier,
                self.hash_seed,
                allocator,
            )?),
        };
        Ok((&self.spec, source))
    }

    pub(super) fn allocator(&self) -> &QdbAllocator {
        self.counted.allocator()
    }

    pub(super) fn tier(&self) -> Tier {
        self.tier
    }

    pub(super) fn is_ended(&self) -> bool {
        self.is_ended
    }

    pub(super) fn set_ended(&mut self, ended: bool) {
        self.is_ended = ended;
    }

    pub(super) fn add_seen_rows(&mut self, rows: usize) {
        self.seen_rows = self.seen_rows.saturating_add(rows);
    }

    pub(super) fn validate_push(&self, grouping: &Grouping) -> KernelResult<()> {
        if !std::ptr::eq(&*grouping.spec, &*self.spec) {
            return Err(KernelError::invalid("a driver of another GROUP BY"));
        }
        if self.is_ended {
            return Err(ended());
        }
        Ok(())
    }

    pub(super) fn ensure_open(&mut self) -> KernelResult<()> {
        let _ = self.open()?;
        Ok(())
    }

    pub(super) fn take_capped_scratch(
        &mut self,
        allocator: &QdbAllocator,
    ) -> KernelResult<Box<capped::CappedScratch, QdbAllocator>> {
        match self.capped_scratch.take() {
            Some(scratch) => Ok(scratch),
            None => Ok(Box::try_new_in(
                capped::CappedScratch::new(allocator),
                allocator.clone(),
            )?),
        }
    }

    pub(super) fn put_capped_scratch(&mut self, scratch: Box<capped::CappedScratch, QdbAllocator>) {
        self.capped_scratch = Some(scratch);
    }

    pub(super) fn table_group_count(&self) -> usize {
        self.source.as_deref().map_or(0, Source::table_groups)
    }

    pub(super) fn table_map_ref(&self) -> KernelResult<&crate::kernel::key_map::KeyMap> {
        let source = self.source.as_deref().ok_or_else(ended)?;
        let groups = source
            .groups
            .as_ref()
            .ok_or_else(|| KernelError::invalid("missing groups for capped admission"))?;
        Ok(groups.map())
    }

    /// Swaps Driver 0's `KeyMap` with `target` in O(1) without mutating `states`.
    pub(super) fn swap_table_map(
        &mut self,
        target: &mut crate::kernel::key_map::KeyMap,
    ) -> KernelResult<()> {
        let source = &mut **self.source.as_mut().ok_or_else(ended)?;
        let groups = source
            .groups
            .as_mut()
            .ok_or_else(|| KernelError::invalid("missing groups for capped admission"))?;
        groups.swap_map(target);
        Ok(())
    }

    pub(super) fn keys_mut(&mut self) -> KernelResult<&mut KeyReader> {
        self.keys
            .as_mut()
            .ok_or_else(|| KernelError::invalid("missing key reader for capped admission"))
    }

    /// # Safety
    /// `error` points to readable memory for the duration of this call.
    pub(super) unsafe fn record_failure(&mut self, error: CellError) -> KernelResult<()> {
        self.failure.clear();
        // SAFETY: forwarded to the caller.
        unsafe { self.failure.push(error) }
    }

    /// # Safety
    /// As for [`GroupDriver::add`].
    pub(super) unsafe fn add_batch_admitting(
        &mut self,
        spec: &GroupSpec,
        grouping: &Grouping,
        input: &GroupInput,
    ) -> KernelResult<Option<CellError>> {
        // SAFETY: forwarded to the caller.
        unsafe { self.add(spec, grouping, input) }
    }

    /// # Safety
    /// As for [`GroupDriver::add`].
    pub(super) unsafe fn probe_existing_admitting(
        &mut self,
        spec: &GroupSpec,
        key: &KeySpec,
        input: &GroupInput,
    ) -> KernelResult<(Option<CellError>, usize)> {
        // SAFETY: forwarded to the caller.
        let failure = unsafe { self.inputs.read(spec, input) }?;
        if failure.is_some() {
            return Ok((failure, 0));
        }
        let source = &mut **self.source.as_mut().ok_or_else(ended)?;
        let (Some(keys), Some(groups)) = (&mut self.keys, source.groups.as_deref_mut()) else {
            return Err(KernelError::invalid("missing groups for capped admission"));
        };
        let failure = unsafe {
            keys.read_columns(
                &key.shape,
                input.columns,
                &key.columns,
                input.rows,
                self.tier,
            )
        }?;
        if failure.is_some() {
            return Ok((failure, 0));
        }
        keys.fill_words(input.rows, SymbolKeys::Own, self.tier)?;
        let numbers = unsafe { groups.probe(keys, input.rows) }?;
        let miss = numbers
            .iter()
            .position(|&n| n == NO_NUMBER)
            .unwrap_or(input.rows);
        Ok((None, miss))
    }

    /// # Safety
    /// Follows a successful [`Self::probe_existing_admitting`] on the same `input` with `miss == rows`.
    pub(super) unsafe fn add_existing_admitting(
        &mut self,
        spec: &GroupSpec,
        input: &GroupInput,
        rows: usize,
    ) -> KernelResult<Option<CellError>> {
        let Source { groups, collected, .. } = &mut **self.source.as_mut().ok_or_else(ended)?;
        let Some(groups) = groups.as_deref() else {
            return Err(KernelError::invalid("missing groups for capped admission"));
        };
        let target = Target::Numbered {
            numbers: groups.numbers(rows),
            states: groups.states(),
        };
        // SAFETY: forwarded to the caller.
        unsafe { self.inputs.add(spec, input, target, &mut collected.heaps) }
    }

    /// # Safety
    /// Follows [`Self::probe_existing_admitting`] where `0..rows` all matched existing keys.
    pub(super) unsafe fn read_and_add_existing_admitting(
        &mut self,
        spec: &GroupSpec,
        input: &GroupInput,
        rows: usize,
    ) -> KernelResult<Option<CellError>> {
        // SAFETY: forwarded to the caller.
        let failure = unsafe { self.inputs.read(spec, input) }?;
        if failure.is_some() {
            return Ok(failure);
        }
        unsafe { self.add_existing_admitting(spec, input, rows) }
    }

    /// Ensures this driver owns a `Source` whose `groups.states` has `cap + 1` initialized empty
    /// rows (the `cap` admitted slots plus one unused dummy sink row at index `cap`), without
    /// allocating a `KeyMap` index on peer workers.
    pub(super) fn ensure_capped_states(
        &mut self,
        spec: &GroupSpec,
        cap: usize,
    ) -> KernelResult<()> {
        debug_assert!(!spec.has_growing_aggs);
        let need = cap + 1;
        let allocator = self.counted.allocator();
        let source = match &mut self.source {
            Some(source) => {
                source.ensure_groups(spec, self.tier, allocator)?;
                source
            }
            none => none.insert(Source::boxed(spec, self.tier, self.hash_seed, allocator)?),
        };
        let Some(groups) = source.groups.as_deref_mut() else {
            return Err(KernelError::invalid("missing groups for capped probe"));
        };
        let have = groups.states().len();
        if have == 0 {
            add_empty(groups.states_mut(), spec, need)?;
        } else if have == cap {
            // Driver 0 already holds `cap` admitted state rows from Phase 1; append the single
            // unused dummy sink row at index `cap` now that `STATE_FROZEN` is committed.
            add_empty(groups.states_mut(), spec, 1)?;
        } else if have != need {
            return Err(KernelError::invalid(format!(
                "unexpected driver group state count {have} for frozen cap {cap} (need {need})"
            )));
        }
        Ok(())
    }

    /// # Safety
    /// As for [`Inputs::read`].
    pub(super) unsafe fn read_inputs_only(
        &mut self,
        spec: &GroupSpec,
        input: &GroupInput,
    ) -> KernelResult<Option<CellError>> {
        // SAFETY: forwarded to the caller.
        unsafe { self.inputs.read(spec, input) }
    }

    /// # Safety
    /// Every slot in `slots` is `< states.len()`, and `input` columns are readable.
    pub(super) unsafe fn read_and_add_numbered_capped(
        &mut self,
        spec: &GroupSpec,
        input: &GroupInput,
        slots: &[u32],
    ) -> KernelResult<Option<CellError>> {
        // SAFETY: forwarded to the caller.
        let failure = unsafe { self.inputs.read(spec, input) }?;
        if failure.is_some() {
            return Ok(failure);
        }
        let Source { groups, collected, .. } = &mut **self.source.as_mut().ok_or_else(ended)?;
        let Some(groups) = groups.as_deref() else {
            return Err(KernelError::invalid("missing groups for capped probe"));
        };
        let target = Target::Numbered { numbers: slots, states: groups.states() };
        unsafe { self.inputs.add(spec, input, target, &mut collected.heaps) }
    }

    /// The error of the cell for which a call returned [`Progress::Failed`].
    pub fn failure(&self) -> Option<&CellError> {
        self.failure.records().first()
    }

    /// Whether the next batch goes to the partitions without a search for its groups.
    pub(super) fn is_skipping(&self) -> bool {
        matches!(self.pass, Pass::Skip { .. })
    }

    #[cfg(test)]
    pub(super) fn has_merger(&self) -> bool {
        self.merger.is_some()
    }

    /// Returns whether this driver has transitioned to single-stage partitioned distinct scatter.
    #[cfg(test)]
    pub(crate) fn is_part_distinct_active(&self) -> bool {
        self.source
            .as_deref()
            .is_some_and(|source| source.part_distinct().is_some())
    }

    /// Total rows that bypassed this driver's local hash table while in `Pass::Skip`.
    #[cfg(test)]
    pub(super) fn bypassed_rows(&self) -> usize {
        self.bypassed_rows
    }

    /// The rows that the driver merged itself, each as often as it did.
    #[cfg(test)]
    pub(super) fn merged_rows(&self) -> usize {
        let merger = self.merger.as_ref();
        merger.map_or(0, |merger| merger.input.merged_rows)
    }

    /// Estimated pre-filter scanned rows accumulated when `expected_rows` is filtered.
    #[cfg(test)]
    pub(super) fn scanned_rows(&self) -> usize {
        self.scanned_rows
    }

    /// Begins the morsel `morsel` of a GROUP BY without a key, to which the next batches
    /// belong. Each morsel has states of its own, which merge in the order of the morsels: so a
    /// sum of floating-point numbers has the same digits whatever drivers there are, as long as
    /// the morsels are the same. Several drivers need this for an aggregate that
    /// [merges in order](GroupSpec::merges_in_order), and none for others that are exact.
    pub fn begin(&mut self, morsel: usize) -> KernelResult<()> {
        let (spec, Source { collected, morsels, .. }) = self.open()?;
        if spec.keys.is_some() {
            return Err(KernelError::invalid("a GROUP BY with a key by morsels"));
        }
        morsels.begin(spec, morsel, &mut collected.heaps)
    }

    /// Adds any number of rows to the groups of the driver, which is one of `grouping`.
    ///
    /// # Safety
    /// The columns and the tokens of `input` describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), for the call.
    pub unsafe fn push(
        &mut self,
        grouping: &Grouping,
        input: &GroupInput,
    ) -> KernelResult<Progress> {
        loop {
            // SAFETY: forwarded to the caller.
            let progress = unsafe { self.push_step(grouping, input) }?;
            if progress != Progress::NotDone {
                return Ok(progress);
            }
        }
    }

    fn sync_hash_seed(&mut self, seed: u64) {
        self.hash_seed = seed;
        if let Some(source) = &mut self.source {
            for heap in source.collected.heaps.iter_mut() {
                if heap.allocated() == 0 {
                    heap.set_hash_seed(seed);
                }
            }
        }
    }

    /// Bounded cooperative version of [`GroupDriver::push`]. May return [`Progress::NotDone`]
    /// while compacting spilled partitions so the caller can check cancellation and call again
    /// with the same `grouping` and `input` (the input is already ingested before compaction
    /// starts, so re-entry only advances compaction).
    ///
    /// # Safety
    /// As for [`GroupDriver::push`].
    pub unsafe fn push_step(
        &mut self,
        grouping: &Grouping,
        input: &GroupInput,
    ) -> KernelResult<Progress> {
        if self.hash_seed != grouping.distinct_seed {
            self.sync_hash_seed(grouping.distinct_seed);
        }
        if self.compact_state.is_some() {
            return self.resume_compact(grouping);
        }
        if let Some(capped) = grouping.capped.as_deref() {
            match capped.state() {
                capped::STATE_ADMITTING => {
                    // SAFETY: forwarded to the caller.
                    return unsafe { capped::push_admitting(self, grouping, capped, input) };
                }
                capped::STATE_FROZEN => {
                    if let Some(frozen) = capped.frozen() {
                        // SAFETY: forwarded to the caller.
                        return unsafe { capped::push_frozen(self, grouping, frozen, input) };
                    }
                }
                _ => {}
            }
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.push_step_uncapped(grouping, input) }
    }

    /// Uncapped body of [`Self::push_step`], also used when Phase 1 falls back to uncapped mode.
    ///
    /// # Safety
    /// As for [`GroupDriver::push`].
    pub(super) unsafe fn push_step_uncapped(
        &mut self,
        grouping: &Grouping,
        input: &GroupInput,
    ) -> KernelResult<Progress> {
        let is_batch = input.rows <= BATCH_ROWS || !self.spec.reads_columns();
        let progress = if is_batch || self.inputs.takes_long(&self.spec, input) {
            // SAFETY: forwarded to the caller, as below.
            unsafe { self.push_batch(grouping, input) }?
        } else {
            let mut progress = Progress::NeedsInput;
            input.cut(BATCH_ROWS, &self.allocator().clone(), |batch| {
                progress = unsafe { self.push_batch(grouping, batch) }?;
                Ok(progress == Progress::NeedsInput)
            })?;
            progress
        };
        if progress != Progress::NeedsInput {
            return Ok(progress);
        }
        if self.needs_compact(grouping) {
            let is_part_distinct = !self.needs_collected_compact(grouping);
            self.compact_state = Some(CompactState {
                partition: 0,
                in_partition: None,
                is_part_distinct,
                checked_probe: false,
            });
            return self.resume_compact(grouping);
        }
        Ok(Progress::NeedsInput)
    }

    fn needs_collected_compact(&self, grouping: &Grouping) -> bool {
        let Some(source) = self.source.as_deref() else {
            return false;
        };
        if source.groups.is_none() || !source.collected.has_rows() {
            return false;
        }
        let threshold = self.compact_at.max(grouping.limits.compacted_rows);
        if source.collected.rows() < threshold {
            return false;
        }
        if self.allocator().query_limit().is_none() {
            let raw_expected = grouping.expected_rows() as usize;
            if raw_expected > 0 {
                let expected_rows = if grouping.is_expected_rows_filtered() && self.scanned_rows > 0
                {
                    ((raw_expected as u128 * self.seen_rows as u128) / self.scanned_rows as u128)
                        .min(usize::MAX as u128) as usize
                } else {
                    raw_expected
                };
                let per_driver = expected_rows / grouping.drivers.max(1);
                // Without a query memory limit, avoid compacting right near the end of a driver's
                // input: Stage-2 would immediately re-merge the compacted tables across drivers.
                // Guard with `<= 2 * per_driver` so a severely underestimated upstream hint falls
                // back to normal compaction instead of suppressing it indefinitely.
                if self.seen_rows <= per_driver.saturating_mul(2) {
                    let driver_rows = per_driver.max(self.seen_rows);
                    if driver_rows.saturating_sub(self.seen_rows) < threshold.saturating_mul(2) {
                        return false;
                    }
                }
            }
        }
        true
    }

    fn needs_part_distinct_compact(&self, grouping: &Grouping) -> bool {
        let Some(source) = self.source.as_deref() else {
            return false;
        };
        source.part_distinct().is_some_and(|pd| {
            pd.rows()
                >= self
                    .part_distinct_compact_at
                    .max(grouping.limits.compacted_rows)
        })
    }

    fn needs_compact(&self, grouping: &Grouping) -> bool {
        self.needs_collected_compact(grouping) || self.needs_part_distinct_compact(grouping)
    }

    fn resume_compact(&mut self, grouping: &Grouping) -> KernelResult<Progress> {
        let spec = &*grouping.spec;
        if !std::ptr::eq(spec, &*self.spec) {
            return Err(KernelError::invalid("a driver of another GROUP BY"));
        }
        if self.is_ended {
            return Err(ended());
        }
        self.is_ended = true;
        let progress = self.compact_step(
            spec,
            grouping.effective_partitioning(),
            grouping.limits.compacted_rows,
        )?;
        self.is_ended = false;
        Ok(progress)
    }

    /// # Safety
    /// As for [`GroupDriver::push`].
    unsafe fn push_batch(
        &mut self,
        grouping: &Grouping,
        input: &GroupInput,
    ) -> KernelResult<Progress> {
        if input.rows == 0 && !self.is_ended {
            return Ok(Progress::NeedsInput);
        }
        // drivers share the spec: one that counted its references would keep others waiting
        let spec = &*grouping.spec;
        if !std::ptr::eq(spec, &*self.spec) {
            return Err(KernelError::invalid("a driver of another GROUP BY"));
        }
        let has_morsel = !self.open()?.1.morsels.numbers.is_empty();
        if spec.merges_in_order && grouping.drivers > 1 && !has_morsel {
            return Err(KernelError::invalid(
                "an aggregate that needs the order of its rows, by several drivers",
            ));
        }
        if grouping.drivers > 1
            && self.seen_rows == 0
            && matches!(self.pass, Pass::Group { limit: 0 })
            && spec.keys.is_some()
            && spec.part_distinct.is_none()
        {
            let skip_hint = grouping.high_card_skip_limit.load(Ordering::Relaxed);
            if skip_hint != 0 {
                let sample_limit = skip_hint - 1;
                if sample_limit > 0 {
                    self.apart.sample.begin(sample_limit)?;
                }
                self.pass = Pass::Skip {
                    rows: grouping.limits.skipped_rows,
                    limit: sample_limit,
                };
            }
        }
        self.is_ended = true;
        // SAFETY: forwarded to the caller.
        let failure = unsafe { self.add(spec, grouping, input) }?;
        if let Some(error) = failure {
            self.failure.clear();
            // SAFETY: the data of the error lies in the batch.
            unsafe { self.failure.push(error) }?;
            return Ok(Progress::Failed);
        }
        // SAFETY: `self.add` validated every read column's `index` pointer and length `input.rows`.
        unsafe { self.observe_filter_span(spec, grouping, input) };
        self.adapt(spec, grouping, input.rows)?;
        self.maybe_activate_part_distinct(spec, grouping)?;
        self.is_ended = false;
        Ok(Progress::NeedsInput)
    }

    /// Transitions this driver from per-group `Set<S>` states to radix-partitioned distinct
    /// scatter once its `COUNT(DISTINCT)` heap crosses [`part_distinct::SWITCH_HEAP_BYTES`] and
    /// either pairs are mostly new (`>= 20%` of seen rows) or the heap reaches the per-driver
    /// distinct memory budget.
    fn maybe_activate_part_distinct(
        &mut self,
        spec: &GroupSpec,
        grouping: &Grouping,
    ) -> KernelResult<()> {
        let Some(pd) = spec.part_distinct else {
            return Ok(());
        };
        if self.is_skipping()
            || grouping
                .capped
                .as_deref()
                .is_some_and(|c| c.state() != capped::STATE_DISABLED)
        {
            return Ok(());
        }
        let allocator = self.counted.allocator().clone();
        let Some(source) = self.source.as_deref_mut() else {
            return Ok(());
        };
        if source.part_distinct().is_some() {
            return Ok(());
        }
        let distinct_bytes = source
            .collected
            .heaps
            .get(pd.agg_index)
            .map_or(0, Heap::allocated);
        if distinct_bytes < self.distinct_check_bytes {
            return Ok(());
        }
        let dist_part = part_distinct::distinct_partitioning(allocator.query_limit());
        if !allocator.has_room(part_distinct::min_switch_room(dist_part)) {
            return Ok(());
        }
        const L2_DISTINCT_BUDGET: usize = 2 * 1024 * 1024;
        let total_budget = match allocator.query_limit() {
            Some(limit) => limit / 4,
            None => DEFAULT_DRIVERS_TABLE_BUDGET,
        };
        let driver_distinct_budget = (total_budget / grouping.drivers.max(1))
            .min(MAX_DRIVER_TABLE_BUDGET)
            .min(L2_DISTINCT_BUDGET);
        if distinct_bytes < driver_distinct_budget {
            let total_pairs = source.count_distinct_pairs(spec, pd, self.tier, &allocator)?;
            if total_pairs.saturating_mul(16) < self.seen_rows {
                // Over 93.75% of rows hit existing `(group_key, value)` pairs and the per-group
                // sets still fit L2: keep them in place instead of scattering into partitions.
                self.distinct_check_bytes = distinct_bytes
                    .saturating_mul(2)
                    .max(distinct_bytes.saturating_add(part_distinct::SWITCH_HEAP_BYTES))
                    .min(driver_distinct_budget);
                return Ok(());
            }
        }
        source.activate_part_distinct(spec, pd, dist_part, grouping.distinct_seed, &allocator)?;
        self.part_distinct_compact_at = 0;
        self.part_distinct_p0_unique = 0;
        let free_val = pd.value_kind.free_val();
        match &mut self.distinct_filter {
            Some(filter) => filter.reset(free_val),
            none => *none = Some(L1PairFilter::new_boxed(free_val, &allocator)?),
        }
        Ok(())
    }

    /// Estimates pre-filter scanned rows for this batch when `grouping.is_expected_rows_filtered()`
    /// is set, by inspecting the monotonic selection index span of the first non-absent indexed
    /// key column.
    ///
    /// # Safety
    /// Must only be called after `self.add` succeeded on `input`, validating every non-`ABSENT`
    /// key column's `index` pointer and length `input.rows`.
    unsafe fn observe_filter_span(
        &mut self,
        spec: &GroupSpec,
        grouping: &Grouping,
        input: &GroupInput,
    ) {
        if !grouping.is_expected_rows_filtered() || input.rows == 0 {
            return;
        }
        let Some(key) = spec.keys.as_ref() else {
            return;
        };
        let rows = input.rows;
        let mut span = rows;
        let read_col = key
            .columns
            .iter()
            .copied()
            .filter_map(|col| input.columns.get(col as usize))
            .find(|desc| {
                !matches!(desc.layout, layout::ABSENT | layout::UNREAD) && desc.index != 0
            });
        if let Some(desc) = read_col {
            if rows >= 2 && desc.index.is_multiple_of(align_of::<u32>() as u64) {
                // SAFETY: `self.add` already validated `rows` u32 indices at `desc.index` for
                // every non-`ABSENT` key column.
                let indices = unsafe { std::slice::from_raw_parts(desc.index as *const u32, rows) };
                if let Some(est) = monotonic_index_span(indices) {
                    span = est.max(rows);
                }
            }
        }
        self.scanned_rows = self.scanned_rows.saturating_add(span);
    }

    /// # Safety
    /// As for [`GroupDriver::push`].
    unsafe fn add(
        &mut self,
        spec: &GroupSpec,
        grouping: &Grouping,
        input: &GroupInput,
    ) -> KernelResult<Option<CellError>> {
        // SAFETY: forwarded to the caller, in the whole function.
        let failure = unsafe { self.inputs.read(spec, input) }?;
        if failure.is_some() {
            return Ok(failure);
        }
        let is_skipping = self.is_skipping();
        let Self {
            keys,
            inputs,
            source,
            apart,
            counted,
            tier,
            distinct_filter,
            ..
        } = self;
        let allocator = counted.allocator();
        let source = &mut **source.as_mut().ok_or_else(ended)?;
        let Source { groups, collected, morsels, .. } = source;
        let (Some(keys), Some(groups), Some(key)) = (keys, groups.as_deref_mut(), &spec.keys)
        else {
            let heaps = &mut collected.heaps;
            if morsels.numbers.is_empty() {
                morsels.begin(spec, 0, heaps)?;
            }
            let states = &morsels.states;
            let last = states.row(states.len() - 1);
            let target = if states.len() == 1 {
                Target::One(last)
            } else {
                Target::Morsel { driver: states.row(0), morsel: last }
            };
            return unsafe { inputs.add(spec, input, target, heaps) };
        };
        let (columns, rows) = (input.columns, input.rows);
        keys.leave_texts(&key.columns, input.lasting)?;
        let has_part_distinct = collected
            .spilled
            .as_deref()
            .is_some_and(|s| s.part_distinct.is_some());
        let pd_active = spec.part_distinct.filter(|_| has_part_distinct);
        if pd_active.is_none()
            && !is_skipping
            && unsafe { groups.find_known(spec, keys, columns, rows) }?
        {
            let (numbers, states) = (groups.numbers(rows), groups.states());
            let target = Target::Numbered { numbers, states };
            return unsafe { inputs.add(spec, input, target, &mut collected.heaps) };
        }
        let failure = unsafe { keys.read_columns(&key.shape, columns, &key.columns, rows, *tier) }?;
        if failure.is_some() {
            return Ok(failure);
        }
        if let Some(pd) = pd_active {
            let filter = match distinct_filter.as_deref_mut() {
                Some(filter) => filter,
                None => distinct_filter.insert(L1PairFilter::new_boxed(
                    pd.value_kind.free_val(),
                    allocator,
                )?),
            };
            let (sibling_err, used_dict, used_apart) = if !is_skipping {
                let had_pending_dict = keys.has_pending_dict();
                let (numbers, states) = unsafe { groups.find(spec, keys, rows) }?;
                let target = Target::Numbered { numbers, states };
                let err = unsafe {
                    inputs.add_skipping(
                        spec,
                        input,
                        target,
                        &mut collected.heaps,
                        Some(pd.agg_index),
                    )
                }?;
                (err, had_pending_dict, false)
            } else {
                let partitioning = grouping.effective_partitioning();
                let texts = groups.texts();
                let spilled = collected.spilled_mut()?;
                let partitions = spilled.ensure_rows(partitioning, spec.row_size(), allocator)?;
                let target =
                    unsafe { apart.add(spec, partitioning, keys, rows, partitions, texts) }?;
                let err = unsafe {
                    inputs.add_skipping(
                        spec,
                        input,
                        target,
                        &mut collected.heaps,
                        Some(pd.agg_index),
                    )
                }?;
                (err, false, true)
            };
            if inputs.condition_sel(pd.condition_index, rows).is_empty() {
                return Ok(sibling_err.map(|(err, _)| err));
            }
            unsafe { inputs.load_input(spec, pd.input_index, input) }?;
            let sel = inputs.condition_sel(pd.condition_index, rows);
            let distinct_err = if !inputs.is_intact() {
                first_distinct_error(inputs.input_errors(pd.input_index), sel)
            } else {
                None
            };
            if sibling_err.is_some() || distinct_err.is_some() {
                return Ok(earliest_cell_error(sibling_err, distinct_err, pd.agg_index));
            }
            let Some(distinct_vec) = inputs.arg_vector(spec, pd.input_index) else {
                return Err(KernelError::invalid("missing distinct input vector"));
            };
            let Some(pd_source) = collected
                .spilled
                .as_deref_mut()
                .and_then(|s| s.part_distinct.as_deref_mut())
            else {
                return Err(KernelError::invalid("missing partitioned distinct source"));
            };
            let key_source = if used_apart {
                KeySource::Words(keys.chunks())
            } else if used_dict {
                KeySource::Stored {
                    numbers: groups.numbers(rows),
                    run: groups.run(),
                    key_form: pd.key_form,
                }
            } else if let Some(ints) = keys.integers().filter(|s| s.len() >= rows) {
                KeySource::I32(ints)
            } else {
                KeySource::Words(keys.chunks())
            };
            part_distinct::push_batch(
                pd,
                key_source,
                distinct_vec,
                sel,
                rows,
                pd_source,
                filter,
                *tier,
            )?;
            return Ok(None);
        }
        if !is_skipping {
            let (numbers, states) = unsafe { groups.find(spec, keys, rows) }?;
            let target = Target::Numbered { numbers, states };
            return unsafe { inputs.add(spec, input, target, &mut collected.heaps) };
        }
        let partitioning = grouping.effective_partitioning();
        let texts = groups.texts();
        if let Some(arg_row) = spec.arg_row.as_ref() {
            if inputs.is_intact() && inputs.has_all_conditions_active() {
                keys.fill_words(rows, SymbolKeys::Own, *tier)?;
                if apart.should_use_arg_rows(spec, arg_row, keys, rows) {
                    let spilled = collected.spilled_mut()?;
                    let (arg_partitions, swwc, spilled_bytes) = spilled.ensure_arg_rows_with_swwc(
                        partitioning,
                        arg_row.row_size,
                        !spec.merges_in_order,
                        allocator,
                    )?;
                    unsafe {
                        apart.add_arg_rows(
                            spec,
                            arg_row,
                            partitioning,
                            keys,
                            inputs,
                            input,
                            arg_partitions,
                            swwc,
                            spilled_bytes,
                            texts,
                        )?;
                    }
                    return Ok(None);
                }
                let spilled = collected.spilled_mut()?;
                let partitions = spilled.ensure_rows(partitioning, spec.row_size(), allocator)?;
                let target =
                    unsafe { apart.add_filled(spec, partitioning, keys, rows, partitions, texts) }?;
                return unsafe { inputs.add(spec, input, target, &mut collected.heaps) };
            }
        }
        if spec.aggregations.is_empty() && inputs.is_intact() {
            keys.fill_words(rows, SymbolKeys::Own, *tier)?;
            let spilled = collected.spilled_mut()?;
            if !apart.is_run_heavy(keys, rows) {
                let (partitions, swwc, spilled_bytes) = spilled.ensure_rows_with_swwc(
                    partitioning,
                    spec.row_size(),
                    !spec.merges_in_order,
                    allocator,
                )?;
                // SAFETY: `keys` words are filled and `spec.state_size == 0`.
                unsafe {
                    apart.add_keys_only(
                        spec,
                        partitioning,
                        keys,
                        rows,
                        partitions,
                        swwc,
                        spilled_bytes,
                        texts,
                    )?;
                }
                return Ok(None);
            }
            let partitions = spilled.ensure_rows(partitioning, spec.row_size(), allocator)?;
            let target =
                unsafe { apart.add_filled(spec, partitioning, keys, rows, partitions, texts) }?;
            return unsafe { inputs.add(spec, input, target, &mut collected.heaps) };
        }
        let spilled = collected.spilled_mut()?;
        let partitions = spilled.ensure_rows(partitioning, spec.row_size(), allocator)?;
        let target = unsafe { apart.add(spec, partitioning, keys, rows, partitions, texts) }?;
        unsafe { inputs.add(spec, input, target, &mut collected.heaps) }
    }

    /// Decides what to do with the next batch after one of `rows` rows.
    fn adapt(&mut self, spec: &GroupSpec, grouping: &Grouping, rows: usize) -> KernelResult<()> {
        self.seen_rows = self.seen_rows.saturating_add(rows);
        if matches!(self.pass, Pass::Skip { .. }) {
            self.bypassed_rows = self.bypassed_rows.saturating_add(rows);
        }
        let query_limit = self.allocator().query_limit();
        let seen_rows = self.seen_rows;
        let scanned_rows = self.scanned_rows;
        let Self { pass, source, apart, prev_est_groups, .. } = self;
        let Source { groups, collected, .. } = &mut **source.as_mut().ok_or_else(ended)?;
        let Some(groups) = groups.as_deref_mut() else {
            return Ok(());
        };
        let limits = grouping.limits;
        let cap = limits.max_groups.max(limits.watched_groups);
        let is_shared = grouping.drivers > 1;
        let known_bound = grouping.key_cardinality_bound() as usize;
        let raw_expected = grouping.expected_rows() as usize;
        let expected_rows =
            if raw_expected > 0 && grouping.is_expected_rows_filtered() && scanned_rows > 0 {
                ((raw_expected as u128 * seen_rows as u128) / scanned_rows as u128)
                    .min(usize::MAX as u128) as usize
            } else {
                raw_expected
            };
        let driver_rows = if expected_rows > 0 {
            (expected_rows / grouping.drivers.max(1)).max(seen_rows)
        } else {
            seen_rows
        };
        let is_single_arg_lines = !spec.has_growing_aggs
            && spec.arg_row.is_some()
            && spec.keys.as_ref().is_some_and(|k| k.columns.len() == 1);
        let budget_for = |cand_groups: Option<usize>| -> (bool, usize, usize) {
            let is_array = match cand_groups {
                Some(cand) => groups.is_array_candidate(cand),
                None => groups.is_array(),
            };
            let index_bytes = if is_array { 4usize } else { 32usize };
            let base_bytes_per_group = spec.row_size().saturating_add(index_bytes).max(1);
            let mut min_ratio = min_ratio_for(spec, is_array);
            // When a single-column fixed `arg_row` `Lines` table would exceed `2 * L2`, Stage-1
            // cache misses and Stage-2 merge footprint scale with `drivers * G`; require triple
            // the reduction ratio before keeping it out-of-L2.
            if !is_array && is_single_arg_lines {
                if let Some(cand) = cand_groups {
                    if cand.saturating_mul(base_bytes_per_group)
                        > merge_l2_bytes().saturating_mul(2)
                    {
                        min_ratio = min_ratio.saturating_mul(3);
                    }
                }
            }
            // Under a query memory limit, account for power-of-2 capacity headroom on both the
            // row array and index so concurrent drivers stay within their combined budget.
            let bytes_per_group = if query_limit.is_some() {
                base_bytes_per_group.saturating_mul(2)
            } else {
                base_bytes_per_group
            };
            let total_budget = match query_limit {
                Some(limit) if is_array => limit / 3,
                Some(limit) => limit / 4,
                None => DEFAULT_DRIVERS_TABLE_BUDGET,
            };
            let driver_budget =
                (total_budget / grouping.drivers.max(1)).min(MAX_DRIVER_TABLE_BUDGET);
            let hard_cap = if is_array {
                MAX_DYNAMIC_ARRAY_GROUPS
            } else {
                MAX_DYNAMIC_LINE_GROUPS
            };
            let mem_max_groups = (driver_budget / bytes_per_group).min(hard_cap);
            (is_array, min_ratio, mem_max_groups)
        };
        *pass = match *pass {
            Pass::Group { limit } if groups.len() < limit.max(limits.run_groups) => {
                return Ok(());
            }
            Pass::Group { limit } => {
                // Static SYMBOL dictionary bound: if the entire dictionary fits the driver's
                // memory share and meets the reduction ratio (or fits `cap` with unknown rows),
                // keep the direct table without guessing or spilling.
                if known_bound > 0 && limit == 0 {
                    let (_, min_ratio, mem_max_groups) = budget_for(Some(known_bound));
                    let has_known_reduction = if expected_rows > 0 {
                        driver_rows >= known_bound.saturating_mul(min_ratio)
                    } else {
                        known_bound <= cap
                    };
                    if known_bound <= mem_max_groups && has_known_reduction {
                        *pass = Pass::Group { limit: known_bound.saturating_add(1) };
                        return Ok(());
                    }
                }
                Pass::Watch { known: groups.len(), rows: 0, runs: 0, old: 0 }
            }
            Pass::Watch { known, rows: seen, runs, old } => {
                let (new_runs, old_runs) = count_runs(groups.numbers(rows), known as u32);
                let (rows, runs, old) = (seen + rows, runs + new_runs, old + old_runs);
                let added = groups.len() - known;
                let are_all_new = added * 5 >= runs * 4;
                let grace_cap = cap.saturating_mul(2);
                if rows < limits.watched_rows {
                    Pass::Watch { known, rows, runs, old }
                } else {
                    // Estimate distinct groups `G` via Lincoln-Petersen mark-recapture over the
                    // fixed `known` set. When `old == 0`, every run was unseen so `G` is treated
                    // as unbounded (or bounded by `known_bound` when set).
                    let raw_est = if old > 0 {
                        ((known as u128 * runs as u128) / old as u128).min(usize::MAX as u128)
                            as usize
                    } else {
                        usize::MAX
                    };
                    let est_groups = if known_bound > 0 {
                        raw_est.min(known_bound)
                    } else {
                        raw_est
                    }
                    .max(groups.len());
                    // When `est_groups == usize::MAX` (no repeats seen yet and no dictionary bound),
                    // only treat the map as an `Array` if it is currently using `Index::Array`: a
                    // `Lines` map only observed the first batch's key range before switching out of
                    // `Array`, so `is_array_candidate` on that stale range can overestimate density.
                    let array_probe_groups = if est_groups == usize::MAX {
                        (known_bound > 0).then_some(known_bound)
                    } else {
                        Some(est_groups)
                    };
                    let (_, min_ratio, mem_max_groups) = budget_for(array_probe_groups);
                    // Guard against hot+cold Zipf tails where a small hot set keeps `old` high
                    // while cold unique keys keep inflating `est_groups` proportionally to `known`.
                    let is_diverging = groups.len() >= cap
                        && *prev_est_groups > 0
                        && added * 10 >= runs
                        && est_groups > prev_est_groups.saturating_mul(8) / 5;
                    let has_reduction = est_groups < usize::MAX
                        && driver_rows >= est_groups.saturating_mul(min_ratio);
                    let is_within_memory =
                        est_groups <= mem_max_groups && groups.len() < mem_max_groups;
                    let is_kept = (is_shared || query_limit.is_some())
                        && has_reduction
                        && is_within_memory
                        && !is_diverging
                        && (old >= MIN_RECAPTURE_HITS || groups.len() >= cap);

                    // Dynamic sample limit: let `Sample` recognize cyclic keys beyond the fixed
                    // L2 `cap` whenever a table of that size fits the driver's budget and
                    // `driver_rows / min_ratio` justifies keeping it.
                    let reduction_cap = if expected_rows > 0 {
                        driver_rows / min_ratio
                    } else {
                        (driver_rows / min_ratio).max(cap)
                    };
                    let mut sample_limit =
                        mem_max_groups.min(reduction_cap).min(limits.skipped_rows);
                    if known_bound > 0 {
                        sample_limit = sample_limit.min(known_bound);
                    }

                    if groups.len() < limits.watched_groups
                        && (is_kept || !(are_all_new && (is_shared || 2 * runs <= rows)))
                    {
                        // the table of a lone driver is the result, and only a run of several rows
                        // costs less without it
                        Pass::Group { limit: limits.watched_groups }
                    } else if groups.len() < cap && (is_kept || old * 10 >= runs) {
                        // the table fits its cache budget and still finds what it has
                        Pass::Group { limit: (2 * groups.len()).min(cap) }
                    } else if is_kept {
                        // high reduction ratio (N/G >= 5, or >= 2 for dense INT array) and fits
                        // driver memory share: grow the table instead of spilling early
                        *prev_est_groups = est_groups;
                        let next_limit = (2 * groups.len())
                            .max(cap.saturating_mul(2))
                            .min(mem_max_groups);
                        Pass::Group { limit: next_limit }
                    } else if added * 100 < runs && groups.len() < grace_cap {
                        // nearly all keys are already in the table (<1% new); keep it without spilling
                        Pass::Group {
                            limit: groups
                                .len()
                                .saturating_add(limits.watched_groups)
                                .min(grace_cap),
                        }
                    } else {
                        if are_all_new && is_shared {
                            // Broadcast high-cardinality bypass so late-joining sibling drivers
                            // jump straight into `Pass::Skip` from batch 0 instead of building
                            // disposable Stage-1 local tables.
                            grouping
                                .high_card_skip_limit
                                .store(sample_limit.saturating_add(1), Ordering::Relaxed);
                        }
                        *prev_est_groups = 0;
                        collected.add(
                            spec,
                            grouping.effective_partitioning(),
                            cap.min(mem_max_groups),
                            groups,
                        )?;
                        if are_all_new {
                            if is_shared || query_limit.is_some() {
                                // Release the now-empty table's index, key, and state buffers when
                                // entering bypass so drivers do not retain idle local hash tables
                                // alongside partitioned spill buffers.
                                groups.free_table();
                            }
                            if (is_shared || expected_rows > 0) && sample_limit > 0 {
                                apart.sample.begin(sample_limit)?;
                            }
                            Pass::Skip { rows: limits.skipped_rows, limit: sample_limit }
                        } else {
                            // hot keys keep hit rate high while cold keys exceed the local cap:
                            // restart from an empty local table so hot keys keep collapsing
                            Pass::Group { limit: 0 }
                        }
                    }
                }
            }
            Pass::Skip { rows: left, limit } if apart.sample.finds_repeats() => {
                // Estimate total distinct keys from sampled hits/misses so key sets up to 2x
                // `sample_limit` do not bounce back to a local table prematurely (M1).
                let est_keys = apart.sample.estimated_keys().unwrap_or(usize::MAX);
                let (_, min_ratio, mem_max_groups) = budget_for(Some(est_keys));
                let fits_budget = est_keys <= mem_max_groups && est_keys <= limit;
                let pays_off = expected_rows == 0
                    || driver_rows.saturating_sub(seen_rows)
                        >= est_keys.saturating_mul(min_ratio.saturating_sub(1).max(1));
                if fits_budget && pays_off {
                    apart.sample.end();
                    let next_limit = est_keys
                        .saturating_mul(2)
                        .max(limits.watched_groups)
                        .min(limit)
                        .max(1);
                    Pass::Group { limit: next_limit }
                } else if left > rows {
                    Pass::Skip { rows: left - rows, limit }
                } else if (is_shared || expected_rows > 0) && limit > 0 {
                    apart.sample.begin(limit)?;
                    Pass::Skip { rows: limits.skipped_rows, limit }
                } else {
                    apart.sample.end();
                    Pass::Group { limit: LATER * limits.run_groups }
                }
            }
            Pass::Skip { rows: left, limit } if left > rows => {
                Pass::Skip { rows: left - rows, limit }
            }
            Pass::Skip { limit, .. } => {
                if (is_shared || expected_rows > 0) && limit > 0 {
                    // Re-arm the L1-resident hash sample instead of unconditionally rebuilding a
                    // large local hash table: high-cardinality inputs stay in bypass with minimal
                    // overhead while distribution shifts to repeating keys recapture into `Pass::Group`.
                    apart.sample.begin(limit)?;
                    Pass::Skip { rows: limits.skipped_rows, limit }
                } else {
                    apart.sample.end();
                    Pass::Group { limit: LATER * limits.run_groups }
                }
            }
        };
        Ok(())
    }

    /// Merges the rows by partition into the groups that the driver merged before, so that they
    /// take memory for the keys and not for the rows. These groups stay where they are: each row
    /// moves once, however many of them there are. A partition is a sample of the keys: when
    /// more than one row in four of the first one has a new key, the others keep their rows.
    ///
    /// Runs in bounded row quanta (`COMPACT_STEP_ROWS`) so long compactions yield
    /// [`Progress::NotDone`] for cancellation checks without losing progress.
    fn compact_step(
        &mut self,
        spec: &GroupSpec,
        partitioning: Partitioning,
        compacted_rows: usize,
    ) -> KernelResult<Progress> {
        const COMPACT_STEP_ROWS: usize = 65_536;
        let has_query_limit = self.allocator().query_limit().is_some();
        let mut state = self.compact_state.unwrap_or(CompactState {
            partition: 0,
            in_partition: None,
            is_part_distinct: false,
            checked_probe: false,
        });
        let allocator = &self.allocator().clone();
        if state.is_part_distinct {
            let Some(pd) = spec.part_distinct else {
                self.compact_state = None;
                return Ok(Progress::NeedsInput);
            };
            let source = &mut **self.source.as_mut().ok_or_else(ended)?;
            let Some(pd_source) = source.part_distinct_mut() else {
                self.compact_state = None;
                return Ok(Progress::NeedsInput);
            };
            let scratch = match &mut self.distinct_scratch {
                Some(scratch) => scratch.as_mut(),
                none => none
                    .insert(Box::try_new_in(
                        PartDistinctScratch::new(pd, allocator),
                        allocator.clone(),
                    )?)
                    .as_mut(),
            };
            let total_partitions = pd_source.partition_count();
            let mut processed_rows = 0usize;
            while state.partition < total_partitions {
                let (input_rows, unique_rows) = part_distinct::compact_partition(
                    pd,
                    pd_source,
                    state.partition,
                    self.tier,
                    scratch,
                    allocator,
                )?;
                processed_rows = processed_rows.saturating_add(input_rows);
                if !state.checked_probe && input_rows > 0 {
                    state.checked_probe = true;
                    let prev_unique = if state.partition == 0 {
                        let prev = self.part_distinct_p0_unique;
                        self.part_distinct_p0_unique = unique_rows;
                        prev
                    } else {
                        0
                    };
                    let new_input_rows = input_rows.saturating_sub(prev_unique);
                    let unique_new = unique_rows.saturating_sub(prev_unique);
                    let skip_rest = if has_query_limit {
                        new_input_rows > 0 && unique_new.saturating_mul(2) > new_input_rows
                    } else {
                        // Without a memory limit, only pay for mid-scan compaction when it sheds
                        // at least 75% duplicate pairs (avoids wasted extra pass on moderate
                        // repetition queries such as ClickBench Q09/Q10).
                        new_input_rows > 0 && unique_new.saturating_mul(4) > new_input_rows
                    };
                    if skip_rest {
                        self.part_distinct_compact_at = if has_query_limit {
                            pd_source
                                .rows()
                                .saturating_add((compacted_rows / 2).max(256))
                        } else {
                            pd_source.rows().saturating_mul(2)
                        };
                        self.compact_state = None;
                        if has_query_limit {
                            self.distinct_scratch = None;
                        }
                        return Ok(Progress::NeedsInput);
                    }
                }
                state.partition += 1;
                if state.partition < total_partitions && processed_rows >= COMPACT_STEP_ROWS {
                    self.compact_state = Some(state);
                    return Ok(Progress::NotDone);
                }
            }
            self.part_distinct_compact_at = if has_query_limit {
                pd_source.rows().saturating_add(compacted_rows.max(4_096))
            } else {
                pd_source.rows().saturating_mul(2).max(compacted_rows)
            };
            self.compact_state = None;
            if has_query_limit {
                self.distinct_scratch = None;
            }
            return Ok(Progress::NeedsInput);
        }
        let input = &mut Merger::of(&mut self.merger, spec, self.tier, allocator)?.input;
        if state.partition == 0 && state.in_partition.is_none() {
            input.last = None;
        }
        let Source { groups, collected: own, .. } =
            &mut **self.source.as_mut().ok_or_else(ended)?;
        let Some(table) = groups.as_deref_mut() else {
            self.compact_state = None;
            return Ok(Progress::NeedsInput);
        };
        if !own.has_rows() && state.in_partition.is_none() {
            self.compact_state = None;
            return Ok(Progress::NeedsInput);
        }
        if state.partition == 0 && state.in_partition.is_none() {
            if let Some(spilled) = own.spilled.as_deref_mut() {
                spilled.flush_all(self.tier)?;
            }
        }
        let total_partitions = partitioning.count();
        if own.merged.len() < total_partitions {
            own.merged.resize_with(total_partitions, || None)?;
        }
        let arg_row_size = spec.arg_row.as_ref().map_or(0, |a| a.row_size);
        let mut processed_rows = 0usize;
        while state.partition < total_partitions {
            let partition = state.partition;
            let groups = match &mut own.merged[partition] {
                Some(groups) => groups,
                none => none.insert(Groups::of_partition(spec, self.tier, allocator)?),
            };
            let (known, count) = match state.in_partition {
                Some(pair) => pair,
                None => {
                    let known = groups.len();
                    let (state_count, arg_count) = match own.spilled.as_deref_mut() {
                        Some(spilled) => {
                            let s = match &mut spilled.rows {
                                Some(rows) => rows.take(
                                    partitioning,
                                    partition,
                                    spec.row_size(),
                                    &mut input.buffers,
                                )?,
                                None => 0,
                            };
                            let a = match &mut spilled.arg_rows {
                                Some(arg_rows) if arg_row_size > 0 => arg_rows.take(
                                    partitioning,
                                    partition,
                                    arg_row_size,
                                    &mut input.arg_buffers,
                                )?,
                                _ => 0,
                            };
                            (s, a)
                        }
                        None => (0, 0),
                    };
                    let count = state_count + arg_count;
                    if count == 0 && partition > 0 {
                        state.partition += 1;
                        continue;
                    }
                    state.in_partition = Some((known, count));
                    (known, count)
                }
            };
            let budget = COMPACT_STEP_ROWS.saturating_sub(processed_rows).max(1);
            let (done_rows, is_done) =
                input.merge_into_step(groups, spec, table.has_texts(), &mut own.heaps, budget)?;
            processed_rows = processed_rows.saturating_add(done_rows);
            if !is_done {
                self.compact_state = Some(state);
                return Ok(Progress::NotDone);
            }
            groups.rest();
            let new_keys = groups.len() - known;
            let skip_rest = if has_query_limit {
                // Under a query memory limit, defer compaction when partition 0 had rows and > 50%
                // of them were brand new (where `Lines` hash tables would expand memory above raw
                // rows), while staying twice as eager to compact as the unlimited 25% threshold.
                count > 0 && new_keys.saturating_mul(2) > count
            } else {
                new_keys.saturating_mul(4) > count
            };
            if partition == 0 && skip_rest {
                self.compact_at = if has_query_limit {
                    own.rows().saturating_add((compacted_rows / 2).max(256))
                } else {
                    2 * own.rows()
                };
                self.compact_state = None;
                return Ok(Progress::NeedsInput);
            }
            state.partition += 1;
            state.in_partition = None;
            if state.partition < total_partitions && processed_rows >= COMPACT_STEP_ROWS {
                self.compact_state = Some(state);
                return Ok(Progress::NotDone);
            }
        }
        // no row is left that points at them
        table.clear_texts();
        // as many rows as groups bring those of a partition to the caches together; under a query
        // memory limit, cap the next buffer at `compacted_rows` so buffered rows stay bounded
        self.compact_at = if has_query_limit {
            own.merged().min(compacted_rows)
        } else {
            own.merged()
        };
        self.compact_state = None;
        Ok(Progress::NeedsInput)
    }

    /// Ends the input of the driver, and hands over what it found, if it found any.
    fn finish(&mut self) -> KernelResult<Option<Found>> {
        if self.is_ended {
            return Err(ended());
        }
        self.is_ended = true;
        let is_mid_partition = self
            .compact_state
            .take()
            .is_some_and(|state| state.in_partition.is_some());
        if let Some(merger) = &mut self.merger {
            merger.input.reset_partition();
            merger.input.last = None;
            merger.inplace.last_ratio = None;
        }
        let has_query_limit = self.allocator().query_limit().is_some();
        if has_query_limit {
            // Drop compaction scratch before cross-driver merge so finished drivers do not retain
            // idle `Merger` / `PartDistinctScratch` buffers alongside other drivers under a limit.
            self.merger = None;
            self.distinct_scratch = None;
        }
        if is_mid_partition {
            return Err(KernelError::invalid(
                "a driver of a GROUP BY ended mid-partition compaction",
            ));
        }
        if let Some(source) = self.source.as_deref_mut() {
            if let Some(spilled) = source.collected.spilled.as_deref_mut() {
                spilled.flush_all(self.tier)?;
            }
        }
        // If this driver recaptured into a dense `Array` table after spilling a small warmup
        // cycle before `Sample` detected repeats, fold those warmup rows back into the local
        // `Array` here (on each worker thread in parallel!) so Stage-2 runs parallel range-sliced
        // direct array merge instead of falling back to `Spread` + `Lines` hashing.
        let should_fold_warmup = !has_query_limit
            && !self.spec.has_growing_aggs
            && !self.spec.merges_in_order
            && self.source.as_deref().is_some_and(|s| {
                s.collected.merged() == 0
                    && s.collected.has_rows()
                    && s.collected.rows().saturating_mul(2) <= self.seen_rows
                    && s.groups.as_ref().is_some_and(|g| {
                        g.is_array()
                            && g.len() >= 1_024
                            && s.collected.rows() <= g.len().saturating_mul(2)
                    })
            });
        if should_fold_warmup {
            let allocator = self.counted.allocator().clone();
            let input = &mut Merger::of(&mut self.merger, &self.spec, self.tier, &allocator)?.input;
            input.reset_partition();
            input.last = None;
            let source = self.source.as_deref_mut().ok_or_else(ended)?;
            if let (Some(groups), Some(spilled)) = (
                source.groups.as_deref_mut(),
                source.collected.spilled.as_deref_mut(),
            ) {
                if let Some(rows) = spilled.rows.as_mut() {
                    rows.take_of(1, 0, self.spec.row_size(), &mut input.buffers)?;
                }
                if let Some(arg_row) = self.spec.arg_row.as_ref() {
                    if let Some(arg_rows) = spilled.arg_rows.as_mut() {
                        arg_rows.take_of(1, 0, arg_row.row_size, &mut input.arg_buffers)?;
                    }
                }
                input.merge_into(groups, &self.spec, false, &mut source.collected.heaps)?;
                if spilled.part_distinct.is_none() {
                    source.collected.spilled = None;
                }
            }
        }
        let Some(mut source) = self.source.take_if(|source| source.groups() > 0) else {
            return Ok(None);
        };
        let Source { groups, collected, morsels } = &mut *source;
        if let Some(groups) = groups.as_mut().filter(|groups| groups.len() == 0) {
            groups.free_table();
        }
        morsels.fold(&self.spec, &mut collected.heaps)?;
        Ok(Some(source))
    }
}

/// Merged partition backing storage: either contiguous [`StoredGroups`] or G-1 in-place
/// spilled buffers.
enum MergedGroups {
    Contiguous(StoredGroups),
    InPlaceState(InPlaceStateGroups),
    InPlaceArg(Box<InPlaceArgGroups, QdbAllocator>),
}

impl MergedGroups {
    #[inline(always)]
    fn len(&self) -> usize {
        match self {
            Self::Contiguous(g) => g.states.len(),
            Self::InPlaceState(g) => g.len(),
            Self::InPlaceArg(g) => g.len(),
        }
    }

    fn free(&mut self) {
        match self {
            Self::Contiguous(g) => {
                let all = &mut Excess::new(usize::MAX);
                g.keys.renew(all);
                g.states.renew(all);
            }
            Self::InPlaceState(g) => g.free(),
            Self::InPlaceArg(g) => g.free(),
        }
    }

    fn bytes(&self) -> usize {
        match self {
            Self::Contiguous(StoredGroups { keys, states }) => keys
                .capacity()
                .saturating_mul(keys.stride())
                .saturating_add(states.capacity().saturating_mul(states.stride())),
            Self::InPlaceState(g) => g.bytes(),
            Self::InPlaceArg(g) => g.bytes(),
        }
    }
}

/// The groups of a partition.
struct Merged {
    groups: MergedGroups,
    /// The memory of the states that grow.
    heaps: AcVec<Heap>,
    /// The texts of the keys that a driver merged. Those of others stay with the sources.
    texts: Option<Arena>,
}

impl Merged {
    /// Drops the groups, and leaves the partition without any.
    fn free(&mut self) {
        self.groups.free();
        self.heaps = AcVec::new_in(self.heaps.allocator().clone());
        self.texts = None;
    }

    fn bytes(&self) -> usize {
        let rows = self.groups.bytes();
        let heaps = self.heaps.iter().map(Heap::allocated);
        let texts = self.texts.iter().map(Arena::allocated);
        std::iter::once(rows)
            .chain(heaps)
            .chain(texts)
            .fold(0usize, usize::saturating_add)
    }
}

/// Result of one cooperative [`Grouping::next_round_step`] call.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum RoundStep {
    /// A single-threaded merge quantum yielded for cancellation checks.
    NotDone,
    /// Next parallel merge round has `tasks` tasks, or `0` when the result is ready.
    Tasks(usize),
    /// A fused consumer recorded a [`CellError`], retrievable via [`Grouping::fused_failure`].
    CellFailed,
}

/// Result of one cooperative [`Grouping::merge_worker_step`] call.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum MergeTaskStep {
    /// The merge task completed cleanly.
    Done,
    /// A fused consumer recorded a [`CellError`], retrievable via [`Grouping::fused_failure`].
    CellFailed,
    /// A bounded merge or fused-finish quantum yielded for cancellation checks; call again with
    /// the same `task` and `worker_id`.
    NotDone,
}

/// Result of one step of a resumable round task.
enum StepOutcome<T, R> {
    NotDone(T),
    Done(R),
}

enum StepSlot<T, R> {
    Waits(T),
    Taken,
    Ended(R),
}

/// Local parallel round supporting cooperative resumable tasks that may yield `NotDone` back into
/// their slot for cancellation checks without touching shared `rounds.rs`.
struct StepRound<T, R> {
    tasks: AcVec<Mutex<StepSlot<T, R>>>,
}

impl<T, R> StepRound<T, R> {
    fn new(allocator: &QdbAllocator) -> Self {
        Self { tasks: AcVec::new_in(allocator.clone()) }
    }

    fn tasks(&self) -> usize {
        self.tasks.len()
    }

    fn push(&mut self, input: T) -> KernelResult<()> {
        Ok(self.tasks.push(Mutex::new(StepSlot::Waits(input)))?)
    }

    /// Runs one step of task `index`. Returns `Ok(true)` when finished or `Ok(false)` when it
    /// yielded `NotDone` and saved its resumed task back into the slot.
    fn run_step(
        &self,
        index: usize,
        run: impl FnOnce(T) -> KernelResult<StepOutcome<T, R>>,
    ) -> KernelResult<bool> {
        let no_task =
            || KernelError::invalid(format!("no task {index} in this round, or it ran before"));
        let slot = self.tasks.get(index).ok_or_else(no_task)?;
        let input = {
            let mut guard = lock(slot)?;
            match std::mem::replace(&mut *guard, StepSlot::Taken) {
                StepSlot::Waits(input) => input,
                other => {
                    *guard = other;
                    return Err(no_task());
                }
            }
        };
        match run(input)? {
            StepOutcome::NotDone(next) => {
                *lock(slot)? = StepSlot::Waits(next);
                Ok(false)
            }
            StepOutcome::Done(result) => {
                *lock(slot)? = StepSlot::Ended(result);
                Ok(true)
            }
        }
    }

    fn end(&mut self, mut take: impl FnMut(R) -> KernelResult<()>) -> KernelResult<()> {
        for slot in self.tasks.iter() {
            match std::mem::replace(&mut *lock(slot)?, StepSlot::Taken) {
                StepSlot::Ended(result) => take(result)?,
                _ => {
                    return Err(KernelError::invalid(
                        "a round before the end of the last one",
                    ));
                }
            }
        }
        self.tasks.clear();
        Ok(())
    }
}

enum DirectPhase {
    MergeTables {
        table_idx: usize,
        merge_state: Option<GroupMergeState>,
    },
    MergeBuffers,
    Consume {
        cursor: ConsumeCursor,
    },
}

struct DirectMerge {
    merger: Box<Merger, QdbAllocator>,
    tables: AcVec<Groups>,
    largest: Option<Groups>,
    heaps: AcVec<Heap>,
    is_streaming: bool,
    phase: DirectPhase,
}

enum ResplitPhase {
    NextPart,
    MergeBuffers {
        sub_heaps: AcVec<Heap>,
    },
    Consume {
        /// Kept alive until `consume_slice_step` finishes reading this sub-partition's states.
        _sub_heaps: AcVec<Heap>,
        cursor: ConsumeCursor,
    },
}

struct ResplitMerge {
    merger: Box<Merger, QdbAllocator>,
    /// Kept alive until every sub-partition has copied or consumed key texts from `tables`.
    _tables: AcVec<Groups>,
    sub: Partitioning,
    sub_spread: Option<Spread>,
    sub_arg_spread: Option<Spread>,
    has_table_texts: bool,
    is_streaming: bool,
    sub_part: usize,
    total_count: usize,
    distinct_seed: u64,
    out: AcVec<Merged>,
    phase: ResplitPhase,
}

#[allow(clippy::large_enum_variant)] // always heap-boxed inside Task::MergeActive
enum ActiveMerge {
    Direct(DirectMerge),
    Resplit(ResplitMerge),
    /// Resumable fused-consumer streaming of a merged dense array slice.
    ArraySliceConsume {
        stored: StoredGroups,
        cursor: ConsumeCursor,
    },
}

// SAFETY: `ActiveMerge` owns its `Merger`, `Groups`, `Spread`, and `Heap` allocations exclusively;
// raw `RowRun` pointers inside `MergeInput` point into heap blocks owned by `MergeInput` itself or
// into `result.sources` which stay live for the entire round.
unsafe impl Send for ActiveMerge {}

/// Bounded row quantum for cooperative `MergeInput::merge_into_step` inside a parallel merge task.
const MERGE_TASK_STEP_ROWS: usize = 65_536;

/// The result.
struct Grouped {
    /// All groups, which lie in a source, unless they are partitioned.
    whole: GroupRun,
    /// Only [`Grouping::free_part`] changes one of the result.
    partitions: AcVec<UnsafeCell<Merged>>,
    /// Total distinct groups across `whole` or all partitions, populated in all modes.
    group_count: usize,
    pub(super) partitioning: Partitioning,
    /// Whether `partitions` holds disjoint slices produced by parallel range-sliced direct array
    /// merge (even though `partitioning.bits == 0`).
    uses_array_slices: bool,
    /// What the groups point at.
    sources: AcVec<Found>,
    /// Driver sources retired by `uses_array_slices` whose heavy `Array` tables are freed in
    /// parallel by [`Grouping::free_part`] instead of serially on thread 0 inside `Step::End`.
    deferred_sources: AcVec<UnsafeCell<Found>>,
    /// Synthetic `(key, Set::of_counted(delta))` spreads emitted by `Step::MergeDistinctToSpread`
    /// when `partitioning.bits > 0`, consumed and cleared in `plan_merge`.
    distinct_state_spreads: AcVec<Spread>,
    /// Whether this merge executed the single-stage partitioned distinct path.
    #[cfg(test)]
    used_part_distinct: bool,
}

/// What the tasks of the rounds do.
#[allow(clippy::large_enum_variant)] // as below
enum Task {
    /// Moves the groups in the table of the driver `source` to their partitions, `rows` if it
    /// has some.
    Spread {
        source: usize,
        groups: Box<Groups, QdbAllocator>,
        rows: Option<Spread>,
    },
    /// Merges the groups that all drivers have in a partition: `tables` of those that merged
    /// theirs, state-row `buffers`, and compact argument-row `arg_buffers`.
    Merge {
        tables: AcVec<Groups>,
        buffers: AcVec<RowBuffer>,
        arg_buffers: AcVec<RowBuffer>,
    },
    /// Resumable partition merge or fused-consumer stream that yielded `NotDone` mid-task.
    MergeActive(Box<ActiveMerge, QdbAllocator>),
    /// Deduplicates one radix partition of `(group_key, distinct_val)` pairs (direct or to spread).
    MergeDistinct(Box<ActiveDistinctTask, QdbAllocator>),
    /// Merges one disjoint key-domain slice directly across all drivers' dense `Array` tables.
    MergeArraySlice(ArraySliceSpec),
    /// Streams a disjoint slice of unpartitioned `result.whole` into a fused consumer in parallel.
    ConsumeWholeSlice {
        offset: usize,
        len: usize,
        cursor: Option<Box<ConsumeCursor, QdbAllocator>>,
    },
    /// The task `task` of a merge of two states that is too large for one thread.
    MergeStates { merge: Waiting, task: usize },
    /// Parallel finalization task of a fused consumer (`OrderBy` or outer `Grouping`).
    FusedFinal(usize),
}

/// What a task returns.
#[allow(clippy::large_enum_variant)] // nearly all of them merge
enum Done {
    /// The table has no groups, and the texts of those in `rows`.
    Spread {
        source: usize,
        groups: Box<Groups, QdbAllocator>,
        rows: Spread,
    },
    Merged(Merged),
    /// Multiple L2-resident sub-partitions produced when a large partition re-split during merge.
    MergedMany(AcVec<Merged>),
    /// The number of merged groups in one partition consumed directly (count-only, Top-N, outer agg).
    Consumed(usize),
    MergedDistinct,
    MergedStates,
    FusedFinal,
}

/// What the next round does.
#[derive(Copy, Clone)]
enum Step {
    MergeCapped,
    MergeArraySlices,
    MergeTables,
    MergeDistinctDirect,
    MergeDistinctToSpread,
    CollectDistinctSpread,
    MergeMorsels,
    Spread,
    Merge,
    /// The merges that wait in the heaps, for as many rounds as they need.
    MergeStates,
    /// Bounded streaming of unpartitioned `result.whole` into a fused consumer when `bits == 0`.
    ConsumeWhole {
        offset: usize,
    },
    /// Finalizes a fused consumer (`OrderBy` / outer `Grouping`) after all partitions are consumed.
    FinishFused,
    /// Nothing is left.
    End,
}

/// Resumable state for merging driver tables when `bits == 0`.
struct TablesMerge {
    next_source: usize,
    first_known: usize,
    rest: usize,
    work: Merging,
    group_merge: Option<GroupMergeState>,
}

/// Resumable state for merging ungrouped morsel states across drivers when `bits == 0`.
struct MorselsMerge {
    morsels: AcVec<(usize, u64, usize)>,
    first: u64,
    owner: usize,
    next_morsel: usize,
    next_agg: usize,
    resume: Option<Box<dyn MergeStep, QdbAllocator>>,
}

/// Precomputed trimmed ticket bounds for one active dense `Array` driver in `Step::MergeArraySlices`.
#[derive(Copy, Clone)]
struct ArrayDriverBounds {
    source_idx: usize,
    lo: usize,
    hi: usize,
}

/// The merge between its first round and the last one.
struct Merge {
    step: Step,
    round: StepRound<Task, Done>,
    /// Where the groups in the tables of the drivers go: to the partitions of the result, or with
    /// more bits to those that the drivers have.
    spread: Partitioning,
    /// Distinct-pair partitioning when single-stage partitioned distinct activated on any driver.
    distinct_part: Option<Partitioning>,
    /// Per-execution hash seed for single-stage partitioned distinct (P1-55).
    distinct_seed: u64,
    /// Shared distinct merge target (`Direct` when `bits == 0`, `Spread` when `bits > 0`).
    distinct_target: Option<DistinctMergeTarget>,
    drivers: usize,
    consumer_kind: ConsumerKind,
    tables_merge: Option<TablesMerge>,
    morsels_merge: Option<MorselsMerge>,
    consume_whole: Option<ConsumeCursor>,
    /// Disjoint key-domain slices planned for [`Step::MergeArraySlices`].
    array_slices: AcVec<ArraySliceSpec>,
    /// Trimmed dense `Array` bounds per non-empty driver, precomputed once in [`Merge::new`].
    array_drivers: AcVec<ArrayDriverBounds>,
    result: Grouped,
}

/// A hash GROUP BY in one execution. Its drivers group the rows they get, see
/// [`GroupDriver`]; then threads run the tasks of each round; then they read the parts.
pub struct Grouping {
    pub(super) spec: Arc<GroupSpec, QdbAllocator>,
    pub(super) partitioning: Partitioning,
    /// Adaptive Guard 1 override bits (`0` = use `self.partitioning.bits`; `8..=11` when scaled
    /// up from `set_expected_rows_filtered` / `set_key_cardinality_bound`).
    adaptive_partitioning_bits: AtomicU32,
    base_partitioning_bits: u32,
    is_expected_groups_unknown: bool,
    drivers: usize,
    consumer_kind: ConsumerKind,
    /// Estimated total input rows across all drivers, or 0 when unknown.
    expected_rows: AtomicU64,
    /// Whether `expected_rows` is an unfiltered scan bound above a filter stage.
    is_expected_rows_filtered: AtomicBool,
    /// Known upper bound on distinct group keys (e.g., static SYMBOL dictionary count + 1), or 0.
    key_cardinality_bound: AtomicU64,
    /// Total rows across finished drivers that bypassed local pre-aggregation in `Pass::Skip`.
    bypassed_rows: AtomicU64,
    /// Total rows pushed across finished drivers during this execution.
    seen_rows: AtomicU64,
    /// Cross-driver high-cardinality bypass signal (`0` = unset, `sample_limit + 1` = skip).
    high_card_skip_limit: AtomicUsize,
    pub(super) limits: Limits,
    /// Non-deterministic per-execution hash seed for `part_distinct` (P1-55).
    pub(super) distinct_seed: u64,
    pub(super) consumer: RwLock<FusedConsumer>,
    /// First `CellError` recorded by a fused consumer worker (write-once per execution).
    fused_failure: Mutex<CellErrors>,
    rounds: Rounds<Found, Merge, Grouped>,
    /// What the drivers of the last execution found, emptied for those of the next.
    spare: AcVec<Found>,
    /// Wave 5E probe-only admission cap state (declared after `rounds` so `rounds` drops first).
    capped: Option<Box<capped::CappedState, QdbAllocator>>,
}

// SAFETY: raw pointers of the parts lead into memory they own, and the methods say which
// calls may overlap.
unsafe impl Send for Grouping {}
// SAFETY: as above.
unsafe impl Sync for Grouping {}

/// A part of the result: `groups` of the groups in `run`, from `first` on.
#[derive(Copy, Clone)]
pub(super) struct Part {
    pub run: GroupRun,
    pub first: usize,
    pub groups: usize,
}

/// View over one readable partition of a completed [`Grouping`].
pub(super) enum PartView<'a> {
    Contiguous(Part),
    InPlaceState(&'a InPlaceStateGroups),
    InPlaceArg(&'a InPlaceArgGroups),
}

impl Grouping {
    /// A GROUP BY by at most `drivers` drivers, into about `expected_groups` groups, or 0 when
    /// nothing tells. `prior_bits` is the number of top hash bits that all keys share, for an
    /// input that was partitioned by them and has one driver.
    pub fn new(
        spec: Arc<GroupSpec, QdbAllocator>,
        drivers: usize,
        expected_groups: u64,
        prior_bits: u32,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Self::create(
            spec,
            drivers,
            expected_groups,
            prior_bits,
            FusedConsumer::None,
            allocator,
        )
    }

    /// A keyed GROUP BY with no aggregates that only counts distinct groups: merges each partition
    /// into a reusable L2-hot map without keeping texts or partitions, then reports the count via
    /// [`Grouping::count`].
    pub fn new_count_only(
        spec: Arc<GroupSpec, QdbAllocator>,
        drivers: usize,
        expected_groups: u64,
        prior_bits: u32,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if !spec.aggregations.is_empty() {
            return Err(KernelError::invalid(
                "count-only GROUP BY cannot have aggregates",
            ));
        }
        if spec.keys.is_none() {
            return Err(KernelError::invalid("count-only GROUP BY requires keys"));
        }
        Self::create(
            spec,
            drivers,
            expected_groups,
            prior_bits,
            FusedConsumer::CountOnly,
            allocator,
        )
    }

    /// A keyed GROUP BY whose partition merges stream directly into a bounded Top-N [`OrderBy`]
    /// heap and immediately destroy each merged partition.
    ///
    /// # Safety
    /// `order_spec.dictionaries` and `column_dictionaries` entries are 0 or valid `SymbolsDesc`
    /// pointers live until the execution completes or is renewed/destroyed.
    pub unsafe fn new_topn(
        spec: Arc<GroupSpec, QdbAllocator>,
        order_spec: &order_by::Spec,
        column_dictionaries: &[u64],
        drivers: usize,
        expected_groups: u64,
        prior_bits: u32,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        // SAFETY: forwarded to the caller.
        let topn = unsafe {
            FusedTopN::new(
                Arc::clone(&spec),
                order_spec,
                column_dictionaries,
                drivers,
                allocator,
            )
        }?;
        Self::create(
            spec,
            drivers,
            expected_groups,
            prior_bits,
            FusedConsumer::TopN(topn),
            allocator,
        )
    }

    /// A keyed GROUP BY whose partition merges stream directly into an unkeyed single-layer outer
    /// [`Grouping`] and immediately destroy each merged partition.
    ///
    /// # Safety
    /// `column_dictionaries` entries are 0 or valid `SymbolsDesc` pointers live until the
    /// execution completes or is renewed/destroyed.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn new_outer_agg(
        spec: Arc<GroupSpec, QdbAllocator>,
        outer_spec: Arc<GroupSpec, QdbAllocator>,
        input_map: &[u32],
        column_dictionaries: &[u64],
        drivers: usize,
        expected_groups: u64,
        prior_bits: u32,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        // SAFETY: forwarded to the caller.
        let outer = unsafe {
            FusedOuterAgg::new(
                Arc::clone(&spec),
                outer_spec,
                input_map,
                column_dictionaries,
                drivers,
                allocator,
            )
        }?;
        Self::create(
            spec,
            drivers,
            expected_groups,
            prior_bits,
            FusedConsumer::OuterAgg(outer),
            allocator,
        )
    }

    fn effective_partitioning_bits(
        base_bits: u32,
        is_expected_groups_unknown: bool,
        query_limit: Option<usize>,
    ) -> u32 {
        let mut bits = base_bits.min(SCATTER_MAX_BITS);
        if is_expected_groups_unknown {
            if let Some(limit) = query_limit {
                if limit <= 32 << 20 {
                    bits = bits.min(5);
                } else if limit <= 64 << 20 {
                    bits = bits.min(6);
                }
            }
        }
        bits
    }

    fn create(
        spec: Arc<GroupSpec, QdbAllocator>,
        drivers: usize,
        expected_groups: u64,
        prior_bits: u32,
        consumer: FusedConsumer,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut partitioning = Partitioning::new(expected_groups, spec.row_size(), prior_bits)?;
        let base_partitioning_bits = partitioning.bits.min(SCATTER_MAX_BITS);
        let is_expected_groups_unknown = expected_groups == 0;
        let query_limit = allocator.query_limit();
        partitioning.bits = Self::effective_partitioning_bits(
            base_partitioning_bits,
            is_expected_groups_unknown,
            query_limit,
        );
        let limits = Limits::for_row_size_with_limit(drivers, spec.row_size(), query_limit);
        let consumer_kind = consumer.kind();
        Ok(Self {
            spec,
            partitioning,
            adaptive_partitioning_bits: AtomicU32::new(0),
            base_partitioning_bits,
            is_expected_groups_unknown,
            drivers,
            consumer_kind,
            expected_rows: AtomicU64::new(0),
            is_expected_rows_filtered: AtomicBool::new(false),
            key_cardinality_bound: AtomicU64::new(0),
            bypassed_rows: AtomicU64::new(0),
            seen_rows: AtomicU64::new(0),
            high_card_skip_limit: AtomicUsize::new(0),
            limits,
            distinct_seed: part_distinct::next_execution_seed(),
            consumer: RwLock::new(consumer),
            fused_failure: Mutex::new(CellErrors::new(allocator.clone())),
            rounds: Rounds::new(allocator),
            spare: AcVec::new_in(allocator.clone()),
            capped: None,
        })
    }

    /// Configures the Wave 5E admission cap (`0` disables; `1..=4_096` enables when the spec
    /// supports capped probing). Must be called before any driver pushes rows in this execution.
    pub fn set_admission_cap(&mut self, cap: usize) -> KernelResult<()> {
        let has_decimal_overflow_agg = self.spec.results.iter().any(|res| {
            if !res.ty.is_decimal() {
                return false;
            }
            let Some(agg) = self.spec.aggregations.get(res.aggregation as usize) else {
                return true;
            };
            if agg.reads_tokens {
                return false;
            }
            let input_ty = agg
                .args
                .first()
                .and_then(|&idx| self.spec.inputs.get(idx as usize))
                .map(|in_col| in_col.ty);
            input_ty != Some(res.ty)
                || agg.aggregate.state_size() > res.ty.vector_width().unwrap_or(0)
        });
        let is_eligible = (1..=capped::MAX_CAPPED_GROUPS).contains(&cap)
            && self.consumer_kind == ConsumerKind::None
            && self.spec.keys.is_some()
            && !self.spec.aggregations.is_empty()
            && !self.spec.has_growing_aggs
            && !self.spec.merges_in_order
            && !self.spec.can_fail_update
            && !self.spec.has_text_limits
            && !has_decimal_overflow_agg;
        if !is_eligible {
            if let Some(capped) = &mut self.capped {
                capped.disable();
            }
            return Ok(());
        }
        let key = self.spec.key()?;
        let allocator = self.spare.allocator();
        let state = match &mut self.capped {
            Some(state) => state,
            none => none.insert(Box::try_new_in(
                capped::CappedState::new(key, Tier::detect(), allocator)?,
                allocator.clone(),
            )?),
        };
        state.arm(cap);
        Ok(())
    }

    /// Whether Phase 1 admission has decided (either frozen into `FrozenKeySet` or disabled).
    pub fn is_admission_decided(&self) -> bool {
        self.capped
            .as_deref()
            .is_none_or(capped::CappedState::is_decided)
    }

    /// Ends Phase 1 early when the coordinator releases peers before `cap` keys were admitted.
    /// Leaves an already-frozen key set untouched.
    pub fn end_admission(&self) {
        if let Some(capped) = self.capped.as_deref() {
            capped.end_admission();
        }
    }

    /// Returns the input batch column index of the active frozen SIMD prefilter, or `-1` when
    /// admission has not frozen or all keys are variable-width / boolean.
    pub fn frozen_prefilter_column(&self) -> i64 {
        self.capped
            .as_deref()
            .and_then(capped::CappedState::frozen)
            .and_then(capped::FrozenKeySet::prefilter_column)
            .map_or(-1, i64::from)
    }

    /// Scans `rows` contiguous fixed-width values (or canonical NULL when `is_absent` is true)
    /// through the immutable frozen SIMD prefilter, writing strictly ascending matching row
    /// offsets `0..rows` into `out`.
    pub fn scan_frozen_prefilter(
        &self,
        bytes: &[u8],
        col_type: i32,
        rows: usize,
        is_absent: bool,
        out: &mut [u32],
    ) -> KernelResult<i64> {
        let Some(frozen) = self.capped.as_deref().and_then(capped::CappedState::frozen) else {
            return Ok(capped::PREFILTER_SCAN_UNSUPPORTED);
        };
        frozen.scan_prefilter_column(Tier::detect(), bytes, col_type, rows, is_absent, out)
    }

    #[cfg(test)]
    pub(super) fn capped_state_for_test(&self) -> u8 {
        self.capped
            .as_deref()
            .map_or(capped::STATE_DISABLED, capped::CappedState::state)
    }

    #[cfg(test)]
    pub(super) fn capped_for_test(&self) -> Option<&capped::CappedState> {
        self.capped.as_deref()
    }

    /// Supplies the estimated total input rows across all drivers (0 when unknown) so drivers can
    /// decide whether growing their hash table past the L2 cap pays off.
    #[cfg(test)]
    pub fn set_expected_rows(&self, rows: u64) {
        self.set_expected_rows_filtered(rows, false);
    }

    /// Supplies the estimated total input rows across all drivers and notes whether `rows` is an
    /// unfiltered scan bound above a filter stage so drivers scale it by observed filter selectivity.
    pub fn set_expected_rows_filtered(&self, rows: u64, is_filtered: bool) {
        self.expected_rows.store(rows, Ordering::Relaxed);
        self.is_expected_rows_filtered
            .store(is_filtered && rows > 0, Ordering::Relaxed);
        self.refresh_adaptive_partitioning_bits();
    }

    /// The estimated total input rows across all drivers, or 0 when unknown.
    pub fn expected_rows(&self) -> u64 {
        self.expected_rows.load(Ordering::Relaxed)
    }

    /// Whether `expected_rows` is an unfiltered scan bound above a filter stage.
    pub fn is_expected_rows_filtered(&self) -> bool {
        self.is_expected_rows_filtered.load(Ordering::Relaxed)
    }

    /// Supplies a known upper bound on distinct group keys (e.g., static `SYMBOL` dictionary size
    /// plus one for `NULL`), or 0 when unknown.
    pub fn set_key_cardinality_bound(&self, bound: u64) {
        self.key_cardinality_bound.store(bound, Ordering::Relaxed);
        self.refresh_adaptive_partitioning_bits();
    }

    /// Effective scatter partitioning for this execution (Adaptive G-4 Guard 1).
    #[inline(always)]
    pub(super) fn effective_partitioning(&self) -> Partitioning {
        let adaptive = self.adaptive_partitioning_bits.load(Ordering::Relaxed);
        let bits = if adaptive > 0 {
            adaptive
        } else {
            self.partitioning.bits
        };
        Partitioning { prior_bits: self.partitioning.prior_bits, bits }
    }

    /// Recomputes Guard 1 adaptive scatter partition bits (`8..=11`) from per-partition merge
    /// residency (`target_per_part`), `expected_rows`, `is_expected_rows_filtered`,
    /// `key_cardinality_bound`, `drivers`, and `query_limit`.
    fn refresh_adaptive_partitioning_bits(&self) {
        let base = self.partitioning.bits;
        if self.spec.keys.is_none() || base < 5 {
            self.adaptive_partitioning_bits.store(0, Ordering::Relaxed);
            return;
        }
        // If caller explicitly passed a small known `expected_groups`, do not scale up.
        if !self.is_expected_groups_unknown && self.base_partitioning_bits < SCATTER_MAX_BITS {
            self.adaptive_partitioning_bits.store(0, Ordering::Relaxed);
            return;
        }
        let scatter_row_size = self
            .spec
            .arg_row
            .as_ref()
            .map_or(self.spec.row_size(), |a| a.row_size)
            .max(8);
        // Match `Resplit`'s per-partition residency target so 256 partitions stay untouched when
        // expected input already fits merge residency without re-splitting.
        let target_per_part = (merge_l2_bytes() / scatter_row_size.saturating_add(32))
            .clamp(RESPLIT_MIN_GROUPS, RESPLIT_MAX_GROUPS) as u64;
        let parts_256_cap = 256u64.saturating_mul(target_per_part);
        let parts_1024_cap = 1_024u64.saturating_mul(target_per_part);
        let known_bound = self.key_cardinality_bound.load(Ordering::Relaxed);
        if known_bound > 0 && known_bound <= parts_256_cap {
            self.adaptive_partitioning_bits.store(0, Ordering::Relaxed);
            return;
        }
        let expected_rows = self.expected_rows.load(Ordering::Relaxed);
        let is_filtered = self.is_expected_rows_filtered.load(Ordering::Relaxed);
        // Fan out above 256 partitions when SWWC write-combining collapses active scatter
        // destinations (or when unfiltered volume exceeds 1,024 L2-resident partitions and would
        // otherwise force Resplit). Multi-line SWWC strides (24, 40, 48B) use 3-5x larger staging
        // buffers, so keep moderate inputs (<= 16M rows) at 256 parts (<= 80 KiB SWWC in L2) and
        // scale up to 1,024/2,048 parts above 16M rows.
        let has_swwc_support =
            SwwcBuffer::supports_stride(scatter_row_size) && !self.spec.merges_in_order;
        let medium_min_rows = if SwwcBuffer::is_single_line_stride(scatter_row_size) {
            parts_256_cap
        } else {
            parts_256_cap.max(16 << 20)
        };
        let desired = if !is_filtered {
            if expected_rows > parts_1024_cap {
                SCATTER_LARGE_BITS
            } else if has_swwc_support && expected_rows > medium_min_rows {
                SCATTER_MEDIUM_BITS
            } else {
                base
            }
        } else if has_swwc_support
            && expected_rows > medium_min_rows
            && expected_rows >= SCATTER_FILTERED_MIN_ROWS
        {
            SCATTER_MEDIUM_BITS
        } else {
            base
        };
        let max_bits = 60u32.saturating_sub(self.partitioning.prior_bits);
        let mut bits = desired.min(max_bits);
        if bits > base {
            if let Some(limit) = self.spare.allocator().query_limit() {
                let budget = (limit / 4) as u128;
                let drivers = self.drivers.max(1) as u128;
                while bits > base {
                    let needed = drivers * (1u128 << bits) * (SCATTER_FIXED_CHUNK_BYTES as u128);
                    if needed <= budget {
                        break;
                    }
                    bits -= 1;
                }
            }
        }
        let store = if bits > base { bits } else { 0 };
        self.adaptive_partitioning_bits
            .store(store, Ordering::Relaxed);
    }

    /// Known upper bound on distinct group keys, or 0 when unknown.
    pub fn key_cardinality_bound(&self) -> u64 {
        self.key_cardinality_bound.load(Ordering::Relaxed)
    }

    /// Total rows across finished drivers that bypassed local pre-aggregation via `Pass::Skip`.
    pub fn bypassed_rows(&self) -> u64 {
        self.bypassed_rows.load(Ordering::Relaxed)
    }

    /// Makes the grouping as it was when it was new, for the next execution, which has at most
    /// `drivers` drivers. They [follow](GroupDriver::renew).
    pub fn renew(&mut self, drivers: usize, excess: &mut Excess) {
        self.renew_inner(drivers, excess, true);
    }

    /// Renews a fused Top-N grouping with fresh `order_spec` and `column_dictionaries`.
    ///
    /// # Safety
    /// As for [`Grouping::new_topn`], and no other call uses this grouping.
    pub unsafe fn renew_topn(
        &mut self,
        drivers: usize,
        excess: &mut Excess,
        order_spec: &order_by::Spec,
        column_dictionaries: &[u64],
    ) -> KernelResult<()> {
        self.renew_inner(drivers, excess, false);
        let consumer = self
            .consumer
            .get_mut()
            .map_err(|_| KernelError::invalid("fused consumer poisoned"))?;
        match consumer {
            FusedConsumer::TopN(topn) => unsafe {
                topn.renew(order_spec, column_dictionaries, drivers, excess)
            },
            _ => Err(KernelError::invalid("GROUP BY has no fused Top-N consumer")),
        }
    }

    /// Renews a fused outer-aggregate grouping with fresh `column_dictionaries`.
    ///
    /// # Safety
    /// As for [`Grouping::new_outer_agg`], and no other call uses this grouping.
    pub unsafe fn renew_outer_agg(
        &mut self,
        drivers: usize,
        excess: &mut Excess,
        column_dictionaries: &[u64],
    ) -> KernelResult<()> {
        self.renew_inner(drivers, excess, false);
        let consumer = self
            .consumer
            .get_mut()
            .map_err(|_| KernelError::invalid("fused consumer poisoned"))?;
        match consumer {
            FusedConsumer::OuterAgg(outer) => unsafe {
                outer.renew(column_dictionaries, drivers, excess)
            },
            _ => Err(KernelError::invalid(
                "GROUP BY has no fused outer aggregate consumer",
            )),
        }
    }

    fn renew_inner(&mut self, drivers: usize, excess: &mut Excess, park_fused: bool) {
        let query_limit = self.spare.allocator().query_limit();
        self.partitioning.bits = Self::effective_partitioning_bits(
            self.base_partitioning_bits,
            self.is_expected_groups_unknown,
            query_limit,
        );
        self.adaptive_partitioning_bits.store(0, Ordering::Relaxed);
        (self.drivers, self.limits) = (
            drivers,
            Limits::for_row_size_with_limit(drivers, self.spec.row_size(), query_limit),
        );
        self.expected_rows.store(0, Ordering::Relaxed);
        self.is_expected_rows_filtered
            .store(false, Ordering::Relaxed);
        self.key_cardinality_bound.store(0, Ordering::Relaxed);
        self.bypassed_rows.store(0, Ordering::Relaxed);
        self.seen_rows.store(0, Ordering::Relaxed);
        self.high_card_skip_limit.store(0, Ordering::Relaxed);
        self.distinct_seed = part_distinct::next_execution_seed();
        let empty = AcVec::new_in(self.spare.allocator().clone());
        let mut sources = std::mem::replace(&mut self.spare, empty);
        sources.clear();
        if let Some(mut grouped) = self.rounds.renew(sources) {
            self.spare = grouped.sources;
            let deferred = grouped.deferred_sources.len();
            if deferred > 0 && self.spare.reserve(deferred).is_ok() {
                // SAFETY: `self.spare.reserve(deferred)` succeeded so pushing `deferred` elements
                // cannot fail; `set_len(0)` transfers ownership of all `0..deferred` entries out
                // of `grouped.deferred_sources` without double-drop.
                unsafe {
                    let ptr = grouped.deferred_sources.as_mut_ptr();
                    grouped.deferred_sources.set_len(0);
                    for i in 0..deferred {
                        let source = ptr.add(i).read().into_inner();
                        let _ = self.spare.push(source);
                    }
                }
            }
        }
        if let Some(capped) = &mut self.capped {
            capped.renew(excess);
            if excess.takes(size_of::<capped::CappedState>()) {
                self.capped = None;
            }
        }
        if let Ok(errors) = self.fused_failure.get_mut() {
            errors.renew(excess);
        }
        if park_fused {
            if let Ok(consumer) = self.consumer.get_mut() {
                consumer.park(excess);
            }
        }
        self.spare
            .iter_mut()
            .for_each(|source| source.renew(excess));
        while self
            .spare
            .last()
            .is_some_and(|source| excess.takes(source.base_bytes()))
        {
            pop(&mut self.spare);
        }
        if self.spare.is_empty() {
            self.spare.renew(excess);
        }
    }

    /// Returns the pointer to the first [`CellError`] recorded by a fused consumer, if any.
    /// The returned pointer stays valid and immutable until [`Grouping::renew`] or drop.
    pub fn fused_failure(&self) -> KernelResult<Option<*const CellError>> {
        let guard = lock(&self.fused_failure)?;
        Ok(guard.records().first().map(std::ptr::from_ref))
    }

    fn has_fused_failure(&self) -> KernelResult<bool> {
        Ok(!lock(&self.fused_failure)?.records().is_empty())
    }

    /// Takes the groups of a driver whose input ended, and returns their number, in which a
    /// key counts as often as the driver gave up its table. Drivers may finish at once.
    pub fn finish(&self, driver: &mut GroupDriver) -> KernelResult<usize> {
        let bypassed = driver.bypassed_rows as u64;
        let seen = driver.seen_rows as u64;
        driver.sync_hash_seed(self.distinct_seed);
        let Some(mut source) = driver.finish()? else {
            return Ok(0);
        };
        for heap in source.collected.heaps.iter_mut() {
            if heap.allocated() == 0 {
                heap.set_hash_seed(self.distinct_seed);
            }
        }
        if bypassed > 0 {
            self.bypassed_rows.fetch_add(bypassed, Ordering::Relaxed);
        }
        if seen > 0 {
            self.seen_rows.fetch_add(seen, Ordering::Relaxed);
        }
        let groups = source.groups();
        self.rounds.add(source)?;
        Ok(groups)
    }

    /// Plans the next round, once every driver finished and every task of the last round
    /// ended, and returns its number of tasks, or 0 when the result is ready.
    pub fn next_round(&self) -> KernelResult<usize> {
        loop {
            match self.next_round_step()? {
                RoundStep::NotDone => {}
                RoundStep::Tasks(tasks) => return Ok(tasks),
                RoundStep::CellFailed => {
                    return Err(KernelError::query("fused consumer failed on cell error"));
                }
            }
        }
    }

    /// Bounded cooperative step of [`Grouping::next_round`]. Returns [`RoundStep::NotDone`] when a
    /// single-threaded merge quantum yielded for cancellation checks, [`RoundStep::Tasks(0)`] when
    /// the result is ready, [`RoundStep::Tasks(tasks)`] for the next parallel merge round, or
    /// [`RoundStep::CellFailed`] when a fused consumer recorded a [`CellError`].
    pub fn next_round_step(&self) -> KernelResult<RoundStep> {
        if self.has_fused_failure()? {
            return Ok(RoundStep::CellFailed);
        }
        let is_capped_frozen = self
            .capped
            .as_deref()
            .is_some_and(capped::CappedState::is_frozen);
        let total_seen_rows = self.seen_rows.load(Ordering::Relaxed) as usize;
        let step = self.rounds.next_step(
            |sources| {
                Merge::new(
                    &self.spec,
                    self.effective_partitioning(),
                    self.drivers,
                    self.distinct_seed,
                    total_seen_rows,
                    self.consumer_kind,
                    is_capped_frozen,
                    sources,
                )
            },
            |merge| {
                merge.next_round(
                    &self.spec,
                    &self.consumer,
                    &self.fused_failure,
                    self.capped.as_deref(),
                )
            },
        )?;
        if self.has_fused_failure()? {
            return Ok(RoundStep::CellFailed);
        }
        Ok(match step {
            None => RoundStep::NotDone,
            Some(tasks) => RoundStep::Tasks(tasks),
        })
    }

    /// Runs the task `task` of the round with the memory of `driver`. All tasks may run at
    /// once, each runs once, and an error ends the merge.
    pub fn merge(&self, driver: &mut GroupDriver, task: usize) -> KernelResult<()> {
        if !self.merge_worker(driver, task, 0)? {
            return Err(KernelError::query("fused consumer failed on cell error"));
        }
        Ok(())
    }

    /// Runs the task `task` of the round with the memory of `driver` on worker slot `worker_id`
    /// to completion. Returns `Ok(true)` when the task succeeded or `Ok(false)` when a fused
    /// consumer recorded a [`CellError`] retrievable via [`Grouping::fused_failure`].
    pub fn merge_worker(
        &self,
        driver: &mut GroupDriver,
        task: usize,
        worker_id: usize,
    ) -> KernelResult<bool> {
        loop {
            match self.merge_worker_step(driver, task, worker_id)? {
                MergeTaskStep::NotDone => {}
                MergeTaskStep::Done => return Ok(true),
                MergeTaskStep::CellFailed => return Ok(false),
            }
        }
    }

    /// Bounded cooperative step of [`Grouping::merge_worker`]. Returns [`MergeTaskStep::NotDone`]
    /// when a heavy aggregate merge or fused-consumer finish quantum yielded for cancellation
    /// checks; call again with the same `task` and `worker_id`.
    pub fn merge_worker_step(
        &self,
        driver: &mut GroupDriver,
        task: usize,
        worker_id: usize,
    ) -> KernelResult<MergeTaskStep> {
        let is_done = self.rounds.run(|merge| {
            merge.run_step(
                &self.spec,
                task,
                driver,
                worker_id,
                &self.consumer,
                &self.fused_failure,
            )
        })?;
        if !is_done {
            return Ok(MergeTaskStep::NotDone);
        }
        if self.has_fused_failure()? {
            return Ok(MergeTaskStep::CellFailed);
        }
        Ok(MergeTaskStep::Done)
    }

    /// Whether this completed grouping executed the single-stage partitioned distinct path.
    #[cfg(test)]
    pub(crate) fn used_part_distinct(&self) -> bool {
        self.rounds
            .result()
            .is_ok_and(|grouped| grouped.used_part_distinct)
    }

    /// The number of surviving rows in a fused Top-N result, once every round ended.
    pub fn topn_rows(&self) -> KernelResult<usize> {
        let _ = self.rounds.result()?;
        self.consumer
            .read()
            .map_err(|_| KernelError::invalid("fused consumer poisoned"))?
            .topn_rows()
    }

    #[cfg(test)]
    pub(super) fn has_direct_count_topn(&self) -> bool {
        self.consumer
            .read()
            .is_ok_and(|c| c.has_direct_count_topn())
    }

    /// Writes `rows` sorted Top-N rows starting at `from` into `batch`, once every round ended.
    pub fn topn_read(&self, from: usize, rows: usize, batch: &mut RowBatch) -> KernelResult<()> {
        let _ = self.rounds.result()?;
        self.consumer
            .read()
            .map_err(|_| KernelError::invalid("fused consumer poisoned"))?
            .topn_read(from, rows, batch)
    }

    /// Writes the single-row result of a fused unkeyed outer aggregate into `batch`, once every
    /// round ended. Finalization errors travel on per-column `ColumnDesc.errors` in `batch`.
    pub fn outer_read(&self, batch: &mut RowBatch) -> KernelResult<()> {
        let _ = self.rounds.result()?;
        self.consumer
            .read()
            .map_err(|_| KernelError::invalid("fused consumer poisoned"))?
            .outer_read(batch)
    }

    /// The total number of distinct groups in the result, once every round ended.
    pub fn count(&self) -> KernelResult<usize> {
        Ok(self.rounds.result()?.group_count)
    }

    /// The number of parts of the result, once every round ended.
    pub fn parts(&self) -> KernelResult<usize> {
        let grouped = self.rounds.result()?;
        if self.consumer_kind.is_count_only() || self.consumer_kind.is_streaming() {
            return Ok(0);
        }
        Ok(
            if grouped.partitioning.bits > 0 || grouped.uses_array_slices {
                grouped.partitions.len()
            } else {
                grouped.whole.rows.div_ceil(PART_GROUPS)
            },
        )
    }

    /// The bytes that the texts of call `call`, a `string_agg`, take in all remaining unfreed
    /// partitions of the result, once every round ended: grouping sets, each a result of its own,
    /// have the limit together. Must not run concurrently with [`Grouping::free_part`].
    pub fn text_bytes(&self, call: usize) -> KernelResult<i64> {
        let results = self.spec.results.get(call);
        let results = results.ok_or_else(|| KernelError::invalid("a GROUP BY has no such call"))?;
        let grouped = self.rounds.result()?;
        Ok(grouped.text_bytes(results.aggregation as usize))
    }

    /// The part `index` of the result, once every round ended.
    pub(super) fn part_view(&self, index: usize) -> KernelResult<PartView<'_>> {
        let grouped = self.rounds.result()?;
        if index >= self.parts()? {
            return Err(KernelError::invalid(format!(
                "a GROUP BY has no part {index}"
            )));
        }
        if let Some(merged) = grouped.partition(index) {
            return Ok(match &merged.groups {
                MergedGroups::Contiguous(stored) => {
                    let run = stored.run();
                    PartView::Contiguous(Part { run, first: 0, groups: run.rows })
                }
                MergedGroups::InPlaceState(in_place) => PartView::InPlaceState(in_place),
                MergedGroups::InPlaceArg(in_place) => PartView::InPlaceArg(in_place),
            });
        }
        let (run, first) = (grouped.whole, index * PART_GROUPS);
        Ok(PartView::Contiguous(Part {
            run,
            first,
            groups: PART_GROUPS.min(run.rows - first),
        }))
    }

    /// Test helper returning the group count (and contiguous `run` when applicable) of part `index`.
    #[cfg(test)]
    pub(super) fn part(&self, index: usize) -> KernelResult<Part> {
        Ok(match self.part_view(index)? {
            PartView::Contiguous(part) => part,
            PartView::InPlaceState(in_place) => Part {
                run: GroupRun::EMPTY,
                first: 0,
                groups: in_place.len(),
            },
            PartView::InPlaceArg(in_place) => Part {
                run: GroupRun::EMPTY,
                first: 0,
                groups: in_place.len(),
            },
        })
    }

    /// The bytes that [`Grouping::free_part`] frees across all remaining unfreed partitions, once
    /// every round ended: 0 for the parts of a single table. Reads every partition, so it must not
    /// run concurrently with [`Grouping::free_part`].
    pub fn part_bytes(&self) -> KernelResult<usize> {
        let partitions = self.rounds.result()?.partitions();
        Ok(partitions
            .map(Merged::bytes)
            .fold(0usize, usize::saturating_add))
    }

    /// Frees the part `index`, which has no groups from then on, before the grouping ends. To free
    /// a large result takes as long as to read it, and so threads share that work as well. The
    /// parts of a single table stay.
    ///
    /// # Safety
    /// No concurrent call to [`Grouping::part_bytes`], [`Grouping::text_bytes`],
    /// [`Grouping::part`] (via [`GroupReader::next`](super::GroupReader::next) or
    /// [`GroupReader::fetch`](super::GroupReader::fetch) on `index`), or [`Grouping::free_part`]
    /// on the same `index` may overlap with this call, and nothing that a reader returned of its
    /// groups is in use any longer.
    pub unsafe fn free_part(&self, index: usize) -> KernelResult<()> {
        let grouped = self.rounds.result()?;
        if index >= self.parts()? {
            return Err(KernelError::invalid(format!(
                "a GROUP BY has no part {index}"
            )));
        }
        if let Some(partition) = grouped.partitions.get(index) {
            // SAFETY: forwarded to the caller.
            unsafe { &mut *partition.get() }.free();
        }
        let stride = grouped.partitions.len();
        if !grouped.deferred_sources.is_empty() && stride > 0 {
            let mut excess = Excess::new(usize::MAX);
            let mut src_idx = index;
            while src_idx < grouped.deferred_sources.len() {
                // SAFETY: distinct `index < stride` values visit strictly disjoint
                // `deferred_sources` entries (`index + k * stride`), and the caller guarantees
                // `free_part` does not run concurrently on the same `index`.
                unsafe { &mut *grouped.deferred_sources[src_idx].get() }.renew(&mut excess);
                src_idx += stride;
            }
        }
        Ok(())
    }
}

impl Merge {
    #[allow(clippy::too_many_arguments)]
    fn new(
        spec: &GroupSpec,
        partitioning: Partitioning,
        drivers: usize,
        distinct_seed: u64,
        total_seen_rows: usize,
        consumer_kind: ConsumerKind,
        is_capped_frozen: bool,
        mut sources: AcVec<Found>,
    ) -> KernelResult<Self> {
        let allocator = sources.allocator().clone();
        if is_capped_frozen {
            return Ok(Self {
                step: Step::MergeCapped,
                round: StepRound::new(&allocator),
                spread: Partitioning { bits: 0, ..partitioning },
                distinct_part: None,
                distinct_seed,
                distinct_target: None,
                drivers,
                consumer_kind,
                tables_merge: None,
                morsels_merge: None,
                consume_whole: None,
                array_slices: AcVec::new_in(allocator.clone()),
                array_drivers: AcVec::new_in(allocator.clone()),
                result: Grouped {
                    whole: GroupRun::EMPTY,
                    partitions: AcVec::new_in(allocator.clone()),
                    group_count: 0,
                    partitioning: Partitioning { bits: 0, ..partitioning },
                    uses_array_slices: false,
                    sources,
                    deferred_sources: AcVec::new_in(allocator.clone()),
                    distinct_state_spreads: AcVec::new_in(allocator),
                    #[cfg(test)]
                    used_part_distinct: false,
                },
            });
        }
        let distinct_part = spec.part_distinct.and_then(|_| {
            sources
                .iter()
                .find_map(|s| s.part_distinct().map(|pd| pd.partitioning))
        });
        if let (Some(pd), Some(dist_part)) = (spec.part_distinct, distinct_part) {
            // Drain any remaining drivers that stayed below the per-driver switch threshold so
            // 100% of distinct pairs reside in `part_distinct` and 0 `Set<S>` states remain.
            for source in sources.iter_mut() {
                if source.part_distinct().is_none() {
                    source.activate_part_distinct(
                        spec,
                        pd,
                        dist_part,
                        distinct_seed,
                        &allocator,
                    )?;
                }
            }
        }
        let groups: usize = sources.iter().map(|source| source.table_groups()).sum();
        let largest = sources
            .iter()
            .map(|source| source.table_groups())
            .max()
            .unwrap_or(0);
        let largest_is_array = sources
            .iter()
            .max_by_key(|source| source.table_groups())
            .and_then(|source| source.groups.as_deref())
            .is_some_and(|groups| groups.is_array_candidate(largest));
        let has_rows = sources.iter().any(|source| source.collected.has_rows());
        let has_merged = sources.iter().any(|source| source.collected.merged() > 0);
        let state_bytes: usize = sources.iter().map(|source| source.state_bytes()).sum();
        let has_growing = if distinct_part.is_some() {
            spec.has_other_growing_aggs
        } else {
            spec.has_growing_aggs
        };
        // groups that are all in one table are the result
        let is_shared = groups > largest;
        // Prefer parallel range-sliced direct array merge whenever >= 2 drivers stayed in dense
        // `Array` tables with fixed-size non-growing aggregates: zero hashing, zero `Spread`,
        // zero `Lines`, scales cleanly to 8+ threads with no 524K group cliff.
        let (array_slices, array_drivers) = if is_shared
            && groups >= PARALLEL_GROUPS
            && !has_rows
            && !has_merged
            && !spec.has_growing_aggs
            && !spec.merges_in_order
            && distinct_part.is_none()
            && spec.keys.is_some()
            && spec.key_size() == 8
            && matches!(spec.form(), KeyForm::Word32 | KeyForm::Word64)
        {
            let mut views = AcVec::with_capacity_in(sources.len(), allocator.clone())?;
            let mut bounds = AcVec::with_capacity_in(sources.len(), allocator.clone())?;
            let mut all_array = true;
            for (source_idx, source) in sources.iter().enumerate() {
                if source.table_groups() == 0 {
                    continue;
                }
                if let Some((view, lo, hi)) = source
                    .groups
                    .as_deref()
                    .and_then(Groups::array_view_trimmed)
                {
                    views.push(view)?;
                    bounds.push(ArrayDriverBounds { source_idx, lo, hi })?;
                } else {
                    all_array = false;
                    break;
                }
            }
            if all_array && views.len() >= 2 {
                match plan_array_slices(&views, drivers, largest, &allocator)? {
                    Some((slices, covered_slots)) => {
                        let fits_mem =
                            if allocator.query_limit().is_none() || consumer_kind.is_count_only() {
                                true
                            } else if consumer_kind.is_streaming() {
                                // Include 2x slack for geometric `RowArray` slice capacity rounding.
                                let est_bytes = drivers
                                    .min(slices.len())
                                    .saturating_mul(MAX_ARRAY_SLICE_KEYS)
                                    .saturating_mul(spec.row_size())
                                    .saturating_mul(2);
                                allocator.has_room(est_bytes)
                            } else {
                                let est_groups = covered_slots.min(groups);
                                let est_bytes =
                                    est_groups.saturating_mul(spec.row_size()).saturating_mul(2);
                                allocator.has_room(est_bytes)
                            };
                        if fits_mem {
                            (Some(slices), Some(bounds))
                        } else {
                            (None, None)
                        }
                    }
                    None => (None, None),
                }
            } else {
                (None, None)
            }
        } else {
            (None, None)
        };
        let uses_parallel_array_slices = array_slices.is_some();
        // Single-threaded in-place direct array merge fallback (e.g. under a tight query memory
        // limit where materializing slice outputs before freeing driver tables would not fit).
        // Never include `part_distinct` so `COUNT(DISTINCT)` merges in parallel at >= 4K groups.
        let use_direct_array_merge = !uses_parallel_array_slices
            && !has_rows
            && !has_merged
            && !has_growing
            && distinct_part.is_none()
            && state_bytes < PARALLEL_BYTES
            && largest_is_array
            && total_seen_rows >= groups.saturating_mul(2)
            && groups.saturating_sub(largest) <= ARRAY_MERGE_GROUPS;
        let bits = if uses_parallel_array_slices {
            0
        } else if has_merged {
            partitioning.bits
        } else if has_rows || (is_shared && groups >= PARALLEL_GROUPS && !use_direct_array_merge) {
            let rows: usize = sources.iter().map(|source| source.collected.rows()).sum();
            // large states are as much work as many groups
            let work = (rows + groups).max(state_bytes / (PARALLEL_BYTES / PARALLEL_GROUPS));
            partitioning.bits.min(Partitioning::most_bits(work)).max(1)
        } else if is_shared && state_bytes >= PARALLEL_BYTES {
            partitioning.bits
        } else {
            0
        };
        let initial_step = if uses_parallel_array_slices {
            Step::MergeArraySlices
        } else if bits > 0 {
            if distinct_part.is_some() {
                Step::MergeDistinctToSpread
            } else {
                Step::Spread
            }
        } else if spec.keys.is_some() {
            Step::MergeTables
        } else {
            Step::MergeMorsels
        };
        let uses_array_slices = uses_parallel_array_slices
            && !consumer_kind.is_count_only()
            && !consumer_kind.is_streaming();
        let merge = Self {
            step: initial_step,
            round: StepRound::new(&allocator),
            spread: if has_rows {
                partitioning
            } else {
                Partitioning { bits, ..partitioning }
            },
            distinct_part,
            distinct_seed,
            distinct_target: None,
            drivers,
            consumer_kind,
            tables_merge: None,
            morsels_merge: None,
            consume_whole: None,
            array_slices: array_slices.unwrap_or_else(|| AcVec::new_in(allocator.clone())),
            array_drivers: array_drivers.unwrap_or_else(|| AcVec::new_in(allocator.clone())),
            result: Grouped {
                whole: GroupRun::EMPTY,
                partitions: AcVec::new_in(allocator.clone()),
                group_count: 0,
                partitioning: Partitioning { bits, ..partitioning },
                uses_array_slices,
                sources,
                deferred_sources: AcVec::new_in(allocator.clone()),
                distinct_state_spreads: AcVec::new_in(allocator),
                #[cfg(test)]
                used_part_distinct: distinct_part.is_some(),
            },
        };
        Ok(merge)
    }

    /// Takes what the last round made, and plans the next one that has tasks, yielding
    /// [`Next::NotDone`] between bounded single-threaded merge steps so callers can check
    /// cancellation with sub-10ms latency.
    fn next_round(
        mut self,
        spec: &GroupSpec,
        consumer_lock: &RwLock<FusedConsumer>,
        fused_failure: &Mutex<CellErrors>,
        capped: Option<&capped::CappedState>,
    ) -> KernelResult<Next<Self, Grouped>> {
        const CONSUME_STEP_GROUPS: usize = 65_536;
        let Self {
            step,
            round,
            distinct_part,
            distinct_seed,
            distinct_target,
            drivers,
            consumer_kind,
            tables_merge,
            morsels_merge,
            consume_whole,
            array_slices,
            result,
            ..
        } = &mut self;
        let kind = *consumer_kind;
        round.end(|done| {
            match done {
                Done::Spread { source, groups, rows } => {
                    if let Some(source) = result.sources.get_mut(source) {
                        source.groups = Some(groups);
                        source.collected.spilled_mut()?.rows = Some(rows);
                    }
                }
                Done::Merged(merged) => {
                    result.group_count += merged.groups.len();
                    result.partitions.push(UnsafeCell::new(merged))?;
                }
                Done::MergedMany(mut parts) => {
                    while let Some(merged) = pop(&mut parts) {
                        result.group_count += merged.groups.len();
                        result.partitions.push(UnsafeCell::new(merged))?;
                    }
                }
                Done::Consumed(count) => {
                    result.group_count += count;
                }
                Done::MergedDistinct | Done::MergedStates | Done::FusedFinal => {}
            }
            Ok(())
        })?;
        while round.tasks() == 0 {
            *step = match *step {
                Step::MergeCapped => {
                    let frozen = capped
                        .and_then(capped::CappedState::frozen)
                        .ok_or_else(|| {
                            KernelError::invalid("missing frozen key set for capped merge")
                        })?;
                    let whole = capped::merge_capped_sources(spec, frozen, &mut result.sources)?;
                    result.group_count = whole.rows;
                    result.whole = whole;
                    Step::MergeStates
                }
                Step::MergeArraySlices => {
                    for &slice in array_slices.iter() {
                        round.push(Task::MergeArraySlice(slice))?;
                    }
                    array_slices.clear();
                    if kind.is_streaming() {
                        Step::FinishFused
                    } else {
                        Step::End
                    }
                }
                Step::MergeTables => {
                    if let Some(whole) =
                        result.merge_tables_step(spec, *distinct_seed, tables_merge)?
                    {
                        result.group_count = whole.rows;
                        if kind.is_count_only() {
                            result.whole = GroupRun::EMPTY;
                            Step::End
                        } else if let (Some(pd), Some(dist_part)) =
                            (spec.part_distinct, *distinct_part)
                        {
                            result.whole = whole;
                            if whole.rows > 0 {
                                let allocator = result.partitions.allocator().clone();
                                // SAFETY: `whole` points into `result.sources[0]`, live for this round.
                                let direct = unsafe {
                                    DirectDistinctMerge::new(whole, pd, *drivers, &allocator)
                                }?;
                                *distinct_target = Some(DistinctMergeTarget::Direct(
                                    Box::try_new_in(direct, allocator)?,
                                ));
                                result.plan_distinct(pd, dist_part, round)?;
                                Step::MergeDistinctDirect
                            } else {
                                Step::MergeStates
                            }
                        } else {
                            result.whole = whole;
                            Step::MergeStates
                        }
                    } else {
                        return Ok(Next::NotDone(self));
                    }
                }
                Step::MergeDistinctDirect => {
                    if let (Some(pd), Some(DistinctMergeTarget::Direct(mut direct))) =
                        (spec.part_distinct, distinct_target.take())
                    {
                        // SAFETY: all distinct tasks finished; `result.whole` states are exclusively owned.
                        unsafe { direct.fold_into_whole(result.whole, pd) }?;
                    }
                    Step::MergeStates
                }
                Step::MergeDistinctToSpread => {
                    if let (Some(pd), Some(dist_part)) = (spec.part_distinct, *distinct_part) {
                        result.plan_distinct(pd, dist_part, round)?;
                        if round.tasks() > 0 {
                            let allocator = result.partitions.allocator().clone();
                            let spread_merge = SpreadDistinctMerge::new(
                                result.partitioning,
                                *drivers,
                                &allocator,
                            )?;
                            *distinct_target = Some(DistinctMergeTarget::Spread(Box::try_new_in(
                                spread_merge,
                                allocator,
                            )?));
                            Step::CollectDistinctSpread
                        } else {
                            Step::Spread
                        }
                    } else {
                        Step::Spread
                    }
                }
                Step::CollectDistinctSpread => {
                    if let Some(DistinctMergeTarget::Spread(mut spread_merge)) =
                        distinct_target.take()
                    {
                        spread_merge.drain_spreads(&mut result.distinct_state_spreads)?;
                    }
                    Step::Spread
                }
                Step::MergeMorsels => {
                    if let Some(whole) =
                        result.merge_morsels_step(spec, *distinct_seed, morsels_merge)?
                    {
                        result.group_count = whole.rows;
                        if kind.is_count_only() {
                            result.whole = GroupRun::EMPTY;
                            Step::End
                        } else {
                            result.whole = whole;
                            Step::MergeStates
                        }
                    } else {
                        return Ok(Next::NotDone(self));
                    }
                }
                Step::Spread => {
                    result.plan_spread(round)?;
                    Step::Merge
                }
                Step::Merge => {
                    result.plan_merge(spec, round)?;
                    if kind.is_count_only() {
                        Step::End
                    } else if kind.is_streaming() {
                        Step::FinishFused
                    } else {
                        Step::MergeStates
                    }
                }
                Step::MergeStates => {
                    result.plan_states(round)?;
                    match round.tasks() {
                        0 if kind.is_streaming() && result.partitioning.bits == 0 => {
                            *consume_whole = None;
                            let total = result.whole.rows;
                            if *drivers > 1 && total > PARALLEL_GROUPS {
                                let slice_len = total
                                    .div_ceil(drivers.saturating_mul(2))
                                    .max(PARALLEL_GROUPS);
                                let mut off = 0usize;
                                while off < total {
                                    let len = slice_len.min(total - off);
                                    round.push(Task::ConsumeWholeSlice {
                                        offset: off,
                                        len,
                                        cursor: None,
                                    })?;
                                    off += len;
                                }
                                Step::FinishFused
                            } else {
                                Step::ConsumeWhole { offset: 0 }
                            }
                        }
                        0 if kind.is_streaming() => Step::FinishFused,
                        0 => Step::End,
                        _ => Step::MergeStates,
                    }
                }
                Step::ConsumeWhole { offset } => {
                    let total = result.whole.rows;
                    if offset < total {
                        let len = CONSUME_STEP_GROUPS.min(total - offset);
                        let cursor = consume_whole.get_or_insert_with(ConsumeCursor::new);
                        let consumer = consumer_lock
                            .read()
                            .map_err(|_| KernelError::invalid("fused consumer poisoned"))?;
                        // SAFETY: `result.whole` points into `result.sources`, which stay live
                        // until after `ConsumeWhole` finishes.
                        let progress = unsafe {
                            consumer.consume_slice_step(
                                spec,
                                result.whole,
                                offset,
                                len,
                                0,
                                cursor,
                                fused_failure,
                            )
                        }?;
                        drop(consumer);
                        match progress {
                            ConsumeStep::NotDone => {
                                *step = Step::ConsumeWhole { offset };
                                return Ok(Next::NotDone(self));
                            }
                            ConsumeStep::CellFailed => {
                                *consume_whole = None;
                                result.whole = GroupRun::EMPTY;
                                result.clear_sources();
                                return Ok(Next::NotDone(self));
                            }
                            ConsumeStep::Done => {
                                *consume_whole = None;
                                let next = offset + len;
                                if next < total {
                                    *step = Step::ConsumeWhole { offset: next };
                                    return Ok(Next::NotDone(self));
                                }
                            }
                        }
                    }
                    *consume_whole = None;
                    result.whole = GroupRun::EMPTY;
                    result.clear_sources();
                    Step::FinishFused
                }
                Step::FinishFused => {
                    result.whole = GroupRun::EMPTY;
                    result.clear_sources();
                    let mut consumer = consumer_lock
                        .write()
                        .map_err(|_| KernelError::invalid("fused consumer poisoned"))?;
                    // SAFETY: exclusive write lock guarantees no concurrent worker access.
                    match unsafe { consumer.finish_step() }? {
                        FinishProgress::NotDone => return Ok(Next::NotDone(self)),
                        FinishProgress::Tasks(tasks) => {
                            for part in 0..tasks {
                                round.push(Task::FusedFinal(part))?;
                            }
                            Step::FinishFused
                        }
                        FinishProgress::Done => Step::End,
                    }
                }
                Step::End => {
                    if kind.is_count_only() || kind.is_streaming() {
                        result.clear_sources();
                    } else if result.uses_array_slices {
                        result.retire_array_slice_sources();
                    }
                    if !kind.is_count_only() && !kind.is_streaming() {
                        result.check_texts(spec)?;
                    }
                    return Ok(Next::Result(self.result));
                }
            }
        }
        Ok(Next::Tasks(self.round.tasks(), self))
    }

    fn run_step(
        &self,
        spec: &GroupSpec,
        task: usize,
        driver: &mut GroupDriver,
        worker_id: usize,
        consumer_lock: &RwLock<FusedConsumer>,
        fused_failure: &Mutex<CellErrors>,
    ) -> KernelResult<bool> {
        let partitioning = self.spread;
        let allocator = &driver.allocator().clone();
        let tier = driver.tier;
        let is_count_only = self.consumer_kind.is_count_only();
        let is_streaming = self.consumer_kind.is_streaming();
        self.round.run_step(task, |task| match task {
            Task::Spread { source, mut groups, rows } => {
                let mut rows = match rows {
                    Some(rows) => rows,
                    None => Spread::of_partitions_fixed_chunk(
                        partitioning,
                        fixed_chunk_for(partitioning, spec.row_size(), allocator.query_limit()),
                        allocator,
                    )?,
                };
                groups.spread(spec, partitioning, 0, &mut rows)?;
                groups.free_table();
                Ok(StepOutcome::Done(Done::Spread { source, groups, rows }))
            }
            Task::MergeActive(active) => step_active_merge(
                active,
                spec,
                driver,
                worker_id,
                consumer_lock,
                fused_failure,
                allocator,
            ),
            Task::MergeDistinct(mut active) => {
                let pd = spec
                    .part_distinct
                    .ok_or_else(|| KernelError::invalid("missing part_distinct spec"))?;
                let dist_part = self
                    .distinct_part
                    .ok_or_else(|| KernelError::invalid("missing distinct partitioning"))?;
                let target = self
                    .distinct_target
                    .as_ref()
                    .ok_or_else(|| KernelError::invalid("missing distinct merge target"))?;
                match part_distinct::step_distinct_task(
                    &mut active,
                    spec,
                    pd,
                    dist_part,
                    self.distinct_seed,
                    target,
                    &mut driver.distinct_scratch,
                    worker_id,
                    tier,
                    allocator,
                )? {
                    DistinctStepOutcome::NotDone => {
                        Ok(StepOutcome::NotDone(Task::MergeDistinct(active)))
                    }
                    DistinctStepOutcome::Done => Ok(StepOutcome::Done(Done::MergedDistinct)),
                }
            }
            Task::Merge { mut tables, mut buffers, mut arg_buffers } => {
                // Take the merger out of the driver so any OOM/error drops it instead of leaving
                // half a partition in `driver.merger`.
                let mut merger = match driver.merger.take() {
                    Some(merger) => merger,
                    None => {
                        Box::try_new_in(Merger::new(spec, tier, allocator)?, allocator.clone())?
                    }
                };
                let merge_part = self.result.partitioning;
                let next_prior = merge_part.prior_bits + merge_part.bits;
                let row_size = spec.row_size();
                let arg_row_size = spec.arg_row.as_ref().map_or(0, |a| a.row_size);
                let resplit_threshold = (merge_l2_bytes() / row_size.saturating_add(32))
                    .clamp(RESPLIT_MIN_GROUPS, RESPLIT_MAX_GROUPS);
                let max_table_len = tables.iter().map(Groups::len).max().unwrap_or(0);
                let table_rows: usize = tables.iter().map(Groups::len).sum();
                let buffer_rows: usize = buffers.iter().map(|b| b.count(row_size)).sum();
                let arg_buffer_rows: usize = if arg_row_size > 0 {
                    arg_buffers.iter().map(|b| b.count(arg_row_size)).sum()
                } else {
                    0
                };
                let pending_rows = buffer_rows.saturating_add(arg_buffer_rows);
                let total_rows = table_rows.saturating_add(pending_rows);
                let has_work_to_resplit = total_rows > resplit_threshold
                    && !(tables.len() == 1 && buffers.is_empty() && arg_buffers.is_empty());
                let resplit_bits = if has_work_to_resplit && next_prior + RESPLIT_MIN_BITS <= 60 {
                    let est_groups = if max_table_len >= resplit_threshold {
                        Some(max_table_len.max(table_rows / 2))
                    } else if pending_rows > resplit_threshold {
                        let Merger { groups: probe, input, .. } = &mut *merger;
                        probe.clear();
                        // SAFETY: `buffers` hold packed `(key, state)` rows and `arg_buffers`
                        // hold packed `(key, args)` rows whose key texts live in `result.sources`.
                        let (_sampled_rows, sampled_runs, distinct) = unsafe {
                            probe.sample_distinct(
                                spec,
                                &mut buffers,
                                &mut arg_buffers,
                                RESPLIT_SAMPLE_ROWS,
                                &mut input.work,
                            )
                        }?;
                        let combined_est = if sampled_runs >= RESPLIT_MIN_SAMPLE_RUNS
                            && distinct * 4 >= sampled_runs * 3
                        {
                            let collisions = sampled_runs - distinct;
                            let est = if collisions == 0 {
                                total_rows
                            } else {
                                // Second-order inverse of the occupancy curve:
                                // E[D]/n = (1 - exp(-n/G)) / (n/G) => G ~= n * (3n - 2c) / (6c).
                                let n = sampled_runs as u128;
                                let c = collisions as u128;
                                let num = n * (3 * n - 2 * c);
                                let den = 6 * c;
                                (num / den).clamp(distinct as u128, total_rows as u128) as usize
                            };
                            (est > resplit_threshold).then_some(est)
                        } else {
                            None
                        };
                        if combined_est.is_some() {
                            combined_est
                        } else {
                            // Lower bound `|A U B| >= |A|`: when multiple buffers exist and
                            // cross-driver sample windows overlapped due to different spill
                            // offsets (whether lowering `est` or pushing `distinct / sampled_runs`
                            // below 75%), verify whether the largest single buffer alone exceeds
                            // `resplit_threshold`.
                            let mut non_empty_count = 0usize;
                            let mut best_arg: Option<(usize, usize)> = None;
                            if arg_row_size > 0 {
                                for (idx, b) in arg_buffers.iter().enumerate() {
                                    let rows = b.count(arg_row_size);
                                    if rows > 0 {
                                        non_empty_count += 1;
                                        if best_arg.is_none_or(|(_, best)| rows > best) {
                                            best_arg = Some((idx, rows));
                                        }
                                    }
                                }
                            }
                            let mut best_state: Option<(usize, usize)> = None;
                            for (idx, b) in buffers.iter().enumerate() {
                                let rows = b.count(row_size);
                                if rows > 0 {
                                    non_empty_count += 1;
                                    if best_state.is_none_or(|(_, best)| rows > best) {
                                        best_state = Some((idx, rows));
                                    }
                                }
                            }
                            let single = if non_empty_count > 1 {
                                match (best_arg, best_state) {
                                    (Some((ai, ar)), Some((si, sr))) => {
                                        if ar >= sr {
                                            Some((true, ai, ar))
                                        } else {
                                            Some((false, si, sr))
                                        }
                                    }
                                    (Some((ai, ar)), None) => Some((true, ai, ar)),
                                    (None, Some((si, sr))) => Some((false, si, sr)),
                                    (None, None) => None,
                                }
                            } else {
                                None
                            };
                            if let Some((is_arg, idx, single_rows)) = single {
                                if single_rows > resplit_threshold {
                                    probe.clear();
                                    let (_, s_runs, s_distinct) = unsafe {
                                        if is_arg {
                                            probe.sample_distinct(
                                                spec,
                                                &mut [],
                                                &mut arg_buffers[idx..=idx],
                                                RESPLIT_SAMPLE_ROWS,
                                                &mut input.work,
                                            )
                                        } else {
                                            probe.sample_distinct(
                                                spec,
                                                &mut buffers[idx..=idx],
                                                &mut [],
                                                RESPLIT_SAMPLE_ROWS,
                                                &mut input.work,
                                            )
                                        }
                                    }?;
                                    if s_runs >= RESPLIT_MIN_SAMPLE_RUNS
                                        && s_distinct * 4 >= s_runs * 3
                                    {
                                        let s_coll = s_runs - s_distinct;
                                        let s_est = if s_coll == 0 {
                                            single_rows
                                        } else {
                                            let n = s_runs as u128;
                                            let c = s_coll as u128;
                                            let num = n * (3 * n - 2 * c);
                                            let den = 6 * c;
                                            (num / den)
                                                .clamp(s_distinct as u128, single_rows as u128)
                                                as usize
                                        };
                                        (s_est > resplit_threshold).then_some(s_est)
                                    } else {
                                        None
                                    }
                                } else {
                                    None
                                }
                            } else {
                                None
                            }
                        }
                    } else {
                        None
                    };
                    est_groups.and_then(|est| {
                        let target_sub = (resplit_threshold / 2).max(4_096);
                        let sub_bits = est
                            .div_ceil(target_sub)
                            .next_power_of_two()
                            .trailing_zeros()
                            .clamp(RESPLIT_MIN_BITS, RESPLIT_MAX_BITS)
                            .min(60 - next_prior);
                        let needed = table_rows
                            .saturating_add(buffer_rows)
                            .saturating_mul(row_size)
                            .saturating_add(arg_buffer_rows.saturating_mul(arg_row_size))
                            .saturating_add((1usize << sub_bits) * 4_096);
                        allocator.has_room(needed).then_some(sub_bits)
                    })
                } else {
                    None
                };

                if let Some(sub_bits) = resplit_bits {
                    let sub = Partitioning { prior_bits: next_prior, bits: sub_bits };
                    let mut sub_spread = if !tables.is_empty() || !buffers.is_empty() {
                        Some(Spread::of_partitions(sub, allocator)?)
                    } else {
                        None
                    };
                    let mut sub_arg_spread = if !arg_buffers.is_empty() && arg_row_size > 0 {
                        Some(Spread::of_partitions(sub, allocator)?)
                    } else {
                        None
                    };
                    let has_table_texts = tables.iter().any(Groups::has_texts);
                    if let Some(sub_spread) = &mut sub_spread {
                        for table in tables.iter_mut() {
                            table.spread(spec, sub, 0, sub_spread)?;
                            // Free keys, states, and index while retaining `table`'s text
                            // arena until every sub-partition has copied or consumed the key
                            // texts it needs.
                            table.free_table();
                        }
                    }
                    let mut runs = AcVec::new_in(allocator.clone());
                    let mut hashes = [0u64; CHUNK];
                    let mut targets = [0u64; CHUNK];
                    if let Some(sub_spread) = &mut sub_spread {
                        while let Some(mut buffer) = pop(&mut buffers) {
                            runs.clear();
                            buffer.runs(row_size, &mut runs)?;
                            for run in runs.iter() {
                                for from in (0..run.rows).step_by(CHUNK) {
                                    let len = CHUNK.min(run.rows - from);
                                    let start = run.start as u64 + (from * row_size) as u64;
                                    // SAFETY: packed `(key, state)` rows start with their key word.
                                    unsafe {
                                        hash_rows(
                                            spec.form(),
                                            tier,
                                            start,
                                            row_size,
                                            len,
                                            &mut hashes,
                                        )
                                    };
                                    let targets = targets.get_mut(..len).unwrap_or_default();
                                    sub_spread.place(sub, &hashes, row_size, targets)?;
                                    // SAFETY: distinct buffers, `row_size` bytes per row.
                                    unsafe {
                                        copy_stride_to_targets(tier, start, row_size, targets);
                                    }
                                }
                            }
                        }
                    }
                    if let Some(sub_arg_spread) = &mut sub_arg_spread {
                        let arg_pair_hash = spec.arg_row.as_ref().and_then(|a| a.pair_hash);
                        while let Some(mut buffer) = pop(&mut arg_buffers) {
                            runs.clear();
                            buffer.runs(arg_row_size, &mut runs)?;
                            for run in runs.iter() {
                                for from in (0..run.rows).step_by(CHUNK) {
                                    let len = CHUNK.min(run.rows - from);
                                    let start = run.start as u64 + (from * arg_row_size) as u64;
                                    // SAFETY: packed `(key, args)` rows start with their key word
                                    // or compact hashless pair.
                                    unsafe {
                                        if let Some(pair_hash) = arg_pair_hash.as_ref() {
                                            hash_compact_pair_rows(
                                                tier,
                                                start,
                                                arg_row_size,
                                                len,
                                                pair_hash,
                                                &mut hashes,
                                            );
                                        } else {
                                            hash_rows(
                                                spec.form(),
                                                tier,
                                                start,
                                                arg_row_size,
                                                len,
                                                &mut hashes,
                                            );
                                        }
                                    };
                                    let targets = targets.get_mut(..len).unwrap_or_default();
                                    sub_arg_spread.place(sub, &hashes, arg_row_size, targets)?;
                                    // SAFETY: distinct buffers, `arg_row_size` bytes per row.
                                    unsafe {
                                        copy_stride_to_targets(tier, start, arg_row_size, targets);
                                    }
                                }
                            }
                        }
                    }
                    merger.input.last = None;
                    merger.inplace.last_ratio = None;
                    if is_count_only {
                        let result = (|| -> KernelResult<Done> {
                            let is_inplace_enabled = is_inplace_eligible(spec);
                            let Merger { groups: new, input, inplace } = &mut *merger;
                            let mut total_count = 0usize;
                            let mut heaps = [];
                            for sub_part in 0..sub.count() {
                                input.reset_partition();
                                if let Some(sub_spread) = &mut sub_spread {
                                    sub_spread.take(sub, sub_part, row_size, &mut input.buffers)?;
                                }
                                if let Some(sub_arg_spread) = &mut sub_arg_spread {
                                    sub_arg_spread.take(
                                        sub,
                                        sub_part,
                                        arg_row_size,
                                        &mut input.arg_buffers,
                                    )?;
                                }
                                if input.buffers.is_empty() && input.arg_buffers.is_empty() {
                                    continue;
                                }
                                if is_inplace_enabled {
                                    let sub_rows: usize = input
                                        .buffers
                                        .iter()
                                        .map(|b| b.count(row_size))
                                        .sum::<usize>()
                                        .saturating_add(if arg_row_size > 0 {
                                            input
                                                .arg_buffers
                                                .iter()
                                                .map(|b| b.count(arg_row_size))
                                                .sum()
                                        } else {
                                            0
                                        });
                                    if sub_rows < MAX_INPLACE_ROWS {
                                        let est = inplace.estimate_groups(sub_rows);
                                        let bufs = std::mem::replace(
                                            &mut input.buffers,
                                            AcVec::new_in(allocator.clone()),
                                        );
                                        let abufs = std::mem::replace(
                                            &mut input.arg_buffers,
                                            AcVec::new_in(allocator.clone()),
                                        );
                                        // SAFETY: buffers hold valid rows and `tables` stays live.
                                        total_count += unsafe {
                                            count_distinct_inplace(
                                                spec, tier, bufs, abufs, est, inplace, allocator,
                                            )?
                                        };
                                        continue;
                                    }
                                }
                                new.clear();
                                input.merge_into(new, spec, false, &mut heaps)?;
                                total_count += new.len();
                                new.clear();
                            }
                            input.last = None;
                            inplace.last_ratio = None;
                            drop(tables);
                            Ok(Done::Consumed(total_count))
                        })();
                        if let Ok(done) = result {
                            driver.merger = Some(merger);
                            return Ok(StepOutcome::Done(done));
                        }
                        return result.map(StepOutcome::Done);
                    }
                    if is_streaming && is_inplace_eligible(spec) && total_rows < MAX_INPLACE_ROWS {
                        let result = (|| -> KernelResult<Done> {
                            let Merger { input, inplace, .. } = &mut *merger;
                            let mut total_count = 0usize;
                            for sub_part in 0..sub.count() {
                                input.reset_partition();
                                if let Some(sub_spread) = &mut sub_spread {
                                    sub_spread.take(sub, sub_part, row_size, &mut input.buffers)?;
                                }
                                if let Some(sub_arg_spread) = &mut sub_arg_spread {
                                    sub_arg_spread.take(
                                        sub,
                                        sub_part,
                                        arg_row_size,
                                        &mut input.arg_buffers,
                                    )?;
                                }
                                if input.buffers.is_empty() && input.arg_buffers.is_empty() {
                                    continue;
                                }
                                let bufs = std::mem::replace(
                                    &mut input.buffers,
                                    AcVec::new_in(allocator.clone()),
                                );
                                let abufs = std::mem::replace(
                                    &mut input.arg_buffers,
                                    AcVec::new_in(allocator.clone()),
                                );
                                // SAFETY: `tables` and `result.sources` stay live through consume.
                                let (count, is_failed) = unsafe {
                                    merge_buffers_inplace_streaming(
                                        spec,
                                        tier,
                                        bufs,
                                        abufs,
                                        inplace,
                                        worker_id,
                                        consumer_lock,
                                        fused_failure,
                                        allocator,
                                    )?
                                };
                                total_count += count;
                                if is_failed {
                                    break;
                                }
                            }
                            inplace.last_ratio = None;
                            drop(tables);
                            Ok(Done::Consumed(total_count))
                        })();
                        if let Ok(done) = result {
                            driver.merger = Some(merger);
                            return Ok(StepOutcome::Done(done));
                        }
                        return result.map(StepOutcome::Done);
                    }
                    if is_streaming || spec.has_growing_aggs {
                        let out = if is_streaming {
                            AcVec::new_in(allocator.clone())
                        } else {
                            AcVec::with_capacity_in(sub.count(), allocator.clone())?
                        };
                        let active = Box::try_new_in(
                            ActiveMerge::Resplit(ResplitMerge {
                                merger,
                                _tables: tables,
                                sub,
                                sub_spread,
                                sub_arg_spread,
                                has_table_texts,
                                is_streaming,
                                sub_part: 0,
                                total_count: 0,
                                distinct_seed: self.distinct_seed,
                                out,
                                phase: ResplitPhase::NextPart,
                            }),
                            allocator.clone(),
                        )?;
                        return step_active_merge(
                            active,
                            spec,
                            driver,
                            worker_id,
                            consumer_lock,
                            fused_failure,
                            allocator,
                        );
                    }
                    let result = (|| -> KernelResult<Done> {
                        let is_inplace_enabled = is_inplace_eligible(spec) && !has_table_texts;
                        let Merger { groups: new, input, inplace } = &mut *merger;
                        let mut out = AcVec::with_capacity_in(sub.count(), allocator.clone())?;
                        for sub_part in 0..sub.count() {
                            input.reset_partition();
                            if let Some(sub_spread) = &mut sub_spread {
                                sub_spread.take(sub, sub_part, row_size, &mut input.buffers)?;
                            }
                            if let Some(sub_arg_spread) = &mut sub_arg_spread {
                                sub_arg_spread.take(
                                    sub,
                                    sub_part,
                                    arg_row_size,
                                    &mut input.arg_buffers,
                                )?;
                            }
                            if input.buffers.is_empty() && input.arg_buffers.is_empty() {
                                continue;
                            }
                            let sub_rows: usize = input
                                .buffers
                                .iter()
                                .map(|b| b.count(row_size))
                                .sum::<usize>()
                                .saturating_add(if arg_row_size > 0 {
                                    input
                                        .arg_buffers
                                        .iter()
                                        .map(|b| b.count(arg_row_size))
                                        .sum()
                                } else {
                                    0
                                });
                            if is_inplace_enabled
                                && sub_rows < MAX_INPLACE_ROWS
                                && if input.arg_buffers.is_empty() {
                                    inplace.prefers_inplace_state(false)
                                } else {
                                    inplace.prefers_inplace_arg(spec, false)
                                }
                            {
                                let bufs = std::mem::replace(
                                    &mut input.buffers,
                                    AcVec::new_in(allocator.clone()),
                                );
                                let abufs = std::mem::replace(
                                    &mut input.arg_buffers,
                                    AcVec::new_in(allocator.clone()),
                                );
                                // SAFETY: `!has_table_texts` so texts live in `result.sources` or lasting.
                                let merged = unsafe {
                                    merge_buffers_inplace_to_merged(
                                        spec, tier, bufs, abufs, inplace, allocator,
                                    )?
                                };
                                out.push(merged)?;
                                continue;
                            }
                            let mut sub_heaps = new_heaps_seeded(
                                spec.aggregations.len(),
                                self.distinct_seed,
                                allocator,
                            )?;
                            sub_heaps.iter_mut().for_each(Heap::defer_large_merges);
                            new.clear();
                            input.merge_into(new, spec, has_table_texts, &mut sub_heaps)?;
                            let (stored, texts) = if has_table_texts {
                                let (stored, texts) = new.take_with_texts()?;
                                (stored, Some(texts))
                            } else {
                                (new.take()?, None)
                            };
                            out.push(Merged {
                                groups: MergedGroups::Contiguous(stored),
                                heaps: sub_heaps,
                                texts,
                            })?;
                        }
                        input.last = None;
                        inplace.last_ratio = None;
                        drop(tables);
                        Ok(Done::MergedMany(out))
                    })();
                    if let Ok(done) = result {
                        driver.merger = Some(merger);
                        return Ok(StepOutcome::Done(done));
                    }
                    return result.map(StepOutcome::Done);
                }

                if is_count_only {
                    let result = (|| -> KernelResult<Done> {
                        if tables.is_empty() && buffers.is_empty() && arg_buffers.is_empty() {
                            return Ok(Done::Consumed(0));
                        }
                        if tables.is_empty()
                            && is_inplace_eligible(spec)
                            && pending_rows < MAX_INPLACE_ROWS
                        {
                            let est = merger.inplace.estimate_groups(pending_rows);
                            // SAFETY: buffers hold valid rows of `spec`; texts stay live.
                            let count = unsafe {
                                count_distinct_inplace(
                                    spec,
                                    tier,
                                    buffers,
                                    arg_buffers,
                                    est,
                                    &mut merger.inplace,
                                    allocator,
                                )?
                            };
                            return Ok(Done::Consumed(count));
                        }
                        let Merger { groups: new, input, .. } = &mut *merger;
                        let mut heaps = [];
                        // Keep the largest compacted table in place instead of re-inserting it.
                        tables.sort_unstable_by_key(Groups::len);
                        let mut largest = pop(&mut tables);
                        let count = match &mut largest {
                            Some(groups) => {
                                // Keep `tables` alive until after `largest` drops so `keeps_texts = false` is sound.
                                for table in tables.iter() {
                                    // SAFETY: `table` outlives `groups` (dropped below), and
                                    // `spec.aggregations` is empty so no aggregate states move.
                                    unsafe {
                                        groups.merge(
                                            spec,
                                            &table.run(),
                                            false,
                                            &mut input.work,
                                            &mut heaps,
                                        )
                                    }?;
                                }
                                input.reset_partition();
                                input.buffers = buffers;
                                input.arg_buffers = arg_buffers;
                                input.merge_into(groups, spec, false, &mut heaps)?;
                                groups.len()
                            }
                            None => {
                                new.clear();
                                input.reset_partition();
                                input.buffers = buffers;
                                input.arg_buffers = arg_buffers;
                                input.merge_into(new, spec, false, &mut heaps)?;
                                let count = new.len();
                                new.clear();
                                count
                            }
                        };
                        drop(largest);
                        drop(tables);
                        Ok(Done::Consumed(count))
                    })();
                    if let Ok(done) = result {
                        driver.merger = Some(merger);
                        return Ok(StepOutcome::Done(done));
                    }
                    return result.map(StepOutcome::Done);
                }

                if is_streaming
                    && tables.is_empty()
                    && is_inplace_eligible(spec)
                    && pending_rows < MAX_INPLACE_ROWS
                    && if arg_buffers.is_empty() {
                        merger.inplace.prefers_inplace_state(true)
                    } else {
                        merger.inplace.prefers_inplace_arg(spec, true)
                    }
                {
                    if buffers.is_empty() && arg_buffers.is_empty() {
                        driver.merger = Some(merger);
                        return Ok(StepOutcome::Done(Done::Consumed(0)));
                    }
                    // SAFETY: `buffers` / `arg_buffers` hold valid rows; `result.sources` stays live.
                    let result = unsafe {
                        merge_buffers_inplace_streaming(
                            spec,
                            tier,
                            buffers,
                            arg_buffers,
                            &mut merger.inplace,
                            worker_id,
                            consumer_lock,
                            fused_failure,
                            allocator,
                        )
                    };
                    if let Ok((count, _)) = result {
                        driver.merger = Some(merger);
                        return Ok(StepOutcome::Done(Done::Consumed(count)));
                    }
                    return result.map(|(count, _)| StepOutcome::Done(Done::Consumed(count)));
                }

                if is_streaming || spec.has_growing_aggs {
                    if is_streaming
                        && tables.is_empty()
                        && buffers.is_empty()
                        && arg_buffers.is_empty()
                    {
                        driver.merger = Some(merger);
                        return Ok(StepOutcome::Done(Done::Consumed(0)));
                    }
                    let mut heaps =
                        new_heaps_seeded(spec.aggregations.len(), self.distinct_seed, allocator)?;
                    if !is_streaming {
                        heaps.iter_mut().for_each(Heap::defer_large_merges);
                    }
                    tables.sort_unstable_by_key(Groups::len);
                    let largest = pop(&mut tables);
                    if largest.is_none() {
                        merger.groups.clear();
                    }
                    merger.input.reset_partition();
                    merger.input.buffers = buffers;
                    merger.input.arg_buffers = arg_buffers;
                    let phase = if tables.is_empty() {
                        DirectPhase::MergeBuffers
                    } else {
                        DirectPhase::MergeTables { table_idx: 0, merge_state: None }
                    };
                    let active = Box::try_new_in(
                        ActiveMerge::Direct(DirectMerge {
                            merger,
                            tables,
                            largest,
                            heaps,
                            is_streaming,
                            phase,
                        }),
                        allocator.clone(),
                    )?;
                    return step_active_merge(
                        active,
                        spec,
                        driver,
                        worker_id,
                        consumer_lock,
                        fused_failure,
                        allocator,
                    );
                }

                if tables.is_empty()
                    && is_inplace_eligible(spec)
                    && pending_rows < MAX_INPLACE_ROWS
                    && if arg_buffers.is_empty() {
                        merger.inplace.prefers_inplace_state(false)
                    } else {
                        merger.inplace.prefers_inplace_arg(spec, false)
                    }
                {
                    // SAFETY: `buffers` / `arg_buffers` hold valid rows; `result.sources` stays live.
                    let result = unsafe {
                        merge_buffers_inplace_to_merged(
                            spec,
                            tier,
                            buffers,
                            arg_buffers,
                            &mut merger.inplace,
                            allocator,
                        )
                    };
                    if let Ok(merged) = result {
                        driver.merger = Some(merger);
                        return Ok(StepOutcome::Done(Done::Merged(merged)));
                    }
                    return result.map(|m| StepOutcome::Done(Done::Merged(m)));
                }

                // Fast one-shot path for non-streaming fixed-size aggregates with compacted tables.
                let result = (|| -> KernelResult<Done> {
                    let Merger { groups: new, input, .. } = &mut *merger;
                    input.reset_partition();
                    input.buffers = buffers;
                    input.arg_buffers = arg_buffers;
                    let mut heaps =
                        new_heaps_seeded(spec.aggregations.len(), self.distinct_seed, allocator)?;
                    heaps.iter_mut().for_each(Heap::defer_large_merges);
                    // the most groups stay where they are
                    tables.sort_unstable_by_key(Groups::len);
                    let mut largest = pop(&mut tables);
                    let groups = largest.as_mut().unwrap_or(new);
                    while let Some(table) = pop(&mut tables) {
                        let work = &mut input.work;
                        // SAFETY: this is the only merge of these groups; `keeps_texts` copies any
                        // newly inserted key texts into `groups` before `table` drops its arena.
                        unsafe {
                            groups.merge(spec, &table.run(), table.has_texts(), work, &mut heaps)
                        }?;
                    }
                    input.merge_into(groups, spec, false, &mut heaps)?;
                    let (groups, texts) = match largest {
                        Some(groups) => {
                            let (groups, texts) = groups.end();
                            (groups, Some(texts))
                        }
                        None => (new.take()?, None),
                    };
                    Ok(Done::Merged(Merged {
                        groups: MergedGroups::Contiguous(groups),
                        heaps,
                        texts,
                    }))
                })();
                if let Ok(done) = result {
                    driver.merger = Some(merger);
                    return Ok(StepOutcome::Done(done));
                }
                result.map(StepOutcome::Done)
            }
            Task::MergeArraySlice(slice) => {
                const STACK_VIEWS: usize = 32;
                let empty_view = ArrayDriverView {
                    view: ArrayView {
                        tickets: &[],
                        first: 0,
                        sentinel: 0,
                        sentinel_ticket: 0,
                    },
                    states_base: 0,
                    state_stride: 0,
                };
                let mut stack_views = [empty_view; STACK_VIEWS];
                let mut heap_views = AcVec::new_in(allocator.clone());
                let mut n_views = 0usize;
                let mut use_heap = false;
                for &bounds in self.array_drivers.iter() {
                    let Some(source) = self.result.sources.get(bounds.source_idx) else {
                        return Err(KernelError::invalid(
                            "missing driver source in array slice merge",
                        ));
                    };
                    let Some(g) = source.groups.as_deref() else {
                        continue;
                    };
                    let Some(mut view) = g.array_view_raw() else {
                        return Err(KernelError::invalid(
                            "expected dense Array table in array slice merge",
                        ));
                    };
                    if bounds.lo < bounds.hi {
                        let Some(tickets) = view.tickets.get(bounds.lo..bounds.hi) else {
                            return Err(KernelError::invalid(
                                "array slice bounds out of range for dense Array table",
                            ));
                        };
                        view.tickets = tickets;
                        view.first = view.first.wrapping_add(bounds.lo as i64);
                    } else {
                        view.tickets = &[];
                    }
                    let run = g.run();
                    let dv = ArrayDriverView {
                        view,
                        states_base: run.states,
                        state_stride: run.state_stride,
                    };
                    if !use_heap && n_views < STACK_VIEWS {
                        stack_views[n_views] = dv;
                        n_views += 1;
                    } else {
                        if !use_heap {
                            heap_views.reserve(self.array_drivers.len())?;
                            for &item in &stack_views[..n_views] {
                                heap_views.push(item)?;
                            }
                            use_heap = true;
                        }
                        heap_views.push(dv)?;
                    }
                }
                let views: &[ArrayDriverView<'_>] = if use_heap {
                    &heap_views[..]
                } else {
                    &stack_views[..n_views]
                };
                if is_count_only {
                    let count = count_array_slice(views, slice, tier, allocator)?;
                    return Ok(StepOutcome::Done(Done::Consumed(count)));
                }
                // SAFETY: `self.result.sources` stay live and immutable for the entire round.
                let Some(stored) =
                    unsafe { merge_array_slice(spec, views, slice, tier, allocator) }?
                else {
                    return Ok(StepOutcome::Done(Done::Consumed(0)));
                };
                if is_streaming {
                    let mut cursor = ConsumeCursor::new();
                    let run = stored.run();
                    let count = run.rows;
                    let consumer = consumer_lock
                        .read()
                        .map_err(|_| KernelError::invalid("fused consumer poisoned"))?;
                    // SAFETY: `stored` owns its keys and states and stays live during this call.
                    let progress = unsafe {
                        consumer.consume_slice_step(
                            spec,
                            run,
                            0,
                            count,
                            worker_id,
                            &mut cursor,
                            fused_failure,
                        )
                    }?;
                    drop(consumer);
                    match progress {
                        ConsumeStep::NotDone => {
                            let active = Box::try_new_in(
                                ActiveMerge::ArraySliceConsume { stored, cursor },
                                allocator.clone(),
                            )?;
                            Ok(StepOutcome::NotDone(Task::MergeActive(active)))
                        }
                        ConsumeStep::Done | ConsumeStep::CellFailed => {
                            drop(stored);
                            Ok(StepOutcome::Done(Done::Consumed(count)))
                        }
                    }
                } else {
                    Ok(StepOutcome::Done(Done::Merged(Merged {
                        groups: MergedGroups::Contiguous(stored),
                        heaps: AcVec::new_in(allocator.clone()),
                        texts: None,
                    })))
                }
            }
            Task::ConsumeWholeSlice { offset, len, mut cursor } => {
                let mut local = match cursor.as_deref_mut() {
                    Some(c) => std::mem::replace(c, ConsumeCursor::new()),
                    None => ConsumeCursor::new(),
                };
                let consumer = consumer_lock
                    .read()
                    .map_err(|_| KernelError::invalid("fused consumer poisoned"))?;
                // SAFETY: `self.result.whole` points into `self.result.sources`, live for the round.
                let progress = unsafe {
                    consumer.consume_slice_step(
                        spec,
                        self.result.whole,
                        offset,
                        len,
                        worker_id,
                        &mut local,
                        fused_failure,
                    )
                }?;
                drop(consumer);
                match progress {
                    ConsumeStep::NotDone => {
                        match cursor.as_deref_mut() {
                            Some(c) => *c = local,
                            None => {
                                cursor = Some(Box::try_new_in(local, allocator.clone())?);
                            }
                        }
                        Ok(StepOutcome::NotDone(Task::ConsumeWholeSlice {
                            offset,
                            len,
                            cursor,
                        }))
                    }
                    // `result.group_count` was already set to `whole.rows` in the prior step.
                    ConsumeStep::Done | ConsumeStep::CellFailed => {
                        Ok(StepOutcome::Done(Done::Consumed(0)))
                    }
                }
            }
            Task::MergeStates { merge, task } => {
                // SAFETY: the result has the heap, and each task of the round runs once.
                unsafe { merge.run(tier, task, &mut driver.counted) }?;
                Ok(StepOutcome::Done(Done::MergedStates))
            }
            Task::FusedFinal(part) => {
                let consumer = consumer_lock
                    .read()
                    .map_err(|_| KernelError::invalid("fused consumer poisoned"))?;
                // SAFETY: each part runs once during the round.
                unsafe { consumer.finish_part(part, worker_id) }?;
                Ok(StepOutcome::Done(Done::FusedFinal))
            }
        })
    }
}

/// Advances a resumable [`ActiveMerge`] by one bounded cooperative quantum, returning
/// [`StepOutcome::NotDone`] when a heavy growing-state merge or fused-consumer finish yields
/// for cancellation checks.
fn step_active_merge(
    mut active: Box<ActiveMerge, QdbAllocator>,
    spec: &GroupSpec,
    driver: &mut GroupDriver,
    worker_id: usize,
    consumer_lock: &RwLock<FusedConsumer>,
    fused_failure: &Mutex<CellErrors>,
    allocator: &QdbAllocator,
) -> KernelResult<StepOutcome<Task, Done>> {
    match &mut *active {
        ActiveMerge::Direct(state) => loop {
            match &mut state.phase {
                DirectPhase::MergeTables { table_idx, merge_state } => {
                    let Merger { groups: new, input, .. } = &mut *state.merger;
                    let groups = state.largest.as_mut().unwrap_or(new);
                    while *table_idx < state.tables.len() {
                        let table = &mut state.tables[*table_idx];
                        let keeps_texts = !state.is_streaming && table.has_texts();
                        // SAFETY: `tables` stay live in `DirectMerge` across yields; for streaming,
                        // `free_table()` drops keys, states, and index while retaining text arenas
                        // until after `Consume` completes.
                        let done = unsafe {
                            groups.merge_step(
                                spec,
                                &table.run(),
                                keeps_texts,
                                &mut input.work,
                                &mut state.heaps,
                                merge_state,
                            )
                        }?;
                        if !done {
                            return Ok(StepOutcome::NotDone(Task::MergeActive(active)));
                        }
                        if state.is_streaming {
                            table.free_table();
                        }
                        *table_idx += 1;
                    }
                    if !state.is_streaming {
                        state.tables.clear();
                    }
                    state.phase = DirectPhase::MergeBuffers;
                }
                DirectPhase::MergeBuffers => {
                    let Merger { groups: new, input, .. } = &mut *state.merger;
                    let groups = state.largest.as_mut().unwrap_or(new);
                    let max_rows = if spec.has_growing_aggs {
                        MERGE_TASK_STEP_ROWS
                    } else {
                        usize::MAX
                    };
                    let (_, is_done) =
                        input.merge_into_step(groups, spec, false, &mut state.heaps, max_rows)?;
                    if !is_done {
                        return Ok(StepOutcome::NotDone(Task::MergeActive(active)));
                    }
                    if state.is_streaming {
                        state.phase = DirectPhase::Consume { cursor: ConsumeCursor::new() };
                    } else {
                        let DirectMerge { mut merger, largest, heaps, .. } = match *active {
                            ActiveMerge::Direct(d) => d,
                            ActiveMerge::Resplit(_) | ActiveMerge::ArraySliceConsume { .. } => {
                                return Err(KernelError::invalid("unexpected active merge state"));
                            }
                        };
                        let (stored, texts) = match largest {
                            Some(groups) => {
                                let (stored, texts) = groups.end();
                                (stored, Some(texts))
                            }
                            None => (merger.groups.take()?, None),
                        };
                        driver.merger = Some(merger);
                        return Ok(StepOutcome::Done(Done::Merged(Merged {
                            groups: MergedGroups::Contiguous(stored),
                            heaps,
                            texts,
                        })));
                    }
                }
                DirectPhase::Consume { cursor } => {
                    let consumer = consumer_lock
                        .read()
                        .map_err(|_| KernelError::invalid("fused consumer poisoned"))?;
                    let run = state.largest.as_ref().unwrap_or(&state.merger.groups).run();
                    // SAFETY: `largest`/`merger.groups`, `tables`, `heaps`, and `result.sources`
                    // all stay live in `DirectMerge` for the full duration of `consume_slice_step`.
                    let progress = unsafe {
                        consumer.consume_slice_step(
                            spec,
                            run,
                            0,
                            run.rows,
                            worker_id,
                            cursor,
                            fused_failure,
                        )
                    }?;
                    drop(consumer);
                    match progress {
                        ConsumeStep::NotDone => {
                            return Ok(StepOutcome::NotDone(Task::MergeActive(active)));
                        }
                        ConsumeStep::Done | ConsumeStep::CellFailed => {
                            let DirectMerge { mut merger, largest, .. } = match *active {
                                ActiveMerge::Direct(d) => d,
                                ActiveMerge::Resplit(_) | ActiveMerge::ArraySliceConsume { .. } => {
                                    return Err(KernelError::invalid(
                                        "unexpected active merge state",
                                    ));
                                }
                            };
                            let count = run.rows;
                            if largest.is_none() {
                                merger.groups.clear();
                            }
                            driver.merger = Some(merger);
                            return Ok(StepOutcome::Done(Done::Consumed(count)));
                        }
                    }
                }
            }
        },
        ActiveMerge::Resplit(state) => {
            let row_size = spec.row_size();
            let arg_row_size = spec.arg_row.as_ref().map_or(0, |a| a.row_size);
            loop {
                match &mut state.phase {
                    ResplitPhase::NextPart => {
                        if state.sub_part >= state.sub.count() {
                            let ResplitMerge { mut merger, is_streaming, total_count, out, .. } =
                                match *active {
                                    ActiveMerge::Resplit(r) => r,
                                    ActiveMerge::Direct(_)
                                    | ActiveMerge::ArraySliceConsume { .. } => {
                                        return Err(KernelError::invalid(
                                            "unexpected active merge state",
                                        ));
                                    }
                                };
                            merger.input.last = None;
                            driver.merger = Some(merger);
                            return Ok(StepOutcome::Done(if is_streaming {
                                Done::Consumed(total_count)
                            } else {
                                Done::MergedMany(out)
                            }));
                        }
                        let sub_part = state.sub_part;
                        let Merger { groups: new, input, .. } = &mut *state.merger;
                        input.reset_partition();
                        if let Some(sub_spread) = &mut state.sub_spread {
                            sub_spread.take(state.sub, sub_part, row_size, &mut input.buffers)?;
                        }
                        if let Some(sub_arg_spread) = &mut state.sub_arg_spread {
                            sub_arg_spread.take(
                                state.sub,
                                sub_part,
                                arg_row_size,
                                &mut input.arg_buffers,
                            )?;
                        }
                        if input.buffers.is_empty() && input.arg_buffers.is_empty() {
                            state.sub_part += 1;
                            continue;
                        }
                        let mut sub_heaps = new_heaps_seeded(
                            spec.aggregations.len(),
                            state.distinct_seed,
                            allocator,
                        )?;
                        if !state.is_streaming {
                            sub_heaps.iter_mut().for_each(Heap::defer_large_merges);
                        }
                        new.clear();
                        state.phase = ResplitPhase::MergeBuffers { sub_heaps };
                    }
                    ResplitPhase::MergeBuffers { sub_heaps } => {
                        let Merger { groups: new, input, .. } = &mut *state.merger;
                        let keeps_texts = !state.is_streaming && state.has_table_texts;
                        let max_rows = if spec.has_growing_aggs {
                            MERGE_TASK_STEP_ROWS
                        } else {
                            usize::MAX
                        };
                        let (_, is_done) =
                            input.merge_into_step(new, spec, keeps_texts, sub_heaps, max_rows)?;
                        if !is_done {
                            return Ok(StepOutcome::NotDone(Task::MergeActive(active)));
                        }
                        let ResplitPhase::MergeBuffers { sub_heaps } =
                            std::mem::replace(&mut state.phase, ResplitPhase::NextPart)
                        else {
                            return Err(KernelError::invalid("unexpected resplit phase"));
                        };
                        if state.is_streaming {
                            state.phase = ResplitPhase::Consume {
                                _sub_heaps: sub_heaps,
                                cursor: ConsumeCursor::new(),
                            };
                        } else {
                            let (stored, texts) = if state.has_table_texts {
                                let (stored, texts) = state.merger.groups.take_with_texts()?;
                                (stored, Some(texts))
                            } else {
                                (state.merger.groups.take()?, None)
                            };
                            state.out.push(Merged {
                                groups: MergedGroups::Contiguous(stored),
                                heaps: sub_heaps,
                                texts,
                            })?;
                            state.sub_part += 1;
                        }
                    }
                    ResplitPhase::Consume { cursor, .. } => {
                        let consumer = consumer_lock
                            .read()
                            .map_err(|_| KernelError::invalid("fused consumer poisoned"))?;
                        let run = state.merger.groups.run();
                        // SAFETY: `merger.groups`, `sub_heaps`, `tables`, and `result.sources`
                        // stay live across yields until `Consume` finishes.
                        let progress = unsafe {
                            consumer.consume_slice_step(
                                spec,
                                run,
                                0,
                                run.rows,
                                worker_id,
                                cursor,
                                fused_failure,
                            )
                        }?;
                        drop(consumer);
                        match progress {
                            ConsumeStep::NotDone => {
                                return Ok(StepOutcome::NotDone(Task::MergeActive(active)));
                            }
                            ConsumeStep::Done => {
                                state.total_count += run.rows;
                                state.merger.groups.clear();
                                state.phase = ResplitPhase::NextPart;
                                state.sub_part += 1;
                            }
                            ConsumeStep::CellFailed => {
                                state.total_count += run.rows;
                                state.merger.groups.clear();
                                state.phase = ResplitPhase::NextPart;
                                state.sub_part = state.sub.count();
                            }
                        }
                    }
                }
            }
        }
        ActiveMerge::ArraySliceConsume { stored, cursor } => {
            let run = stored.run();
            let count = run.rows;
            let consumer = consumer_lock
                .read()
                .map_err(|_| KernelError::invalid("fused consumer poisoned"))?;
            // SAFETY: `stored` owns its keys and states and stays live in `active`.
            let progress = unsafe {
                consumer.consume_slice_step(spec, run, 0, count, worker_id, cursor, fused_failure)
            }?;
            drop(consumer);
            match progress {
                ConsumeStep::NotDone => Ok(StepOutcome::NotDone(Task::MergeActive(active))),
                ConsumeStep::Done | ConsumeStep::CellFailed => {
                    Ok(StepOutcome::Done(Done::Consumed(count)))
                }
            }
        }
    }
}

/// Merges `buffers` and `arg_buffers` in-place (G-1) into a retained [`Merged`] partition,
/// compacting mostly-dead (`< 25%` live and `> COMPACT_DEAD_MIN_BYTES`) partitions into a tight
/// [`StoredGroups`] so wasted buffer memory is freed immediately.
///
/// # Safety
/// Every buffer holds valid rows of `spec` / `spec.arg_row` and key texts stay live for the
/// lifetime of the returned [`Merged`].
unsafe fn merge_buffers_inplace_to_merged(
    spec: &GroupSpec,
    tier: Tier,
    buffers: AcVec<RowBuffer>,
    arg_buffers: AcVec<RowBuffer>,
    scratch: &mut InPlaceScratch,
    allocator: &QdbAllocator,
) -> KernelResult<Merged> {
    let empty_heaps = AcVec::new_in(allocator.clone());
    if buffers.is_empty() && arg_buffers.is_empty() {
        return Ok(Merged {
            groups: MergedGroups::Contiguous(StoredGroups {
                keys: RowArray::new(spec.key_size(), allocator)?,
                states: RowArray::new(spec.state_size, allocator)?,
            }),
            heaps: empty_heaps,
            texts: None,
        });
    }
    let row_size = spec.row_size();
    let arg_row_size = spec.arg_row.as_ref().map_or(0, |a| a.row_size);
    let total_rows: usize = buffers
        .iter()
        .map(|b| b.count(row_size))
        .sum::<usize>()
        .saturating_add(if arg_row_size > 0 {
            arg_buffers.iter().map(|b| b.count(arg_row_size)).sum()
        } else {
            0
        });
    let est = scratch.estimate_groups(total_rows);
    if !arg_buffers.is_empty() {
        if let Some(arg_row) = spec.arg_row.as_ref() {
            // SAFETY: forwarded to the caller.
            let in_place = unsafe {
                merge_arg_buffers_inplace(
                    spec,
                    arg_row,
                    tier,
                    buffers,
                    arg_buffers,
                    est,
                    scratch,
                    allocator,
                )?
            };
            let groups = if in_place.len() == 0 {
                MergedGroups::Contiguous(StoredGroups {
                    keys: RowArray::new(spec.key_size(), allocator)?,
                    states: RowArray::new(spec.state_size, allocator)?,
                })
            } else if is_retained_compaction_needed(
                in_place.len(),
                in_place.total_rows(),
                in_place.bytes(),
                in_place.buffer_bytes(),
                row_size,
            ) {
                let work = scratch.arg_work_mut(spec, arg_row, allocator)?;
                MergedGroups::Contiguous(
                    in_place.compact_to_stored(spec, arg_row, tier, work, allocator)?,
                )
            } else {
                MergedGroups::InPlaceArg(Box::try_new_in(in_place, allocator.clone())?)
            };
            return Ok(Merged { groups, heaps: empty_heaps, texts: None });
        }
    }
    // SAFETY: forwarded to the caller.
    let in_place =
        unsafe { merge_state_buffers_inplace(spec, tier, buffers, est, scratch, allocator)? };
    let groups = if in_place.len() == 0 {
        MergedGroups::Contiguous(StoredGroups {
            keys: RowArray::new(spec.key_size(), allocator)?,
            states: RowArray::new(spec.state_size, allocator)?,
        })
    } else if is_retained_compaction_needed(
        in_place.len(),
        in_place.total_rows(),
        in_place.bytes(),
        in_place.buffer_bytes(),
        row_size,
    ) {
        MergedGroups::Contiguous(in_place.compact_to_stored(spec, allocator)?)
    } else {
        MergedGroups::InPlaceState(in_place)
    };
    Ok(Merged { groups, heaps: empty_heaps, texts: None })
}

/// Merges `buffers` and `arg_buffers` in-place (G-1), streams directly into the active fused
/// consumer, and drops the spilled buffers immediately. Returns `(group_count, is_cell_failed)`.
///
/// # Safety
/// Every buffer holds valid rows of `spec` / `spec.arg_row` and key texts stay live for the call.
#[allow(clippy::too_many_arguments)]
unsafe fn merge_buffers_inplace_streaming(
    spec: &GroupSpec,
    tier: Tier,
    buffers: AcVec<RowBuffer>,
    arg_buffers: AcVec<RowBuffer>,
    scratch: &mut InPlaceScratch,
    worker_id: usize,
    consumer_lock: &RwLock<FusedConsumer>,
    fused_failure: &Mutex<CellErrors>,
    allocator: &QdbAllocator,
) -> KernelResult<(usize, bool)> {
    if buffers.is_empty() && arg_buffers.is_empty() {
        return Ok((0, false));
    }
    let row_size = spec.row_size();
    let arg_row_size = spec.arg_row.as_ref().map_or(0, |a| a.row_size);
    let total_rows: usize = buffers
        .iter()
        .map(|b| b.count(row_size))
        .sum::<usize>()
        .saturating_add(if arg_row_size > 0 {
            arg_buffers.iter().map(|b| b.count(arg_row_size)).sum()
        } else {
            0
        });
    let est = scratch.estimate_groups(total_rows);
    if !arg_buffers.is_empty() {
        if let Some(arg_row) = spec.arg_row.as_ref() {
            // SAFETY: forwarded to the caller.
            let in_place = unsafe {
                merge_arg_buffers_inplace(
                    spec,
                    arg_row,
                    tier,
                    buffers,
                    arg_buffers,
                    est,
                    scratch,
                    allocator,
                )?
            };
            let count = in_place.len();
            let consumer = consumer_lock
                .read()
                .map_err(|_| KernelError::invalid("fused consumer poisoned"))?;
            // SAFETY: `in_place` and key texts stay live during consume.
            let step = unsafe {
                consumer.consume_inplace_arg(spec, arg_row, &in_place, worker_id, fused_failure)?
            };
            drop(consumer);
            scratch.recycle_arg_groups(in_place);
            return Ok((count, step == ConsumeStep::CellFailed));
        }
    }
    // SAFETY: forwarded to the caller.
    let in_place =
        unsafe { merge_state_buffers_inplace(spec, tier, buffers, est, scratch, allocator)? };
    let count = in_place.len();
    let consumer = consumer_lock
        .read()
        .map_err(|_| KernelError::invalid("fused consumer poisoned"))?;
    // SAFETY: `in_place` and key texts stay live during consume.
    let step =
        unsafe { consumer.consume_inplace_state(spec, &in_place, worker_id, fused_failure)? };
    drop(consumer);
    scratch.recycle_state_groups(in_place);
    Ok((count, step == ConsumeStep::CellFailed))
}

impl Grouped {
    /// Clears driver source tables, text arenas, and heaps once fused consumers no longer read them.
    /// Small single-driver unpartitioned sources retain their warm buffers so repeated small queries
    /// avoid reallocating; larger or multi-driver sources release memory eagerly.
    fn clear_sources(&mut self) {
        let is_small_warm = !self.uses_array_slices
            && self.partitioning.bits == 0
            && self.sources.len() <= 1
            && self.group_count <= 4_096;
        let mut excess = Excess::new(if is_small_warm { 0 } else { usize::MAX });
        for source in self.sources.iter_mut() {
            source.renew(&mut excess);
        }
    }

    /// Defers tearing down multi-driver `Array` tables retired by parallel array-slice merge so
    /// concurrent [`Grouping::free_part`] calls unmap them across workers rather than serially on
    /// thread 0 inside `Step::End`. Under an active query memory limit, releases eagerly to keep
    /// peak accounting tight.
    fn retire_array_slice_sources(&mut self) {
        let len = self.sources.len();
        if self.partitions.is_empty()
            || self.sources.allocator().query_limit().is_some()
            || self.deferred_sources.reserve(len).is_err()
        {
            self.clear_sources();
            return;
        }
        // SAFETY: `self.deferred_sources.reserve(len)` succeeded above so pushing `len` elements
        // cannot fail; `set_len(0)` transfers ownership of all `0..len` sources without
        // double-drop.
        unsafe {
            let ptr = self.sources.as_mut_ptr();
            self.sources.set_len(0);
            for i in 0..len {
                let source = ptr.add(i).read();
                let _ = self.deferred_sources.push(UnsafeCell::new(source));
            }
        }
    }

    #[inline(always)]
    fn partition(&self, index: usize) -> Option<&Merged> {
        // SAFETY: no call that reads a partition overlaps with the one that frees it.
        self.partitions
            .get(index)
            .map(|merged| unsafe { &*merged.get() })
    }

    fn partitions(&self) -> impl Iterator<Item = &Merged> {
        (0..self.partitions.len()).filter_map(|index| self.partition(index))
    }

    /// Bounded cooperative version of table merging when `bits == 0`. Returns `Ok(Some(run))`
    /// once all sources have merged into `sources[0]`, or `Ok(None)` when a bounded step finished
    /// and more sources remain.
    fn merge_tables_step(
        &mut self,
        spec: &GroupSpec,
        hash_seed: u64,
        state: &mut Option<TablesMerge>,
    ) -> KernelResult<Option<GroupRun>> {
        const TABLE_STEP_GROUPS: usize = 65_536;
        let sources = &mut self.sources;
        if state.is_none() {
            let largest = (0..sources.len()).max_by_key(|&source| sources[source].table_groups());
            let Some(largest) = largest else {
                return Ok(Some(GroupRun::EMPTY));
            };
            sources.swap(0, largest);
            if sources.len() <= 1 {
                let Source { groups: Some(groups), .. } = &*sources[0] else {
                    return Err(KernelError::invalid("a driver without its groups"));
                };
                return Ok(Some(groups.run()));
            }
            for heap in sources[0].collected.heaps.iter_mut() {
                if heap.allocated() == 0 {
                    heap.set_hash_seed(hash_seed);
                }
                debug_assert_eq!(heap.hash_seed(), hash_seed);
                heap.defer_large_merges();
            }
            let first_known = sources[0].table_groups();
            let rest: usize = sources[1..]
                .iter()
                .filter_map(|source| source.groups.as_deref())
                .map(Groups::len)
                .sum();
            *state = Some(TablesMerge {
                next_source: 1,
                first_known,
                rest,
                work: Merging::new(spec, self.partitions.allocator()),
                group_merge: None,
            });
        }
        let merge_state = state
            .as_mut()
            .ok_or_else(|| KernelError::invalid("missing table merge state"))?;
        let Some((whole, others)) = sources.split_first_mut() else {
            *state = None;
            return Ok(Some(GroupRun::EMPTY));
        };
        let Source { groups: Some(groups), collected, .. } = &mut **whole else {
            return Err(KernelError::invalid("a driver without its groups"));
        };
        let has_query_limit = self.partitions.allocator().query_limit().is_some();
        let mut merged_groups = 0usize;
        while merge_state.next_source <= others.len() {
            let at = merge_state.next_source - 1;
            let Some(other) = others[at].groups.as_deref_mut() else {
                merge_state.next_source += 1;
                continue;
            };
            let other_len = other.len();
            // SAFETY: this is the only merge of these groups, and what they point at stays
            // with the sources.
            let done = unsafe {
                groups.merge_step(
                    spec,
                    &other.run(),
                    false,
                    &mut merge_state.work,
                    &mut collected.heaps,
                    &mut merge_state.group_merge,
                )
            }?;
            if !done {
                return Ok(None);
            }
            if has_query_limit || other_len > 4_096 {
                other.free_table();
            }
            merge_state.next_source += 1;
            merge_state.rest = merge_state.rest.saturating_sub(other_len);
            if at == 0 {
                // the first one tells how many groups the others bring
                let added = groups.len().saturating_sub(merge_state.first_known);
                groups.reserve(groups.len() + merge_state.rest * added / other_len.max(1))?;
            }
            merged_groups = merged_groups.saturating_add(other_len);
            if merge_state.next_source <= others.len() && merged_groups >= TABLE_STEP_GROUPS {
                return Ok(None);
            }
        }
        let run = groups.run();
        *state = None;
        Ok(Some(run))
    }

    /// Bounded cooperative version of ungrouped morsel merging when `bits == 0`. Keeps the fast
    /// stack-allocated path for small/fixed-size aggregates and uses [`Aggregate::merge_step`]
    /// for large growing states (such as `mode()`) so cancellation fires well under 10 ms.
    fn merge_morsels_step(
        &mut self,
        spec: &GroupSpec,
        hash_seed: u64,
        state: &mut Option<MorselsMerge>,
    ) -> KernelResult<Option<GroupRun>> {
        const LARGE_STATE_BYTES: usize = 65_536;
        let run = |states| GroupRun {
            rows: 1,
            states,
            state_stride: spec.state_size,
            ..GroupRun::EMPTY
        };
        if state.is_none() {
            let allocator = self.partitions.allocator();
            if self.sources.is_empty() {
                let mut source = Source::boxed(spec, Tier::detect(), hash_seed, allocator)?;
                source.morsels.begin(spec, 0, &mut [])?;
                self.sources.push(source)?;
            }
            if let [source] = &self.sources[..] {
                if source.morsels.numbers.len() == 1 {
                    return Ok(Some(run(source.morsels.states.row(0))));
                }
            }
            let total_state_bytes: usize =
                self.sources.iter().map(|source| source.state_bytes()).sum();
            let total: usize = self
                .sources
                .iter()
                .map(|source| source.morsels.numbers.len())
                .sum();
            if total == 0 {
                return Err(KernelError::invalid("a driver without its morsels"));
            }
            if total_state_bytes < LARGE_STATE_BYTES {
                // Fast inline path for fixed-size or small growing aggregates (zero extra calls).
                const STACK_MORSELS: usize = 64;
                let mut stack = [(0usize, 0u64, 0usize); STACK_MORSELS];
                let mut heap: AcVec<(usize, u64, usize)> = AcVec::new_in(allocator.clone());
                let morsels: &mut [(usize, u64, usize)] = if total <= STACK_MORSELS {
                    let mut len = 0;
                    for (at, source) in self.sources.iter().enumerate() {
                        let Morsels { numbers, states, .. } = &source.morsels;
                        for (row, &number) in numbers.iter().enumerate() {
                            stack[len] = (number, states.row(row), at);
                            len += 1;
                        }
                    }
                    &mut stack[..len]
                } else {
                    heap.reserve(total)?;
                    for (at, source) in self.sources.iter().enumerate() {
                        let Morsels { numbers, states, .. } = &source.morsels;
                        let numbers = numbers.iter().enumerate();
                        heap.extend(numbers.map(|(row, &number)| (number, states.row(row), at)))?;
                    }
                    &mut heap[..]
                };
                morsels.sort_unstable();
                let Some((&(_, first, owner), others)) = morsels.split_first() else {
                    return Err(KernelError::invalid("a driver without its morsels"));
                };
                let heaps = &mut self.sources[owner].collected.heaps;
                for heap in heaps.iter_mut() {
                    if heap.allocated() == 0 {
                        heap.set_hash_seed(hash_seed);
                    }
                    debug_assert_eq!(heap.hash_seed(), hash_seed);
                    heap.defer_large_merges();
                }
                let (into, mut from) = ([first; CHUNK], [0; CHUNK]);
                for others in others.chunks(CHUNK) {
                    for (from, &(_, states, _)) in from.iter_mut().zip(others) {
                        *from = states;
                    }
                    let into = into.get(..others.len()).unwrap_or_default();
                    let from = from.get(..others.len()).unwrap_or_default();
                    // SAFETY: the sources have the states, and this is their only merge.
                    unsafe { merge_states(spec, into, from, heaps) }?;
                }
                return Ok(Some(run(first)));
            }
            let mut morsels: AcVec<(usize, u64, usize)> =
                AcVec::with_capacity_in(total, allocator.clone())?;
            for (at, source) in self.sources.iter().enumerate() {
                let Morsels { numbers, states, .. } = &source.morsels;
                for (row, &number) in numbers.iter().enumerate() {
                    morsels.push((number, states.row(row), at))?;
                }
            }
            morsels.sort_unstable();
            let Some(&(_, first, owner)) = morsels.first() else {
                return Err(KernelError::invalid("a driver without its morsels"));
            };
            for heap in self.sources[owner].collected.heaps.iter_mut() {
                if heap.allocated() == 0 {
                    heap.set_hash_seed(hash_seed);
                }
                debug_assert_eq!(heap.hash_seed(), hash_seed);
                heap.defer_large_merges();
            }
            *state = Some(MorselsMerge {
                morsels,
                first,
                owner,
                next_morsel: 1,
                next_agg: 0,
                resume: None,
            });
        }
        let merge_state = state
            .as_mut()
            .ok_or_else(|| KernelError::invalid("missing morsel merge state"))?;
        let heaps = &mut self.sources[merge_state.owner].collected.heaps;
        while merge_state.next_morsel < merge_state.morsels.len() {
            let from_base = merge_state.morsels[merge_state.next_morsel].1;
            while merge_state.next_agg < spec.aggregations.len() {
                let agg_idx = merge_state.next_agg;
                let agg = &spec.aggregations[agg_idx];
                // SAFETY: `first` and `from_base` are valid states of `spec`.
                let into_state = unsafe { State::at((merge_state.first + agg.offset) as *mut u8) };
                let from_state =
                    SharedState::from(unsafe { State::at((from_base + agg.offset) as *mut u8) });
                let done = agg.aggregate.merge_step(
                    into_state,
                    from_state,
                    &mut heaps[agg_idx],
                    &mut merge_state.resume,
                )?;
                if !done {
                    return Ok(None);
                }
                merge_state.next_agg += 1;
            }
            merge_state.next_agg = 0;
            merge_state.next_morsel += 1;
            if merge_state.next_morsel < merge_state.morsels.len() {
                return Ok(None);
            }
        }
        let first = merge_state.first;
        *state = None;
        Ok(Some(run(first)))
    }

    /// The bytes that the texts of the aggregation `at` take in all groups.
    fn text_bytes(&self, at: usize) -> i64 {
        let sources = self.sources.iter().map(|source| &source.collected.heaps);
        let merged = self.partitions().map(|merged| &merged.heaps);
        let heaps = sources.chain(merged).filter_map(|heaps| heaps.get(at));
        heaps
            .map(|heap| heap.text_bytes)
            .fold(0i64, i64::saturating_add)
    }

    /// Fails when the texts of a call take more in all groups than its results may.
    fn check_texts(&self, spec: &GroupSpec) -> KernelResult<()> {
        for (at, call) in spec.aggregations.iter().enumerate() {
            call.located(call.aggregate.check_texts(self.text_bytes(at)))?;
        }
        Ok(())
    }

    /// Plans one parallel dedup task per non-empty radix partition of `(group_key, distinct_val)`.
    fn plan_distinct(
        &mut self,
        pd: PartDistinctSpec,
        distinct_part: Partitioning,
        round: &mut StepRound<Task, Done>,
    ) -> KernelResult<()> {
        let allocator = self.partitions.allocator().clone();
        for part in 0..distinct_part.count() {
            let mut buffers = AcVec::new_in(allocator.clone());
            for source in self.sources.iter_mut() {
                if let Some(pd_src) = source.part_distinct_mut() {
                    pd_src.take_partition(part, pd.pair_stride, &mut buffers)?;
                }
            }
            if !buffers.is_empty() {
                let active = Box::try_new_in(
                    ActiveDistinctTask::new(buffers, &allocator),
                    allocator.clone(),
                )?;
                round.push(Task::MergeDistinct(active))?;
            }
        }
        for source in self.sources.iter_mut() {
            if let Some(spilled) = source.collected.spilled.as_deref_mut() {
                spilled.part_distinct = None;
            }
        }
        Ok(())
    }

    /// The groups in the tables of the drivers.
    fn plan_spread(&mut self, round: &mut StepRound<Task, Done>) -> KernelResult<()> {
        for (source, own) in self.sources.iter_mut().enumerate() {
            if let Some(groups) = own.groups.take_if(|groups| groups.len() > 0) {
                let rows = own
                    .collected
                    .spilled
                    .as_deref_mut()
                    .and_then(|spilled| spilled.rows.take());
                round.push(Task::Spread { source, groups, rows })?;
            }
        }
        Ok(())
    }

    fn plan_merge(
        &mut self,
        spec: &GroupSpec,
        round: &mut StepRound<Task, Done>,
    ) -> KernelResult<()> {
        let arg_row_size = spec.arg_row.as_ref().map_or(0, |a| a.row_size);
        for partition in 0..self.partitioning.count() {
            let allocator = self.partitions.allocator();
            let mut tables = AcVec::new_in(allocator.clone());
            let mut buffers = AcVec::new_in(allocator.clone());
            let mut arg_buffers = AcVec::new_in(allocator.clone());
            for source in self.sources.iter_mut() {
                let Collected { spilled, merged, .. } = &mut source.collected;
                if let Some(spilled) = spilled.as_deref_mut() {
                    if let Some(rows) = &mut spilled.rows {
                        rows.take(self.partitioning, partition, spec.row_size(), &mut buffers)?;
                    }
                    if let Some(arg_rows) = &mut spilled.arg_rows {
                        if arg_row_size > 0 {
                            arg_rows.take(
                                self.partitioning,
                                partition,
                                arg_row_size,
                                &mut arg_buffers,
                            )?;
                        }
                    }
                }
                if let Some(groups) = merged.get_mut(partition).and_then(Option::take) {
                    tables.push(groups)?;
                }
            }
            for spread in self.distinct_state_spreads.iter_mut() {
                spread.take(self.partitioning, partition, spec.row_size(), &mut buffers)?;
            }
            if tables.len() > 1 {
                // `Task::Merge` only probes the single largest compacted table and reads every
                // smaller table sequentially via `table.run()`; drop smaller tables' hash indexes
                // up front before parallel merges allocate.
                tables.sort_unstable_by_key(Groups::len);
                let non_largest = tables.len() - 1;
                for table in tables[..non_largest].iter_mut() {
                    table.free_index();
                }
            }
            round.push(Task::Merge { tables, buffers, arg_buffers })?;
        }
        self.distinct_state_spreads.clear();
        for source in self.sources.iter_mut() {
            source.collected.spilled = None;
            source.collected.merged = AcVec::new_in(self.partitions.allocator().clone());
        }
        Ok(())
    }

    /// The next tasks of the merges that wait in the heaps.
    fn plan_states(&mut self, round: &mut StepRound<Task, Done>) -> KernelResult<()> {
        let sources = self.sources.iter();
        let heaps = sources.flat_map(|source| source.collected.heaps.iter());
        let heaps = heaps.chain(self.partitions().flat_map(|merged| merged.heaps.iter()));
        for waiting in heaps.filter_map(|heap| heap.waiting.as_ref()) {
            for &merge in waiting.iter() {
                // SAFETY: the heap has the merge, and no task of the last round runs.
                for task in 0..unsafe { merge.plan() } {
                    round.push(Task::MergeStates { merge, task })?;
                }
            }
        }
        Ok(())
    }
}

/// If `indices` is strictly monotonic (forward or backward) across up to 8 evenly spaced probe
/// points -- characteristic of a filter selection vector rather than scattered join build indices --
/// returns the estimated pre-filter row span `((max - min) * n) / (n - 1)`.
pub(super) fn monotonic_index_span(indices: &[u32]) -> Option<usize> {
    let n = indices.len();
    if n < 2 {
        return None;
    }
    let first = indices[0];
    let last = indices[n - 1];
    let is_asc = last > first;
    let is_desc = first > last;
    if !is_asc && !is_desc {
        return None;
    }
    let probes = n.min(8);
    let mut prev = first;
    for p in 1..probes {
        let idx = (p * (n - 1)) / (probes - 1);
        let cur = indices[idx];
        if (is_asc && cur <= prev) || (is_desc && cur >= prev) {
            return None;
        }
        prev = cur;
    }
    let raw_span = if is_asc {
        (last - first) as u64
    } else {
        (first - last) as u64
    };
    let est = (raw_span as u128 * n as u128) / (n - 1) as u128;
    Some(est.min(usize::MAX as u128) as usize)
}

/// Finds the earliest failed cell in `errors` whose row is active in `sel`.
fn first_distinct_error(
    errors: &[CellError],
    sel: crate::kernel::expr::vector::Sel<'_>,
) -> Option<CellError> {
    match sel {
        crate::kernel::expr::vector::Sel::All(_) => errors.iter().min_by_key(|e| e.row).copied(),
        crate::kernel::expr::vector::Sel::Rows(rows) => errors
            .iter()
            .filter(|err| rows.binary_search(&err.row).is_ok())
            .min_by_key(|e| e.row)
            .copied(),
    }
}

/// Picks the earliest `CellError` between sibling aggregates and the partitioned distinct column,
/// breaking same-row ties by aggregate index just like [`Inputs::add`].
fn earliest_cell_error(
    sibling: Option<(CellError, u32)>,
    distinct: Option<CellError>,
    distinct_agg_index: usize,
) -> Option<CellError> {
    let distinct = distinct.map(|err| (err, distinct_agg_index as u32));
    [sibling, distinct]
        .into_iter()
        .flatten()
        .min_by_key(|(err, idx)| (err.row, *idx))
        .map(|(err, _)| err)
}

#[cold]
fn ended() -> KernelError {
    KernelError::invalid("a driver of a GROUP BY goes on after it ended or failed")
}
