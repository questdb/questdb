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

//! How the rows that the drivers collected become a table.
//!
//! [`Build::next_round`] plans the work in up to five [`rounds`](crate::kernel::rounds):
//!
//! 1. When the keys alone may serve the join, they go to a set of them, a task for each range
//!    of the rows. That ends the build, unless a key turns out to have several rows that the
//!    probes have to return.
//! 2. The rows of a driver that did not spread them, or by another rule than the table's, go
//!    to their partitions, a task for each such driver.
//! 3. A task lays out each partition, see [`lay`](super::lay). No other task touches its
//!    slots or its rows, so nothing locks. The partitions with [`heavy`](super::heavy) keys
//!    are only sifted, a task for each range of their rows. Other tasks index the texts of
//!    SYMBOL keys for the probes.
//! 4. The heavy partitions are laid out.
//! 5. The rows of the heavy keys move to the room that round 4 made for them.
//!
//! A round without tasks is left out, and the thread that plans runs the task of a round with
//! a single one. So a build of few rows, which is one task over all of them, wakes no thread.

use crate::allocator::{take_last_alloc_error, AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::SqlType;
use crate::kernel::join::collect::{split, BuildDriver, Source, Split};
use crate::kernel::join::fold::Fold;
use crate::kernel::join::heavy::{
    fill, find_heavy, sift, Filled, HeavyKey, Sifted, HEAVY_ROWS, MOST_KEYS,
};
use crate::kernel::join::index::Index;
use crate::kernel::join::lay::{lay, Collection, Laid, Scratch};
use crate::kernel::join::numbers::RowNumbers;
use crate::kernel::join::places::{PlacePartitions, Places};
use crate::kernel::join::spec::{Extension, JoinSpec, RowUse};
use crate::kernel::join::table::Table;
use crate::kernel::key_columns::{
    with_word, BuildSymbols, KeyForm, StoredWord, SymbolIndex, Translator,
};
use crate::kernel::lists::{pop, Excess, Renew};
use crate::kernel::partition::{Partitioning, Spread};
use crate::kernel::rounds::{Next, Round, Rounds};
use crate::kernel::row_store::{Block, FailedCells, RowBuffer, RowRun};
use crate::kernel::runtime_filter::{
    can_use_join_stored_word, FilterPartial, FilterState, JoinBuildPlan, RuntimeFilter,
};
use crate::kernel::simd::{KeyRange, Tier};
use crate::kernel::symbol_map::{SymbolMap, SymbolMapDesc};
use std::cell::UnsafeCell;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// The rows of a heavy partition that one task sifts.
const RANGE_ROWS: usize = 1 << 17;
/// The rows whose keys one task adds to a set.
const MARKED_ROWS: usize = 1 << 16;
/// The minimum number of seen build symbols from which on a pre-built table [`SymbolMap`]
/// replaces building an in-memory [`SymbolIndex`] upfront.
const MAPPED_SYMBOLS_MIN: usize = 4_096;

/// The symbols that one task indexes, in words of 64.
const INDEXED_WORDS: usize = 1 << 10;

/// Row count threshold above which attached runtime filters populate in parallel tasks.
const RF_PARALLEL_ROWS: usize = 1 << 16;
/// Minimum seen distinct symbols for parallelizing single-key `SYMBOL` runtime filter construction.
const RF_SYMBOL_PARALLEL_MIN: usize = 4_096;
/// Maximum total memory for worker-private [`KeySet`](super::places::KeySet) bitsets before
/// falling back to shared atomic marking.
const MAX_LOCAL_MARK_BYTES: usize = 64 << 20;
/// Word count above which `Step::MergeMark` fans out SIMD OR-merges across drivers.
const PARALLEL_MERGE_MARK_WORDS: usize = 4_096;

/// Row count threshold above which `Merge::next_round` yields [`Next::NotDone`] between planning
/// steps and partition chunks so cancellation fires well under 10 ms with zero overhead on small
/// builds.
const STEP_YIELD_ROWS: usize = 65_536;
/// Maximum partitions inspected per bounded `plan_lay` step on large builds.
const LAY_PLAN_PARTITIONS_STEP: usize = 16;

/// One [`RuntimeFilter`] attached to a [`Build`] with its 0-based indices into `spec.keys`.
struct AttachedFilter {
    filter: Arc<RuntimeFilter, QdbAllocator>,
    key_indices: AcVec<usize>,
}

/// The build side of a join in one execution. Its drivers collect the rows, see
/// [`BuildDriver`]; then threads run the tasks of each round; then any number of probes read
/// the table at once.
pub struct Build {
    spec: Arc<JoinSpec, QdbAllocator>,
    partitioning: Partitioning,
    /// The merge ends with the table, and stays as the memory of it.
    rounds: Rounds<Source, Merging, Merging>,
    /// What the last execution left: the merge, and what the first driver collected.
    spare: Mutex<Option<Merging>>,
    spare_sources: AcVec<Source>,
    /// Optional runtime dynamic filters populated during `Merge` (empty when unused).
    runtime_filters: Mutex<AcVec<AttachedFilter>>,
    /// Set once `next_round` begins merging so late attachments are rejected cleanly.
    merge_started: AtomicBool,
    /// Tells this build from every other one of the process.
    pub(super) id: u64,
}

type Merging = Box<Merge, QdbAllocator>;

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

impl Build {
    /// A build of about `expected_rows` rows, or 0 when nothing tells. `prior_bits` is
    /// the number of top hash bits that all of its keys share, for an input that was
    /// partitioned by them; its build then has a part of the whole and one driver.
    pub fn new(
        spec: Arc<JoinSpec, QdbAllocator>,
        expected_rows: u64,
        prior_bits: u32,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if prior_bits > 0 && spec.extension != Extension::ByKeys {
            return Err(KernelError::invalid(
                "a partitioned join extends rows by its keys alone",
            ));
        }
        Ok(Self {
            partitioning: Partitioning::new(expected_rows, spec.layout.stride(), prior_bits)?,
            spec,
            rounds: Rounds::new(allocator),
            spare: Mutex::new(None),
            spare_sources: AcVec::new_in(allocator.clone()),
            runtime_filters: Mutex::new(AcVec::new_in(allocator.clone())),
            merge_started: AtomicBool::new(false),
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
        })
    }

    /// Attaches a [`RuntimeFilter`] to be populated from `key_indices` (0-based indices into
    /// `spec.keys`) during this build's merge phase. Must be called before `next_round`.
    pub fn attach_runtime_filter(
        &self,
        filter: Arc<RuntimeFilter, QdbAllocator>,
        key_indices: &[usize],
    ) -> KernelResult<()> {
        if self.spec.extension != Extension::ByKeys {
            return Err(KernelError::invalid(
                "runtime filters require Extension::ByKeys",
            ));
        }
        if filter.state() != FilterState::Unbuilt {
            return Err(KernelError::invalid(
                "runtime filter must be unbuilt when attached to a join",
            ));
        }
        if key_indices.is_empty() || key_indices.len() != filter.spec().key_count() {
            return Err(KernelError::invalid(format!(
                "runtime filter expects {} key index(es), got {}",
                filter.spec().key_count(),
                key_indices.len()
            )));
        }
        for (i, &k_idx) in key_indices.iter().enumerate() {
            if key_indices[i + 1..].contains(&k_idx) {
                return Err(KernelError::invalid(format!(
                    "duplicate runtime filter key index {k_idx}"
                )));
            }
        }
        let join_keys = self.spec.keys.columns();
        for (&k_idx, rf_key) in key_indices.iter().zip(filter.spec().keys()) {
            let join_key = join_keys.get(k_idx).ok_or_else(|| {
                KernelError::invalid(format!(
                    "runtime filter key index {k_idx} out of bounds ({} join keys)",
                    join_keys.len()
                ))
            })?;
            if join_key.ty != rf_key.ty || join_key.is_null_equal != rf_key.is_null_equal {
                return Err(KernelError::invalid(format!(
                    "runtime filter key {k_idx} ({}, null_equal={}) does not match join key ({}, null_equal={})",
                    rf_key.ty, rf_key.is_null_equal, join_key.ty, join_key.is_null_equal
                )));
            }
        }
        let mut attached = self
            .runtime_filters
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.merge_started.load(Ordering::Acquire) {
            return Err(KernelError::invalid(
                "cannot attach runtime filter after merge started",
            ));
        }
        if attached
            .iter()
            .any(|existing| Arc::ptr_eq(&existing.filter, &filter))
        {
            return Err(KernelError::invalid(
                "runtime filter is already attached to this join",
            ));
        }
        let alloc = attached.allocator().clone();
        let mut own_indices = AcVec::with_capacity_in(key_indices.len(), alloc)?;
        own_indices.extend_from_slice(key_indices)?;
        attached.push(AttachedFilter { filter, key_indices: own_indices })?;
        Ok(())
    }

    pub(super) fn spec(&self) -> &Arc<JoinSpec, QdbAllocator> {
        &self.spec
    }

    /// Makes the build as it was when it was new, for an execution of about `expected_rows` rows.
    /// The drivers follow, see [`BuildDriver::renew`].
    pub fn renew(&mut self, expected_rows: u64, excess: &mut Excess) -> KernelResult<()> {
        let Partitioning { prior_bits, .. } = self.partitioning;
        let stride = self.spec.layout.stride();
        self.partitioning = Partitioning::new(expected_rows, stride, prior_bits)?;
        self.id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        self.merge_started.store(false, Ordering::Release);
        self.runtime_filters
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .renew(excess);
        let spare = self.spare.get_mut().unwrap_or_else(PoisonError::into_inner);
        let empty = AcVec::new_in(self.spare_sources.allocator().clone());
        let mut sources = std::mem::replace(&mut self.spare_sources, empty);
        sources.clear();
        let own = self.spare_sources.allocator().clone();
        if let Some(mut merge) = self.rounds.renew(sources) {
            while let Some(cell) = pop(&mut merge.table.sources) {
                let source = cell.into_inner();
                if self.spare_sources.is_empty() && Box::allocator(&source).shares_accounts(&own) {
                    let _ = self.spare_sources.push(source);
                }
            }
            *spare = Some(merge);
        }
        if let Some(merge) = spare {
            merge.renew(excess);
        }
        for source in self.spare_sources.iter_mut() {
            source.renew(excess);
        }
        Ok(())
    }

    /// What a driver of the last execution collected, without its rows.
    pub(super) fn take_spare(&mut self) -> Option<Source> {
        pop(&mut self.spare_sources)
    }

    pub fn partitioning(&self) -> Partitioning {
        self.partitioning
    }

    /// Takes the rows of a driver whose input ended. Drivers may finish at once.
    pub fn finish(&self, driver: &mut BuildDriver) -> KernelResult<()> {
        if !Arc::ptr_eq(driver.spec(), &self.spec) && !driver.spec().is_compatible_with(&self.spec)
        {
            return Err(KernelError::invalid("a part of another join"));
        }
        match driver.finish()? {
            Some(rows) => self.rounds.add(rows),
            None => Ok(()),
        }
    }

    /// Plans the next round, once every driver finished and every task of the last round
    /// ended, and returns its number of tasks, or 0 when the table is ready. `symbols` has
    /// the address of the dictionary of each column of a build batch, 0 for one that is no
    /// SYMBOL; the descriptors last as long as the table. At most `drivers` drivers run tasks
    /// at once.
    ///
    /// # Safety
    /// The descriptors hold what they say, and so does the memory they point at.
    pub unsafe fn next_round(&self, symbols: &[u64], drivers: usize) -> KernelResult<usize> {
        loop {
            // SAFETY: forwarded to the caller.
            if let Some(tasks) = unsafe { self.next_round_with_maps_step(symbols, &[], drivers) }? {
                return Ok(tasks);
            }
        }
    }

    /// As [`Build::next_round`], with optional pre-built [`SymbolMapDesc`]s per key column.
    ///
    /// # Safety
    /// As for [`Build::next_round`], and any described symbol map lives as long as the table.
    #[cfg(test)]
    pub unsafe fn next_round_with_maps(
        &self,
        symbols: &[u64],
        symbol_maps: &[SymbolMapDesc],
        drivers: usize,
    ) -> KernelResult<usize> {
        loop {
            // SAFETY: forwarded to the caller.
            if let Some(tasks) =
                unsafe { self.next_round_with_maps_step(symbols, symbol_maps, drivers) }?
            {
                return Ok(tasks);
            }
        }
    }

    /// Bounded cooperative step of [`Build::next_round`] with optional pre-built
    /// [`SymbolMapDesc`]s per key column. Returns `Ok(None)` when a planning quantum yielded for
    /// cancellation checks, `Ok(Some(0))` when the table is ready, or `Ok(Some(tasks))` for the
    /// next parallel merge round.
    ///
    /// # Safety
    /// As for [`Build::next_round`], and any described symbol map lives as long as the table.
    pub unsafe fn next_round_with_maps_step(
        &self,
        symbols: &[u64],
        symbol_maps: &[SymbolMapDesc],
        drivers: usize,
    ) -> KernelResult<Option<usize>> {
        let begin = |sources: AcVec<Source>| {
            let mut spare = self.spare.lock().unwrap_or_else(PoisonError::into_inner);
            let mut merge = match spare.take() {
                Some(merge) => merge,
                None => Merge::boxed(&self.spec, sources.allocator())?,
            };
            {
                let mut attached = self
                    .runtime_filters
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                self.merge_started.store(true, Ordering::Release);
                merge.runtime_filters.clear();
                std::mem::swap(&mut *attached, &mut merge.runtime_filters);
            }
            // SAFETY: forwarded to the caller.
            unsafe {
                merge.begin(
                    &self.spec,
                    self.partitioning,
                    drivers,
                    sources,
                    symbols,
                    symbol_maps,
                )
            }?;
            Ok(merge)
        };
        self.rounds
            .next_step(begin, |merge| Merge::next_round(merge, &self.spec, drivers))
    }

    /// Runs the task `task` of the round with the memory of `driver`. All tasks may run at
    /// once, each runs once, and an error ends the build.
    pub fn merge(&self, driver: &mut BuildDriver, task: usize) -> KernelResult<()> {
        if !Arc::ptr_eq(driver.spec(), &self.spec) && !driver.spec().is_compatible_with(&self.spec)
        {
            return Err(KernelError::invalid("a part of another join"));
        }
        let tier = driver.tier();
        self.rounds
            .run(|merge| merge.run(&self.spec, task, tier, &mut driver.scratch))
    }

    /// The table, once every round ended.
    pub(super) fn table(&self) -> KernelResult<&Table> {
        Ok(&self.rounds.result()?.table)
    }

    /// The rows of the build side.
    pub fn rows(&self) -> KernelResult<usize> {
        Ok(self.table()?.rows)
    }

    /// The number after the last one of a build row, when the output has numbers and not the
    /// columns of [`SpecParts::deferred`](super::SpecParts::deferred): when no key has two rows,
    /// so that the rows of two numbers have other values.
    pub fn row_numbers(&self) -> KernelResult<Option<u32>> {
        Ok(self.table()?.returned_numbers().map(RowNumbers::count))
    }

    /// Whether no two build rows have equal keys, so that a probing row finds one row at most. A
    /// join that reads no row does not know.
    pub fn has_unique_keys(&self) -> KernelResult<bool> {
        Ok(self.spec.uses != RowUse::None && self.table()?.has_unique_keys())
    }

    /// Has the output go with the columns of [`SpecParts::deferred`](super::SpecParts::deferred)
    /// and no numbers, for a consumer to whom these are of no use without those of another build.
    /// Every thread that goes on to read the table calls this first, so none sees a change.
    pub fn drop_row_numbers(&self) -> KernelResult<()> {
        self.table()?.is_unnumbered.store(true, Ordering::Relaxed);
        Ok(())
    }

    /// Whether a probe has nothing to return whatever its input holds.
    pub fn is_done_early(&self) -> KernelResult<bool> {
        Ok(self.rows()? == 0 && self.spec.kind.ends_without_build())
    }

    /// The parts in which threads read the build rows once every probe ended.
    pub fn units(&self) -> KernelResult<usize> {
        Ok(self.table()?.units.len())
    }

    /// Number of independently freeable bulk parts in a completed build (0 before completion).
    /// Layout is immutable once built: `0` = index, `1..=sources.len()` = driver sources,
    /// `1 + sources.len()..` = laid-out partition row blocks.
    pub fn free_parts(&self) -> usize {
        match self.rounds.result() {
            Ok(merge) => 1 + merge.table.sources.len() + merge.table.blocks.len(),
            Err(_) => 0,
        }
    }

    /// Total bulk native bytes across all freeable parts of a completed build (0 before completion).
    pub fn part_bytes(&self) -> usize {
        let Ok(merge) = self.rounds.result() else {
            return 0;
        };
        let table = &merge.table;
        // SAFETY: `part_bytes` runs before parallel `free_part` mutates `sources` or `blocks`.
        let sources_bytes: usize = unsafe { table.sources_slice() }
            .iter()
            .map(|s| s.allocated_bytes())
            .sum();
        // SAFETY: `blocks` is not mutated concurrently with `part_bytes`.
        let blocks_bytes: usize = table
            .blocks
            .iter()
            .map(|b| unsafe { (*b.get()).size() })
            .sum();
        table.index.allocated_bytes() + sources_bytes + blocks_bytes
    }

    /// Frees bulk memory of freeable part `part` once no probes or readers use the table.
    /// Threads may call this concurrently for distinct `part` indices. Idempotent per part.
    ///
    /// # Safety
    /// No probe, reader, or other thread reads the table, and no two threads call `free_part`
    /// concurrently with the same `part`.
    pub unsafe fn free_part(&self, part: usize) -> KernelResult<()> {
        let table = self.table()?;
        let sources_len = table.sources.len();
        let blocks_len = table.blocks.len();
        let total = 1 + sources_len + blocks_len;
        if part >= total {
            return Err(KernelError::invalid(format!(
                "no free part {part} of a join build"
            )));
        }
        let allocator = table.units.allocator();
        if part == 0 {
            // SAFETY: caller guarantees exclusive access to part 0 during teardown.
            unsafe { table.index.free_memory(allocator) };
        } else if part <= sources_len {
            // SAFETY: caller guarantees exclusive access to this source slot during teardown.
            unsafe { (*table.sources[part - 1].get()).free() };
        } else {
            let block_idx = part - 1 - sources_len;
            // SAFETY: caller guarantees exclusive access to this block slot during teardown.
            unsafe { *table.blocks[block_idx].get() = Block::empty(allocator) };
        }
        Ok(())
    }
}

/// What the tasks of the rounds do.
enum Task {
    /// Populates attached runtime filters over a chunk of build rows in parallel.
    PopulateFilters(RowRun),
    /// Populates attached single-key `SYMBOL` runtime filters over a word range of `seen`.
    PopulateSymbolFilters(Range<usize>),
    /// Adds the keys of rows to a shared [`KeySet`](super::places::KeySet) atomically.
    Mark(RowRun),
    /// Adds the keys of a worker's runs into a private non-atomic bitset.
    MarkLocal(AcVec<RowRun>),
    /// SIMD OR-merges worker-private bitsets into `KeySet` over a disjoint word range.
    MergeMark(Range<usize>),
    /// Moves the rows of the driver `source` to their partitions.
    Spread { source: usize, rows: Spread },
    /// Adds symbols to the index of the key column `column`, those of 64 for each word.
    IndexSymbols { column: usize, words: Range<usize> },
    /// Counts the heavy keys in a range of a heavy partition, and puts the other rows apart.
    Sift(HeavyRange),
    /// Lays out a partition.
    Lay(Collection),
    /// Moves the rows of the heavy keys of a range, to an address for each key.
    Fill(HeavyRange, [u64; MOST_KEYS]),
}

/// What a task returns.
enum Done {
    PopulatedFilters(AcVec<FilterPartial>),
    PopulatedSymbolFilters(AcVec<(FilterPartial, usize)>),
    FiltersBypassed,
    Marked,
    MarkedLocal(Option<Block>),
    MergedMark,
    Spread {
        source: usize,
        rows: Spread,
        failed: FailedCells,
    },
    Indexed,
    Sifted(Sifted),
    Laid(Laid),
    Filled(Filled),
}

/// Backing memory state for a [`Heavy`] partition awaiting `Step::Fill`.
enum HeavyRows {
    /// No `Step::Fill` needed (folded table or already consumed).
    None,
    /// Partition-owned buffers copied during `Step::Spread`.
    Owned(Arc<AcVec<RowBuffer>, QdbAllocator>),
    /// Borrowed from `table.sources` when `is_sorted_ordered` skipped `Step::Spread`.
    Borrowed,
}

/// A range of the rows of a heavy partition, by their indexes.
struct HeavyRange {
    heavy: usize,
    range: usize,
    /// The memory of the rows, which the thread frees that drops it last (`None` when borrowed
    /// from `table.sources` under `is_sorted_ordered`).
    _rows: Option<Arc<AcVec<RowBuffer>, QdbAllocator>>,
}

/// A partition with heavy keys.
struct Heavy {
    partition: usize,
    /// See [`Collection`], for both.
    first: usize,
    start: Option<u64>,
    keys: AcVec<HeavyKey>,
    ranges: AcVec<RowRun>,
    /// The collected rows, as long as a later round moves some of them.
    rows: HeavyRows,
    sifted: AcVec<Sifted>,
}

#[derive(Copy, Clone)]
enum Step {
    RuntimeFilters,
    Mark,
    MergeMark,
    Spread,
    Lay,
    LayHeavy,
    Fill,
}

const STEPS: [Step; 7] = [
    Step::RuntimeFilters,
    Step::Mark,
    Step::MergeMark,
    Step::Spread,
    Step::Lay,
    Step::LayHeavy,
    Step::Fill,
];

/// The rows of a table from which on nothing but the table stays once it is complete, as what made
/// it would take memory from the probes.
const MANY_ROWS: usize = 1 << 10;

/// Resumable partition loop cursor for `Merge::plan_lay_step`.
struct LayPlan {
    partition: usize,
    count: usize,
    average: usize,
    first: usize,
    largest: usize,
}

/// The build from its first round on, and what is left of it: the table.
struct Merge {
    partitioning: Partitioning,
    /// The keys, when they are integers.
    range: KeyRange,
    /// The number of rows with a key that some other one can equal.
    rows: usize,
    /// The steps that are left, each of which may need a round.
    steps: std::slice::Iter<'static, Step>,
    /// Whether `begin()` just finished a large build and should yield before running steps.
    needs_begin_yield: bool,
    /// Resumable partition planning state for `Step::Lay`.
    lay_plan: Option<LayPlan>,
    round: Round<Task, Done>,
    tier: Tier,
    /// The memory for the tasks of this thread.
    scratch: Scratch,
    /// The symbols of each key column that occurred, a bit for each, and whether a round has
    /// the tasks that index them.
    seen: AcVec<AcVec<u64>>,
    is_indexed: bool,
    /// Whether some key of a set came twice.
    has_repeats: AtomicBool,
    /// Whether `Index::Ordered` skipped `Step::Spread` because every source arrived pre-sorted.
    /// When true, `source.rows` stay alive until after `Step::Lay`/`Step::Fill`.
    is_sorted_ordered: bool,
    /// Whether the number of a key does not tell its rows, see [`Laid::needs_entries`], and the
    /// number of rows that the partitions kept.
    needs_entries: bool,
    kept: usize,
    heavy: AcVec<Heavy>,
    /// The memory of all rows, for a hashed table that numbers them.
    rows_block: Option<Block>,
    /// Runtime filters attached to this build (empty when unused).
    runtime_filters: AcVec<AttachedFilter>,
    /// Indices into `runtime_filters` that require row scanning during `Step::RuntimeFilters`.
    pending_filters: AcVec<usize>,
    /// Indices into `runtime_filters` populated in parallel from the `seen` symbol bitset.
    pending_symbol_filters: AcVec<usize>,
    /// Worker-private bitsets awaiting SIMD OR-merge into `Index::Set`.
    mark_locals: AcVec<Block>,
    /// Preserved `seen` symbol bitset for a single-key `SYMBOL` join that picked
    /// `BuildSymbols::Mapped` while a runtime filter is attached.
    rf_mapped_seen: Option<AcVec<u64>>,
    /// True when key 0 (`SYMBOL`) observed any `sym_id >= dictionary.count()` before `seen`
    /// truncation (reads as NULL in QuestDB).
    rf_symbol_oob_null: bool,
    table: Table,
}

impl Renew for Merge {
    fn renew(&mut self, excess: &mut Excess) {
        self.steps = STEPS.iter();
        self.needs_begin_yield = false;
        self.lay_plan = None;
        self.is_indexed = false;
        self.has_repeats = AtomicBool::new(false);
        self.is_sorted_ordered = false;
        self.needs_entries = false;
        self.kept = 0;
        self.rows_block = None;
        self.renew_work(excess);
        self.table.renew(excess);
    }
}

impl Merge {
    fn boxed(spec: &JoinSpec, allocator: &QdbAllocator) -> KernelResult<Box<Self, QdbAllocator>> {
        let merge = Self {
            partitioning: Partitioning::new(0, spec.layout.stride(), 0)?,
            range: KeyRange::EMPTY,
            rows: 0,
            steps: STEPS.iter(),
            needs_begin_yield: false,
            lay_plan: None,
            round: Round::new(allocator),
            tier: Tier::detect(),
            scratch: Scratch::new(allocator),
            seen: AcVec::new_in(allocator.clone()),
            is_indexed: false,
            has_repeats: AtomicBool::new(false),
            is_sorted_ordered: false,
            needs_entries: false,
            kept: 0,
            heavy: AcVec::new_in(allocator.clone()),
            rows_block: None,
            runtime_filters: AcVec::new_in(allocator.clone()),
            pending_filters: AcVec::new_in(allocator.clone()),
            pending_symbol_filters: AcVec::new_in(allocator.clone()),
            mark_locals: AcVec::new_in(allocator.clone()),
            rf_mapped_seen: None,
            rf_symbol_oob_null: false,
            table: Table::new(spec, allocator)?,
        };
        Ok(Box::try_new_in(merge, allocator.clone())?)
    }

    /// Begins to make the table from `sources`, with `drivers` drivers.
    ///
    /// # Safety
    /// As for [`Build::next_round`].
    unsafe fn begin(
        &mut self,
        spec: &JoinSpec,
        partitioning: Partitioning,
        drivers: usize,
        sources: AcVec<Source>,
        symbols: &[u64],
        symbol_maps: &[SymbolMapDesc],
    ) -> KernelResult<()> {
        let Self {
            table,
            seen,
            runtime_filters,
            rf_mapped_seen,
            rf_symbol_oob_null,
            ..
        } = self;
        *rf_mapped_seen = None;
        *rf_symbol_oob_null = false;
        self.is_sorted_ordered = false;
        let mut incoming_sources = sources;
        table.sources.clear();
        table.sources.reserve(incoming_sources.len())?;
        while let Some(source) = pop(&mut incoming_sources) {
            table.sources.push(UnsafeCell::new(source))?;
        }
        let Table { sources, runs, units, .. } = table;
        // SAFETY: `&mut self` gives exclusive access to `table.sources`; `UnsafeCell<Source>` is `#[repr(transparent)]`.
        let sources: &mut [Source] = unsafe {
            std::slice::from_raw_parts_mut(sources.as_mut_ptr().cast::<Source>(), sources.len())
        };
        let allocator = units.allocator();
        let stride = spec.layout.stride();
        self.rows = sources.iter().map(|source| source.rows.rows()).sum();
        self.partitioning = partitioning.for_drivers(self.rows, drivers);
        self.range = sources
            .iter()
            .fold(KeyRange::EMPTY, |range, source| range.merge(source.range));

        // the rows whose key equals none stay where the drivers put them
        let mut apart = AcVec::new_in(allocator.clone());
        for source in sources.iter_mut() {
            source.apart.runs(stride, &mut apart)?;
        }
        table.rows = self.rows;
        for &run in apart.iter() {
            runs.push(run)?;
            table.rows += run.rows;
        }

        // the residual fails for a value that failed, which no other one stands for
        let has_failures = sources.iter().any(|source| !source.failed.is_empty());
        table.fold = spec
            .fold
            .filter(|fold| !matches!(fold, Fold::Extremes { .. }) || !has_failures);

        let of_column = |column: u32| symbols.get(column as usize).copied().unwrap_or(0);
        let keys = spec.keys.columns().iter().zip(spec.build_keys.iter());
        seen.reserve(spec.build_keys.len())?;
        table.key_symbols.reserve(spec.build_keys.len())?;
        table
            .symbols
            .reserve(spec.build_keys.len() + spec.own.len())?;
        for (at, (key, &column)) in keys.enumerate() {
            let address = of_column(column);
            table.symbols.push(address)?;
            // SAFETY: forwarded to the caller.
            let dictionary = unsafe { Symbols::at(address) }?;
            let (own_seen, index) = match dictionary.filter(|_| key.ty == SqlType::SYMBOL) {
                None => (AcVec::new_in(allocator.clone()), None),
                Some(dictionary) => {
                    let mut seen = merge_seen(sources, at, allocator)?;
                    // Detect any out-of-range symbol IDs (`>= dictionary.count()`) BEFORE
                    // truncating `seen`, because out-of-range IDs read as NULL in QuestDB.
                    if at == 0 && !runtime_filters.is_empty() {
                        *rf_symbol_oob_null = has_seen_bit_at_or_above(&seen, dictionary.count());
                    }
                    // the lists of the drivers grow by more than they need
                    seen.truncate((dictionary.count() as usize).div_ceil(64));
                    let count = seen.iter().map(|word| word.count_ones() as usize).sum();
                    // Validate any explicitly supplied symbol map descriptor before checking
                    // eligibility so malformed FFI descriptors always surface an error.
                    let supplied = match symbol_maps.get(at) {
                        Some(desc) if desc.symbols != 0 => {
                            // SAFETY: forwarded to the caller.
                            unsafe { SymbolMap::at(desc) }?
                        }
                        _ => None,
                    };
                    let mapped = supplied.filter(|map| {
                        count > MAPPED_SYMBOLS_MIN
                            && map.symbols().is_unique()
                            && map.symbols().name() == dictionary.name()
                            && map.symbols().count() >= dictionary.count()
                    });
                    if let Some(map) = mapped {
                        if !runtime_filters.is_empty() && spec.keys.columns().len() == 1 && at == 0
                        {
                            *rf_mapped_seen = Some(seen);
                        }
                        (
                            AcVec::new_in(allocator.clone()),
                            Some(Translator::new(BuildSymbols::Mapped(map), allocator)),
                        )
                    } else {
                        let index = SymbolIndex::new(dictionary, count, allocator)?;
                        (
                            seen,
                            Some(Translator::new(BuildSymbols::Indexed(index), allocator)),
                        )
                    }
                }
            };
            seen.push(own_seen)?;
            table.key_symbols.push(index)?;
        }
        for &(column, _) in spec.own.iter() {
            table.symbols.push(of_column(column))?;
        }
        if let (Some(values), Some(table_values)) = (&spec.values, &mut table.values) {
            table_values.symbols.reserve(values.own.len())?;
            for &(column, _) in values.own.iter() {
                table_values.symbols.push(of_column(column))?;
            }
        }
        self.lay_plan = None;
        self.make_index(spec, spec.uses != RowUse::All, drivers)?;
        self.needs_begin_yield = self.rows >= STEP_YIELD_ROWS;
        Ok(())
    }

    /// Gives the table the index of all rows. With `is_set` the join needs none of them, as far as
    /// their keys tell.
    fn make_index(&mut self, spec: &JoinSpec, is_set: bool, drivers: usize) -> KernelResult<()> {
        let Self { table, range, rows, partitioning, .. } = self;
        let allocator = table.units.allocator();
        table.index = Index::new(
            spec,
            *rows,
            range,
            is_set,
            *partitioning,
            drivers,
            allocator,
        )?;
        let row_bytes = spec.layout.stride() + spec.values_stride();
        table.is_large = table.index.is_large(rows.saturating_mul(row_bytes));
        Ok(())
    }

    /// Takes what the last round made, and plans the next one that has tasks, yielding
    /// [`Next::NotDone`] across bounded steps on large builds so cancellation fires well under
    /// 10 ms.
    fn next_round(
        mut self: Merging,
        spec: &JoinSpec,
        drivers: usize,
    ) -> KernelResult<Next<Merging, Merging>> {
        if std::mem::replace(&mut self.needs_begin_yield, false) {
            return Ok(Next::NotDone(self));
        }
        loop {
            if self.lay_plan.is_some() {
                if !self.plan_lay_step(spec, drivers)? {
                    return Ok(Next::NotDone(self));
                }
            } else {
                self.end_round()?;
                match self.steps.next() {
                    Some(Step::RuntimeFilters) => self.plan_runtime_filters(spec, drivers)?,
                    Some(Step::Mark) => self.plan_mark(spec, drivers)?,
                    Some(Step::MergeMark) => self.plan_merge_mark(spec, drivers)?,
                    Some(Step::Spread) => {
                        self.end_set(spec, drivers)?;
                        self.plan_spread()?;
                    }
                    Some(Step::Lay) => {
                        if !self.plan_lay_step(spec, drivers)? {
                            return Ok(Next::NotDone(self));
                        }
                    }
                    Some(Step::LayHeavy) => self.plan_lay_heavy()?,
                    Some(Step::Fill) => self.plan_fill(spec)?,
                    None => {
                        self.end(spec)?;
                        return Ok(Next::Result(self));
                    }
                }
            }
            match self.round.tasks() {
                0 => {
                    if self.rows >= STEP_YIELD_ROWS {
                        return Ok(Next::NotDone(self));
                    }
                }
                1 => {
                    let mut scratch = self.scratch.take();
                    self.run(spec, 0, self.tier, &mut scratch)?;
                    self.scratch = scratch;
                    if self.rows >= STEP_YIELD_ROWS {
                        return Ok(Next::NotDone(self));
                    }
                }
                tasks => return Ok(Next::Tasks(tasks, self)),
            }
        }
    }

    /// Completes the table after the last round.
    fn end(&mut self, spec: &JoinSpec) -> KernelResult<()> {
        if self.is_sorted_ordered {
            for source in self.table.sources_slice_mut().iter_mut() {
                source.rows.take_all();
            }
            self.is_sorted_ordered = false;
        }
        if let Index::Ordered(index) = &mut self.table.index {
            index.end(self.kept, self.needs_entries);
        }
        self.table.complete(spec)?;
        self.table.numbers = self.number_rows(spec)?;
        if let Some(block) = self.rows_block.take() {
            self.table.blocks.push(UnsafeCell::new(block))?;
        }
        if self.rows >= MANY_ROWS {
            self.renew_work(&mut Excess::new(usize::MAX));
        }
        Ok(())
    }

    /// Empties what the rounds need and the table does not.
    fn renew_work(&mut self, excess: &mut Excess) {
        self.round.renew(excess);
        self.scratch.renew(excess);
        self.seen.renew(excess);
        self.heavy.renew(excess);
        self.runtime_filters.renew(excess);
        self.pending_filters.renew(excess);
        self.pending_symbol_filters.renew(excess);
        self.mark_locals.renew(excess);
        self.rf_mapped_seen = None;
        self.rf_symbol_oob_null = false;
    }

    /// Marks every attached runtime filter `Bypassed` and releases temporary build state so an
    /// out-of-memory error in runtime filter construction never fails the join query.
    fn bypass_all_runtime_filters(&mut self) {
        let _ = take_last_alloc_error();
        for attached in self.runtime_filters.iter() {
            // SAFETY: probe drivers have not started yet because JoinBuild::Merge is still running.
            unsafe { attached.filter.bypass_and_free_before_publish() };
        }
        self.pending_filters.clear();
        self.pending_symbol_filters.clear();
        self.runtime_filters.clear();
        self.rf_mapped_seen = None;
        self.rf_symbol_oob_null = false;
    }

    /// Populates all attached [`RuntimeFilter`]s before `Step::Mark` / `Step::Spread` (which may
    /// drop `source.rows` on `Index::Set`). Zero-cost when `runtime_filters` is empty; OOM-safe
    /// (any memory limit breach degrades attached filters to `Bypassed` without failing the join).
    fn plan_runtime_filters(&mut self, spec: &JoinSpec, drivers: usize) -> KernelResult<()> {
        if self.runtime_filters.is_empty() {
            return Ok(());
        }
        match self.plan_runtime_filters_inner(spec, drivers) {
            Ok(()) => Ok(()),
            Err(e) if e.is_out_of_memory() => {
                self.bypass_all_runtime_filters();
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    fn plan_runtime_filters_inner(&mut self, spec: &JoinSpec, drivers: usize) -> KernelResult<()> {
        self.pending_filters.clear();
        self.pending_symbol_filters.clear();
        if self.rows == 0 {
            for attached in self.runtime_filters.iter() {
                let _ = attached.filter.set_empty();
            }
            self.runtime_filters.clear();
            self.rf_mapped_seen = None;
            self.rf_symbol_oob_null = false;
            return Ok(());
        }

        let is_single_join_key = spec.keys.columns().len() == 1;
        let known_range =
            (is_single_join_key && spec.keys.form() != KeyForm::Hash).then_some(self.range);
        let build_allocator = self.seen.allocator();
        let mut parallel_seen_bits = 0usize;

        for (rf_idx, attached) in self.runtime_filters.iter().enumerate() {
            let max_rf_bytes = build_allocator
                .query_limit()
                .map_or(usize::MAX, |_| build_allocator.free_share(4));
            // O(distinct_symbols) fast path for single-key SYMBOL joins (zero row scan!).
            if is_single_join_key
                && attached.filter.spec().is_single_key()
                && spec.keys.columns()[0].ty == SqlType::SYMBOL
            {
                let has_neg_id = !self.range.is_empty() && self.range.min < 0;
                let has_null = spec.keys.columns()[0].is_null_equal
                    && (self.range.has_sentinel || has_neg_id || self.rf_symbol_oob_null);
                let seen_slice = self
                    .rf_mapped_seen
                    .as_deref()
                    .unwrap_or_else(|| self.seen.first().map_or(&[][..], |v| &v[..]));
                let seen_bits: usize = seen_slice.iter().map(|w| w.count_ones() as usize).sum();
                let addr = self.table.symbols.first().copied().unwrap_or(0);
                // SAFETY: `table.symbols` was validated in `Merge::begin`.
                let build_symbols = unsafe { Symbols::at(addr) }?;
                if seen_bits >= RF_SYMBOL_PARALLEL_MIN && drivers > 1 && build_symbols.is_some() {
                    // SAFETY: `build_symbols` is live for this build.
                    let plan = unsafe {
                        attached.filter.begin_seen_symbols_build_with_budget(
                            self.rows,
                            has_null,
                            build_symbols.as_ref(),
                            seen_slice,
                            seen_bits,
                            max_rf_bytes,
                        )
                    };
                    if plan == JoinBuildPlan::ScanRows {
                        self.pending_symbol_filters.push(rf_idx)?;
                        parallel_seen_bits = seen_bits;
                    }
                } else {
                    // SAFETY: `build_symbols` is live for this build.
                    unsafe {
                        attached.filter.populate_from_seen_symbols_with_budget(
                            self.rows,
                            has_null,
                            build_symbols.as_ref(),
                            seen_slice,
                            max_rf_bytes,
                        )?;
                    }
                }
                continue;
            }

            if attached
                .filter
                .begin_join_build_with_budget(self.rows, known_range, max_rf_bytes)
                == JoinBuildPlan::ScanRows
            {
                self.pending_filters.push(rf_idx)?;
            }
        }

        if !self.pending_symbol_filters.is_empty() {
            // Split `seen` into balanced chunks of active bits across worker tasks.
            let seen_slice = self
                .rf_mapped_seen
                .as_deref()
                .unwrap_or_else(|| self.seen.first().map_or(&[][..], |v| &v[..]));
            let target_bits = (parallel_seen_bits / (drivers.max(1) * 4)).clamp(512, 2_048);
            let mut chunk_start = 0usize;
            let mut chunk_bits = 0usize;
            for (w_idx, &word) in seen_slice.iter().enumerate() {
                if word == 0 {
                    if chunk_bits == 0 {
                        chunk_start = w_idx + 1;
                    }
                    continue;
                }
                chunk_bits += word.count_ones() as usize;
                if chunk_bits >= target_bits {
                    self.round
                        .push(Task::PopulateSymbolFilters(chunk_start..w_idx + 1))?;
                    chunk_start = w_idx + 1;
                    chunk_bits = 0;
                }
            }
            if chunk_bits > 0 && chunk_start < seen_slice.len() {
                self.round
                    .push(Task::PopulateSymbolFilters(chunk_start..seen_slice.len()))?;
            }
            return Ok(());
        }

        self.rf_mapped_seen = None;
        self.rf_symbol_oob_null = false;
        if self.pending_filters.is_empty() {
            self.runtime_filters.clear();
            return Ok(());
        }

        let stride = spec.layout.stride();
        let allocator = self.seen.allocator().clone();
        let mut runs = AcVec::new_in(allocator.clone());
        for source in self.table.sources_slice_mut().iter_mut() {
            source.rows.runs(stride, &mut runs)?;
        }

        // Single-threaded fast path: zero atomics, zero worker wakeups, zero partial allocations.
        if self.rows <= RF_PARALLEL_ROWS || drivers <= 1 {
            let mut fields = AcVec::new_in(allocator.clone());
            let mut key_symbols = AcVec::new_in(allocator.clone());
            let mut utf8_buf = AcVec::new_in(allocator);
            for &rf_idx in self.pending_filters.iter() {
                let attached = &self.runtime_filters[rf_idx];
                let stored_word =
                    can_use_join_stored_word(spec, &attached.key_indices, attached.filter.spec());
                fields.clear();
                key_symbols.clear();
                if stored_word.is_none() || attached.filter.spec().is_single_key() {
                    for &k_idx in attached.key_indices.iter() {
                        fields.push(*spec.layout.field(k_idx)?)?;
                        let addr = self.table.symbols.get(k_idx).copied().unwrap_or(0);
                        // SAFETY: `table.symbols` was validated in `Merge::begin`.
                        key_symbols.push(unsafe { Symbols::at(addr) }?)?;
                    }
                }
                for &run in runs.iter() {
                    // SAFETY: `run` holds live build rows of `spec.layout`.
                    unsafe {
                        attached.filter.ingest_join_run_with_stored_word(
                            run,
                            stride,
                            &fields,
                            &key_symbols,
                            stored_word,
                            &mut utf8_buf,
                        )?;
                    }
                }
                attached.filter.finish_join_build();
            }
            self.pending_filters.clear();
            self.runtime_filters.clear();
            return Ok(());
        }

        // Multi-threaded parallel scan in `RF_PARALLEL_ROWS` chunks.
        for &run in runs.iter() {
            for range in ranges_of(run, stride, RF_PARALLEL_ROWS) {
                self.round.push(Task::PopulateFilters(range))?;
            }
        }
        Ok(())
    }

    /// Numbers the rows for a join that defers columns, if a number stands for the values of
    /// one row, and those of the NULL row for no other one.
    fn number_rows(&self, spec: &JoinSpec) -> KernelResult<Option<RowNumbers>> {
        let Self { table, rows_block, .. } = self;
        let has_all_rows = table.rows == self.rows
            && table.failed.is_empty()
            && table.values.as_ref().is_none_or(|v| v.failed.is_empty());
        let has_use = spec.numbers_near_keys || !matches!(table.index, Index::Ordered(_));
        if spec.deferred.is_none() || !(table.has_unique_keys() && has_all_rows && has_use) {
            return Ok(None);
        }
        // the other values of a row with a NULL key may all be NULL too
        if spec.kind.keeps_probe() && table.find_null_key(spec)?.1.is_some() {
            return Ok(None);
        }
        let (start, rows) = match (&table.index, rows_block, &table.runs[..]) {
            (Index::Set(_), ..) => return Ok(None),
            (Index::Ordered(index), ..) => (index.row(0), index.rows()),
            (_, Some(block), _) => (block.ptr() as u64, self.rows + self.partitioning.count()),
            (_, None, []) => (0, 0),
            (_, None, &[RowRun { start, rows }]) => (start as u64, rows),
            _ => return Ok(None),
        };
        let stride = spec.layout.stride();
        Ok(RowNumbers::new(start, rows, stride, table.null_row()))
    }

    /// Adds the keys to the set, if the table is one, with per-worker private bitsets on
    /// multi-threaded builds to eliminate shared atomic `fetch_or` contention.
    fn plan_mark(&mut self, spec: &JoinSpec, drivers: usize) -> KernelResult<()> {
        let Index::Set(set) = &self.table.index else {
            return Ok(());
        };
        let set_bytes = set.size();
        let stride = spec.layout.stride();
        let allocator = self.seen.allocator().clone();
        let mut runs = AcVec::new_in(allocator.clone());
        for source in self.table.sources_slice_mut().iter_mut() {
            source.rows.runs(stride, &mut runs)?;
        }
        if self.rows < MARKED_ROWS || drivers <= 1 {
            runs.iter().for_each(|&run| self.mark(spec, run, true));
        } else {
            let num_workers = drivers.min(self.rows.div_ceil(MARKED_ROWS));
            let local_bytes = num_workers.saturating_mul(set_bytes);
            let use_local = num_workers > 1
                && set_bytes > 0
                && local_bytes <= MAX_LOCAL_MARK_BYTES
                && allocator.has_room(local_bytes.saturating_mul(2));
            if use_local {
                let target_rows = self.rows.div_ceil(num_workers);
                let mut cur = AcVec::new_in(allocator.clone());
                let mut cur_rows = 0usize;
                for &run in runs.iter() {
                    let mut off = 0usize;
                    while off < run.rows {
                        let rem = run.rows - off;
                        let room = target_rows.saturating_sub(cur_rows).max(1);
                        let take = rem.min(room);
                        cur.push(RowRun {
                            start: run.start.wrapping_add(off * stride),
                            rows: take,
                        })?;
                        cur_rows += take;
                        off += take;
                        if cur_rows >= target_rows && self.round.tasks() + 1 < num_workers {
                            let batch =
                                std::mem::replace(&mut cur, AcVec::new_in(allocator.clone()));
                            self.round.push(Task::MarkLocal(batch))?;
                            cur_rows = 0;
                        }
                    }
                }
                if !cur.is_empty() {
                    self.round.push(Task::MarkLocal(cur))?;
                }
            } else {
                for run in runs.iter() {
                    for range in ranges_of(*run, stride, MARKED_ROWS) {
                        self.round.push(Task::Mark(range))?;
                    }
                }
            }
        }
        self.plan_symbols()
    }

    /// Merges worker-private `KeySet` bitsets into `Index::Set` with 512-bit SIMD ORs.
    fn plan_merge_mark(&mut self, spec: &JoinSpec, drivers: usize) -> KernelResult<()> {
        if self.mark_locals.is_empty() {
            return Ok(());
        }
        let Index::Set(set) = &self.table.index else {
            self.mark_locals.clear();
            return Ok(());
        };
        let needs_unique = spec.uses == RowUse::Repeated;
        if needs_unique && *self.has_repeats.get_mut() {
            self.mark_locals.clear();
            return Ok(());
        }
        let word_count = set.word_count();
        if word_count <= PARALLEL_MERGE_MARK_WORDS || drivers <= 1 {
            let mut slices =
                AcVec::with_capacity_in(self.mark_locals.len(), self.seen.allocator().clone())?;
            for block in self.mark_locals.iter() {
                // SAFETY: each `block` was allocated as `set.size()` bytes of `u64` words.
                slices.push(unsafe {
                    std::slice::from_raw_parts(block.ptr() as *const u64, word_count)
                })?;
            }
            // SAFETY: exclusive access to `set` during `plan_merge_mark`.
            if unsafe { set.merge_local_range(&slices, 0..word_count, needs_unique, self.tier) } {
                *self.has_repeats.get_mut() = true;
            }
            self.mark_locals.clear();
            return Ok(());
        }
        // Align chunk boundaries to 16 u64 words (128 bytes) to prevent false sharing across cores.
        let chunk = word_count.div_ceil(drivers).next_multiple_of(16).max(16);
        let mut first = 0usize;
        while first < word_count {
            let end = (first + chunk).min(word_count);
            self.round.push(Task::MergeMark(first..end))?;
            first = end;
        }
        Ok(())
    }

    /// Adds the keys of `run` to the set.
    fn mark(&self, spec: &JoinSpec, run: RowRun, is_alone: bool) {
        if let Index::Set(set) = &self.table.index {
            let (stride, has_repeats) = (spec.layout.stride(), &self.has_repeats);
            let needs_unique = spec.uses == RowUse::Repeated;
            with_word!(spec.keys.form(), W => {
                // SAFETY: the run is rows of the build, whose keys lie in the range of the set.
                unsafe { set.add::<W>(run, stride, is_alone, needs_unique, has_repeats) }
            });
        }
    }

    /// Ends a set of keys: the table then has no rows. Or it turns out to need them, and
    /// starts again with another index.
    fn end_set(&mut self, spec: &JoinSpec, drivers: usize) -> KernelResult<()> {
        self.mark_locals.clear();
        let Self { table, has_repeats, .. } = self;
        if !matches!(table.index, Index::Set(_)) {
            return Ok(());
        }
        if spec.uses == RowUse::Repeated && *has_repeats.get_mut() {
            return self.make_index(spec, false, drivers);
        } else {
            for source in table.sources.iter_mut().map(UnsafeCell::get_mut) {
                source.rows.take_all();
            }
        }
        Ok(())
    }

    fn plan_spread(&mut self) -> KernelResult<()> {
        let is_hashed = matches!(self.table.index, Index::Hashed(_));
        let has_parts = match &self.table.index {
            Index::Ordered(index) => index.partitions().count() > 1,
            _ => self.partitioning.bits > 0,
        };
        if has_parts {
            // Pre-sorted Ordered build fast path: when every non-empty source
            // collected keys in non-decreasing Ordered place order without mid-collection hashing,
            // skip `split_by` and slice each source's sorted runs per partition in `plan_lay`.
            if matches!(self.table.index, Index::Ordered(_))
                && self.table.sources_slice_mut().iter().all(|own| {
                    own.rows.rows() == 0 || (own.is_non_decreasing && !own.rows.is_partitioned())
                })
            {
                self.is_sorted_ordered = true;
                return Ok(());
            }
            for (source, own) in self.table.sources_slice_mut().iter_mut().enumerate() {
                if own.rows.rows() > 0 && !(is_hashed && own.rows.is_partitioned()) {
                    let rows = own.rows.take_all();
                    self.round.push(Task::Spread { source, rows })?;
                }
            }
        }
        Ok(())
    }

    /// Has tasks index the texts of the SYMBOL keys, once.
    fn plan_symbols(&mut self) -> KernelResult<()> {
        if !std::mem::replace(&mut self.is_indexed, true) {
            for (column, seen) in self.seen.iter().enumerate() {
                for first in (0..seen.len()).step_by(INDEXED_WORDS) {
                    let words = first..seen.len().min(first + INDEXED_WORDS);
                    self.round.push(Task::IndexSymbols { column, words })?;
                }
            }
        }
        Ok(())
    }

    /// Bounded cooperative partition planning for `Step::Lay`. Returns `Ok(true)` once all
    /// partitions are planned, or `Ok(false)` when a chunk completed on a large build and
    /// `self.lay_plan` holds the remaining partition range.
    fn plan_lay_step(&mut self, spec: &JoinSpec, drivers: usize) -> KernelResult<bool> {
        let mut plan = match self.lay_plan.take() {
            Some(plan) => plan,
            None => {
                self.plan_symbols()?;
                let count = match &self.table.index {
                    Index::Hashed(_) => self.partitioning.count(),
                    Index::Ordered(index) => index.partitions().count(),
                    // it has no rows
                    Index::Set(_) => return Ok(true),
                };
                LayPlan {
                    partition: 0,
                    count,
                    average: self.rows / count,
                    first: 0,
                    largest: 0,
                }
            }
        };
        let Self { round, heavy, table, .. } = self;
        let allocator = table.units.allocator().clone();
        let stride = spec.layout.stride();
        let is_large = self.rows >= STEP_YIELD_ROWS;
        let step_end = if is_large {
            plan.partition
                .saturating_add(LAY_PLAN_PARTITIONS_STEP)
                .min(plan.count)
        } else {
            plan.count
        };
        if self.is_sorted_ordered {
            let Index::Ordered(index) = &table.index else {
                return Err(KernelError::invalid(
                    "sorted ordered path without Ordered index",
                ));
            };
            let count = plan.count;
            let average = plan.average;
            let parts = index.partitions();
            let places = index.places();
            let mut part_runs = AcVec::with_capacity_in(count, allocator.clone())?;
            for _ in 0..count {
                part_runs.push(AcVec::new_in(allocator.clone()))?;
            }
            let mut part_counts = AcVec::with_capacity_in(count, allocator.clone())?;
            part_counts.resize(count, 0usize)?;
            let mut src_runs = AcVec::new_in(allocator.clone());
            for source in table.sources.iter_mut().map(UnsafeCell::get_mut) {
                if source.rows.rows() == 0 {
                    continue;
                }
                src_runs.clear();
                source.rows.runs(stride, &mut src_runs)?;
                with_word!(spec.keys.form(), W => {
                    // SAFETY: each run holds valid rows of `spec.layout` starting with `W` in
                    // non-decreasing `Ordered` place order.
                    unsafe {
                        slice_sorted_ordered_runs::<W>(
                            &src_runs,
                            stride,
                            places,
                            parts,
                            &mut part_runs,
                            &mut part_counts,
                        )?;
                    }
                });
            }
            for partition in 0..count {
                let rows = part_counts[partition];
                let own_first = plan.first;
                let own_start = Some(index.row(plan.first));
                plan.first += rows;
                plan.largest = plan.largest.max(rows);
                let mut runs = AcVec::new_in(allocator.clone());
                std::mem::swap(&mut runs, &mut part_runs[partition]);
                if rows >= HEAVY_ROWS && rows > 2 * average {
                    // SAFETY: the runs are rows of the build.
                    let keys =
                        unsafe { find_heavy(spec, &runs, rows, Tier::detect(), &allocator) }?;
                    if !keys.is_empty() {
                        let mut ranges = AcVec::new_in(allocator.clone());
                        for run in runs.iter() {
                            for range in ranges_of(*run, stride, RANGE_ROWS) {
                                round.push(Task::Sift(HeavyRange {
                                    heavy: heavy.len(),
                                    range: ranges.len(),
                                    _rows: None,
                                }))?;
                                ranges.push(range)?;
                            }
                        }
                        heavy.push(Heavy {
                            partition,
                            first: own_first,
                            start: own_start,
                            keys,
                            sifted: AcVec::with_capacity_in(ranges.len(), allocator.clone())?,
                            ranges,
                            rows: if table.fold.is_none() {
                                HeavyRows::Borrowed
                            } else {
                                HeavyRows::None
                            },
                        })?;
                        continue;
                    }
                }
                if rows > 0 {
                    let buffers = AcVec::new_in(allocator.clone());
                    let keys = AcVec::new_in(allocator.clone());
                    let failed = None;
                    let (first, start) = (own_first, own_start);
                    let task = Collection {
                        partition,
                        first,
                        start,
                        buffers,
                        runs,
                        keys,
                        failed,
                    };
                    round.push(Task::Lay(task))?;
                }
            }
            return Ok(true);
        }
        for partition in plan.partition..step_end {
            let mut buffers = AcVec::new_in(allocator.clone());
            let mut rows = 0;
            for source in table.sources.iter_mut().map(UnsafeCell::get_mut) {
                rows += source
                    .rows
                    .take_of(plan.count, partition, stride, &mut buffers)?;
            }
            let own_first = plan.first;
            let own_start = match &table.index {
                Index::Ordered(index) => Some(index.row(plan.first)),
                _ => None,
            };
            plan.first += rows;
            plan.largest = plan.largest.max(rows);
            if rows >= HEAVY_ROWS && rows > 2 * plan.average {
                let mut runs = AcVec::new_in(allocator.clone());
                for buffer in buffers.iter_mut() {
                    buffer.runs(stride, &mut runs)?;
                }
                // SAFETY: the runs are rows of the build.
                let keys = unsafe { find_heavy(spec, &runs, rows, Tier::detect(), &allocator) }?;
                if !keys.is_empty() {
                    let all = Arc::try_new_in(buffers, allocator.clone())?;
                    let mut ranges = AcVec::new_in(allocator.clone());
                    for run in runs.iter() {
                        for range in ranges_of(*run, stride, RANGE_ROWS) {
                            round.push(Task::Sift(HeavyRange {
                                heavy: heavy.len(),
                                range: ranges.len(),
                                _rows: Some(Arc::clone(&all)),
                            }))?;
                            ranges.push(range)?;
                        }
                    }
                    heavy.push(Heavy {
                        partition,
                        first: own_first,
                        start: own_start,
                        keys,
                        sifted: AcVec::with_capacity_in(ranges.len(), allocator.clone())?,
                        ranges,
                        // a table that folds keeps some of the rows that a task sifted
                        rows: if table.fold.is_none() {
                            HeavyRows::Owned(all)
                        } else {
                            HeavyRows::None
                        },
                    })?;
                    continue;
                }
            }
            if rows > 0 {
                let runs = AcVec::new_in(allocator.clone());
                let keys = AcVec::new_in(allocator.clone());
                let failed = None;
                let (first, start) = (own_first, own_start);
                let task = Collection {
                    partition,
                    first,
                    start,
                    buffers,
                    runs,
                    keys,
                    failed,
                };
                round.push(Task::Lay(task))?;
            }
        }
        plan.partition = step_end;
        if plan.partition < plan.count {
            self.lay_plan = Some(plan);
            return Ok(false);
        }
        if plan.count > 1 && matches!(self.table.index, Index::Hashed(_)) && spec.deferred.is_some()
        {
            self.lay_together(stride, plan.largest, drivers.min(plan.count));
        }
        Ok(true)
    }

    /// Has the tasks lay out all partitions in one block, for numbers of the rows, of which
    /// `largest` are in one partition, by at most `drivers` tasks at once.
    ///
    /// The collected rows are still there. Beside them, each task has a hash for each row of its
    /// partition, and a word and a number for each row of a slot that it sorts, which may be all of
    /// them. The copies of these rows take no more than the collected rows of the partition, which
    /// the task frees before. The tasks of the heavy partitions copy the rows of these. Where a
    /// limit does not allow all of that at once, each partition has its own memory, and no row a
    /// number.
    fn lay_together(&mut self, stride: usize, largest: usize, drivers: usize) {
        let Self { partitioning, round, heavy, rows_block, table, .. } = self;
        let allocator = table.units.allocator();
        let ranges = heavy.iter().flat_map(|own| own.ranges.iter());
        let sifted = ranges.map(|range| range.rows).sum::<usize>() * stride;
        let lists = drivers * largest * size_of::<(u64, (u64, u32))>();
        let bytes = (self.rows + partitioning.count()) * stride;
        if !allocator.has_room(bytes + lists + sifted) {
            return;
        }
        let Ok(block) = Block::new(bytes, allocator) else {
            return;
        };
        // each partition before has a row to spare
        let at =
            |partition, first| Some(block.ptr() as u64 + ((first + partition) * stride) as u64);
        for own in heavy.iter_mut() {
            own.start = at(own.partition, own.first);
        }
        for task in round.inputs() {
            if let Task::Lay(own) = task {
                own.start = at(own.partition, own.first);
            }
        }
        *rows_block = Some(block);
    }

    fn plan_lay_heavy(&mut self) -> KernelResult<()> {
        if self.heavy.is_empty() && self.is_sorted_ordered {
            for source in self.table.sources_slice_mut().iter_mut() {
                source.rows.take_all();
            }
            self.is_sorted_ordered = false;
            return Ok(());
        }
        let allocator = self.heavy.allocator().clone();
        for heavy in self.heavy.iter_mut() {
            let mut buffers = AcVec::with_capacity_in(heavy.ranges.len(), allocator.clone())?;
            let mut failed = FailedCells::new(&allocator);
            for sifted in heavy.sifted.iter_mut() {
                for (key, count) in heavy.keys.iter_mut().zip(sifted.counts) {
                    key.rows += count;
                }
                let empty = RowBuffer::new(&allocator);
                buffers.push(std::mem::replace(&mut sifted.others, empty))?;
                failed.append(&sifted.failed)?;
            }
            let mut keys = AcVec::new_in(allocator.clone());
            keys.extend(heavy.keys.iter().filter(|key| key.rows > 0).copied())?;
            self.round.push(Task::Lay(Collection {
                partition: heavy.partition,
                first: heavy.first,
                start: heavy.start,
                buffers,
                runs: AcVec::new_in(allocator.clone()),
                keys,
                failed: Some(failed),
            }))?;
        }
        Ok(())
    }

    fn plan_fill(&mut self, spec: &JoinSpec) -> KernelResult<()> {
        let stride = spec.layout.stride();
        for (at, heavy) in self.heavy.iter_mut().enumerate() {
            let rows = match std::mem::replace(&mut heavy.rows, HeavyRows::None) {
                HeavyRows::None => continue,
                HeavyRows::Owned(rows) => Some(rows),
                HeavyRows::Borrowed => None,
            };
            let mut targets = [0; MOST_KEYS];
            for (target, key) in targets.iter_mut().zip(heavy.keys.iter()) {
                *target = key.start;
            }
            for (range, sifted) in heavy.sifted.iter().enumerate() {
                let own = HeavyRange {
                    heavy: at,
                    range,
                    _rows: rows.as_ref().map(Arc::clone),
                };
                self.round.push(Task::Fill(own, targets))?;
                for (target, count) in targets.iter_mut().zip(sifted.counts) {
                    *target += (count * stride) as u64;
                }
            }
        }
        Ok(())
    }

    /// Takes what the tasks returned, in their order.
    fn end_round(&mut self) -> KernelResult<()> {
        let Self {
            round,
            table,
            heavy,
            needs_entries,
            kept,
            runtime_filters,
            pending_filters,
            pending_symbol_filters,
            mark_locals,
            rf_mapped_seen,
            rf_symbol_oob_null,
            ..
        } = self;
        // the tasks over ranges follow each other as the ranges do
        let mut at = 0;
        let mut populated_filters = false;
        let mut populated_symbol_filters = false;
        let mut filters_bypassed = false;
        round.end(|done| {
            match done {
                Done::PopulatedFilters(partials) => {
                    populated_filters = true;
                    if !filters_bypassed {
                        for (&rf_idx, partial) in pending_filters.iter().zip(partials.iter()) {
                            runtime_filters[rf_idx].filter.merge_partial(partial);
                        }
                    }
                }
                Done::PopulatedSymbolFilters(partials) => {
                    populated_symbol_filters = true;
                    if !filters_bypassed {
                        for (&rf_idx, (partial, non_null)) in
                            pending_symbol_filters.iter().zip(partials.iter())
                        {
                            runtime_filters[rf_idx]
                                .filter
                                .merge_symbol_partial(partial, *non_null);
                        }
                    }
                }
                Done::FiltersBypassed => {
                    populated_filters |= !pending_filters.is_empty();
                    populated_symbol_filters |= !pending_symbol_filters.is_empty();
                    filters_bypassed = true;
                }
                Done::Spread { source, rows, failed } => {
                    if let Some(own) = table.sources.get_mut(source).map(UnsafeCell::get_mut) {
                        (own.rows, own.failed) = (rows, failed);
                    }
                }
                Done::Marked | Done::MergedMark | Done::Indexed => {}
                Done::MarkedLocal(block) => {
                    if let Some(block) = block {
                        mark_locals.push(block)?;
                    }
                }
                Done::Sifted(sifted) => {
                    while let Some(own) = heavy.get_mut(at) {
                        if own.sifted.len() < own.ranges.len() {
                            own.sifted.push(sifted)?;
                            break;
                        }
                        at += 1;
                    }
                }
                Done::Laid(laid) => {
                    table
                        .runs
                        .push(RowRun { start: laid.start as *const u8, rows: laid.rows })?;
                    if let Some(block) = laid.block {
                        table.blocks.push(UnsafeCell::new(block))?;
                    }
                    *needs_entries |= laid.needs_entries;
                    *kept += laid.rows;
                    table.failed.append(&laid.failed)?;
                    table.is_unique &= !laid.has_repeats;
                    table.has_collisions |= laid.has_collisions;
                    let own = heavy.get_mut(at).filter(|_| !laid.keys.is_empty());
                    if let Some(own) = own {
                        own.keys = laid.keys;
                        at += 1;
                    }
                }
                Done::Filled(filled) => {
                    table.failed.append(&filled.failed)?;
                    table.has_collisions |= filled.has_collisions;
                }
            }
            Ok(())
        })?;
        if populated_filters || populated_symbol_filters {
            if filters_bypassed {
                for &rf_idx in pending_filters.iter().chain(pending_symbol_filters.iter()) {
                    // SAFETY: all filter tasks have drained and probes have not started.
                    unsafe {
                        runtime_filters[rf_idx]
                            .filter
                            .bypass_and_free_before_publish()
                    };
                }
            } else {
                for &rf_idx in pending_filters.iter() {
                    runtime_filters[rf_idx].filter.finish_join_build();
                }
                for &rf_idx in pending_symbol_filters.iter() {
                    runtime_filters[rf_idx].filter.finish_seen_symbols_build();
                }
            }
            pending_filters.clear();
            pending_symbol_filters.clear();
            runtime_filters.clear();
            *rf_mapped_seen = None;
            *rf_symbol_oob_null = false;
        }
        Ok(())
    }

    fn run(
        &self,
        spec: &JoinSpec,
        task: usize,
        tier: Tier,
        scratch: &mut Scratch,
    ) -> KernelResult<()> {
        self.round.run(task, |task| {
            let Self { partitioning, table, .. } = self;
            // SAFETY: merge tasks only read `table.sources`; parallel teardown has not started.
            let (sources, fold) = (unsafe { table.sources_slice() }, table.fold);
            let allocator = scratch.allocator().clone();
            // SAFETY: the rows are those of the build, and each task has its own range or
            // partition of them. The targets are the room that the range counted for itself.
            // The dictionaries last as long as the table, and each word has one task.
            Ok(unsafe {
                match task {
                    Task::PopulateFilters(run) => {
                        let stride = spec.layout.stride();
                        let mut populate = || -> KernelResult<AcVec<FilterPartial>> {
                            let mut partials = AcVec::with_capacity_in(
                                self.pending_filters.len(),
                                allocator.clone(),
                            )?;
                            let mut fields = AcVec::new_in(allocator.clone());
                            let mut key_symbols = AcVec::new_in(allocator.clone());
                            for &rf_idx in self.pending_filters.iter() {
                                let attached = &self.runtime_filters[rf_idx];
                                let stored_word = can_use_join_stored_word(
                                    spec,
                                    &attached.key_indices,
                                    attached.filter.spec(),
                                );
                                let mut partial =
                                    FilterPartial::new(attached.filter.spec(), &allocator);
                                fields.clear();
                                key_symbols.clear();
                                if stored_word.is_none() || attached.filter.spec().is_single_key() {
                                    for &k_idx in attached.key_indices.iter() {
                                        fields.push(*spec.layout.field(k_idx)?)?;
                                        let addr = table.symbols.get(k_idx).copied().unwrap_or(0);
                                        key_symbols.push(Symbols::at(addr)?)?;
                                    }
                                }
                                attached.filter.ingest_join_run_atomic_with_stored_word(
                                    run,
                                    stride,
                                    &fields,
                                    &key_symbols,
                                    stored_word,
                                    &mut partial,
                                    &mut scratch.utf8_buf,
                                )?;
                                partials.push(partial)?;
                            }
                            Ok(partials)
                        };
                        match populate() {
                            Ok(partials) => Done::PopulatedFilters(partials),
                            Err(e) if e.is_out_of_memory() => {
                                let _ = take_last_alloc_error();
                                Done::FiltersBypassed
                            }
                            Err(e) => return Err(e),
                        }
                    }
                    Task::PopulateSymbolFilters(word_range) => {
                        let seen_slice = self
                            .rf_mapped_seen
                            .as_deref()
                            .unwrap_or_else(|| self.seen.first().map_or(&[][..], |v| &v[..]));
                        let addr = table.symbols.first().copied().unwrap_or(0);
                        let mut populate = || -> KernelResult<AcVec<(FilterPartial, usize)>> {
                            let build_symbols = Symbols::at(addr)?
                                .ok_or_else(|| KernelError::invalid("missing symbol dictionary"))?;
                            let mut partials = AcVec::with_capacity_in(
                                self.pending_symbol_filters.len(),
                                allocator.clone(),
                            )?;
                            for &rf_idx in self.pending_symbol_filters.iter() {
                                let attached = &self.runtime_filters[rf_idx];
                                let mut partial =
                                    FilterPartial::new(attached.filter.spec(), &allocator);
                                let non_null = attached.filter.ingest_seen_symbols_chunk_atomic(
                                    &build_symbols,
                                    seen_slice,
                                    word_range.clone(),
                                    &mut partial,
                                    &mut scratch.utf8_buf,
                                )?;
                                partials.push((partial, non_null))?;
                            }
                            Ok(partials)
                        };
                        match populate() {
                            Ok(partials) => Done::PopulatedSymbolFilters(partials),
                            Err(e) if e.is_out_of_memory() => {
                                let _ = take_last_alloc_error();
                                Done::FiltersBypassed
                            }
                            Err(e) => return Err(e),
                        }
                    }
                    Task::Mark(run) => {
                        self.mark(spec, run, false);
                        Done::Marked
                    }
                    Task::MarkLocal(worker_runs) => {
                        if let Index::Set(set) = &table.index {
                            let stride = spec.layout.stride();
                            let needs_unique = spec.uses == RowUse::Repeated;
                            match Block::zeroed(set.size(), &allocator) {
                                Ok(block) => {
                                    let words = std::slice::from_raw_parts_mut(
                                        block.ptr() as *mut u64,
                                        set.word_count(),
                                    );
                                    for &run in worker_runs.iter() {
                                        with_word!(spec.keys.form(), W => {
                                            set.add_local::<W>(
                                                run,
                                                stride,
                                                words,
                                                needs_unique,
                                                &self.has_repeats,
                                            );
                                        });
                                    }
                                    Done::MarkedLocal(Some(block))
                                }
                                Err(e) if e.is_out_of_memory() => {
                                    let _ = take_last_alloc_error();
                                    for &run in worker_runs.iter() {
                                        self.mark(spec, run, false);
                                    }
                                    Done::MarkedLocal(None)
                                }
                                Err(e) => return Err(e),
                            }
                        } else {
                            Done::MarkedLocal(None)
                        }
                    }
                    Task::MergeMark(word_range) => {
                        if let Index::Set(set) = &table.index {
                            let word_count = set.word_count();
                            let needs_unique = spec.uses == RowUse::Repeated;
                            let mut slices =
                                AcVec::with_capacity_in(self.mark_locals.len(), allocator.clone())?;
                            for block in self.mark_locals.iter() {
                                slices.push(std::slice::from_raw_parts(
                                    block.ptr() as *const u64,
                                    word_count,
                                ))?;
                            }
                            if set.merge_local_range(&slices, word_range, needs_unique, tier) {
                                self.has_repeats.store(true, Ordering::Relaxed);
                            }
                        }
                        Done::MergedMark
                    }
                    Task::Spread { source, mut rows } => {
                        let own = sources
                            .get(source)
                            .ok_or_else(|| KernelError::invalid("the rows of no driver"))?;
                        let by = match &table.index {
                            Index::Ordered(index) => Split::ByPlace(index.partitions()),
                            _ => Split::ByHash(*partitioning),
                        };
                        let failed = split(spec, by, &mut rows, &own.failed, tier)?;
                        Done::Spread { source, rows, failed }
                    }
                    Task::IndexSymbols { column, words } => {
                        let index = table
                            .key_symbols
                            .get(column)
                            .and_then(Option::as_ref)
                            .and_then(|symbols| symbols.index());
                        let seen = self
                            .seen
                            .get(column)
                            .and_then(|seen| seen.get(words.clone()));
                        if let (Some(index), Some(seen)) = (index, seen) {
                            index.add(words.start, seen)?;
                        }
                        Done::Indexed
                    }
                    Task::Lay(collection) => Done::Laid(lay(
                        spec,
                        &table.index,
                        fold,
                        collection,
                        sources,
                        tier,
                        scratch,
                    )?),
                    Task::Sift(range) => {
                        let (own, rows) = self.heavy_range(&range)?;
                        Done::Sifted(sift(spec, &own.keys, fold, rows, sources, &allocator)?)
                    }
                    Task::Fill(range, targets) => {
                        let (own, rows) = self.heavy_range(&range)?;
                        let keys = &own.keys;
                        Done::Filled(fill(spec, keys, targets, rows, sources, &allocator)?)
                    }
                }
            })
        })
    }

    fn heavy_range(&self, range: &HeavyRange) -> KernelResult<(&Heavy, RowRun)> {
        let heavy = self.heavy.get(range.heavy);
        heavy
            .and_then(|heavy| Some((heavy, *heavy.ranges.get(range.range)?)))
            .ok_or_else(|| KernelError::invalid("no such range of a heavy partition"))
    }
}

/// Slices pre-sorted `src_runs` across `Ordered` partitions via O(log N) binary search, appending
/// each contiguous partition slice to `part_runs[partition]` and accumulating `part_counts[partition]`.
///
/// # Safety
/// Each run in `src_runs` holds valid build rows of `stride` bytes starting with `W`, ordered in
/// monotonically non-decreasing `parts.of(places.of(W::read(row).word()))` order.
unsafe fn slice_sorted_ordered_runs<W: StoredWord>(
    src_runs: &[RowRun],
    stride: usize,
    places: Places,
    parts: PlacePartitions,
    part_runs: &mut [AcVec<RowRun>],
    part_counts: &mut [usize],
) -> KernelResult<()> {
    let part_count = part_runs.len();
    #[inline(always)]
    unsafe fn part_of<W: StoredWord>(
        run: RowRun,
        row: usize,
        stride: usize,
        places: Places,
        parts: PlacePartitions,
    ) -> usize {
        // SAFETY: `row < run.rows` and each row starts with `W`.
        let addr = run.start as u64 + (row * stride) as u64;
        let word = unsafe { W::read(addr) }.word();
        parts.of(places.of(word))
    }

    for &run in src_runs {
        let mut pos = 0usize;
        while pos < run.rows {
            // SAFETY: `pos < run.rows`.
            let p = unsafe { part_of::<W>(run, pos, stride, places, parts) };
            if p >= part_count {
                return Err(KernelError::invalid(format!(
                    "sorted ordered key partition {p} out of bounds [count={part_count}]"
                )));
            }
            // Fast O(1) path when the remaining tail of this run lies in a single partition.
            // SAFETY: `run.rows - 1 < run.rows`.
            let end = if unsafe { part_of::<W>(run, run.rows - 1, stride, places, parts) } == p {
                run.rows
            } else {
                let mut lo = pos + 1;
                let mut hi = run.rows;
                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    // SAFETY: `mid < run.rows`.
                    if unsafe { part_of::<W>(run, mid, stride, places, parts) } <= p {
                        lo = mid + 1;
                    } else {
                        hi = mid;
                    }
                }
                lo
            };
            let slice_rows = end - pos;
            part_runs[p].push(RowRun {
                // SAFETY: `pos <= run.rows` so `pos * stride` stays within the run allocation.
                start: unsafe { run.start.add(pos * stride) },
                rows: slice_rows,
            })?;
            part_counts[p] += slice_rows;
            pos = end;
        }
    }
    Ok(())
}

/// The ranges of at most `rows` rows of `run`.
fn ranges_of(run: RowRun, stride: usize, rows: usize) -> impl Iterator<Item = RowRun> {
    let of = move |first| RowRun {
        start: run.start.wrapping_add(first * stride),
        rows: rows.min(run.rows - first),
    };
    (0..run.rows).step_by(rows).map(of)
}

/// Returns whether `seen` has any bit set at symbol index `>= sym_count`.
fn has_seen_bit_at_or_above(seen: &[u64], sym_count: u32) -> bool {
    let first_word = (sym_count as usize) / 64;
    let first_bit = (sym_count as usize) % 64;
    if let Some(&w) = seen.get(first_word) {
        if first_bit == 0 {
            if w != 0 {
                return true;
            }
        } else if (w >> first_bit) != 0 {
            return true;
        }
    }
    seen.get(first_word + 1..)
        .is_some_and(|tail| tail.iter().any(|&w| w != 0))
}

/// The symbols of the key column `at` that any driver saw.
fn merge_seen(sources: &[Source], at: usize, allocator: &QdbAllocator) -> KernelResult<AcVec<u64>> {
    let mut seen = AcVec::new_in(allocator.clone());
    for own in sources.iter().filter_map(|source| source.seen.get(at)) {
        if seen.len() < own.len() {
            seen.resize(own.len(), 0)?;
        }
        for (word, &own) in seen.iter_mut().zip(own.iter()) {
            *word |= own;
        }
    }
    Ok(seen)
}

#[cfg(test)]
mod scaling_tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::expr::tests::layouts::utf16;
    use crate::kernel::fixtures::Dictionary;
    use crate::kernel::held::shared;
    use crate::kernel::join::spec::{JoinKind, KeyColumn, SpecParts};
    use crate::kernel::runtime_filter::{ProbeScratch, RuntimeFilterKeySpec, RuntimeFilterSpec};
    use std::sync::atomic::AtomicUsize;
    use std::thread;

    fn run_build(
        build: &Build,
        spec: &Arc<JoinSpec, QdbAllocator>,
        descs: &[ColumnDesc],
        total_rows: usize,
        symbols: &[u64],
        drivers: usize,
        alloc: &QdbAllocator,
    ) {
        let chunk = total_rows.div_ceil(drivers);
        let part = build.partitioning();
        let lasting = vec![1u8; descs.len()];
        thread::scope(|s| {
            let lasting = &lasting;
            for t in 0..drivers {
                let start = t * chunk;
                let end = (start + chunk).min(total_rows);
                let spec = Arc::clone(spec);
                let alloc = alloc.clone();
                s.spawn(move || {
                    let mut d = BuildDriver::new(spec, &alloc).unwrap();
                    let mut off = start;
                    while off < end {
                        let take = (end - off).min(2048);
                        let mut local: Vec<ColumnDesc> = descs.to_vec();
                        for col in &mut local {
                            col.identity_start = off as i32;
                        }
                        unsafe { d.push(part, &local, take, lasting).unwrap() };
                        off += take;
                    }
                    build.finish(&mut d).unwrap();
                });
            }
        });
        loop {
            let tasks = unsafe { build.next_round(symbols, drivers).unwrap() };
            if tasks == 0 {
                break;
            }
            let next = AtomicUsize::new(0);
            thread::scope(|s| {
                for _ in 0..drivers {
                    let next = &next;
                    let spec = Arc::clone(spec);
                    let alloc = alloc.clone();
                    s.spawn(move || {
                        let mut d = BuildDriver::new(spec, &alloc).unwrap();
                        loop {
                            let task = next.fetch_add(1, Ordering::Relaxed);
                            if task >= tasks {
                                break;
                            }
                            build.merge(&mut d, task).unwrap();
                        }
                    });
                }
            });
        }
    }

    #[test]
    fn parallel_symbol_rf_build_matches_single_driver_oracle() {
        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            // 6,000 symbols (> PARALLEL_SYMBOL_RF_MIN_SEEN = 4,096) with embedded NULLs.
            let n_syms = 6_000usize;
            let texts: Vec<Vec<u8>> = (0..n_syms).map(|i| utf16(&format!("sym_{i:05}"))).collect();
            let dict = Dictionary::new(texts, 8101);
            let mut build_keys: Vec<i32> = (0..n_syms as i32).collect();
            build_keys.push(i32::MIN);
            let sym_desc = ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::SYMBOL.code(),
                data: build_keys.as_ptr() as u64,
                data_size: std::mem::size_of_val(build_keys.as_slice()) as u64,
                symbols: dict.address(),
                identity_start: 0,
                identity_step: 1,
                ..ColumnDesc::default()
            };
            let key_col = [KeyColumn {
                ty: SqlType::SYMBOL,
                build: 0,
                probe: 0,
                is_null_equal: false,
            }];
            let spec = shared(
                JoinSpec::new(
                    SpecParts {
                        kind: JoinKind::INNER,
                        keys: &key_col,
                        stored: &[],
                        output: &[],
                        deferred: None,
                        residual: None,
                        extension: Extension::ByKeys,
                        is_counting: false,
                        extremes: None,
                    },
                    &alloc,
                )
                .unwrap(),
                &alloc,
            )
            .unwrap();
            let mut results = Vec::new();
            for drivers in [1usize, 4, 8] {
                let build =
                    Build::new(Arc::clone(&spec), build_keys.len() as u64, 0, &alloc).unwrap();
                let rf_spec = RuntimeFilterSpec::new(
                    &[RuntimeFilterKeySpec { ty: SqlType::SYMBOL, is_null_equal: false }],
                    &alloc,
                )
                .unwrap();
                let rf = shared(RuntimeFilter::new(rf_spec, &alloc), &alloc).unwrap();
                build.attach_runtime_filter(Arc::clone(&rf), &[0]).unwrap();
                run_build(
                    &build,
                    &spec,
                    &[sym_desc],
                    build_keys.len(),
                    &[dict.address()],
                    drivers,
                    &alloc,
                );
                assert_eq!(rf.state(), FilterState::Ready);
                let data = unsafe { rf.published_data() };
                // Probe every symbol + NULL on a different dictionary so Bloom + MinMax are verified.
                let probe_texts: Vec<Vec<u8>> = (0..n_syms + 256)
                    .map(|i| utf16(&format!("sym_{i:05}")))
                    .collect();
                let pdict = Dictionary::new(probe_texts, 8102);
                let pkeys: Vec<i32> = (0..(n_syms + 256) as i32).collect();
                let mut scratch = ProbeScratch::new(&alloc);
                let mut out = vec![0u32; 2048];
                let mut hits = 0usize;
                for off in (0..pkeys.len()).step_by(2048) {
                    let take = (pkeys.len() - off).min(2048);
                    let pd = ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::SYMBOL.code(),
                        data: pkeys.as_ptr() as u64,
                        data_size: std::mem::size_of_val(pkeys.as_slice()) as u64,
                        symbols: pdict.address(),
                        identity_start: off as i32,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    };
                    hits += unsafe {
                        rf.probe_batch(&[pd], &[0], take, None, &mut out, &mut scratch)
                            .unwrap()
                    };
                }
                assert!(hits >= n_syms, "Bloom must have zero false negatives");
                results.push((data.distinct_keys, data.has_null, hits));
            }
            assert_eq!(results[0], results[1]);
            assert_eq!(results[0], results[2]);
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn keyset_local_mark_and_simd_merge_exact_across_drivers_and_repeats() {
        // Exercises P1-115 `Task::MarkLocal` + `Step::MergeMark` across 1T, 4T, 8T for:
        // 1. Unique keys (no cross-worker duplicates)
        // 2. Intra-worker and cross-worker duplicate keys (INNER join `RowUse::Repeated` detection)
        // 3. Tight memory limit fallback to shared atomic `Task::Mark`
        for (label, limit_bytes) in [("unlimited", None), ("tight_limit", Some(4 << 20))] {
            let tas = TestAllocatorState::new();
            if let Some(lim) = limit_bytes {
                tas.set_mem_rss_limit(lim);
            }
            {
                let alloc = tas.allocator();
                let n_rows = 40_000usize;
                let unique_keys: Vec<i32> = (0..n_rows as i32)
                    .map(|i| (i.wrapping_mul(7919)) % 80_000)
                    .collect();
                let mut dup_keys = unique_keys.clone();
                // Cross-worker duplicate (first and last chunk share key 42).
                dup_keys[10] = 42;
                dup_keys[n_rows - 10] = 42;

                let int_key = [KeyColumn {
                    ty: SqlType::INT,
                    build: 0,
                    probe: 0,
                    is_null_equal: false,
                }];
                for (kind, keys) in [
                    (JoinKind::Semi, &unique_keys),
                    (JoinKind::Semi, &dup_keys),
                    (JoinKind::INNER, &unique_keys),
                    (JoinKind::INNER, &dup_keys),
                ] {
                    let spec = shared(
                        JoinSpec::new(
                            SpecParts {
                                kind,
                                keys: &int_key,
                                stored: &[],
                                output: &[],
                                deferred: None,
                                residual: None,
                                extension: Extension::ByKeys,
                                is_counting: false,
                                extremes: None,
                            },
                            &alloc,
                        )
                        .unwrap(),
                        &alloc,
                    )
                    .unwrap();
                    let desc = ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::INT.code(),
                        data: keys.as_ptr() as u64,
                        data_size: std::mem::size_of_val(keys.as_slice()) as u64,
                        identity_start: 0,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    };
                    let mut summaries = Vec::new();
                    for drivers in [1usize, 4, 8] {
                        let build =
                            Build::new(Arc::clone(&spec), n_rows as u64, 0, &alloc).unwrap();
                        run_build(&build, &spec, &[desc], n_rows, &[], drivers, &alloc);
                        let table = build.table().unwrap();
                        let index_kind = match &table.index {
                            Index::Set(s) => (0u8, s.word_count()),
                            Index::Ordered(_) => (1u8, 0),
                            Index::Hashed(_) => (2u8, 0),
                        };
                        summaries.push((index_kind, table.rows));
                    }
                    assert_eq!(
                        summaries[0], summaries[1],
                        "1T vs 4T mismatch ({label}, {kind:?})"
                    );
                    assert_eq!(
                        summaries[0], summaries[2],
                        "1T vs 8T mismatch ({label}, {kind:?})"
                    );
                }
            }
            assert_eq!(tas.rss_mem_used(), 0, "memory leak in {label}");
        }
    }
}
