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

//! One execution of a window operator, from the end of its input on.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::tag;
use crate::kernel::lists::copied;
use crate::kernel::partition::Partitioning;
use crate::kernel::progress::Progress;
use crate::kernel::rounds::{Next, Round, Rounds};
use crate::kernel::row_store::{FailedCells, RowBatch, RowRun};
use crate::kernel::simd::Tier;
use crate::kernel::sort::keys::RankNeed;
use crate::kernel::window::marks::Marks;
use crate::kernel::window::memory::Shared;
use crate::kernel::window::operator::batches::{Batches, Placed};
use crate::kernel::window::operator::collect::{Collected, WindowDriver};
use crate::kernel::window::operator::columns::Table;
use crate::kernel::window::operator::counted::{Counted, CountedPlan, CountedUnify, UnifyOutcome};
use crate::kernel::window::operator::group::{small_rows, Context, Group, OrderPlan, WindowWorker};
use crate::kernel::window::operator::order::{
    scan_occurring_chunk, PendingRank, Sorting, Sources, Storage, SymbolRanker, PARALLEL_RANK_MIN,
};
use crate::kernel::window::operator::reorder::FastSuffix;
use crate::kernel::window::operator::spec::WindowSpec;
use alloc_checked::claim::Claim;
use std::cmp::Reverse;
use std::ops::Range;
use std::ptr::null;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::atomic::{AtomicU64, AtomicUsize};
use std::sync::{Arc, PoisonError, RwLock};

/// The bytes of rows from which on they lie apart in memory larger than the caches.
const FAR_BYTES: usize = 1 << 21;

/// What the rounds go through between the rows of the drivers and the results.
#[allow(clippy::large_enum_variant)] // an execution has one
enum Merge {
    Spread(Spreading),
    Evaluate(Evaluation),
}

/// The rows of all drivers. Those with few left them in one buffer, and a task for each moves
/// them into the buffers of their partitions.
struct Spreading {
    partitioning: Partitioning,
    /// Whether the rows of each group are in the order of the input, or merge into it.
    is_rising: bool,
    /// Counted-mode grouping plan when all drivers stayed within `MAX_COUNTED_KEYS`, else `Spill`.
    counted_plan: Option<CountedPlan>,
    /// Active multi-round parallel counted key unification state, if any.
    unify: Option<CountedUnify>,
    /// Whether the current `unify` round has already been dispatched and completed.
    unify_ran: bool,
    collected: AcVec<Collected>,
    /// The rows of such drivers, with their number.
    round: Round<(usize, Collected), (usize, Collected)>,
}

impl Spreading {
    /// # Safety
    /// Lasting key texts referenced by `collected` remain readable while planning counted merge.
    unsafe fn new(
        spec: &WindowSpec,
        partitioning: Partitioning,
        mut collected: AcVec<Collected>,
    ) -> KernelResult<Self> {
        // Order finished drivers deterministically by their earliest input batch token so
        // non-associative merges (such as floating-point `sum(x) OVER (PARTITION BY k)` in
        // `is_total` mode) never depend on OS thread finish order.
        collected.sort_unstable_by_key(|own| {
            own.batches
                .iter()
                .map(|b| b.first_token)
                .min()
                .unwrap_or(u64::MAX)
        });
        let allocator = collected.allocator().clone();
        let workers = collected.len().max(1);
        let tier = Tier::detect();
        // SAFETY: forwarded to the caller.
        let outcome =
            unsafe { Counted::begin_unify(spec, &mut collected, workers, tier, &allocator) }?;
        let (counted_plan, unify) = match outcome {
            UnifyOutcome::Ready(CountedPlan::Spill) => (None, None),
            UnifyOutcome::Ready(plan) => (Some(plan), None),
            UnifyOutcome::Running(unify) => (None, Some(unify)),
        };
        let partitioning = partitioning.for_rows(collected.iter().map(Collected::stored).sum());
        Ok(Self {
            partitioning,
            is_rising: collected.iter().all(|own| own.is_rising(partitioning)),
            counted_plan,
            unify,
            unify_ran: false,
            round: Round::new(&allocator),
            collected,
        })
    }

    /// Ends a round, and returns the tasks of the next one, or 0 once all rows are spread.
    fn advance(&mut self, spec: &WindowSpec) -> KernelResult<usize> {
        if let Some(unify) = self.unify.take() {
            if !self.unify_ran {
                let tasks = unify.tasks();
                self.unify = Some(unify);
                self.unify_ran = true;
                return Ok(tasks);
            }
            let allocator = self.collected.allocator().clone();
            let workers = self.collected.len().max(1);
            match unify.advance(&mut self.collected, workers, &allocator)? {
                UnifyOutcome::Running(next) => {
                    let tasks = next.tasks();
                    self.unify = Some(next);
                    self.unify_ran = true;
                    return Ok(tasks);
                }
                UnifyOutcome::Ready(CountedPlan::Spill) => {
                    self.unify_ran = false;
                    self.counted_plan = None;
                }
                UnifyOutcome::Ready(plan) => {
                    self.unify_ran = false;
                    self.counted_plan = Some(plan);
                    return Ok(0);
                }
            }
        }
        if self.counted_plan.is_some() {
            return Ok(0);
        }
        let Self { partitioning, is_rising, collected, round, .. } = self;
        let allocator = &collected.allocator().clone();
        round.end(|(driver, own)| {
            collected[driver] = own;
            Ok(())
        })?;
        for (driver, own) in collected.iter_mut().enumerate() {
            if own.is_counted || own.is_in_one_buffer(*partitioning) {
                let rows = std::mem::replace(own, Collected::new(spec, allocator)?);
                round.push((driver, rows))?;
            }
        }
        let tasks = round.tasks();
        if tasks == 0 {
            *is_rising = collected.iter().all(|own| own.is_rising(*partitioning));
        }
        Ok(tasks)
    }

    /// # Safety
    /// Lasting key texts referenced by `collected` remain readable while running unification.
    unsafe fn run(&self, spec: &WindowSpec, tier: Tier, at: usize) -> KernelResult<()> {
        if let Some(unify) = &self.unify {
            // SAFETY: forwarded to the caller.
            return unsafe { unify.run(spec, &self.collected, tier, at) };
        }
        self.round.run(at, |(driver, mut own)| {
            if own.is_counted {
                own.spill_to_store(spec, self.partitioning, tier)?;
            }
            if own.is_in_one_buffer(self.partitioning) {
                own.split(spec, self.partitioning, tier)?;
            }
            Ok((driver, own))
        })
    }
}

/// What the next calls of an evaluation do.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Phase {
    Begin,
    /// Build per-chunk partition histograms in counted mode.
    CountHist,
    /// Compute per-slice local SIMD prefix sums over counted histograms in parallel.
    CountPrefix,
    /// Scatter read arguments into dense columnar storage and build `places` in counted mode.
    CountScatter,
    /// Copy the values that the calls read together.
    Copy,
    /// Rank SYMBOL ORDER BY columns in parallel across workers and orders.
    Rank,
    Groups,
}

/// A call of a round of the groups: one of the round of a large group, `LINK` to link a large
/// group's numbering in parallel, or `ALL` rounds of a small one.
#[derive(Copy, Clone)]
struct Unit {
    group: usize,
    at: usize,
    /// The rows of a small group (or linking group), else 0.
    rows: usize,
}

const ALL: usize = usize::MAX;
const LINK: usize = usize::MAX - 1;

impl Claim for Unit {}

/// Minimum input rows before parallelizing sparse `RankNeed::Occurring` symbol bitset scans.
const PARALLEL_SCAN_MIN_ROWS: usize = if cfg!(test) { 256 } else { 16_384 };

/// Parallel symbol-ranking round state for one or more SYMBOL ORDER BY columns.
struct RankPlan {
    jobs: AcVec<RankJob>,
    /// Flattened `(job_index, call_index)` pairs dispatched in the current `Phase::Rank` round.
    units: AcVec<(usize, usize)>,
}

struct RankJob {
    plan_index: usize,
    key_index: usize,
    field: usize,
    symbols: Symbols,
    state: RankJobState,
}

enum RankJobState {
    /// Scanning occurring symbol keys into an atomic bitset across `chunks` parallel slices.
    Scan {
        bits: AcVec<AtomicU64>,
        chunks: usize,
    },
    /// Running multi-driver `SymbolRanker` rounds (`Push` and `Sort`).
    Sort(SymbolRanker),
    /// Finished and ranks installed on the target `OrderPlan`.
    Done,
}

/// The rows of all drivers with their results, once the last round ended.
struct Evaluation {
    tier: Tier,
    workers: usize,
    /// The rows of the row stores, or all without one.
    rows: usize,
    /// The rows of a small group at most.
    small_rows: usize,
    /// By field: the address of its dictionary, or 0.
    symbols: AcVec<u64>,
    /// By kept column, likewise.
    kept_symbols: AcVec<u64>,
    batches: Batches,
    /// What the calls read and write, without a PARTITION BY or in counted mode.
    table: Option<Table>,
    /// Active counting-sort state during `CountHist` and `CountScatter`, dropped right after.
    counted: Option<Counted>,
    /// By global input row index: sorted destination position in `table` for counted mode.
    places: RwLock<Option<Shared<u32>>>,
    /// Immutable flag set once `places` is populated so `free_parts()` stays constant during teardown.
    has_places: bool,
    is_rising: bool,
    /// By order, once the values are in place: how each order is obtained.
    plans: AcVec<OrderPlan>,
    /// Active parallel symbol-ranking state during `Phase::Rank`.
    rank_plan: Option<RankPlan>,
    groups: AcVec<RwLock<Group>>,
    units: AcVec<Unit>,
    phase: Phase,
    /// The arguments that failed, see [`Rows::failed`](crate::kernel::window::Rows::failed).
    failed_arguments: FailedCells,
    /// The results that failed.
    failed: FailedCells,
}

impl Evaluation {
    /// # Safety
    /// As for [`WindowExecution::next_round`].
    unsafe fn new(spec: &WindowSpec, spread: Spreading, symbols: &[u64]) -> KernelResult<Self> {
        let Spreading {
            partitioning,
            is_rising,
            counted_plan,
            mut collected,
            ..
        } = spread;
        let allocator = &collected.allocator().clone();
        let workers = collected.len().max(1);
        let rows = collected.iter().map(Collected::stored).sum();
        let mut groups = AcVec::new_in(allocator.clone());
        let mut counted = None;
        let batches;
        let table;
        match counted_plan {
            Some(CountedPlan::Empty) => {
                let mut sources = Sources::new(1, allocator);
                sources.add_run(RowRun { start: null(), rows: 0 })?;
                groups.push(RwLock::new(Group::new(
                    sources,
                    AcVec::new_in(allocator.clone()),
                    allocator,
                )))?;
                batches = Batches::new(collected)?;
                table = Some(Table::new(spec, &batches)?);
            }
            Some(CountedPlan::SinglePartition) => {
                let mut sources = Sources::new(1, allocator);
                sources.add_run(RowRun { start: null(), rows })?;
                let partitions = Marks::of(rows, std::iter::once(0), allocator)?;
                groups.push(RwLock::new(Group::with_partitions(
                    sources, partitions, allocator,
                )))?;
                batches = Batches::new(collected)?;
                table = Some(Table::new(spec, &batches)?);
            }
            Some(CountedPlan::Sort(own_counted)) => {
                batches = Batches::new(collected)?;
                table = Some(Table::new_counted(spec, &batches)?);
                counted = Some(own_counted);
            }
            Some(CountedPlan::Spill) | None => {
                if spec.keys.is_none() {
                    // the rows are their numbers
                    let mut sources = Sources::new(1, allocator);
                    sources.add_run(RowRun { start: null(), rows })?;
                    let buffers = AcVec::new_in(allocator.clone());
                    groups.push(RwLock::new(Group::new(sources, buffers, allocator)))?;
                } else {
                    groups = groups_of(spec, partitioning, &mut collected)?;
                }
                batches = Batches::new(collected)?;
                let is_in_columns = spec.keys.is_none();
                let new_table = || Table::new(spec, &batches);
                table = is_in_columns.then(new_table).transpose()?;
            }
        }
        let is_in_columns = table.is_some();

        let mut by_field = AcVec::new_in(allocator.clone());
        by_field.resize(spec.layout.fields().len(), 0)?;
        for (kept, &address) in spec.kept.iter().zip(symbols) {
            if let Some(field) = kept.field {
                by_field[field] = address;
            }
        }
        for (call, column) in spec.symbol_calls() {
            by_field[spec.field_of_result(call)] = by_field[spec.field_of_kept(column)?];
        }
        Ok(Self {
            tier: Tier::detect(),
            workers,
            rows,
            small_rows: small_rows(rows, workers, groups.len()),
            symbols: by_field,
            kept_symbols: copied(symbols, allocator)?,
            batches,
            table,
            counted,
            places: RwLock::new(None),
            has_places: false,
            // no total depends on the order
            is_rising: is_rising || is_in_columns || spec.is_total,
            plans: AcVec::new_in(allocator.clone()),
            rank_plan: None,
            groups,
            units: AcVec::new_in(allocator.clone()),
            phase: Phase::Begin,
            failed_arguments: FailedCells::new(allocator),
            failed: FailedCells::new(allocator),
        })
    }

    fn storage(&self) -> Storage<'_> {
        self.table.as_ref().map_or(Storage::Rows, Storage::Columns)
    }

    /// Ends a round, and returns the calls of the next one, or 0 after the last round.
    ///
    /// # Safety
    /// The dictionaries and the texts are readable.
    unsafe fn advance(&mut self, spec: &WindowSpec) -> KernelResult<usize> {
        if self.phase == Phase::Begin {
            if let Some(counted) = &self.counted {
                self.phase = Phase::CountHist;
                return Ok(counted.chunks());
            }
            self.phase = Phase::Copy;
            let copies = self.table.as_ref().map_or(0, Table::copies);
            if copies > 0 {
                return Ok(copies);
            }
        }
        if self.phase == Phase::CountHist {
            let allocator = self.symbols.allocator().clone();
            let counted = self
                .counted
                .as_mut()
                .ok_or_else(|| KernelError::invalid("missing counted state"))?;
            if counted.prefix_slices() > 1 {
                self.phase = Phase::CountPrefix;
                return Ok(counted.prefix_slices());
            }
            // SAFETY: all `CountHist` tasks finished before `advance`.
            let partitions = unsafe { counted.prefix_sum(self.tier, &allocator) }?;
            let mut sources = Sources::new(1, &allocator);
            sources.add_run(RowRun { start: null(), rows: self.rows })?;
            self.groups.push(RwLock::new(Group::with_partitions(
                sources, partitions, &allocator,
            )))?;
            self.phase = Phase::CountScatter;
            return Ok(counted.chunks());
        }
        if self.phase == Phase::CountPrefix {
            let allocator = self.symbols.allocator().clone();
            let counted = self
                .counted
                .as_mut()
                .ok_or_else(|| KernelError::invalid("missing counted state"))?;
            counted.finish_prefix(&allocator)?;
            self.phase = Phase::CountScatter;
            return Ok(counted.chunks());
        }
        if self.phase == Phase::CountScatter {
            let allocator = self.symbols.allocator().clone();
            let counted = self
                .counted
                .take()
                .ok_or_else(|| KernelError::invalid("missing counted state"))?;
            let (partitions, places) = counted.finish_scatter();
            if let Some(partitions) = partitions {
                let mut sources = Sources::new(1, &allocator);
                sources.add_run(RowRun { start: null(), rows: self.rows })?;
                self.groups.push(RwLock::new(Group::with_partitions(
                    sources, partitions, &allocator,
                )))?;
            }
            *self.places.write().unwrap_or_else(PoisonError::into_inner) = Some(places);
            self.has_places = true;
        }
        let is_first = match self.phase {
            Phase::Groups => false,
            Phase::Rank => {
                // SAFETY: forwarded to the caller.
                let calls = unsafe { self.advance_ranks() }?;
                if calls > 0 {
                    return Ok(calls);
                }
                self.phase = Phase::Groups;
                true
            }
            _ => {
                self.find_failed(spec)?;
                // SAFETY: forwarded to the caller.
                let rank_calls = unsafe { self.plan_sorts(spec) }?;
                if rank_calls > 0 {
                    self.phase = Phase::Rank;
                    return Ok(rank_calls);
                }
                self.phase = Phase::Groups;
                true
            }
        };
        // SAFETY: forwarded to the caller.
        unsafe { self.begin_groups(spec, is_first) }?;
        if self.units.is_empty() {
            for group in self.groups.iter_mut() {
                let group = group.get_mut().unwrap_or_else(PoisonError::into_inner);
                // a partition whose total fails has a cell for each row
                let none = FailedCells::new(self.failed.allocator());
                self.failed
                    .append(&std::mem::replace(&mut group.failed, none))?;
            }
            let allocator = self.failed.allocator().clone();
            self.plans = AcVec::new_in(allocator.clone());
            self.units = AcVec::new_in(allocator);
            self.failed.sort();
        }
        Ok(self.units.len())
    }

    /// Finds the cells that failed, which the drivers kept, where the calls read them.
    fn find_failed(&mut self, spec: &WindowSpec) -> KernelResult<()> {
        let storage = self.table.as_ref().map_or(Storage::Rows, Storage::Columns);
        // SAFETY: `Phase::CountScatter` populated `places` before `find_failed` runs.
        let places = self
            .places
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|p| unsafe { p.read() });
        for placed in self.batches.iter() {
            for (row, cell) in self.batches.failed(placed) {
                let Some(field) = spec
                    .kept
                    .get(cell.field as usize)
                    .and_then(|kept| kept.field)
                else {
                    continue;
                };
                let target_row = places.map_or(row, |places| places[row] as usize);
                let cells = storage.cells(spec, field)?;
                self.failed_arguments
                    .push(cells.failed(target_row, cell.error))?;
            }
        }
        self.failed_arguments.sort();
        Ok(())
    }

    /// Plans sort strategies for every order and either ranks small symbol dictionaries inline or
    /// sets up [`RankPlan`] for parallel `Phase::Rank` rounds. Returns the number of parallel
    /// ranking tasks (`0` if all ranks are complete).
    ///
    /// # Safety
    /// As for [`Evaluation::advance`].
    unsafe fn plan_sorts(&mut self, spec: &WindowSpec) -> KernelResult<usize> {
        let finds_partitions = !spec.sorted_keys.is_empty();
        let allocator = self.symbols.allocator().clone();
        // Build host plans first so guest orders can look up their host's peer slot.
        let mut built: AcVec<Option<OrderPlan>> =
            AcVec::with_capacity_in(spec.orders.len(), allocator.clone())?;
        for _ in 0..spec.orders.len() {
            built.push(None)?;
        }
        for (order_index, own) in spec.orders.iter().enumerate() {
            if own.shared_with.is_some() {
                continue;
            }
            if !spec.order_runs.contains(&order_index) {
                built[order_index] = Some(OrderPlan::Identity);
                continue;
            }
            let is_exact_keys = !own.keys.iter().any(|key| {
                spec.field_of_kept(key.column as usize)
                    .and_then(|f| spec.layout.field(f))
                    .is_ok_and(|f| matches!(f.ty.tag(), tag::DOUBLE | tag::FLOAT))
            });
            let plan = if !finds_partitions
                && self.is_rising
                && own.is_delivered_reverse()
                && own.delivered_count() == own.keys.len()
            {
                // T213(a): full reverse delivered without sorting.
                OrderPlan::Reverse { is_exact: is_exact_keys }
            } else if !finds_partitions
                && self.is_rising
                && own.delivered_count() > 0
                && own.delivered_count() < own.keys.len()
            {
                // T213(b): prefix delivered -- sort only equal-prefix runs on suffix keys.
                let prefix_len = own.delivered_count();
                let fast_suffix = FastSuffix::try_new(spec, &own.keys[prefix_len..])?;
                // SAFETY: forwarded to the caller.
                let suffix = unsafe {
                    Sorting::for_suffix(spec, order_index, prefix_len, &self.symbols, &allocator)
                }?;
                OrderPlan::Prefix {
                    prefix_len,
                    is_reverse: own.is_delivered_reverse(),
                    is_exact: is_exact_keys,
                    fast_suffix,
                    suffix,
                }
            } else {
                // SAFETY: forwarded to the caller.
                let sorting = unsafe {
                    Sorting::by_order(spec, order_index, self.is_rising, &self.symbols, &allocator)
                }?;
                match sorting {
                    Some(sorting) => OrderPlan::Sort(sorting),
                    None => OrderPlan::Identity,
                }
            };
            built[order_index] = Some(plan);
        }
        for (order_index, own) in spec.orders.iter().enumerate() {
            if let Some(host) = own.shared_with {
                let peer_slot = match built[host].as_ref() {
                    Some(OrderPlan::Sort(sorting)) => sorting.peer_slot(order_index),
                    _ => None,
                };
                built[order_index] = Some(OrderPlan::Shared { peer_slot });
            }
        }
        for plan in built.iter_mut() {
            let plan = plan
                .take()
                .ok_or_else(|| KernelError::invalid("missing order plan"))?;
            self.plans.push(plan)?;
        }

        // Collect all symbol columns needing ranks across all planned sorts.
        let mut pending: AcVec<(usize, PendingRank)> = AcVec::new_in(allocator.clone());
        let mut tmp: AcVec<PendingRank> = AcVec::new_in(allocator.clone());
        let batch_rows = self.batches.rows();
        for (plan_index, plan) in self.plans.iter().enumerate() {
            let sorting = match plan {
                OrderPlan::Sort(sorting) | OrderPlan::Prefix { suffix: sorting, .. } => sorting,
                _ => continue,
            };
            tmp.clear();
            sorting.pending_ranks(batch_rows, &mut tmp)?;
            for &entry in tmp.iter() {
                pending.push((plan_index, entry))?;
            }
        }
        if pending.is_empty() {
            return Ok(0);
        }
        let use_parallel = self.workers > 1
            && (pending.len() >= 2
                || pending.iter().any(|(_, p)| match p.need {
                    RankNeed::All => p.symbols.count() as usize >= PARALLEL_RANK_MIN,
                    RankNeed::Occurring => {
                        batch_rows >= PARALLEL_SCAN_MIN_ROWS
                            || (p.symbols.count() as usize >= PARALLEL_RANK_MIN
                                && batch_rows >= PARALLEL_RANK_MIN)
                    }
                    RankNeed::Nothing => false,
                }));
        if !use_parallel {
            // Single worker or single tiny dictionary: rank synchronously with zero extra round.
            let mut plans = std::mem::replace(&mut self.plans, AcVec::new_in(allocator.clone()));
            let storage = self.storage();
            let res: KernelResult<()> = (|| {
                for plan in plans.iter_mut() {
                    match plan {
                        OrderPlan::Sort(sorting) | OrderPlan::Prefix { suffix: sorting, .. } => {
                            // SAFETY: forwarded to the caller.
                            unsafe { sorting.rank(spec, storage, &self.batches) }?;
                        }
                        _ => {}
                    }
                }
                Ok(())
            })();
            self.plans = plans;
            res?;
            return Ok(0);
        }

        let mut jobs = AcVec::with_capacity_in(pending.len(), allocator.clone())?;
        let mut units = AcVec::new_in(allocator.clone());
        for (job_idx, &(plan_index, p)) in pending.iter().enumerate() {
            let sym_count = p.symbols.count() as usize;
            let state = match p.need {
                RankNeed::Occurring => {
                    let words = sym_count.div_ceil(64);
                    let mut bits = AcVec::new_in(allocator.clone());
                    bits.resize_with(words, || AtomicU64::new(0))?;
                    let chunks = if batch_rows == 0 || sym_count == 0 {
                        0
                    } else if batch_rows >= PARALLEL_SCAN_MIN_ROWS {
                        self.workers.min(batch_rows.div_ceil(4_096)).max(1)
                    } else {
                        1
                    };
                    if chunks == 0 {
                        let ranker = SymbolRanker::for_distinct(
                            p.symbols,
                            AcVec::new_in(allocator.clone()),
                            1,
                            &allocator,
                        )?;
                        RankJobState::Sort(ranker)
                    } else {
                        for c in 0..chunks {
                            units.push((job_idx, c))?;
                        }
                        RankJobState::Scan { bits, chunks }
                    }
                }
                RankNeed::All => {
                    let ranker = SymbolRanker::for_all(p.symbols, self.workers, &allocator)?;
                    for c in 0..ranker.initial_calls() {
                        units.push((job_idx, c))?;
                    }
                    RankJobState::Sort(ranker)
                }
                RankNeed::Nothing => RankJobState::Done,
            };
            jobs.push(RankJob {
                plan_index,
                key_index: p.key_index,
                field: p.field,
                symbols: p.symbols,
                state,
            })?;
        }
        let call_count = units.len();
        self.rank_plan = Some(RankPlan { jobs, units });
        if call_count == 0 {
            // SAFETY: forwarded to the caller.
            return unsafe { self.advance_ranks() };
        }
        Ok(call_count)
    }

    /// Runs one parallel task `at` of `Phase::Rank`.
    ///
    /// # Safety
    /// Dictionaries and input batches remain readable; no other thread runs task `at`.
    unsafe fn run_rank(&self, spec: &WindowSpec, at: usize) -> KernelResult<()> {
        let rank_plan = self
            .rank_plan
            .as_ref()
            .ok_or_else(|| KernelError::invalid("missing rank plan"))?;
        let &(job_idx, call) = rank_plan
            .units
            .get(at)
            .ok_or_else(|| KernelError::invalid("rank task out of bounds"))?;
        let job = &rank_plan.jobs[job_idx];
        match &job.state {
            RankJobState::Scan { bits, chunks } => {
                let rows = self.batches.rows();
                let lo = ((call as u128 * rows as u128) / *chunks as u128) as usize;
                let hi = (((call + 1) as u128 * rows as u128) / *chunks as u128) as usize;
                // SAFETY: forwarded to the caller.
                unsafe {
                    scan_occurring_chunk(
                        spec,
                        self.storage(),
                        &self.batches,
                        job.field,
                        lo..hi,
                        (bits, job.symbols.count() as usize),
                        self.symbols.allocator(),
                    )
                }
            }
            RankJobState::Sort(ranker) => {
                // SAFETY: forwarded to the caller.
                unsafe { ranker.run(call, self.tier) }
            }
            RankJobState::Done => Ok(()),
        }
    }

    /// Advances all active `Phase::Rank` jobs, installing completed ranks onto their `OrderPlan`s
    /// and returning the task count for the next round (`0` once all ranks are installed).
    ///
    /// # Safety
    /// All tasks of the previous `Phase::Rank` round have finished; dictionaries remain readable.
    unsafe fn advance_ranks(&mut self) -> KernelResult<usize> {
        let allocator = self.symbols.allocator().clone();
        let Some(mut rank_plan) = self.rank_plan.take() else {
            return Ok(0);
        };
        rank_plan.units.clear();
        let res: KernelResult<()> = (|| {
            for (job_idx, job) in rank_plan.jobs.iter_mut().enumerate() {
                let state = std::mem::replace(&mut job.state, RankJobState::Done);
                match state {
                    RankJobState::Scan { bits, .. } => {
                        let mut distinct = AcVec::new_in(allocator.clone());
                        for (w, word) in bits.iter().enumerate() {
                            let mut m = word.load(Relaxed);
                            let base = w << 6;
                            while m != 0 {
                                let bit = m.trailing_zeros() as usize;
                                distinct.push((base + bit) as i32)?;
                                m &= m - 1;
                            }
                        }
                        let ranker = SymbolRanker::for_distinct(
                            job.symbols,
                            distinct,
                            self.workers,
                            &allocator,
                        )?;
                        let calls = ranker.initial_calls();
                        if calls == 0 {
                            // SAFETY: forwarded to the caller.
                            let ranks = unsafe { ranker.finish() }?;
                            self.install_ranks(job.plan_index, job.key_index, ranks)?;
                        } else {
                            for c in 0..calls {
                                rank_plan.units.push((job_idx, c))?;
                            }
                            job.state = RankJobState::Sort(ranker);
                        }
                    }
                    RankJobState::Sort(mut ranker) => {
                        let calls = ranker.advance()?;
                        if calls > 0 {
                            for c in 0..calls {
                                rank_plan.units.push((job_idx, c))?;
                            }
                            job.state = RankJobState::Sort(ranker);
                        } else {
                            // SAFETY: forwarded to the caller.
                            let ranks = unsafe { ranker.finish() }?;
                            self.install_ranks(job.plan_index, job.key_index, ranks)?;
                        }
                    }
                    RankJobState::Done => {}
                }
            }
            Ok(())
        })();
        res?;
        let next = rank_plan.units.len();
        if next > 0 {
            self.rank_plan = Some(rank_plan);
        }
        Ok(next)
    }

    fn install_ranks(
        &mut self,
        plan_index: usize,
        key_index: usize,
        ranks: AcVec<u32>,
    ) -> KernelResult<()> {
        match self.plans.get_mut(plan_index) {
            Some(OrderPlan::Sort(sorting) | OrderPlan::Prefix { suffix: sorting, .. }) => {
                sorting.set_ranks(key_index, ranks)
            }
            _ => Err(KernelError::invalid(
                "missing sorting plan for symbol ranks",
            )),
        }
    }

    /// Plans a round of the groups. The first one has all rounds of the small groups.
    ///
    /// # Safety
    /// As for [`Evaluation::advance`].
    unsafe fn begin_groups(&mut self, spec: &WindowSpec, is_first: bool) -> KernelResult<()> {
        self.units.clear();
        let mut groups = std::mem::replace(
            &mut self.groups,
            AcVec::new_in(self.units.allocator().clone()),
        );
        let linking_groups = if self.workers > 1 {
            groups
                .iter_mut()
                .map(|own| own.get_mut().unwrap_or_else(PoisonError::into_inner))
                .filter(|own| own.len() > self.small_rows && own.needs_link())
                .count()
        } else {
            0
        };
        let parallel_link = linking_groups >= 2;
        for (group, own) in groups.iter_mut().enumerate() {
            let own = own.get_mut().unwrap_or_else(PoisonError::into_inner);
            if own.len() <= self.small_rows {
                if is_first && own.len() > 0 {
                    self.units.push(Unit { group, at: ALL, rows: own.len() })?;
                }
                continue;
            }
            if parallel_link && own.needs_link() {
                self.units.push(Unit { group, at: LINK, rows: own.len() })?;
                continue;
            }
            // SAFETY: the drivers wrote the rows; the rest is forwarded to the caller.
            let calls = unsafe { own.advance(self.context(spec), self.workers, None) }?;
            self.units
                .extend((0..calls).map(|at| Unit { group, at, rows: 0 }))?;
        }
        // threads take the calls one after another: the long ones first, so that all end together
        self.units.sort_unstable_by_key(|unit| Reverse(unit.rows));
        self.groups = groups;
        Ok(())
    }

    fn context<'a>(&'a self, spec: &'a WindowSpec) -> Context<'a> {
        let Self {
            tier, is_rising, symbols, plans, failed_arguments, ..
        } = self;
        let storage = self.storage();
        Context {
            spec,
            storage,
            is_rising: *is_rising,
            symbols,
            plans,
            failed: failed_arguments,
            tier: *tier,
        }
    }

    /// # Safety
    /// As for [`WindowExecution::run`].
    unsafe fn run(
        &self,
        spec: &WindowSpec,
        worker: &mut WindowWorker,
        at: usize,
    ) -> KernelResult<()> {
        let id = worker.id;
        // SAFETY: forwarded to the caller, in all calls.
        match (self.phase, &self.table) {
            (Phase::CountHist, Some(_)) => {
                let counted = self
                    .counted
                    .as_ref()
                    .ok_or_else(|| KernelError::invalid("missing counted state"))?;
                unsafe { counted.count_hist(&self.batches, at) }
            }
            (Phase::CountPrefix, Some(_)) => {
                let counted = self
                    .counted
                    .as_ref()
                    .ok_or_else(|| KernelError::invalid("missing counted state"))?;
                unsafe { counted.prefix_sum_slice(at, self.tier) }
            }
            (Phase::CountScatter, Some(table)) => {
                let counted = self
                    .counted
                    .as_ref()
                    .ok_or_else(|| KernelError::invalid("missing counted state"))?;
                unsafe { counted.scatter(&self.batches, table, at, self.tier) }
            }
            (Phase::Copy, Some(table)) => unsafe { table.copy(&self.batches, at) },
            (Phase::Rank, _) => unsafe { self.run_rank(spec, at) },
            (
                Phase::Begin
                | Phase::CountHist
                | Phase::CountPrefix
                | Phase::CountScatter
                | Phase::Copy,
                _,
            ) => Err(KernelError::invalid("a call outside of a round")),
            (Phase::Groups, _) => {
                let no_unit = || KernelError::invalid(format!("no call {at} of a window"));
                let unit = self.units.get(at).ok_or_else(no_unit)?;
                let context = self.context(spec);
                let group = &self.groups[unit.group];
                if unit.at == LINK {
                    let mut group = group.write().unwrap_or_else(PoisonError::into_inner);
                    return unsafe { group.link_with_worker(context, worker) };
                }
                if unit.at != ALL {
                    let group = group.read().unwrap_or_else(PoisonError::into_inner);
                    return unsafe { group.run(context, id, worker, unit.at) };
                }
                let mut group = group.write().unwrap_or_else(PoisonError::into_inner);
                loop {
                    let calls = unsafe { group.advance(context, 1, Some(worker)) }?;
                    if calls == 0 {
                        return Ok(());
                    }
                    for at in 0..calls {
                        // the sort of a small group has one driver
                        unsafe { group.run(context, 0, worker, at) }?;
                    }
                }
            }
        }
    }
}

impl Evaluation {
    /// Adds the kept column `column` of `placed` to `output`, and returns whether the emitted
    /// column's values and mapping stay in storage that lasts as long as the execution.
    fn read_kept(
        &self,
        spec: &WindowSpec,
        placed: &Placed,
        column: usize,
        output: &mut RowBatch,
    ) -> KernelResult<bool> {
        let symbols = self.kept_symbols.get(column).copied().unwrap_or(0);
        let kept = spec.kept.get(column);
        let kept = kept.ok_or_else(|| KernelError::invalid("no such column of a window"))?;
        // SAFETY: the drivers wrote the batch, and nobody changes it any more.
        unsafe { self.batches.read(placed, column, kept.ty, symbols, output) }
    }

    /// Adds the results `fields` of `placed` to `output`. `buffer` is for addresses.
    fn read_results(
        &self,
        spec: &WindowSpec,
        placed: &Placed,
        fields: &[u32],
        buffer: &mut AcVec<u64>,
        output: &mut RowBatch,
    ) -> KernelResult<()> {
        let (symbols, failed) = (&self.symbols, &self.failed);
        let Some(table) = &self.table else {
            let is_far = self.rows * spec.layout.stride() > FAR_BYTES;
            // SAFETY: the rounds wrote the results, and no call does any more.
            return unsafe {
                let rows = self.batches.addresses(placed, buffer)?;
                output.gather(&spec.layout, fields, rows, symbols, failed, is_far)
            };
        };
        let rows = placed.first..placed.first + placed.batch.rows;
        let places_guard = self.places.read().unwrap_or_else(PoisonError::into_inner);
        // SAFETY: `Phase::CountScatter` populated `places` and nothing writes it during reading.
        let batch_places = places_guard
            .as_ref()
            .map(|places| unsafe { &places.read()[rows.clone()] });
        for &field in fields {
            let column = field as usize - spec.first_field();
            let symbols = symbols.get(field as usize).copied().unwrap_or(0);
            let vector = (spec.layout.field(field as usize)?.ty, symbols);
            if let Some(places) = batch_places {
                // SAFETY: `places` holds valid sorted positions `< self.rows`.
                unsafe { table.read_gathered(column, places, vector, (failed, field), output) }?;
            } else {
                // SAFETY: as above.
                unsafe { table.read(column, rows.clone(), vector, (failed, field), output) }?;
            }
        }
        Ok(())
    }
}

/// A group for each partition of the rows of all drivers.
fn groups_of(
    spec: &WindowSpec,
    partitioning: Partitioning,
    collected: &mut AcVec<Collected>,
) -> KernelResult<AcVec<RwLock<Group>>> {
    let (allocator, stride) = (&collected.allocator().clone(), spec.layout.stride());
    let mut groups = AcVec::with_capacity_in(partitioning.count(), allocator.clone())?;
    for at in 0..partitioning.count() {
        let mut buffers = AcVec::new_in(allocator.clone());
        for own in collected.iter_mut() {
            own.take(partitioning, at, stride, &mut buffers)?;
        }
        let mut sources = Sources::new(stride, allocator);
        let mut runs = AcVec::new_in(allocator.clone());
        for buffer in buffers.iter_mut() {
            sources.begin_buffer()?;
            runs.clear();
            buffer.runs(stride, &mut runs)?;
            for run in runs.iter() {
                sources.add_run(*run)?;
            }
        }
        groups.push(RwLock::new(Group::new(sources, buffers, allocator)))?;
    }
    Ok(groups)
}

/// One execution of the operator: takes the rows of all drivers, and computes the results.
pub struct WindowExecution {
    spec: Arc<WindowSpec, QdbAllocator>,
    partitioning: Partitioning,
    /// The drivers whose input ended.
    finished: AtomicUsize,
    rounds: Rounds<Collected, Merge, Evaluation>,
}

impl WindowExecution {
    /// An execution for about `expected_rows` rows, 0 when nothing tells. `prior_bits`: the
    /// input is partitioned by as many of the top bits of the hash of its PARTITION BY, and this
    /// execution has the rows of one of these partitions.
    pub fn new(
        spec: Arc<WindowSpec, QdbAllocator>,
        expected_rows: u64,
        prior_bits: u32,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Ok(Self {
            partitioning: Partitioning::new(expected_rows, spec.layout.stride(), prior_bits)?,
            spec,
            finished: AtomicUsize::new(0),
            rounds: Rounds::new(allocator),
        })
    }

    pub(super) fn partitioning(&self) -> Partitioning {
        self.partitioning
    }

    /// Ends the input of `driver`. Threads may do so at once.
    pub fn finish(&self, driver: &mut WindowDriver) -> KernelResult<()> {
        self.rounds.add(driver.finish()?)?;
        driver.id = Some(self.finished.fetch_add(1, Relaxed));
        Ok(())
    }

    /// Plans the next round, once every driver finished and every call of the last round
    /// ended, and returns its number of calls, or 0 when the rows are ready for a
    /// [`WindowReader`]. `symbols` has the address of the dictionary of each kept column that is
    /// a SYMBOL, else 0.
    ///
    /// # Safety
    /// The dictionaries stay readable as long as the execution, as do the texts of columns
    /// that a push called lasting.
    pub unsafe fn next_round(&self, symbols: &[u64]) -> KernelResult<usize> {
        let spec = &self.spec;
        self.rounds.next(
            // SAFETY: forwarded to the caller.
            |collected| {
                Ok(Merge::Spread(unsafe {
                    Spreading::new(spec, self.partitioning, collected)
                }?))
            },
            |merge| {
                let mut evaluation = match merge {
                    Merge::Spread(mut spreading) => match spreading.advance(spec)? {
                        // SAFETY: forwarded to the caller, here and below.
                        0 => unsafe { Evaluation::new(spec, spreading, symbols) }?,
                        calls => return Ok(Next::Tasks(calls, Merge::Spread(spreading))),
                    },
                    Merge::Evaluate(evaluation) => evaluation,
                };
                Ok(match unsafe { evaluation.advance(spec) }? {
                    0 => Next::Result(evaluation),
                    calls => Next::Tasks(calls, Merge::Evaluate(evaluation)),
                })
            },
        )
    }

    /// Runs call `at` of the round, with the memory of a driver that finished.
    ///
    /// # Safety
    /// No other call has the driver, and none had the number in this round.
    pub unsafe fn run(&self, driver: &mut WindowDriver, at: usize) -> KernelResult<()> {
        let (spec, tier) = (&self.spec, driver.tier);
        let worker = driver.worker()?;
        self.rounds.run(|merge| match merge {
            // SAFETY: forwarded to the caller.
            Merge::Spread(spreading) => unsafe { spreading.run(spec, tier, at) },
            // SAFETY: forwarded to the caller.
            Merge::Evaluate(evaluation) => unsafe { evaluation.run(spec, worker, at) },
        })
    }

    /// The parts of the rows, which any threads read next to each other: part `i` has the
    /// rows before those of part `i + 1` in the order of the input.
    pub fn parts(&self) -> KernelResult<usize> {
        Ok(self.rounds.result()?.batches.parts())
    }

    /// The bytes that the drivers copied out of batches of the values whose size varies.
    pub fn text_bytes(&self) -> KernelResult<usize> {
        Ok(self.rounds.result()?.batches.text_bytes())
    }

    /// Number of independently freeable bulk parts in a completed execution (0 before completion).
    /// Layout is immutable once built: `0..table_cols` = unpartitioned/counted column buffers,
    /// `table_cols..+drivers` = per-driver batch arenas/shared outputs, next = partition groups,
    /// and trailing slot (when `eval.has_places`) = counted-mode `places` index buffer.
    pub fn free_parts(&self) -> usize {
        match self.rounds.result() {
            Ok(eval) => {
                let table_cols = eval.table.as_ref().map_or(0, Table::column_count);
                table_cols
                    + eval.batches.driver_count()
                    + eval.groups.len()
                    + usize::from(eval.has_places)
            }
            Err(_) => 0,
        }
    }

    /// Total bulk native bytes across all freeable parts of a completed execution.
    pub fn part_bytes(&self) -> usize {
        let Ok(eval) = self.rounds.result() else {
            return 0;
        };
        let table_bytes = eval.table.as_ref().map_or(0, Table::allocated_bytes);
        let batch_bytes = eval.batches.allocated_bytes();
        let group_bytes: usize = eval
            .groups
            .iter()
            .map(|g| {
                g.read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .allocated_bytes()
            })
            .sum();
        let places_bytes = eval
            .places
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map_or(0, Shared::allocated_bytes);
        table_bytes + batch_bytes + group_bytes + places_bytes
    }

    /// Frees bulk memory of freeable part `part` once all readers have stopped.
    /// Threads may call this concurrently for distinct `part` indices. Idempotent per part.
    ///
    /// # Safety
    /// No reader reads the execution, and no two threads call `free_part` concurrently with
    /// the same `part`.
    pub unsafe fn free_part(&self, part: usize) -> KernelResult<()> {
        let eval = self.rounds.result()?;
        let table_cols = eval.table.as_ref().map_or(0, Table::column_count);
        let drivers = eval.batches.driver_count();
        let groups = eval.groups.len();
        if part < table_cols {
            if let Some(table) = &eval.table {
                // SAFETY: caller guarantees exclusive access to this column slot during teardown.
                unsafe { table.free_column(part) };
            }
        } else if part < table_cols + drivers {
            // SAFETY: caller guarantees exclusive access to this driver slot during teardown.
            unsafe { eval.batches.free_driver(part - table_cols) };
        } else if part < table_cols + drivers + groups {
            eval.groups[part - table_cols - drivers]
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .free();
        } else if eval.has_places && part == table_cols + drivers + groups {
            *eval.places.write().unwrap_or_else(PoisonError::into_inner) = None;
        } else {
            return Err(KernelError::invalid(format!(
                "no free part {part} of a window"
            )));
        }
        Ok(())
    }
}

/// Reads the rows with their results.
pub struct WindowReader {
    spec: Arc<WindowSpec, QdbAllocator>,
    /// The kept columns by their number, and after them the results of the calls.
    outputs: AcVec<u32>,
    /// By output that is a result: its field, else 0.
    fields: AcVec<u32>,
    /// By output: 1 when the last batch left its values and mapping in the execution's own
    /// storage (or in storage that the execution holds), else 0.
    lasting: AcVec<u8>,
    /// The batches of the current part that are left.
    left: Range<usize>,
    /// The addresses of the entries of a batch.
    addresses: AcVec<u64>,
}

impl WindowReader {
    /// A reader of `outputs`: the kept columns by their number, and after them the results of
    /// the calls.
    pub fn new(
        spec: Arc<WindowSpec, QdbAllocator>,
        outputs: &[u32],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut fields = AcVec::with_capacity_in(outputs.len(), allocator.clone())?;
        for &output in outputs {
            let output = output as usize;
            fields.push(match spec.kept.get(output) {
                Some(kept) if kept.is_output => 0,
                _ if (spec.first_result..spec.first_result + spec.calls.len())
                    .contains(&output) =>
                {
                    spec.field_of_result(output - spec.first_result) as u32
                }
                _ => {
                    return Err(KernelError::invalid(
                        "an output that the window does not have",
                    ))
                }
            })?;
        }
        let mut lasting = AcVec::new_in(allocator.clone());
        lasting.resize(outputs.len(), 0)?;
        let outputs = copied(outputs, allocator)?;
        let addresses = AcVec::new_in(allocator.clone());
        Ok(Self {
            spec,
            outputs,
            fields,
            lasting,
            left: 0..0,
            addresses,
        })
    }

    /// A byte per output telling whether the last call of [`WindowReader::next`] left that
    /// column's values and mapping in storage that lasts as long as the execution.
    pub fn lasting(&self) -> &[u8] {
        &self.lasting
    }

    /// Goes to the first row of a part.
    pub fn begin(&mut self, execution: &WindowExecution, part: usize) -> KernelResult<()> {
        self.left = execution.rounds.result()?.batches.part(part)?;
        Ok(())
    }

    /// Reads the next rows of the part, which has some left, into `batch`, whose texts and
    /// columns may be those of the execution. Returns [`Progress::HasOutput`], or
    /// [`Progress::NeedsInput`] with the last ones.
    pub fn next(
        &mut self,
        execution: &WindowExecution,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        let evaluation = execution.rounds.result()?;
        let Some(index) = self.left.next() else {
            return Err(KernelError::invalid("a part without rows left"));
        };
        let placed = evaluation.batches.get(index)?;
        batch.clear();
        // the results next to each other are read together
        let is_result = |field: &u32| *field != 0;
        let mut at = 0;
        for fields in self.fields.chunk_by(|a, b| is_result(a) && is_result(b)) {
            if fields.iter().any(is_result) {
                let buffer = &mut self.addresses;
                evaluation.read_results(&self.spec, placed, fields, buffer, batch)?;
                self.lasting[at..at + fields.len()].fill(0);
            } else {
                let is_lasting =
                    evaluation.read_kept(&self.spec, placed, self.outputs[at] as usize, batch)?;
                self.lasting[at] = is_lasting as u8;
            }
            at += fields.len();
        }
        batch.end(placed.batch.rows, None)?;
        Ok(if self.left.start >= self.left.end {
            Progress::NeedsInput
        } else {
            Progress::HasOutput
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::expr::symbols::SymbolsDesc;
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::sort::keys::{flags, KeyDesc};
    use crate::kernel::window::create::Family;
    use crate::kernel::window::frame::{Bound, Exclusion, Frame};
    use crate::kernel::window::operator::collect::WindowInput;
    use crate::kernel::window::operator::spec::{CallOver, Kept, Order};

    fn make_dict(count: usize) -> (Vec<u64>, Vec<u8>, SymbolsDesc) {
        let mut offsets = Vec::with_capacity(count);
        let mut values = Vec::with_capacity(count * 16);
        for i in 0..count {
            let s = format!("s_{:05}_{:05}", (i * 263 + 17) % count.max(1), i);
            let units: Vec<u16> = s.encode_utf16().collect();
            offsets.push(values.len() as u64);
            values.extend_from_slice(&(units.len() as i32).to_le_bytes());
            for u in units {
                values.extend_from_slice(&u.to_le_bytes());
            }
        }
        let desc = SymbolsDesc {
            offsets: offsets.as_ptr() as u64,
            values: values.as_ptr() as u64,
            values_size: values.len() as u64,
            count: count as i32,
            ..SymbolsDesc::default()
        };
        (offsets, values, desc)
    }

    #[test]
    fn parallel_rank_phase_all_and_occurring_match_single_thread_oracle() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // Dict 1: 600 symbols (RankNeed::All for 2,000 rows).
        // Dict 2: 40,000 symbols (> 16 * 2,000 -> RankNeed::Occurring -> sparse atomic bitset scan).
        let (_o1, _v1, d1) = make_dict(600);
        let (_o2, _v2, d2) = make_dict(40_000);
        let n = 2_000usize;
        let sym1: Vec<i32> = (0..n)
            .map(|i| {
                if i % 47 == 0 {
                    i32::MIN
                } else {
                    (i * 19 % 600) as i32
                }
            })
            .collect();
        let sym2: Vec<i32> = (0..n)
            .map(|i| {
                if i % 59 == 0 {
                    i32::MIN
                } else {
                    ((i * 53) % 40_000) as i32
                }
            })
            .collect();
        let vals: Vec<f64> = (0..n).map(|i| (i as f64) * 0.25 + 1.0).collect();

        let o1_keys = [KeyDesc {
            column: 0,
            ty: SqlType::SYMBOL.code(),
            flags: flags::IS_RANKED,
            symbol_count: d1.count,
        }];
        let o2_keys = [KeyDesc {
            column: 1,
            ty: SqlType::SYMBOL.code(),
            flags: flags::IS_RANKED | flags::DESC,
            symbol_count: d2.count,
        }];
        let spec = Arc::try_new_in(
            WindowSpec::new(
                &[],
                &[
                    Kept { column: 0, ty: SqlType::SYMBOL, is_output: false },
                    Kept { column: 1, ty: SqlType::SYMBOL, is_output: false },
                    Kept { column: 2, ty: SqlType::DOUBLE, is_output: false },
                ],
                &[
                    Order {
                        keys: &o1_keys,
                        delivered_keys: 0,
                        has_exact_peers: false,
                    },
                    Order {
                        keys: &o2_keys,
                        delivered_keys: 0,
                        has_exact_peers: false,
                    },
                ],
                &[
                    CallOver {
                        family: Family::Sum,
                        args: &[2],
                        result: SqlType::DOUBLE,
                        frame: Frame::rows(
                            Bound::UNBOUNDED_PRECEDING,
                            Bound::CURRENT_ROW,
                            Exclusion::NoOthers,
                        )
                        .unwrap(),
                        is_ignoring_nulls: false,
                        params: &[],
                        position: 0,
                        order: 0,
                    },
                    CallOver {
                        family: Family::Sum,
                        args: &[2],
                        result: SqlType::DOUBLE,
                        frame: Frame::rows(
                            Bound::UNBOUNDED_PRECEDING,
                            Bound::CURRENT_ROW,
                            Exclusion::NoOthers,
                        )
                        .unwrap(),
                        is_ignoring_nulls: false,
                        params: &[],
                        position: 0,
                        order: 1,
                    },
                ],
                None,
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        let run_with = |num_drivers: usize| -> (Vec<f64>, Vec<f64>) {
            let exec = WindowExecution::new(Arc::clone(&spec), n as u64, 0, &alloc).unwrap();
            let mut drivers: Vec<_> = (0..num_drivers)
                .map(|_| WindowDriver::new(Arc::clone(&spec), &alloc).unwrap())
                .collect();
            for (b_idx, lo) in (0..n).step_by(128).enumerate() {
                let hi = (lo + 128).min(n);
                let len = hi - lo;
                let descs = [
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::SYMBOL.code(),
                        data: sym1[lo..hi].as_ptr() as u64,
                        data_size: (len * 4) as u64,
                        identity_step: 1,
                        symbols: (&d1 as *const SymbolsDesc) as u64,
                        ..ColumnDesc::default()
                    },
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::SYMBOL.code(),
                        data: sym2[lo..hi].as_ptr() as u64,
                        data_size: (len * 4) as u64,
                        identity_step: 1,
                        symbols: (&d2 as *const SymbolsDesc) as u64,
                        ..ColumnDesc::default()
                    },
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::DOUBLE.code(),
                        data: vals[lo..hi].as_ptr() as u64,
                        data_size: (len * 8) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                ];
                unsafe {
                    drivers[b_idx % num_drivers]
                        .push(
                            &exec,
                            &WindowInput {
                                columns: &descs,
                                rows: len,
                                first_token: lo as u64,
                                lasting: &[0; 3],
                                owners: &[],
                            },
                        )
                        .unwrap();
                }
            }
            for d in &mut drivers {
                exec.finish(d).unwrap();
            }
            let syms = [
                (&d1 as *const SymbolsDesc) as u64,
                (&d2 as *const SymbolsDesc) as u64,
                0,
            ];
            loop {
                let tasks = unsafe { exec.next_round(&syms) }.unwrap();
                if tasks == 0 {
                    break;
                }
                let next = AtomicUsize::new(0);
                std::thread::scope(|s| {
                    let exec_ref = &exec;
                    let next_ref = &next;
                    for d in &mut drivers {
                        s.spawn(move || loop {
                            let t = next_ref.fetch_add(1, Relaxed);
                            if t >= tasks {
                                break;
                            }
                            unsafe { exec_ref.run(d, t) }.unwrap();
                        });
                    }
                });
            }
            let mut reader = WindowReader::new(Arc::clone(&spec), &[3, 4], &alloc).unwrap();
            let mut batch = RowBatch::new(&alloc);
            let (mut out1, mut out2) = (Vec::with_capacity(n), Vec::with_capacity(n));
            for part in 0..exec.parts().unwrap() {
                reader.begin(&exec, part).unwrap();
                loop {
                    let prog = reader.next(&exec, &mut batch).unwrap();
                    let c1 = &batch.columns()[0];
                    let c2 = &batch.columns()[1];
                    out1.extend_from_slice(unsafe {
                        std::slice::from_raw_parts(c1.data as *const f64, batch.rows())
                    });
                    out2.extend_from_slice(unsafe {
                        std::slice::from_raw_parts(c2.data as *const f64, batch.rows())
                    });
                    if prog != Progress::HasOutput {
                        break;
                    }
                }
            }
            (out1, out2)
        };

        let (exp1, exp2) = run_with(1);
        let (got1, got2) = run_with(4);
        assert_eq!(got1.len(), n);
        assert_eq!(got2.len(), n);
        for i in 0..n {
            assert_eq!(got1[i].to_bits(), exp1[i].to_bits(), "order0 row {i}");
            assert_eq!(got2[i].to_bits(), exp2[i].to_bits(), "order1 row {i}");
        }
        drop((spec, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn parallel_link_multiple_large_groups_matches_single_thread_oracle() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // 16,000 rows skewed heavily across 4 distinct keys (~3,000 rows each) plus 400 tail keys
        // so multiple hash groups exceed `small_rows` (in test cfg, `TASK = 256`) simultaneously,
        // triggering parallel `Round::Link` (`linking_groups >= 2`) across 4 workers.
        // Using 2 non-presorted ORDER BYs forces hash-partitioned row-store groups (non-counted).
        let n = 16_000usize;
        let keys: Vec<i32> = (0..n)
            .map(|i| {
                if i % 4 != 3 {
                    // 75% of rows land on 4 heavy-hitter keys in distinct hash buckets.
                    [11, 2_017, 40_009, 99_991][i % 4]
                } else {
                    100_000 + (i % 400) as i32
                }
            })
            .collect();
        let ord1: Vec<i64> = (0..n).map(|i| ((i * 7_919) % 1_009) as i64).collect();
        let ord2: Vec<i64> = (0..n).map(|i| ((i * 1_013) % 997) as i64).collect();
        let vals: Vec<f64> = (0..n).map(|i| ((i % 73) as f64) * 0.5 + 1.0).collect();

        let k1 = [KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        }];
        let k2 = [KeyDesc {
            column: 2,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        }];
        let spec = Arc::try_new_in(
            WindowSpec::new(
                &[(0, SqlType::INT)],
                &[
                    Kept { column: 0, ty: SqlType::INT, is_output: false },
                    Kept { column: 1, ty: SqlType::LONG, is_output: false },
                    Kept { column: 2, ty: SqlType::LONG, is_output: false },
                    Kept { column: 3, ty: SqlType::DOUBLE, is_output: false },
                ],
                &[
                    Order {
                        keys: &k1,
                        delivered_keys: 0,
                        has_exact_peers: false,
                    },
                    Order {
                        keys: &k2,
                        delivered_keys: 0,
                        has_exact_peers: false,
                    },
                ],
                &[
                    CallOver {
                        family: Family::Sum,
                        args: &[3],
                        result: SqlType::DOUBLE,
                        frame: Frame::rows(
                            Bound::UNBOUNDED_PRECEDING,
                            Bound::CURRENT_ROW,
                            Exclusion::NoOthers,
                        )
                        .unwrap(),
                        is_ignoring_nulls: false,
                        params: &[],
                        position: 0,
                        order: 0,
                    },
                    CallOver {
                        family: Family::Sum,
                        args: &[3],
                        result: SqlType::DOUBLE,
                        frame: Frame::rows(
                            Bound::UNBOUNDED_PRECEDING,
                            Bound::CURRENT_ROW,
                            Exclusion::NoOthers,
                        )
                        .unwrap(),
                        is_ignoring_nulls: false,
                        params: &[],
                        position: 0,
                        order: 1,
                    },
                ],
                None,
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        let run_with = |num_drivers: usize| -> (Vec<f64>, Vec<f64>) {
            let exec = WindowExecution::new(Arc::clone(&spec), n as u64, 0, &alloc).unwrap();
            let mut drivers: Vec<_> = (0..num_drivers)
                .map(|_| WindowDriver::new(Arc::clone(&spec), &alloc).unwrap())
                .collect();
            for (b_idx, lo) in (0..n).step_by(256).enumerate() {
                let hi = (lo + 256).min(n);
                let len = hi - lo;
                let descs = [
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::INT.code(),
                        data: keys[lo..hi].as_ptr() as u64,
                        data_size: (len * 4) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::LONG.code(),
                        data: ord1[lo..hi].as_ptr() as u64,
                        data_size: (len * 8) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::LONG.code(),
                        data: ord2[lo..hi].as_ptr() as u64,
                        data_size: (len * 8) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::DOUBLE.code(),
                        data: vals[lo..hi].as_ptr() as u64,
                        data_size: (len * 8) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                ];
                unsafe {
                    drivers[b_idx % num_drivers]
                        .push(
                            &exec,
                            &WindowInput {
                                columns: &descs,
                                rows: len,
                                first_token: lo as u64,
                                lasting: &[0; 4],
                                owners: &[],
                            },
                        )
                        .unwrap();
                }
            }
            for d in &mut drivers {
                exec.finish(d).unwrap();
            }
            let syms = [0u64; 4];
            loop {
                let tasks = unsafe { exec.next_round(&syms) }.unwrap();
                if tasks == 0 {
                    break;
                }
                let next = AtomicUsize::new(0);
                std::thread::scope(|s| {
                    let exec_ref = &exec;
                    let next_ref = &next;
                    for d in &mut drivers {
                        s.spawn(move || loop {
                            let t = next_ref.fetch_add(1, Relaxed);
                            if t >= tasks {
                                break;
                            }
                            unsafe { exec_ref.run(d, t) }.unwrap();
                        });
                    }
                });
            }
            let mut reader = WindowReader::new(Arc::clone(&spec), &[4, 5], &alloc).unwrap();
            let mut batch = RowBatch::new(&alloc);
            let (mut out1, mut out2) = (Vec::with_capacity(n), Vec::with_capacity(n));
            for part in 0..exec.parts().unwrap() {
                reader.begin(&exec, part).unwrap();
                loop {
                    let prog = reader.next(&exec, &mut batch).unwrap();
                    let c1 = &batch.columns()[0];
                    let c2 = &batch.columns()[1];
                    out1.extend_from_slice(unsafe {
                        std::slice::from_raw_parts(c1.data as *const f64, batch.rows())
                    });
                    out2.extend_from_slice(unsafe {
                        std::slice::from_raw_parts(c2.data as *const f64, batch.rows())
                    });
                    if prog != Progress::HasOutput {
                        break;
                    }
                }
            }
            (out1, out2)
        };

        let (exp1, exp2) = run_with(1);
        let (got1, got2) = run_with(4);
        assert_eq!(got1.len(), n);
        assert_eq!(got2.len(), n);
        for i in 0..n {
            assert_eq!(got1[i].to_bits(), exp1[i].to_bits(), "order0 row {i}");
            assert_eq!(got2[i].to_bits(), exp2[i].to_bits(), "order1 row {i}");
        }
        drop((spec, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
