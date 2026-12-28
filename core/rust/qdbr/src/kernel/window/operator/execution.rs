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
use crate::kernel::expr::types::tag;
use crate::kernel::lists::copied;
use crate::kernel::partition::Partitioning;
use crate::kernel::progress::Progress;
use crate::kernel::rounds::{Next, Round, Rounds};
use crate::kernel::row_store::{FailedCells, RowBatch, RowRun};
use crate::kernel::simd::Tier;
use crate::kernel::window::marks::Marks;
use crate::kernel::window::memory::Shared;
use crate::kernel::window::operator::batches::{Batches, Placed};
use crate::kernel::window::operator::collect::{Collected, WindowDriver};
use crate::kernel::window::operator::columns::Table;
use crate::kernel::window::operator::counted::{Counted, CountedPlan};
use crate::kernel::window::operator::group::{small_rows, Context, Group, OrderPlan, WindowWorker};
use crate::kernel::window::operator::order::{Sorting, Sources, Storage};
use crate::kernel::window::operator::reorder::FastSuffix;
use crate::kernel::window::operator::spec::WindowSpec;
use alloc_checked::claim::Claim;
use std::cmp::Reverse;
use std::ops::Range;
use std::ptr::null;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::Relaxed;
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
        let allocator = collected.allocator().clone();
        let workers = collected.len().max(1);
        let tier = Tier::detect();
        // SAFETY: forwarded to the caller.
        let plan = unsafe { Counted::plan(spec, &mut collected, workers, tier, &allocator) }?;
        let counted_plan = match plan {
            CountedPlan::Spill => None,
            other => Some(other),
        };
        let partitioning = partitioning.for_rows(collected.iter().map(Collected::stored).sum());
        Ok(Self {
            partitioning,
            is_rising: collected.iter().all(|own| own.is_rising(partitioning)),
            counted_plan,
            round: Round::new(&allocator),
            collected,
        })
    }

    /// Ends a round, and returns the tasks of the next one, or 0 once all rows are spread.
    fn advance(&mut self, spec: &WindowSpec) -> KernelResult<usize> {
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

    fn run(&self, spec: &WindowSpec, tier: Tier, at: usize) -> KernelResult<()> {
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
    /// Scatter read arguments into dense columnar storage and build `places` in counted mode.
    CountScatter,
    /// Copy the values that the calls read together.
    Copy,
    Groups,
}

/// A call of a round of the groups: one of the round of a large group, or `ALL` rounds of a
/// small one.
#[derive(Copy, Clone)]
struct Unit {
    group: usize,
    at: usize,
    /// The rows of a small group, else 0.
    rows: usize,
}

const ALL: usize = usize::MAX;

impl Claim for Unit {}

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
    places: Option<Shared<u32>>,
    is_rising: bool,
    /// By order, once the values are in place: how each order is obtained.
    plans: AcVec<OrderPlan>,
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
            small_rows: small_rows(rows, workers),
            symbols: by_field,
            kept_symbols: copied(symbols, allocator)?,
            batches,
            table,
            counted,
            places: None,
            // no total depends on the order
            is_rising: is_rising || is_in_columns || spec.is_total,
            plans: AcVec::new_in(allocator.clone()),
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
        let is_first = self.phase != Phase::Groups;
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
        if self.phase == Phase::CountScatter {
            let counted = self
                .counted
                .take()
                .ok_or_else(|| KernelError::invalid("missing counted state"))?;
            self.places = Some(counted.into_places());
        }
        if is_first {
            self.phase = Phase::Groups;
            self.find_failed(spec)?;
            // SAFETY: forwarded to the caller, here and below.
            unsafe { self.plan_sorts(spec) }?;
        }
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
        let places = self.places.as_ref().map(|p| unsafe { p.read() });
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

    /// # Safety
    /// As for [`Evaluation::advance`].
    unsafe fn plan_sorts(&mut self, spec: &WindowSpec) -> KernelResult<()> {
        let storage = self.storage();
        let finds_partitions = !spec.sorted_keys.is_empty();
        // Build host plans first so guest orders can look up their host's peer slot.
        let mut built: AcVec<Option<OrderPlan>> =
            AcVec::with_capacity_in(spec.orders.len(), self.symbols.allocator().clone())?;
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
            let allocator = self.symbols.allocator().clone();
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
                let mut suffix = unsafe {
                    Sorting::for_suffix(spec, order_index, prefix_len, &self.symbols, &allocator)
                }?;
                unsafe { suffix.rank(spec, storage, &self.batches) }?;
                OrderPlan::Prefix {
                    prefix_len,
                    is_reverse: own.is_delivered_reverse(),
                    is_exact: is_exact_keys,
                    fast_suffix,
                    suffix,
                }
            } else {
                // SAFETY: forwarded to the caller.
                let mut sorting = unsafe {
                    Sorting::by_order(spec, order_index, self.is_rising, &self.symbols, &allocator)
                }?;
                if let Some(sorting) = &mut sorting {
                    unsafe { sorting.rank(spec, storage, &self.batches) }?;
                }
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
        Ok(())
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
        for (group, own) in groups.iter_mut().enumerate() {
            let own = own.get_mut().unwrap_or_else(PoisonError::into_inner);
            if own.len() <= self.small_rows {
                if is_first && own.len() > 0 {
                    self.units.push(Unit { group, at: ALL, rows: own.len() })?;
                }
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
            (Phase::CountScatter, Some(table)) => {
                let counted = self
                    .counted
                    .as_ref()
                    .ok_or_else(|| KernelError::invalid("missing counted state"))?;
                unsafe { counted.scatter(&self.batches, table, at, self.symbols.allocator()) }
            }
            (Phase::Copy, Some(table)) => unsafe { table.copy(&self.batches, at) },
            (Phase::Begin | Phase::CountHist | Phase::CountScatter | Phase::Copy, _) => {
                Err(KernelError::invalid("a call outside of a round"))
            }
            (Phase::Groups, _) => {
                let no_unit = || KernelError::invalid(format!("no call {at} of a window"));
                let unit = self.units.get(at).ok_or_else(no_unit)?;
                let context = self.context(spec);
                let group = &self.groups[unit.group];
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
        // SAFETY: `Phase::CountScatter` populated `places` and nothing writes it during reading.
        let batch_places = self
            .places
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
            Merge::Spread(spreading) => spreading.run(spec, tier, at),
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
    /// Layout is immutable once built: `0..table_cols` = unpartitioned column buffers,
    /// `table_cols..+drivers` = per-driver batch arenas/shared outputs, rest = partition groups.
    pub fn free_parts(&self) -> usize {
        match self.rounds.result() {
            Ok(eval) => {
                let table_cols = eval.table.as_ref().map_or(0, Table::column_count);
                table_cols + eval.batches.driver_count() + eval.groups.len()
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
        table_bytes + batch_bytes + group_bytes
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
