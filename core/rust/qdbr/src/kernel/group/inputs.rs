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
//! The columns of a batch that the aggregates of a GROUP BY read, and how their rows get
//! into the states.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::State;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::pieces::columns_from;
use crate::kernel::expr::rows::select;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::group::clusters::{Calls, Clusters, Way};
use crate::kernel::group::spec::{Aggregation, GroupSpec};
use crate::kernel::group::values::{before, Rows, Values};
use crate::kernel::key_runs::{Starts, Told};
use crate::kernel::lists::{room_for, Excess, Renew};
use crate::kernel::prefetch::{prefetch_each, prefetch_read};
use crate::kernel::row_store::{ColumnReader, RowArray};
use crate::kernel::simd::{Tier, CHUNK};
use crate::kernel::tokens::Tokens;
use std::ops::Range;

/// Rows per L1-resident chunk when updating multiple aggregates on scattered far states.
const FAR_CHUNK_ROWS: usize = 512;
/// Total state table span above which 512-row chunking keeps per-chunk states hot in L1.
const FAR_CHUNK_BYTES: u64 = 256 * 1024;
/// Total state table span above which states spill L2 and benefit from fused prefetching.
const FAR_PREFETCH_BYTES: u64 = 1 << 20;

#[cfg(target_arch = "aarch64")]
const PREFETCH_LINE: u64 = 128;
#[cfg(not(target_arch = "aarch64"))]
const PREFETCH_LINE: u64 = 64;

/// A batch of rows to group.
#[derive(Copy, Clone)]
pub struct GroupInput<'a> {
    pub columns: &'a [ColumnDesc],
    pub rows: usize,
    pub tokens: Tokens<'a>,
    /// A byte for each column, or none: whether its texts stay where they are for as long as the
    /// groups, as those in the pages of a table do. Then no key copies them.
    pub lasting: &'a [u8],
}

impl<'a> GroupInput<'a> {
    /// Runs `run` for the rows, `batch_rows` at a time, for as long as it returns true.
    pub(super) fn cut(
        &self,
        batch_rows: usize,
        allocator: &QdbAllocator,
        mut run: impl FnMut(&GroupInput) -> KernelResult<bool>,
    ) -> KernelResult<()> {
        if self.rows <= batch_rows {
            return run(self).map(|_| ());
        }
        let mut columns = AcVec::new_in(allocator.clone());
        for from in (0..self.rows).step_by(batch_rows) {
            let rows = batch_rows.min(self.rows - from);
            if !run(&self.part(from, rows, &mut columns)?)? {
                break;
            }
        }
        Ok(())
    }

    /// `rows` rows from the row `from` on, whose columns go to `columns`.
    pub fn part<'b>(
        &self,
        from: usize,
        rows: usize,
        columns: &'b mut AcVec<ColumnDesc>,
    ) -> KernelResult<GroupInput<'b>>
    where
        'a: 'b,
    {
        let columns = columns_from(self.columns, from, columns)?;
        let tokens = match self.tokens {
            Tokens::From(first) => Tokens::From(first + from as u64),
            Tokens::Down(first) => Tokens::Down(first - from as u64),
            Tokens::Each(tokens) => Tokens::Each(tokens.get(from..).unwrap_or_default()),
        };
        Ok(GroupInput { columns, rows, tokens, ..*self })
    }
}

/// Ranges of rows that follow each other, and the states that take the rows of each: those
/// `offset` bytes after the address that `states` has for it.
#[derive(Copy, Clone)]
pub(super) struct Runs<'a> {
    pub ranges: &'a [Range<usize>],
    pub states: &'a [u64],
    pub offset: usize,
}

/// The states that take the rows of a batch.
#[derive(Copy, Clone)]
pub(super) enum Target<'a> {
    /// Those of the group that `numbers` has for each row, a row of `states`.
    Numbered {
        numbers: &'a [u32],
        states: &'a RowArray,
    },
    /// Those `offset` bytes after the address that `rows` has for each row.
    Each { rows: &'a [u64], offset: usize },
    /// Those of the runs, which have all rows.
    Runs(Runs<'a>),
    /// Those at an address, for all rows.
    One(u64),
    /// Ungrouped morsel execution: morsel-ordered aggregates write to `morsel`, while
    /// order-independent aggregates accumulate into the driver's first state `driver`.
    Morsel { driver: u64, morsel: u64 },
}

impl Target<'_> {
    /// The single target group for `aggregation`, when all rows go to one state.
    #[inline(always)]
    fn single(&self, aggregation: &Aggregation) -> Option<u64> {
        match *self {
            Target::One(group) => Some(group),
            Target::Morsel { driver, morsel } => {
                Some(if aggregation.aggregate.is_morsel_ordered() {
                    morsel
                } else {
                    driver
                })
            }
            _ => None,
        }
    }

    /// The address of the states that take the row `row` of the batch.
    fn of(&self, row: usize) -> u64 {
        match *self {
            Target::Numbered { numbers, states } => {
                states.row(numbers.get(row).map_or(0, |&number| number as usize))
            }
            Target::Each { rows, offset } => rows.get(row).map_or(0, |&row| row + offset as u64),
            Target::Runs(Runs { ranges, states, offset }) => {
                let at = ranges.partition_point(|range| range.end <= row);
                states.get(at).map_or(0, |&state| state + offset as u64)
            }
            Target::One(group) => group,
            Target::Morsel { morsel, .. } => morsel,
        }
    }
}

/// How the rows of a selection get to the states of their groups.
struct Route {
    tier: Tier,
    way: Way,
    /// The rows that groups take in one call.
    clusters: Clusters,
    /// The runs of numbered rows, and the address of the states of each (also holds per-group
    /// state base addresses for [`Way::Tally`]).
    ranges: AcVec<Range<usize>>,
    states: AcVec<u64>,
    /// The addresses of the states of the others. As long as the largest selection yet.
    addresses: AcVec<u64>,
    /// Scratch row indices for `Inputs::add_range_each` sub-range updates.
    range_rows: AcVec<u32>,
    /// Scratch filtered state addresses for `Inputs::add_range_each` under `FILTER`.
    range_addrs: AcVec<u64>,
    /// Whether `addresses` has been populated for the current selection (deferred on [`Way::Tally`]).
    has_addresses: bool,
}

impl Renew for Route {
    fn renew(&mut self, excess: &mut Excess) {
        self.clusters.renew(excess);
        self.ranges.renew(excess);
        self.states.renew(excess);
        self.addresses.renew(excess);
        self.range_rows.renew(excess);
        self.range_addrs.renew(excess);
        self.way = Way::Alone;
        self.has_addresses = false;
    }
}

impl Route {
    fn new(tier: Tier, allocator: &QdbAllocator) -> Self {
        Self {
            tier,
            way: Way::Alone,
            clusters: Clusters::new(tier, allocator),
            ranges: AcVec::new_in(allocator.clone()),
            states: AcVec::new_in(allocator.clone()),
            addresses: AcVec::new_in(allocator.clone()),
            range_rows: AcVec::new_in(allocator.clone()),
            range_addrs: AcVec::new_in(allocator.clone()),
            has_addresses: false,
        }
    }

    /// Finds how the rows of `sel`, which `calls` read, get to `target`.
    fn find(&mut self, calls: Calls, sel: Sel, target: Target) -> KernelResult<()> {
        self.clusters.clear();
        self.has_addresses = false;
        self.way = match (target, sel) {
            (Target::Numbered { numbers, states }, _) => {
                self.clusters.find(calls, sel, numbers, states.len())?
            }
            (Target::Runs(_), Sel::All(_)) if calls.take_ranges() => Way::Runs,
            _ => Way::Alone,
        };
        match (self.clusters.others(sel), target) {
            // the groups read what they need themselves
            (_, Target::One(_) | Target::Morsel { .. }) => {}
            // each row has its address
            (Sel::All(_), Target::Each { .. }) => {}
            (Sel::All(rows), Target::Numbered { numbers, states }) => {
                let numbers = numbers.get(..rows).unwrap_or_default();
                match self.way {
                    Way::Runs => self.find_ranges(numbers, states)?,
                    Way::Tally => {
                        self.states.clear();
                        self.states.reserve(states.len())?;
                        for g in 0..states.len() {
                            self.states.push(states.row(g))?;
                        }
                    }
                    _ => {
                        let addresses = room_for(rows, &mut self.addresses)?;
                        states.address_all(self.tier, numbers, addresses);
                        self.has_addresses = true;
                    }
                }
            }
            (_, Target::Runs(_)) if self.way == Way::Runs => {}
            (sel, Target::Runs(Runs { ranges, states, offset })) => {
                let mut runs = ranges.iter().zip(states);
                let (mut end, mut own) = (0, 0);
                let addresses = room_for(sel.len(), &mut self.addresses)?;
                for (index, address) in addresses.iter_mut().enumerate() {
                    while sel.row(index) >= end {
                        let Some((range, &state)) = runs.next() else {
                            return Err(KernelError::invalid("a row without a range"));
                        };
                        (end, own) = (range.end, state + offset as u64);
                    }
                    *address = own;
                }
                self.has_addresses = true;
            }
            (Sel::Rows(rows), _) => {
                let addresses = room_for(rows.len(), &mut self.addresses)?;
                for (address, &row) in addresses.iter_mut().zip(rows) {
                    *address = target.of(row as usize);
                }
                self.has_addresses = true;
            }
        }
        Ok(())
    }

    /// Populates `addresses` lazily when an aggregate falls back from [`Way::Tally`] to
    /// row-by-row updates.
    fn ensure_addresses(&mut self, sel: Sel, target: Target) -> KernelResult<()> {
        if self.has_addresses {
            return Ok(());
        }
        if let (Sel::All(rows), Target::Numbered { numbers, states }) = (sel, target) {
            let numbers = numbers.get(..rows).unwrap_or_default();
            let addresses = room_for(rows, &mut self.addresses)?;
            states.address_all(self.tier, numbers, addresses);
            self.has_addresses = true;
        }
        Ok(())
    }

    /// Finds the runs of `numbers` and the address of the states of each.
    fn find_ranges(&mut self, numbers: &[u32], states: &RowArray) -> KernelResult<()> {
        self.ranges.clear();
        self.states.clear();
        let mut starts = Starts::new();
        for (first, numbers) in (0..).step_by(CHUNK).zip(numbers.chunks(CHUNK)) {
            starts.find(self.tier, Told::Numbers(numbers), numbers.len());
            let ranges = starts.ranges();
            self.ranges
                .extend(ranges.map(|(start, end)| first + start..first + end))?;
            let numbers = starts.rows().iter().map(|&row| numbers.get(row as usize));
            let addresses = numbers.map(|number| states.row(number.map_or(0, |&own| own as usize)));
            self.states.extend(addresses)?;
        }
        Ok(())
    }

    /// The runs of the rows, if they go to their states that way.
    fn runs<'a>(&'a self, target: Target<'a>) -> Option<Runs<'a>> {
        match (self.way, target) {
            (Way::Runs, Target::Runs(runs)) => Some(runs),
            (Way::Runs, _) => Some(Runs {
                ranges: &self.ranges,
                states: &self.states,
                offset: 0,
            }),
            _ => None,
        }
    }

    /// The rows of `sel` that go to their states one by one, and where those lie: the offset
    /// comes on top of each address.
    fn others<'a>(&'a self, sel: Sel<'a>, target: Target<'a>) -> (Sel<'a>, &'a [u64], usize) {
        match (self.clusters.others(sel), target) {
            (Sel::All(rows), Target::Each { rows: own, offset }) => {
                (sel, own.get(..rows).unwrap_or_default(), offset)
            }
            (sel, _) => (sel, self.addresses.get(..sel.len()).unwrap_or_default(), 0),
        }
    }
}

/// The rows of the current batch that the condition of a FILTER keeps.
struct Kept {
    reader: ColumnReader,
    /// Room for the rows of a batch, of which `count` are kept.
    rows: AcVec<u32>,
    count: usize,
    calls: Calls,
}

/// What the aggregates read of the current batch.
pub(super) struct Inputs {
    tier: Tier,
    values: Values,
    /// For each condition of the aggregates.
    kept: AcVec<Kept>,
    /// Those without a condition.
    calls: Calls,
    /// Of the rows of one selection after the other.
    route: Route,
}

impl Renew for Inputs {
    fn renew(&mut self, excess: &mut Excess) {
        self.values.renew(excess);
        self.route.renew(excess);
        for kept in self.kept.iter_mut() {
            kept.reader.renew(excess);
            kept.rows.renew(excess);
            kept.count = 0;
        }
    }
}

impl Inputs {
    pub fn new(spec: &GroupSpec, tier: Tier, allocator: &QdbAllocator) -> KernelResult<Self> {
        let calls_with = |condition: Option<u32>| {
            let calls = spec.aggregations.iter();
            let calls = calls.filter(|call| call.condition == condition);
            Calls::with_tally(calls.map(|call| {
                (
                    call.aggregate.wait(),
                    call.takes_ranges(),
                    call.aggregate.tally().is_some(),
                )
            }))
        };
        let mut kept = AcVec::with_capacity_in(spec.conditions.len(), allocator.clone())?;
        for index in 0..spec.conditions.len() as u32 {
            kept.push(Kept {
                reader: ColumnReader::new(SqlType::BOOLEAN, allocator)?,
                rows: AcVec::new_in(allocator.clone()),
                count: 0,
                calls: calls_with(Some(index)),
            })?;
        }
        Ok(Self {
            tier,
            values: Values::new(spec, tier, allocator)?,
            kept,
            calls: calls_with(None),
            route: Route::new(tier, allocator),
        })
    }

    /// Whether the aggregates take a batch of any length at once.
    pub fn takes_long(&self, spec: &GroupSpec, input: &GroupInput) -> bool {
        spec.keys.is_none() && spec.conditions.is_empty() && self.values.takes_long(spec, input)
    }

    /// Begins a batch, whose columns the aggregates read when they need them. Returns the
    /// first error of a condition.
    ///
    /// # Safety
    /// As for [`ColumnReader::read`], and the columns and tokens stay until the next batch.
    pub unsafe fn read(
        &mut self,
        spec: &GroupSpec,
        input: &GroupInput,
    ) -> KernelResult<Option<CellError>> {
        // SAFETY: forwarded to the caller, in the whole function.
        unsafe { self.values.begin(spec, input) }?;
        for (kept, &column) in self.kept.iter_mut().zip(spec.conditions.iter()) {
            let desc = input.columns.get(column as usize);
            let desc = desc.ok_or_else(|| {
                KernelError::invalid(format!("a batch without its column {column}"))
            })?;
            unsafe { kept.reader.load(desc, column, input.rows, self.tier) }?;
            if kept.rows.len() < input.rows {
                kept.rows.resize(input.rows, 0)?;
            }
            let (condition, all) = (kept.reader.vector(), Sel::All(input.rows));
            kept.count = select(
                self.tier,
                condition,
                all,
                room_for(input.rows, &mut kept.rows)?,
            )?;
        }
        let conditions = self.kept.iter();
        let failed = conditions.filter_map(|kept| kept.reader.errors().first());
        Ok(failed.min_by_key(|error| error.row).copied())
    }

    /// Whether no input column of the current batch has failed cells.
    pub fn is_intact(&self) -> bool {
        self.values.is_intact()
    }

    /// Ensures input column `index` is loaded for the current batch.
    ///
    /// # Safety
    /// As for [`Inputs::read`].
    pub unsafe fn load_input(
        &mut self,
        spec: &GroupSpec,
        index: usize,
        input: &GroupInput,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.values.read_input(spec, input, index) }
    }

    /// Returns the failed cells of input column `index`, if already read.
    pub fn input_errors(&self, index: usize) -> &[CellError] {
        self.values.input_errors(index)
    }

    /// Returns the active selection for optional FILTER `condition_index` over `rows` rows.
    pub fn condition_sel(&self, condition_index: Option<u32>, rows: usize) -> Sel<'_> {
        let active = condition_index
            .and_then(|c| self.kept.get(c as usize))
            .filter(|k| k.count < rows);
        active.map_or(Sel::All(rows), |k| {
            Sel::Rows(k.rows.get(..k.count).unwrap_or_default())
        })
    }

    /// Whether every `FILTER` condition of the current batch kept at least one row (trivially true
    /// when there are no conditions). When a condition kept 0 rows, its filtered argument columns
    /// were not validated or loaded by [`Inputs::read`] and must not be read by [`Self::load_all_inputs`].
    pub fn has_all_conditions_active(&self) -> bool {
        self.kept.iter().all(|kept| kept.count > 0)
    }

    /// Ensures every deduplicated input column of `spec` is loaded for the current batch.
    ///
    /// # Safety
    /// As for [`Inputs::read`].
    pub unsafe fn load_all_inputs(
        &mut self,
        spec: &GroupSpec,
        input: &GroupInput,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.values.read_all(spec, input) }
    }

    /// Returns the loaded vector for arg-row payload slot `slot` (`0..spec.inputs.len()` for
    /// inputs, `spec.inputs.len()..` for FILTER condition columns).
    pub fn arg_vector(&self, spec: &GroupSpec, slot: usize) -> Option<&Vector> {
        if slot < spec.inputs.len() {
            self.values.vector(slot)
        } else {
            self.kept
                .get(slot - spec.inputs.len())
                .map(|kept| kept.reader.vector())
        }
    }

    /// The errors of the cells of the batch.
    pub fn errors(&self) -> impl Iterator<Item = &CellError> {
        let conditions = self.kept.iter().flat_map(|kept| kept.reader.errors());
        self.values.errors().chain(conditions)
    }

    /// Adds the rows of the batch, that of the last [`Inputs::read`], to the states of
    /// `target`. Returns the error of the first row with a failed cell that an aggregate reads,
    /// after which the states are of no use.
    ///
    /// # Safety
    /// `target` has the address of a group with the states of `spec` for each row, and no
    /// one else uses them.
    pub unsafe fn add(
        &mut self,
        spec: &GroupSpec,
        input: &GroupInput,
        target: Target,
        heaps: &mut [Heap],
    ) -> KernelResult<Option<CellError>> {
        // SAFETY: forwarded to the caller.
        Ok(unsafe { self.add_skipping(spec, input, target, heaps, None) }?.map(|(error, _)| error))
    }

    /// Like [`Inputs::add`], skipping `skip_agg` (an aggregation handled by partitioned distinct),
    /// and returning the winning `(CellError, agg_index)` so callers can tie-break same-row errors
    /// identically to [`Inputs::add`].
    ///
    /// # Safety
    /// As for [`Inputs::add`].
    pub unsafe fn add_skipping(
        &mut self,
        spec: &GroupSpec,
        input: &GroupInput,
        target: Target,
        heaps: &mut [Heap],
        skip_agg: Option<usize>,
    ) -> KernelResult<Option<(CellError, u32)>> {
        let Self { values, kept, calls, route, .. } = self;
        // the condition whose rows have the route, none for all rows, and the aggregates it is for:
        // others have a condition that all rows meet
        let mut routed: Option<(Option<u32>, Calls)> = None;
        let mut first: Option<(CellError, u32)> = None;
        let mut pos = 0;
        while pos < spec.by_condition.len() {
            let at = spec.by_condition[pos];
            if skip_agg == Some(at as usize) {
                pos += 1;
                continue;
            }
            let Some(aggregation) = spec.aggregations.get(at as usize) else {
                return Err(KernelError::invalid("an aggregate without a heap"));
            };
            if heaps.get(at as usize).is_none() {
                return Err(KernelError::invalid("an aggregate without a heap"));
            }
            let kept_entry = aggregation.condition.and_then(|c| kept.get(c as usize));
            let agg_calls = kept_entry.map_or(*calls, |k| k.calls);
            let active_kept = kept_entry.filter(|k| k.count < input.rows);
            let sel = active_kept.map_or(Sel::All(input.rows), |k| {
                Sel::Rows(k.rows.get(..k.count).unwrap_or_default())
            });
            if sel.is_empty() {
                pos += 1;
                continue;
            }
            let condition = active_kept.and(aggregation.condition);
            let is_routed = |(of, others)| of == condition && agg_calls.follow(others);
            if !routed.is_some_and(is_routed) {
                route.find(agg_calls, sel, target)?;
                routed = Some((condition, agg_calls));
            }
            // When multiple consecutive non-growing aggregates share scattered states that spill
            // L1/L2, split into 512-row L1-resident chunks and issue one fused prefetch per chunk
            // instead of repeating DRAM misses on every aggregate pass.
            if target.single(aggregation).is_none()
                && route.way == Way::Alone
                && route.clusters.is_empty()
                && is_far_chunk_eligible(aggregation, values)
            {
                let (other_sel, groups, offset) = route.others(sel, target);
                let groups = groups.get(..other_sel.len()).unwrap_or_default();
                let span = target_state_span(target, groups);
                let is_far = span > FAR_PREFETCH_BYTES;
                let is_chunked = span > FAR_CHUNK_BYTES && other_sel.len() > FAR_CHUNK_ROWS;
                if (is_far || is_chunked)
                    && !other_sel.is_empty()
                    && groups.len() == other_sel.len()
                {
                    let mut end = pos + 1;
                    while end < spec.by_condition.len() {
                        let next_at = spec.by_condition[end];
                        if skip_agg == Some(next_at as usize) {
                            break;
                        }
                        let Some(next_agg) = spec.aggregations.get(next_at as usize) else {
                            break;
                        };
                        if heaps.get(next_at as usize).is_none() {
                            break;
                        }
                        let next_kept = next_agg
                            .condition
                            .and_then(|c| kept.get(c as usize))
                            .filter(|k| k.count < input.rows);
                        if next_kept.and(next_agg.condition) != condition {
                            break;
                        }
                        if !is_far_chunk_eligible(next_agg, values) {
                            break;
                        }
                        end += 1;
                    }
                    if end - pos >= 2 {
                        let run = &spec.by_condition[pos..end];
                        let mut first_off = u64::MAX;
                        let mut last_off = 0u64;
                        let mut max_args = 0usize;
                        for &idx in run {
                            let agg = &spec.aggregations[idx as usize];
                            // SAFETY: forwarded to the caller.
                            unsafe { values.read_args(spec, agg, input, 0) }?;
                            let start_off = offset as u64 + agg.offset;
                            let end_off =
                                start_off.saturating_add(
                                    agg.aggregate.state_size().saturating_sub(1) as u64,
                                );
                            first_off = first_off.min(start_off);
                            last_off = last_off.max(end_off);
                            max_args = max_args.max(agg.arg_range().len());
                        }
                        values.prepare_run_args(max_args, spec.arg_count())?;
                        let total = other_sel.len();
                        let step = if is_chunked { FAR_CHUNK_ROWS } else { total };
                        for from in (0..total).step_by(step) {
                            let to = (from + step).min(total);
                            let chunk_groups = &groups[from..to];
                            if is_far {
                                prefetch_chunk_states(chunk_groups, first_off, last_off);
                            }
                            for &idx in run {
                                let agg = &spec.aggregations[idx as usize];
                                let heap = &mut heaps[idx as usize];
                                // SAFETY: forwarded to the caller.
                                unsafe {
                                    values.add_chunk_to_each(
                                        agg,
                                        other_sel,
                                        from..to,
                                        chunk_groups,
                                        offset,
                                        heap,
                                    )?;
                                }
                            }
                        }
                        pos = end;
                        continue;
                    }
                }
            }
            let heap = &mut heaps[at as usize];
            let mut args = 0..aggregation.args.len();
            let has_failed = args.any(|arg| !values.errors_of(aggregation, arg).is_empty());
            // SAFETY: forwarded to the caller, in this block.
            unsafe {
                if has_failed {
                    values.read_args(spec, aggregation, input, 0)?;
                    let failure = add_each(aggregation, values, sel, target, heap);
                    let failure = aggregation.located(failure)?.map(|error| (error, at));
                    let failures = [first, failure].into_iter().flatten();
                    first = failures.min_by_key(|(error, at)| (error.row, *at));
                    pos += 1;
                    continue;
                }
                if let Some(group) = target.single(aggregation) {
                    let rows = match sel {
                        Sel::All(rows) => Rows::Run(0, rows),
                        Sel::Rows(rows) => Rows::Listed(rows),
                    };
                    values.add_to_one(spec, aggregation, input, rows, group, true, heap)?;
                    pos += 1;
                    continue;
                }
                if let Some(runs) = route.runs(target) {
                    values.add_to_runs(spec, aggregation, input, runs)?;
                    pos += 1;
                    continue;
                }
                if route.way == Way::Tally {
                    if let Some((group_bytes, counts)) = route.clusters.tally() {
                        let group_states = &route.states[..counts.len()];
                        if values.add_tally(
                            spec,
                            aggregation,
                            input,
                            group_bytes,
                            counts,
                            group_states,
                        )? {
                            pos += 1;
                            continue;
                        }
                    }
                    route.ensure_addresses(sel, target)?;
                }
                let mut failure = None;
                if let Target::Numbered { states, .. } = target {
                    for (group, rows) in route.clusters.iter(sel) {
                        let (rows, group) = (rows.before(&failure), states.row(group));
                        let added =
                            values.add_to_one(spec, aggregation, input, rows, group, false, heap);
                        note_failure(added, &mut failure)?;
                    }
                }
                let (sel, groups, offset) = route.others(sel, target);
                let sel = match (sel, &failure) {
                    (Sel::Rows(rows), Some(failure)) => Sel::Rows(before(rows, failure)),
                    (sel, _) => sel,
                };
                if !sel.is_empty() {
                    let groups = groups.get(..sel.len()).unwrap_or_default();
                    values.add_to_each(spec, aggregation, input, sel, groups, offset, heap)?;
                }
                failure.map_or(Ok(()), Err)?;
            }
            pos += 1;
        }
        Ok(first)
    }

    /// Adds every row `0..input.rows` of `input` (which has no failed cells) to its corresponding
    /// state address `state_addrs[r]` (`state_addrs.len() == input.rows`), avoiding any indirect
    /// row-index array on unfiltered aggregates.
    ///
    /// # Safety
    /// As for [`Inputs::add`], `state_addrs.len() == input.rows`, and every address in
    /// `state_addrs` points to an initialized state row of `spec` that no one else accesses.
    pub(super) unsafe fn add_all_each(
        &mut self,
        spec: &GroupSpec,
        input: &GroupInput,
        state_addrs: &[u64],
        heaps: &mut [Heap],
    ) -> KernelResult<()> {
        let len = input.rows;
        if len == 0 {
            return Ok(());
        }
        debug_assert_eq!(len, state_addrs.len());
        for (aggregation, heap) in spec.aggregations.iter().zip(heaps) {
            let kept = aggregation
                .condition
                .and_then(|index| self.kept.get(index as usize))
                .filter(|kept| kept.count < len);
            if let Some(kept) = kept {
                let cond_rows = kept.rows.get(..kept.count).unwrap_or_default();
                if cond_rows.is_empty() {
                    continue;
                }
                self.route.range_addrs.clear();
                self.route.range_addrs.reserve(cond_rows.len())?;
                for &r in cond_rows {
                    // SAFETY: `r < input.rows == state_addrs.len()`.
                    let addr = unsafe { *state_addrs.get_unchecked(r as usize) };
                    self.route.range_addrs.push(addr)?;
                }
                // SAFETY: forwarded to the caller.
                unsafe {
                    self.values.add_to_each(
                        spec,
                        aggregation,
                        input,
                        Sel::Rows(cond_rows),
                        &self.route.range_addrs,
                        0,
                        heap,
                    )?;
                }
                continue;
            }
            // SAFETY: forwarded to the caller.
            unsafe {
                self.values.add_to_each(
                    spec,
                    aggregation,
                    input,
                    Sel::All(len),
                    state_addrs,
                    0,
                    heap,
                )?;
            }
        }
        Ok(())
    }

    /// Adds the strictly ascending selected row indices `row_indices` of `input` (which has no
    /// failed cells) to the per-row state addresses `state_addrs` (`state_addrs.len() ==
    /// row_indices.len()`). Used by G-2 [`EvictingTable`](super::evict::EvictingTable) to flush
    /// hit batches and miss batches without per-row virtual dispatch.
    ///
    /// # Safety
    /// As for [`Inputs::add`], every row index in `row_indices` is `< input.rows` in strictly
    /// ascending order, and every address in `state_addrs` points to an initialized state row of
    /// `spec` that no one else accesses.
    pub(super) unsafe fn add_selected_each(
        &mut self,
        spec: &GroupSpec,
        input: &GroupInput,
        row_indices: &[u32],
        state_addrs: &[u64],
        heaps: &mut [Heap],
    ) -> KernelResult<()> {
        let len = row_indices.len();
        if len == 0 {
            return Ok(());
        }
        debug_assert_eq!(len, state_addrs.len());
        let is_full_batch = len == input.rows;
        for (aggregation, heap) in spec.aggregations.iter().zip(heaps) {
            let kept = aggregation
                .condition
                .and_then(|index| self.kept.get(index as usize))
                .filter(|kept| kept.count < input.rows);
            if let Some(kept) = kept {
                let cond_rows = kept.rows.get(..kept.count).unwrap_or_default();
                self.route.range_rows.clear();
                self.route.range_addrs.clear();
                let mut ci = if let Some(&first_r) = row_indices.first() {
                    cond_rows.partition_point(|&r| r < first_r)
                } else {
                    cond_rows.len()
                };
                for (pos, &r) in row_indices.iter().enumerate() {
                    while ci < cond_rows.len() && cond_rows[ci] < r {
                        ci += 1;
                    }
                    if ci < cond_rows.len() && cond_rows[ci] == r {
                        self.route.range_rows.push(r)?;
                        self.route.range_addrs.push(state_addrs[pos])?;
                        ci += 1;
                    }
                }
                if self.route.range_rows.is_empty() {
                    continue;
                }
                // SAFETY: forwarded to the caller.
                unsafe {
                    self.values.add_to_each(
                        spec,
                        aggregation,
                        input,
                        Sel::Rows(&self.route.range_rows),
                        &self.route.range_addrs,
                        0,
                        heap,
                    )?;
                }
                continue;
            }
            let sel = if is_full_batch {
                Sel::All(input.rows)
            } else {
                Sel::Rows(row_indices)
            };
            // SAFETY: forwarded to the caller.
            unsafe {
                self.values
                    .add_to_each(spec, aggregation, input, sel, state_addrs, 0, heap)?;
            }
        }
        Ok(())
    }

    /// Adds the rows `rows` of the batch, which has no failed cell, to the group at `group`.
    ///
    /// # Safety
    /// As for [`Inputs::add`].
    pub unsafe fn add_run(
        &mut self,
        spec: &GroupSpec,
        input: &GroupInput,
        rows: Range<usize>,
        group: u64,
        heaps: &mut [Heap],
    ) -> KernelResult<()> {
        for (aggregation, heap) in spec.aggregations.iter().zip(heaps) {
            let condition = aggregation.condition;
            let kept = condition.and_then(|index| self.kept.get(index as usize));
            let kept = kept.map(|kept| {
                let all = kept.rows.get(..kept.count).unwrap_or_default();
                let from = all.partition_point(|&row| (row as usize) < rows.start);
                let to = all.partition_point(|&row| (row as usize) < rows.end);
                &all[from..to]
            });
            let rows = match kept {
                Some([]) => continue,
                Some(kept) if kept.len() < rows.len() => Rows::Listed(kept),
                _ => Rows::Run(rows.start, rows.end),
            };
            let values = &mut self.values;
            // SAFETY: forwarded to the caller.
            unsafe { values.add_to_one(spec, aggregation, input, rows, group, false, heap) }?;
        }
        Ok(())
    }

    /// Adds multiple contiguous bucket runs of `input` (which has no failed cells) to their
    /// respective group states, calling each eligible aggregate once for all runs instead of
    /// once per bucket.
    ///
    /// # Safety
    /// As for [`Inputs::add`], and every range in `runs.ranges` is non-empty and within
    /// `0..input.rows`.
    pub unsafe fn add_runs(
        &mut self,
        spec: &GroupSpec,
        input: &GroupInput,
        runs: Runs,
        heaps: &mut [Heap],
    ) -> KernelResult<()> {
        for (aggregation, heap) in spec.aggregations.iter().zip(heaps) {
            let kept = aggregation
                .condition
                .and_then(|index| self.kept.get(index as usize))
                .filter(|kept| kept.count < input.rows);
            if kept.is_none() {
                if aggregation.takes_ranges() {
                    // SAFETY: forwarded to the caller.
                    unsafe { self.values.add_to_runs(spec, aggregation, input, runs) }?;
                    continue;
                }
                if aggregation.end.is_some() && aggregation.aggregate.takes().is_some() {
                    if let Some(order) = self.values.order(aggregation, input) {
                        // SAFETY: forwarded to the caller.
                        unsafe {
                            self.values.add_end_runs(
                                spec,
                                aggregation,
                                input,
                                runs,
                                order,
                                heap,
                            )?;
                        }
                        continue;
                    }
                }
            }
            let all_kept = kept.map(|kept| kept.rows.get(..kept.count).unwrap_or_default());
            let mut kept_pos = 0usize;
            for (range, &group) in runs.ranges.iter().zip(runs.states) {
                let rows = match all_kept {
                    Some(all) => {
                        let tail = all.get(kept_pos..).unwrap_or_default();
                        let from =
                            kept_pos + tail.partition_point(|&row| (row as usize) < range.start);
                        let tail = all.get(from..).unwrap_or_default();
                        let to = from + tail.partition_point(|&row| (row as usize) < range.end);
                        kept_pos = to;
                        let slice = &all[from..to];
                        if slice.is_empty() {
                            continue;
                        }
                        if slice.len() < range.len() {
                            Rows::Listed(slice)
                        } else {
                            Rows::Run(range.start, range.end)
                        }
                    }
                    None => Rows::Run(range.start, range.end),
                };
                // SAFETY: forwarded to the caller.
                unsafe {
                    self.values.add_to_one(
                        spec,
                        aggregation,
                        input,
                        rows,
                        group + runs.offset as u64,
                        false,
                        heap,
                    )?;
                }
            }
        }
        Ok(())
    }
}

/// Keeps the failure of a cluster in `failure` if it names a row, which other clusters may
/// have one in front of. Any other ends the query.
#[inline(always)]
fn note_failure(added: KernelResult<()>, failure: &mut Option<KernelError>) -> KernelResult<()> {
    match added {
        Err(error) if error.row().is_some() => *failure = Some(error),
        added => return added,
    }
    Ok(())
}

/// Returns whether an aggregate can join a 512-row far-state chunked update pass.
#[inline(always)]
fn is_far_chunk_eligible(aggregation: &Aggregation, values: &Values) -> bool {
    !aggregation.aggregate.grows()
        && !aggregation.aggregate.can_fail_update()
        && !(aggregation.has_variable_value && aggregation.aggregate.takes().is_some())
        && (0..aggregation.args.len()).all(|arg| values.errors_of(aggregation, arg).is_empty())
}

/// Estimates the byte span covered by the states of `target` / `groups`.
#[inline(always)]
fn target_state_span(target: Target, groups: &[u64]) -> u64 {
    match target {
        Target::Numbered { states, .. } => {
            (states.len() as u64).saturating_mul(states.stride() as u64)
        }
        _ => {
            const SAMPLES: usize = 16;
            if groups.is_empty() {
                return 0;
            }
            let step = (groups.len() / SAMPLES).max(1);
            let mut range = (u64::MAX, 0u64);
            for &base in groups.iter().step_by(step) {
                range = (base.min(range.0), base.max(range.1));
            }
            range.1.saturating_sub(range.0)
        }
    }
}

/// Prefetches all cache lines spanning `[first_off, last_off]` of each group in `groups` once.
#[inline(never)]
fn prefetch_chunk_states(groups: &[u64], first_off: u64, last_off: u64) {
    let span = last_off.saturating_sub(first_off);
    if span < 32 {
        prefetch_each(
            groups,
            #[inline(always)]
            |base| base.wrapping_add(first_off) as *const u8,
        );
    } else if span <= PREFETCH_LINE {
        prefetch_each(
            groups,
            #[inline(always)]
            |base| {
                prefetch_read(base.wrapping_add(first_off) as *const u8);
                base.wrapping_add(last_off) as *const u8
            },
        );
    } else {
        for &base in groups {
            let mut off = first_off;
            while off < last_off {
                prefetch_read(base.wrapping_add(off) as *const u8);
                off += PREFETCH_LINE;
            }
            prefetch_read(base.wrapping_add(last_off) as *const u8);
        }
    }
}

/// Adds rows one by one, because some of the cells failed, and returns the first error of a
/// cell that a state reads. `values` has read the arguments.
///
/// # Safety
/// As for [`Inputs::add`].
#[cold]
unsafe fn add_each(
    aggregation: &Aggregation,
    values: &Values,
    sel: Sel,
    target: Target,
    heap: &mut Heap,
) -> KernelResult<Option<CellError>> {
    let (aggregate, args) = (&aggregation.aggregate, values.args(aggregation));
    for index in 0..sel.len() {
        let row = sel.row(index);
        let group = target.single(aggregation).unwrap_or_else(|| target.of(row));
        // SAFETY: forwarded to the caller.
        let state = unsafe { State::at((group + aggregation.offset) as *mut u8) };
        for arg in 0..aggregation.args.len() {
            let errors = values.errors_of(aggregation, arg);
            let Some(error) = errors.iter().find(|error| error.row as usize == row) else {
                continue;
            };
            // only of the first argument an aggregate leaves values out
            if arg > 0 || aggregate.reads(args, row, Some(state))? {
                return Ok(Some(*error));
            }
        }
        aggregate.update_all(args, Sel::Rows(&[row as u32]), state, heap)?;
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::BATCH_ROWS;

    #[test]
    fn route_renew_resets_way_and_addresses() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let tier = Tier::detect();
        let mut route = Route::new(tier, &allocator);
        let mut states = RowArray::new(16, &allocator).unwrap();
        states.extend(16).unwrap();

        let numbers: Vec<u32> = (0..BATCH_ROWS as u32).map(|i| i % 16).collect();
        let tally_calls = Calls::with_tally((0..3).map(|_| (2.0, true, true)));
        route
            .find(
                tally_calls,
                Sel::All(BATCH_ROWS),
                Target::Numbered { numbers: &numbers, states: &states },
            )
            .unwrap();
        assert_eq!(route.way, Way::Tally);
        assert!(route.clusters.tally().is_some());
        route
            .ensure_addresses(
                Sel::All(BATCH_ROWS),
                Target::Numbered { numbers: &numbers, states: &states },
            )
            .unwrap();
        assert!(route.has_addresses);

        route.renew(&mut Excess::new(0));
        assert_eq!(route.way, Way::Alone);
        assert!(!route.has_addresses);
        assert!(route.clusters.tally().is_none());
    }
}
