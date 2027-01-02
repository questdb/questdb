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
//! The values that the aggregates of a GROUP BY read of a batch: each column when the first
//! aggregate needs it, and no more of it than that one does.
//!
//! An aggregate that keeps a row by its place, such as `first()`, finds it in rows of one
//! group without a look at the others, when they come in the order of the input. One that
//! decides by other columns whose value it keeps, such as `arg_max()`, reads a value of varying
//! size only of the rows that it takes.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::distinct::{
    add_dict_fixed_unseen, add_dict_varchar_grouped, add_dict_varchar_unseen,
};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::{State, States};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::{layout, ColumnDesc, DictInput, Mapping};
use crate::kernel::expr::pieces::column_from;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::group::dict_cache::{DictSeenBits, DictWordCache, MAX_DICT_CACHE_ENTRIES};
use crate::kernel::group::inputs::{GroupInput, Runs};
use crate::kernel::group::spec::{Aggregation, GroupSpec, InputColumn};
use crate::kernel::lists::{renew_room, Excess, Renew};
use crate::kernel::row_store::ColumnReader;
use crate::kernel::simd::Tier;
use crate::kernel::tokens::Tokens;
use crate::kernel::BATCH_ROWS;
use std::ops::Range;

/// How many times more rows an aggregate that keeps a row by its place looks at each time,
/// after a single one, which mostly is all it needs.
const GROWTH: usize = 8;

/// Rows of a batch that go to one state.
#[derive(Copy, Clone)]
pub(super) enum Rows<'a> {
    /// Those from one to another.
    Run(usize, usize),
    Listed(&'a [u32]),
}

impl Rows<'_> {
    pub fn len(self) -> usize {
        match self {
            Rows::Run(from, to) => to - from,
            Rows::Listed(rows) => rows.len(),
        }
    }

    /// The row at a place among them.
    fn row(self, place: usize) -> usize {
        match self {
            Rows::Run(from, _) => from + place,
            Rows::Listed(rows) => rows.get(place).map_or(0, |&row| row as usize),
        }
    }

    /// Those in front of the row to blame for `failure`. Rows that go to their groups cluster
    /// by cluster fail the query with the first of them that fails, as they do one by one.
    pub fn before(self, failure: &Option<KernelError>) -> Self {
        match (self, failure) {
            (rows, None) => rows,
            (Rows::Run(from, to), Some(failure)) => {
                let end = failure.row().unwrap_or(to);
                Rows::Run(from, to.min(end).max(from))
            }
            (Rows::Listed(rows), Some(failure)) => Rows::Listed(before(rows, failure)),
        }
    }
}

/// Those of `rows`, ascending, in front of the row to blame for `failure`.
pub(super) fn before<'a>(rows: &'a [u32], failure: &KernelError) -> &'a [u32] {
    let first = failure.row().unwrap_or(usize::MAX);
    let count = rows.partition_point(|&row| (row as usize) < first);
    rows.get(..count).unwrap_or_default()
}

/// A column of the batch.
struct Column {
    reader: ColumnReader,
    /// Whether the reader holds the values of the batch.
    is_read: bool,
    /// The values of some of the rows, for a column that an aggregate wants no more of.
    picked: Option<Box<ColumnReader, QdbAllocator>>,
}

impl Column {
    /// The values that [`Values::pick`] read.
    fn picked(&self) -> Option<&Vector> {
        self.picked.as_ref().map(|picked| picked.vector())
    }
}

/// Per-aggregation row-group dictionary caches for `COUNT(DISTINCT)` over [`layout::DICT`].
struct DictAggCache {
    seen: DictSeenBits,
    words: DictWordCache,
}

impl Renew for DictAggCache {
    fn renew(&mut self, excess: &mut Excess) {
        self.seen.renew(excess);
        self.words.renew(excess);
    }
}

impl DictAggCache {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            seen: DictSeenBits::new(allocator),
            words: DictWordCache::new(allocator),
        }
    }
}

/// Lazily boxed dictionary scratch state for `COUNT(DISTINCT)` over [`layout::DICT`].
struct DictAggState {
    caches: AcVec<DictAggCache>,
    unseen: AcVec<u32>,
}

impl Renew for DictAggState {
    fn renew(&mut self, excess: &mut Excess) {
        for cache in self.caches.iter_mut() {
            cache.renew(excess);
        }
        renew_room(&mut self.caches, excess);
        self.unseen.renew(excess);
    }
}

impl DictAggState {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            caches: AcVec::new_in(allocator.clone()),
            unseen: AcVec::new_in(allocator.clone()),
        }
    }
}

pub(super) struct Values {
    tier: Tier,
    columns: AcVec<Column>,
    /// The arguments of all aggregates, from [`Aggregation::first_arg`] on those of each, and
    /// the order tokens for one that reads them. They borrow the values of the columns.
    args: AcVec<Vector>,
    /// The rows of the arguments that lie in a run.
    run_args: AcVec<Vector>,
    tokens: AcVec<u64>,
    has_tokens: bool,
    /// A value and an order token for each picked row, and the rows of its column that they are.
    pair: [Vector; 2],
    picked_tokens: AcVec<u64>,
    index: AcVec<i32>,
    /// The places of the rows that the states take.
    taken: AcVec<u32>,
    /// Lazily allocated dictionary caches and scratch for `COUNT(DISTINCT)` over `layout::DICT`.
    dict_agg: Option<Box<DictAggState, QdbAllocator>>,
    /// Whether no cell of the batch failed, or else all columns are read.
    is_intact: bool,
}

impl Renew for Values {
    fn renew(&mut self, excess: &mut Excess) {
        for column in self.columns.iter_mut() {
            column.reader.renew(excess);
            if let Some(picked) = &mut column.picked {
                picked.renew(excess);
                if excess.takes(size_of::<ColumnReader>()) {
                    column.picked = None;
                }
            }
            column.is_read = false;
        }
        self.args.renew(excess);
        self.run_args.renew(excess);
        self.pair.iter_mut().for_each(Vector::clear);
        self.tokens.renew(excess);
        self.picked_tokens.renew(excess);
        self.index.renew(excess);
        self.taken.renew(excess);
        if let Some(dict_agg) = &mut self.dict_agg {
            dict_agg.renew(excess);
            if excess.takes(size_of::<DictAggState>()) {
                self.dict_agg = None;
            }
        }
        (self.has_tokens, self.is_intact) = (false, true);
    }
}

impl Values {
    pub fn new(spec: &GroupSpec, tier: Tier, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut columns = AcVec::with_capacity_in(spec.inputs.len(), allocator.clone())?;
        for input in spec.inputs.iter() {
            columns.push(Column {
                reader: input.reader(allocator)?,
                is_read: false,
                picked: None,
            })?;
        }
        Ok(Self {
            tier,
            columns,
            args: AcVec::new_in(allocator.clone()),
            run_args: AcVec::new_in(allocator.clone()),
            tokens: AcVec::new_in(allocator.clone()),
            has_tokens: false,
            pair: [Vector::new(0), Vector::new(size_of::<u64>())],
            picked_tokens: AcVec::new_in(allocator.clone()),
            index: AcVec::new_in(allocator.clone()),
            taken: AcVec::new_in(allocator.clone()),
            dict_agg: None,
            is_intact: true,
        })
    }

    /// Forgets the last batch. The errors of failed cells are known afterwards.
    ///
    /// # Safety
    /// As for [`ColumnReader::load`], and the columns stay until the next call.
    pub unsafe fn begin(&mut self, spec: &GroupSpec, input: &GroupInput) -> KernelResult<()> {
        self.has_tokens = false;
        self.is_intact = true;
        for column in self.columns.iter_mut() {
            column.is_read = false;
        }
        for input_column in spec.inputs.iter() {
            self.is_intact &= desc_of(input, input_column)?.error_count == 0;
        }
        if !self.is_intact {
            for index in 0..self.columns.len() {
                // SAFETY: forwarded to the caller.
                unsafe { self.read(spec, input, index) }?;
            }
        }
        Ok(())
    }

    /// Whether no input column of the current batch has failed cells.
    pub fn is_intact(&self) -> bool {
        self.is_intact
    }

    /// Reads every deduplicated input column of `spec` for the current batch.
    ///
    /// # Safety
    /// As for [`Values::begin`].
    pub unsafe fn read_all(&mut self, spec: &GroupSpec, input: &GroupInput) -> KernelResult<()> {
        for index in 0..self.columns.len() {
            // SAFETY: forwarded to the caller.
            unsafe { self.read(spec, input, index) }?;
        }
        Ok(())
    }

    /// Reads input column `index` for the current batch if not already read.
    ///
    /// # Safety
    /// As for [`Values::begin`].
    pub unsafe fn read_input(
        &mut self,
        spec: &GroupSpec,
        input: &GroupInput,
        index: usize,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.read(spec, input, index) }
    }

    /// Returns the loaded vector of input column `index`, if already read for the current batch.
    pub fn vector(&self, index: usize) -> Option<&Vector> {
        self.columns
            .get(index)
            .filter(|column| column.is_read)
            .map(|column| column.reader.vector())
    }

    /// Returns the failed cells of input column `index`, if already read.
    pub fn input_errors(&self, index: usize) -> &[CellError] {
        self.columns
            .get(index)
            .filter(|column| column.is_read)
            .map_or(&[], |column| column.reader.errors())
    }

    /// The errors of the cells of the batch.
    pub fn errors(&self) -> impl Iterator<Item = &CellError> {
        let columns = self.columns.iter().filter(|column| column.is_read);
        columns.flat_map(|column| column.reader.errors())
    }

    /// The errors of the argument `arg` of an aggregate.
    pub fn errors_of(&self, aggregation: &Aggregation, arg: usize) -> &[CellError] {
        let column = aggregation.args.get(arg).copied().unwrap_or(u32::MAX);
        let column = self.columns.get(column as usize);
        column.map_or(&[], |column| match column.is_read {
            true => column.reader.errors(),
            false => &[],
        })
    }

    /// Whether [`Values::add_to_one`] looks for the row of the aggregate at an end of the batch.
    pub(super) fn order(&self, aggregation: &Aggregation, input: &GroupInput) -> Option<Order> {
        match aggregation.end {
            Some(is_last) if self.is_intact => Order::of(input.tokens, is_last),
            _ => None,
        }
    }

    /// Whether every aggregate takes a batch of any length at once. It finds its row at an end of
    /// the batch, or adds up values that lie one after the other in the memory of the input. When
    /// two non-end aggregates read the same input column, the second finds it in the caches only
    /// if the batch is short.
    pub fn takes_long(&self, spec: &GroupSpec, input: &GroupInput) -> bool {
        let is_intact = |column| desc_of(input, column).is_ok_and(|desc| desc.error_count == 0);
        if !spec.inputs.iter().all(is_intact) {
            return false;
        }
        let mut seen_mask = 0u64;
        for (i, aggregation) in spec.aggregations.iter().enumerate() {
            if let Some(is_last) = aggregation.end {
                if Order::of(input.tokens, is_last).is_none() {
                    return false;
                }
                continue;
            }
            if !aggregation.aggregate.takes_long_runs() || aggregation.reads_tokens {
                return false;
            }
            for (j, &arg) in aggregation.args.iter().enumerate() {
                let Some(own) = spec.inputs.get(arg as usize) else {
                    return false;
                };
                if !own.is_lent(input) {
                    return false;
                }
                let col = own.column as usize;
                if col < 64 {
                    let bit = 1u64 << col;
                    if seen_mask & bit != 0 {
                        return false;
                    }
                    seen_mask |= bit;
                } else {
                    let in_same = aggregation.args[..j].iter().any(|&prev| {
                        spec.inputs
                            .get(prev as usize)
                            .is_some_and(|p| p.column == own.column)
                    });
                    let in_prev = spec.aggregations[..i]
                        .iter()
                        .filter(|other| other.end.is_none())
                        .flat_map(|other| other.args.iter())
                        .any(|&prev| {
                            spec.inputs
                                .get(prev as usize)
                                .is_some_and(|p| p.column == own.column)
                        });
                    if in_same || in_prev {
                        return false;
                    }
                }
            }
        }
        true
    }

    /// Lets the state of an aggregate in the group at `group` have `rows`.
    ///
    /// `is_ungrouped` is `true` only when all batches of the driver accumulate into a single
    /// non-shifting ungrouped state (`Target::One` or `Target::Morsel`); `false` for grouped
    /// clusters and `StreamGroupBy` / `SAMPLE BY` buckets.
    ///
    /// # Safety
    /// The batch is the one of the last [`Values::begin`], and `group` the address of the
    /// states of `spec` for a group that no one else uses.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn add_to_one(
        &mut self,
        spec: &GroupSpec,
        aggregation: &Aggregation,
        input: &GroupInput,
        rows: Rows,
        group: u64,
        is_ungrouped: bool,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, in the whole function.
        let state = unsafe { State::at((group + aggregation.offset) as *mut u8) };
        if let Some(order) = self.order(aggregation, input) {
            return unsafe { self.add_end(spec, aggregation, input, rows, order, state, heap) };
        }
        if self.is_intact {
            if let Some((arg_idx, kind)) = count_distinct_kind(spec, aggregation) {
                let own = &spec.inputs[arg_idx];
                let desc = desc_of(input, own)?;
                if desc.layout == layout::DICT && desc.error_count == 0 && desc.ty == own.ty.code()
                {
                    if let Some(agg_idx) = agg_index(spec, aggregation) {
                        if unsafe {
                            self.try_add_dict_to_one(
                                spec,
                                aggregation,
                                agg_idx,
                                own,
                                desc,
                                kind,
                                input,
                                rows,
                                group + aggregation.offset,
                                is_ungrouped,
                                state,
                                heap,
                            )
                        }? {
                            return Ok(());
                        }
                    }
                }
            }
        }
        unsafe { self.read_args(spec, aggregation, input, 0) }?;
        let args = self.args.get(aggregation.arg_range()).unwrap_or_default();
        let aggregate = &aggregation.aggregate;
        aggregation.located(match rows {
            Rows::Run(0, to) if to == input.rows => {
                aggregate.update_all(args, Sel::All(to), state, heap)
            }
            Rows::Run(from, to) => {
                grow(&mut self.run_args, args.len(), spec.arg_count())?;
                for (vector, all) in self.run_args.iter_mut().zip(args) {
                    lend_rows(all, from..to, vector);
                }
                let args = self.run_args.get(..args.len()).unwrap_or_default();
                aggregate.update_all(args, Sel::All(to - from), state, heap)
            }
            Rows::Listed(rows) => aggregate.update_all(args, Sel::Rows(rows), state, heap),
        })
    }

    /// Lets the states of an aggregate, `offset` bytes after the addresses at `groups`, have a
    /// row of `sel` each.
    ///
    /// # Safety
    /// As for [`Values::add_to_one`].
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn add_to_each(
        &mut self,
        spec: &GroupSpec,
        aggregation: &Aggregation,
        input: &GroupInput,
        sel: Sel,
        groups: &[u64],
        offset: usize,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, in the whole function.
        let states = unsafe { States::new(groups, offset as u64 + aggregation.offset) };
        if self.is_intact {
            if let Some((arg_idx, CountDistinctKind::Varchar)) =
                count_distinct_kind(spec, aggregation)
            {
                let own = &spec.inputs[arg_idx];
                let desc = desc_of(input, own)?;
                if desc.layout == layout::DICT && desc.error_count == 0 && desc.ty == own.ty.code()
                {
                    if let Some(agg_idx) = agg_index(spec, aggregation) {
                        let dict =
                            unsafe { DictInput::parse(desc, own.column, own.ty, input.rows, sel) }?;
                        if dict.dict_len <= MAX_DICT_CACHE_ENTRIES {
                            let allocator = self.tokens.allocator();
                            let dict_agg = ensure_dict_agg(&mut self.dict_agg, allocator)?;
                            let cache = ensure_dict_cache(&mut dict_agg.caches, spec, agg_idx)?;
                            let res = unsafe {
                                add_dict_varchar_grouped(
                                    &dict,
                                    own.column,
                                    sel,
                                    states,
                                    &mut cache.words,
                                    heap,
                                )
                            };
                            return aggregation.located(res);
                        }
                    }
                }
            }
        }
        let aggregate = &aggregation.aggregate;
        let takes = aggregate.takes().filter(|_| self.is_intact);
        let (Some(takes), true) = (takes, aggregation.has_variable_value) else {
            unsafe { self.read_args(spec, aggregation, input, 0) }?;
            let args = self.args.get(aggregation.arg_range()).unwrap_or_default();
            return aggregation.located(aggregate.update(args, sel, states, heap));
        };
        unsafe { self.read_args(spec, aggregation, input, 1) }?;
        let mut taken = std::mem::replace(
            &mut self.taken,
            AcVec::new_in(self.tokens.allocator().clone()),
        );
        if taken.len() < sel.len() {
            taken.resize(sel.len(), 0)?;
        }
        // where each group has the row it keeps, the others do not take the place of one
        let is_back = self
            .order(aggregation, input)
            .is_some_and(|order| !order.is_at_start);
        let args = self.args.get(aggregation.arg_range()).unwrap_or_default();
        let count = takes.decide(args, sel, states, &mut taken, is_back)?;
        let places = taken.get(..count).unwrap_or_default();
        if count > 0 {
            let rows = places.iter().map(|&place| sel.row(place as usize));
            unsafe { self.pick(spec, aggregation, input, None, rows) }?;
            let values = self.picked(aggregation).unwrap_or(&self.pair[0]);
            aggregation.located(takes.apply(values, places, states, heap))?;
        }
        self.taken = taken;
        Ok(())
    }

    /// Ensures scratch storage for slicing `Sel::All` arguments into chunks.
    pub fn prepare_run_args(&mut self, max_args: usize, total: usize) -> KernelResult<()> {
        grow(&mut self.run_args, max_args, total)
    }

    /// Lets the states of an already-read non-growing aggregate have a chunk `chunk` of `sel`,
    /// suppressing per-aggregate prefetching because the caller prefetched the chunk once.
    ///
    /// # Safety
    /// [`Values::read_args`] ran for `aggregation` in this batch, `groups` holds one valid group
    /// base address per row in `chunk`, and nobody else accesses those states.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn add_chunk_to_each(
        &mut self,
        aggregation: &Aggregation,
        sel: Sel,
        chunk: Range<usize>,
        groups: &[u64],
        offset: usize,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        let states = unsafe { States::new_prefetched(groups, offset as u64 + aggregation.offset) };
        let args = self.args.get(aggregation.arg_range()).unwrap_or_default();
        let aggregate = &aggregation.aggregate;
        aggregation.located(match sel {
            Sel::All(total) => {
                if chunk.start == 0 && chunk.end == total {
                    aggregate.update(args, Sel::All(chunk.len()), states, heap)
                } else {
                    for (vector, all) in self.run_args.iter_mut().zip(args) {
                        lend_rows(all, chunk.clone(), vector);
                    }
                    let chunk_args = self.run_args.get(..args.len()).unwrap_or_default();
                    aggregate.update(chunk_args, Sel::All(chunk.len()), states, heap)
                }
            }
            Sel::Rows(rows) => {
                let chunk_rows = rows.get(chunk).unwrap_or_default();
                aggregate.update(args, Sel::Rows(chunk_rows), states, heap)
            }
        })
    }

    /// Lets the states of an aggregate, which [takes ranges](Aggregation::takes_ranges), have the
    /// rows of a run each.
    ///
    /// # Safety
    /// As for [`Values::add_to_one`].
    pub unsafe fn add_to_runs(
        &mut self,
        spec: &GroupSpec,
        aggregation: &Aggregation,
        input: &GroupInput,
        Runs { ranges, states, offset }: Runs,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, in the whole function.
        let states = unsafe { States::new(states, offset as u64 + aggregation.offset) };
        unsafe { self.read_args(spec, aggregation, input, 0) }?;
        let over_ranges = aggregation.aggregate.over_ranges();
        let over_ranges =
            over_ranges.ok_or_else(|| KernelError::invalid("an aggregate without ranges"))?;
        let args = self.args(aggregation);
        aggregation.located(over_ranges.add_each(args, input.rows, ranges, states))
    }

    /// Accumulates a dense batch into up to 64 group states using 8-way interleaved tally
    /// accumulators (or shared per-group counts). Returns `Ok(false)` when this aggregate or
    /// batch must fall back to row-by-row updates.
    ///
    /// # Safety
    /// As for [`Values::add_to_one`], and `group_states` has one valid state address per group
    /// in `0..counts.len()`.
    pub unsafe fn add_tally(
        &mut self,
        spec: &GroupSpec,
        aggregation: &Aggregation,
        input: &GroupInput,
        group_bytes: &[u8],
        counts: &[u32],
        group_states: &[u64],
    ) -> KernelResult<bool> {
        let Some(tally) = aggregation.aggregate.tally() else {
            return Ok(false);
        };
        // SAFETY: forwarded to the caller.
        unsafe { self.read_args(spec, aggregation, input, 0) }?;
        let args = self.args(aggregation);
        // SAFETY: forwarded to the caller.
        let states = unsafe { States::new(group_states, aggregation.offset) };
        aggregation.located(tally.tally(args, group_bytes, counts, states))
    }

    /// Lets the states of a `first`/`last` aggregate (`aggregation.end.is_some()` and
    /// `aggregation.aggregate.takes().is_some()`) have the winning end row of each run in `runs`,
    /// batching column picks and aggregate updates in chunks of [`BATCH_ROWS`] runs.
    ///
    /// # Safety
    /// As for [`Values::add_to_one`], and every range in `runs.ranges` is non-empty and within
    /// `0..input.rows`.
    pub unsafe fn add_end_runs(
        &mut self,
        spec: &GroupSpec,
        aggregation: &Aggregation,
        input: &GroupInput,
        Runs { ranges, states, offset }: Runs,
        order: Order,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let aggregate = &aggregation.aggregate;
        let state_off = offset as u64 + aggregation.offset;
        let col_idx = aggregation.args.first().copied().unwrap_or(u32::MAX) as usize;
        for (chunk_ranges, chunk_states) in ranges.chunks(BATCH_ROWS).zip(states.chunks(BATCH_ROWS))
        {
            let count = chunk_ranges.len();
            self.picked_tokens.clear();
            self.picked_tokens.reserve(count)?;
            for range in chunk_ranges {
                let row = if order.is_at_start {
                    range.start
                } else {
                    range.end - 1
                };
                self.picked_tokens.push(order.token(row))?;
            }
            let picked_rows = chunk_ranges.iter().map(|range| {
                if order.is_at_start {
                    range.start
                } else {
                    range.end - 1
                }
            });
            // SAFETY: forwarded to the caller. Picked values and tokens stay valid across `update`.
            unsafe {
                self.pick(spec, aggregation, input, None, picked_rows)?;
                let [value, token] = &mut self.pair;
                if let Some(picked) = self.columns.get(col_idx).and_then(Column::picked) {
                    lend(picked, value);
                }
                token.borrow(
                    self.picked_tokens.as_ptr() as *const u8,
                    self.picked_tokens.len(),
                    false,
                );
                let states = States::new(chunk_states, state_off);
                aggregation.located(aggregate.update(&self.pair, Sel::All(count), states, heap))?;
            }
        }
        Ok(())
    }

    /// The arguments of an aggregate that [`Values::read_args`] read, and the order tokens.
    pub fn args(&self, aggregation: &Aggregation) -> &[Vector] {
        self.args.get(aggregation.arg_range()).unwrap_or_default()
    }

    /// Lets `state` have the row of `rows` that is nearest to the end the aggregate keeps a row
    /// of: it looks at the rows from that end on, and only until none can win.
    ///
    /// # Safety
    /// As for [`Values::add_to_one`].
    #[allow(clippy::too_many_arguments)]
    unsafe fn add_end(
        &mut self,
        spec: &GroupSpec,
        aggregation: &Aggregation,
        input: &GroupInput,
        rows: Rows,
        order: Order,
        state: State,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let aggregate = &aggregation.aggregate;
        let mut left = 0..rows.len();
        let mut count = 1;
        while !left.is_empty() {
            let (next, nearest) = if order.is_at_start {
                let next = left.start..left.end.min(left.start + count);
                left.start = next.end;
                (next.clone(), next.start)
            } else {
                let next = left.end.saturating_sub(count).max(left.start)..left.end;
                left.end = next.start;
                (next.clone(), next.end - 1)
            };
            if aggregate.is_settled(state, order.token(rows.row(nearest)) as i64) {
                break;
            }
            self.picked_tokens.clear();
            self.picked_tokens
                .extend(next.clone().map(|place| order.token(rows.row(place))))?;
            let picked = next.clone().map(|place| rows.row(place));
            let run = match rows {
                Rows::Run(from, _) => Some(from + next.start),
                Rows::Listed(_) => None,
            };
            // SAFETY: forwarded to the caller. Values and tokens stay until the next round.
            unsafe {
                self.pick(spec, aggregation, input, run, picked)?;
                let [value, token] = &mut self.pair;
                let column = aggregation.args.first().copied().unwrap_or(u32::MAX);
                let column = self.columns.get(column as usize);
                if let Some(picked) = column.and_then(Column::picked) {
                    lend(picked, value);
                }
                let tokens = &self.picked_tokens;
                token.borrow(tokens.as_ptr() as *const u8, tokens.len(), false);
            }
            let added = aggregate.update_all(&self.pair, Sel::All(next.len()), state, heap);
            aggregation.located(added)?;
            count = (count * GROWTH).min(BATCH_ROWS);
        }
        Ok(())
    }

    /// Reads the first argument of an aggregate for some rows only: those from the row `run`
    /// on, or else `rows`.
    ///
    /// # Safety
    /// As for [`Values::add_to_one`].
    unsafe fn pick(
        &mut self,
        spec: &GroupSpec,
        aggregation: &Aggregation,
        input: &GroupInput,
        run: Option<usize>,
        rows: impl ExactSizeIterator<Item = usize>,
    ) -> KernelResult<()> {
        let index = aggregation.args.first().copied().unwrap_or(u32::MAX) as usize;
        let (Some(column), Some(own)) = (self.columns.get_mut(index), spec.inputs.get(index))
        else {
            return Err(KernelError::invalid("an aggregate without its value"));
        };
        let (count, desc) = (rows.len(), desc_of(input, own)?);
        let desc = match run {
            Some(first) => column_from(desc, first)?,
            None => {
                self.index.clear();
                // SAFETY: the index of a column has an entry for each row (caller).
                self.index
                    .extend(rows.map(|row| unsafe { row_of(desc, row) }))?;
                ColumnDesc { index: self.index.as_ptr() as u64, ..*desc }
            }
        };
        let picked = match &mut column.picked {
            Some(picked) => picked,
            none => {
                let allocator = self.tokens.allocator();
                none.insert(Box::try_new_in(own.reader(allocator)?, allocator.clone())?)
            }
        };
        // SAFETY: forwarded to the caller.
        unsafe { picked.load(&desc, own.column, count, self.tier) }
    }

    /// The values that [`Values::pick`] read.
    fn picked(&self, aggregation: &Aggregation) -> Option<&Vector> {
        let column = aggregation.args.first().copied()?;
        self.columns.get(column as usize)?.picked()
    }

    /// Reads the arguments of an aggregate from the argument `first` on, and the tokens.
    ///
    /// # Safety
    /// As for [`Values::add_to_one`].
    pub unsafe fn read_args(
        &mut self,
        spec: &GroupSpec,
        aggregation: &Aggregation,
        input: &GroupInput,
        first: usize,
    ) -> KernelResult<()> {
        let range = aggregation.arg_range();
        grow(&mut self.args, range.end, spec.arg_count())?;
        for (arg, &index) in aggregation.args.iter().enumerate().skip(first) {
            // SAFETY: forwarded to the caller. The reader keeps the values until the next batch.
            unsafe {
                self.read(spec, input, index as usize)?;
                let column = self.columns.get(index as usize);
                if let (Some(column), Some(vector)) = (column, self.args.get_mut(range.start + arg))
                {
                    lend(column.reader.vector(), vector);
                }
            }
        }
        if aggregation.reads_tokens {
            let tokens = match input.tokens {
                Tokens::Each(_) => input.tokens.list(input.rows, &mut self.tokens)?,
                _ if self.has_tokens => &self.tokens,
                _ => input.tokens.list(input.rows, &mut self.tokens)?,
            };
            self.has_tokens = true;
            if let Some(vector) = self.args.get_mut(range.end - 1) {
                *vector = Vector::new(size_of::<u64>());
                // SAFETY: the tokens stay until the next batch.
                unsafe { vector.borrow(tokens.as_ptr() as *const u8, tokens.len(), false) };
            }
        }
        Ok(())
    }

    /// Attempts dictionary-accelerated `COUNT(DISTINCT)` for [`Values::add_to_one`].
    ///
    /// - When `is_ungrouped` is `true`, uses [`DictSeenBits`] so repeated local codes skip
    ///   string reads and `Set` probing in 1 L1 bit-test.
    /// - When `is_ungrouped` is `false` (grouped cluster or `StreamGroupBy` bucket) and `VARCHAR`,
    ///   uses [`DictWordCache`] to skip per-row hashing and duplicate string copies.
    ///
    /// Returns `Ok(true)` if handled, or `Ok(false)` to fall back (when `dict_len` exceeds
    /// [`MAX_DICT_CACHE_ENTRIES`] or for fixed-width multi-group runs).
    ///
    /// # Safety
    /// As for [`Values::add_to_one`].
    #[allow(clippy::too_many_arguments)]
    unsafe fn try_add_dict_to_one(
        &mut self,
        spec: &GroupSpec,
        aggregation: &Aggregation,
        agg_idx: usize,
        own: &InputColumn,
        desc: &ColumnDesc,
        kind: CountDistinctKind,
        input: &GroupInput,
        rows: Rows,
        state_addr: u64,
        is_ungrouped: bool,
        state: State,
        heap: &mut Heap,
    ) -> KernelResult<bool> {
        let (sliced, parse_rows, sel) = match rows {
            Rows::Run(from, to) => {
                let len = to - from;
                let sliced = if from == 0 {
                    *desc
                } else {
                    column_from(desc, from)?
                };
                (sliced, len, Sel::All(len))
            }
            Rows::Listed(list) => (*desc, input.rows, Sel::Rows(list)),
        };
        // SAFETY: forwarded to the caller.
        let dict = unsafe { DictInput::parse(&sliced, own.column, own.ty, parse_rows, sel) }?;
        if dict.dict_len > MAX_DICT_CACHE_ENTRIES {
            return Ok(false);
        }
        if !is_ungrouped {
            let CountDistinctKind::Varchar = kind else {
                return Ok(false);
            };
            let allocator = self.tokens.allocator();
            let dict_agg = ensure_dict_agg(&mut self.dict_agg, allocator)?;
            let cache = ensure_dict_cache(&mut dict_agg.caches, spec, agg_idx)?;
            // SAFETY: forwarded to the caller.
            let res = unsafe {
                add_dict_varchar_grouped(&dict, own.column, sel, state, &mut cache.words, heap)
            };
            aggregation.located(res)?;
            return Ok(true);
        }
        if sel.is_empty() {
            return Ok(true);
        }
        let allocator = self.tokens.allocator();
        let dict_agg = ensure_dict_agg(&mut self.dict_agg, allocator)?;
        let cache = ensure_dict_cache(&mut dict_agg.caches, spec, agg_idx)?;
        cache
            .seen
            .prepare(dict.dict_id, dict.dict_len, state_addr)?;
        dict_agg.unseen.clear();

        let dict_len = dict.dict_len;
        let seen = &mut cache.seen;
        let unseen = &mut dict_agg.unseen;

        let scan_res = match (sel, &dict.mapping) {
            (_, Mapping::Empty) => Ok(()),
            (_, &Mapping::Shared(physical)) => {
                let code = dict.code_at_physical(physical);
                if (code as u32) < dict_len {
                    if !seen.test(code as u32) {
                        if let Err(err) = unseen.push(code as u32) {
                            seen.rollback_u32(unseen);
                            Err(err.into())
                        } else {
                            seen.set(code as u32);
                            Ok(())
                        }
                    } else {
                        Ok(())
                    }
                } else if code == -1 {
                    Ok(())
                } else {
                    Err(DictInput::invalid_code(
                        own.column, physical, code, dict_len,
                    ))
                }
            }
            (Sel::All(count), &Mapping::Run { start, step: 1 }) => {
                let start = start as usize;
                let codes = dict.codes_slice(start, count);
                let mut res = Ok(());
                for (i, &code) in codes.iter().enumerate() {
                    if (code as u32) < dict_len {
                        if !seen.test(code as u32) {
                            if let Err(err) = unseen.push(code as u32) {
                                seen.rollback_u32(unseen);
                                res = Err(err.into());
                                break;
                            }
                            seen.set(code as u32);
                        }
                    } else if code != -1 {
                        seen.rollback_u32(unseen);
                        res = Err(DictInput::invalid_code(
                            own.column,
                            start + i,
                            code,
                            dict_len,
                        ));
                        break;
                    }
                }
                res
            }
            _ => sel.try_for_each(|row| {
                let physical = dict.mapping.physical(row);
                let code = dict.code_at_physical(physical);
                if (code as u32) < dict_len {
                    if !seen.test(code as u32) {
                        if let Err(err) = unseen.push(code as u32) {
                            seen.rollback_u32(unseen);
                            return Err(err.into());
                        }
                        seen.set(code as u32);
                    }
                    Ok(())
                } else if code == -1 {
                    Ok(())
                } else {
                    seen.rollback_u32(unseen);
                    Err(DictInput::invalid_code(
                        own.column, physical, code, dict_len,
                    ))
                }
            }),
        };
        scan_res?;

        if !dict_agg.unseen.is_empty() {
            // SAFETY: forwarded to the caller.
            let add_res = unsafe {
                match kind {
                    CountDistinctKind::Varchar => {
                        add_dict_varchar_unseen(&dict_agg.unseen, &dict, own.column, state, heap)
                    }
                    CountDistinctKind::Fixed(ty) => {
                        add_dict_fixed_unseen(ty, &dict_agg.unseen, &dict, state, heap)
                    }
                }
            };
            if let Err(err) = add_res {
                dict_agg.caches[agg_idx].seen.rollback_u32(&dict_agg.unseen);
                return aggregation.located(Err(err));
            }
        }
        Ok(true)
    }

    /// Reads a column, unless it is.
    ///
    /// # Safety
    /// As for [`Values::add_to_one`].
    unsafe fn read(
        &mut self,
        spec: &GroupSpec,
        input: &GroupInput,
        index: usize,
    ) -> KernelResult<()> {
        let (Some(column), Some(own)) = (self.columns.get_mut(index), spec.inputs.get(index))
        else {
            return Err(KernelError::invalid(format!(
                "no column {index} of an aggregate"
            )));
        };
        if !column.is_read {
            let desc = desc_of(input, own)?;
            // SAFETY: forwarded to the caller.
            unsafe { column.reader.load(desc, own.column, input.rows, self.tier) }?;
            column.is_read = true;
        }
        Ok(())
    }
}

/// Adds vectors to `vectors`, which gets room for `most` with the first, until there are `count`.
fn grow(vectors: &mut AcVec<Vector>, count: usize, most: usize) -> KernelResult<()> {
    if vectors.capacity() == 0 && count > 0 {
        *vectors = AcVec::with_capacity_in(most, vectors.allocator().clone())?;
    }
    while vectors.len() < count {
        vectors.push(Vector::new(0))?;
    }
    Ok(())
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum CountDistinctKind {
    Varchar,
    Fixed(SqlType),
}

/// Identifies an exact growing single-argument `COUNT(DISTINCT)` aggregation eligible for
/// dictionary acceleration (`DistinctText<Utf8, _>` or nullable fixed-width `Distinct<T>`).
fn count_distinct_kind(
    spec: &GroupSpec,
    aggregation: &Aggregation,
) -> Option<(usize, CountDistinctKind)> {
    if !aggregation.is_count_distinct
        || aggregation.aggregate.is_morsel_ordered()
        || !aggregation.aggregate.grows()
        || aggregation.reads_tokens
        || aggregation.args.len() != 1
    {
        return None;
    }
    let arg_idx = aggregation.args[0] as usize;
    let own = spec.inputs.get(arg_idx)?;
    if own.is_null_only {
        return None;
    }
    // `SHORT` has no SQL NULL (`code == -1` materializes as `0i16` and counts as a distinct
    // value), so exclude it from the NULL-skipping `DictSeenBits` path.
    let kind = match own.ty.tag() {
        tag::VARCHAR => CountDistinctKind::Varchar,
        tag::INT
        | tag::IPV4
        | tag::LONG
        | tag::DATE
        | tag::TIMESTAMP
        | tag::UUID
        | tag::LONG256 => CountDistinctKind::Fixed(own.ty),
        _ => return None,
    };
    Some((arg_idx, kind))
}

/// Returns the index of `aggregation` inside `spec.aggregations` in O(1).
fn agg_index(spec: &GroupSpec, aggregation: &Aggregation) -> Option<usize> {
    let base = spec.aggregations.as_ptr() as usize;
    let ptr = aggregation as *const Aggregation as usize;
    let offset = ptr.checked_sub(base)?;
    let size = size_of::<Aggregation>();
    if !offset.is_multiple_of(size) {
        return None;
    }
    let idx = offset / size;
    (idx < spec.aggregations.len() && std::ptr::eq(&spec.aggregations[idx], aggregation))
        .then_some(idx)
}

/// Lazily boxes [`DictAggState`] on first `layout::DICT` `COUNT(DISTINCT)` batch.
fn ensure_dict_agg<'a>(
    slot: &'a mut Option<Box<DictAggState, QdbAllocator>>,
    allocator: &QdbAllocator,
) -> KernelResult<&'a mut DictAggState> {
    match slot {
        Some(state) => Ok(state),
        none => Ok(none.insert(Box::try_new_in(
            DictAggState::new(allocator),
            allocator.clone(),
        )?)),
    }
}

/// Lazily initializes `caches` to `spec.aggregations.len()` and returns slot `agg_idx`.
fn ensure_dict_cache<'a>(
    caches: &'a mut AcVec<DictAggCache>,
    spec: &GroupSpec,
    agg_idx: usize,
) -> KernelResult<&'a mut DictAggCache> {
    if caches.len() < spec.aggregations.len() {
        let allocator = caches.allocator().clone();
        caches.resize_with(spec.aggregations.len(), || DictAggCache::new(&allocator))?;
    }
    caches
        .get_mut(agg_idx)
        .ok_or_else(|| KernelError::invalid(format!("no dict cache for aggregate {agg_idx}")))
}

/// How the order tokens of a batch follow from the places of its rows, and which end of it an
/// aggregate keeps a row of.
#[derive(Copy, Clone)]
pub(super) struct Order {
    first: u64,
    is_down: bool,
    is_at_start: bool,
}

impl Order {
    /// None for rows in any order.
    fn of(tokens: Tokens, is_last: bool) -> Option<Self> {
        let (first, is_down) = match tokens {
            Tokens::From(first) => (first, false),
            Tokens::Down(first) => (first, true),
            Tokens::Each(_) => return None,
        };
        Some(Self { first, is_down, is_at_start: is_last == is_down })
    }

    fn token(self, row: usize) -> u64 {
        if self.is_down {
            self.first.wrapping_sub(row as u64)
        } else {
            self.first.wrapping_add(row as u64)
        }
    }
}

fn desc_of<'a>(input: &GroupInput<'a>, column: &InputColumn) -> KernelResult<&'a ColumnDesc> {
    let index = column.column;
    let desc = input.columns.get(index as usize);
    desc.ok_or_else(|| KernelError::invalid(format!("a batch without its column {index}")))
}

/// The row of a column that `row` of its batch is.
///
/// # Safety
/// The batch has the row, and the index of the column, if there is one, an entry for it.
unsafe fn row_of(column: &ColumnDesc, row: usize) -> i32 {
    match column.index {
        0 => column.identity_start + column.identity_step * row as i32,
        // SAFETY: forwarded to the caller.
        index => unsafe { (index as *const i32).add(row).read_unaligned() },
    }
}

/// Lends `target` the values of `own`.
///
/// # Safety
/// No one reads `target` once the values are gone.
unsafe fn lend(own: &Vector, target: &mut Vector) {
    *target = Vector::new(own.room_width());
    // SAFETY: forwarded to the caller.
    unsafe { target.alias(own) };
}

/// Lends `target` the values that `all` has for `rows`, for as long as it has them.
fn lend_rows(all: &Vector, rows: Range<usize>, target: &mut Vector) {
    let values = all.bytes();
    let (from, count) = if all.is_scalar() {
        (0, all.rows())
    } else {
        (rows.start * all.width(), rows.len())
    };
    let values = values.get(from..from + count * all.width());
    let values = values.unwrap_or_default();
    *target = Vector::new(all.room_width());
    // SAFETY: the values stay until the next batch, and `all` is as aligned as they are wide.
    unsafe {
        if all.is_compact() {
            target.borrow_compact(values.as_ptr(), count, all.is_scalar());
        } else {
            target.borrow(values.as_ptr(), count, all.is_scalar());
        }
    }
    target.set_symbols(all.symbols().copied());
}
