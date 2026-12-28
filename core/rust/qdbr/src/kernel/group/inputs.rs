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
use crate::kernel::expr::vector::Sel;
use crate::kernel::group::clusters::{Calls, Clusters, Way};
use crate::kernel::group::spec::{Aggregation, GroupSpec};
use crate::kernel::group::values::{before, Rows, Values};
use crate::kernel::key_runs::{Starts, Told};
use crate::kernel::lists::{room_for, Excess, Renew};
use crate::kernel::row_store::{ColumnReader, RowArray};
use crate::kernel::simd::{Tier, CHUNK};
use crate::kernel::tokens::Tokens;
use std::ops::Range;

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
    /// The runs of numbered rows, and the address of the states of each.
    ranges: AcVec<Range<usize>>,
    states: AcVec<u64>,
    /// The addresses of the states of the others. As long as the largest selection yet.
    addresses: AcVec<u64>,
}

impl Renew for Route {
    fn renew(&mut self, excess: &mut Excess) {
        self.clusters.renew(excess);
        self.ranges.renew(excess);
        self.states.renew(excess);
        self.addresses.renew(excess);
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
        }
    }

    /// Finds how the rows of `sel`, which `calls` read, get to `target`.
    fn find(&mut self, calls: Calls, sel: Sel, target: Target) -> KernelResult<()> {
        self.clusters.clear();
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
                    _ => {
                        let addresses = room_for(rows, &mut self.addresses)?;
                        states.address_all(self.tier, numbers, addresses);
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
            }
            (Sel::Rows(rows), _) => {
                let addresses = room_for(rows.len(), &mut self.addresses)?;
                for (address, &row) in addresses.iter_mut().zip(rows) {
                    *address = target.of(row as usize);
                }
            }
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
            Calls::new(calls.map(|call| (call.aggregate.wait(), call.takes_ranges())))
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
        let Self { values, kept, calls, route, .. } = self;
        // the condition whose rows have the route, none for all rows, and the aggregates it is for:
        // others have a condition that all rows meet
        let mut routed: Option<(Option<u32>, Calls)> = None;
        let mut first: Option<(CellError, u32)> = None;
        for &at in spec.by_condition.iter() {
            let (aggregation, heap) = match heaps.get_mut(at as usize) {
                Some(heap) => (&spec.aggregations[at as usize], heap),
                None => return Err(KernelError::invalid("an aggregate without a heap")),
            };
            let kept = aggregation.condition.and_then(|at| kept.get(at as usize));
            let calls = kept.map_or(*calls, |kept| kept.calls);
            let kept = kept.filter(|kept| kept.count < input.rows);
            let sel = kept.map_or(Sel::All(input.rows), |kept| {
                Sel::Rows(kept.rows.get(..kept.count).unwrap_or_default())
            });
            if sel.is_empty() {
                continue;
            }
            let condition = kept.and(aggregation.condition);
            let is_routed = |(of, others)| of == condition && calls.follow(others);
            if !routed.is_some_and(is_routed) {
                route.find(calls, sel, target)?;
                routed = Some((condition, calls));
            }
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
                    continue;
                }
                if let Some(group) = target.single(aggregation) {
                    let rows = match sel {
                        Sel::All(rows) => Rows::Run(0, rows),
                        Sel::Rows(rows) => Rows::Listed(rows),
                    };
                    values.add_to_one(spec, aggregation, input, rows, group, true, heap)?;
                    continue;
                }
                if let Some(runs) = route.runs(target) {
                    values.add_to_runs(spec, aggregation, input, runs)?;
                    continue;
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
        }
        Ok(first.map(|(error, _)| error))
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
