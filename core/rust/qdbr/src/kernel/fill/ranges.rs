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
//! The rows of data of a FILL with keys while threads read its output: a range of them goes once
//! the parts that read it began, and only the last value of each key lasts longer.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::types::SqlType;
use crate::kernel::fill::columns::{Column, Data, State, StateTexts};
use crate::kernel::fill::link::{Linked, Start};
use crate::kernel::fill::order::{Group, Plan};
use crate::kernel::fill::shape::{Cut, Shape};
use crate::kernel::fill::spec::FillSpec;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::rounds::lock;
use crate::kernel::row_store::{HeldTexts, SharedTexts};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// Maximum memory budget for precomputed lock-free [`StepStates`] on single-block fills.
pub(super) const STEP_STATE_BUDGET: usize = if cfg!(test) { 4 << 20 } else { 32 << 20 };

/// Immutable flat boundary states for all steps of a single-block FILL (`shape.blocks == 1`),
/// enabling lock-free O(1) [`Ranges::enter`] without `Mutex<Chain>` serialization.
///
/// For each carried column `c`, `columns[c]` holds `steps * keys` values laid out as
/// `[step 0: keys 0..keys, step 1: keys 0..keys, ...]`.
pub(super) struct StepStates {
    columns: AcVec<Column>,
    steps: usize,
    keys: usize,
    texts: Option<HeldTexts>,
}

impl StepStates {
    /// Builds the flat step boundary table in a single O(steps * keys) pass over `data`.
    /// Returns `Ok(None)` when the fixed table or copied carried variable-width texts exceed
    /// [`STEP_STATE_BUDGET`] (or the query memory limit share), letting the caller fall back to
    /// [`Chain`].
    ///
    /// # Safety
    /// All variable-width texts referenced by `start` and `data` are readable for the call.
    pub(super) unsafe fn try_new(
        plan: Plan,
        cuts: &[Cut],
        data: &[Arc<Data, QdbAllocator>],
        start: Option<&Start>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Option<Self>> {
        let Plan { spec, shape, has_failed, .. } = plan;
        let carried = spec.carried(has_failed);
        if carried.is_empty() || shape.blocks != 1 {
            return Ok(None);
        }
        let Ok(steps) = usize::try_from(shape.steps()) else {
            return Ok(None);
        };
        let keys = shape.keys as usize;
        if steps <= 1 || keys == 0 {
            return Ok(None);
        }
        let carried_row_bytes: usize = carried
            .iter()
            .map(|c| {
                spec.columns
                    .get(c.column as usize)
                    .and_then(|ty| ty.vector_width())
                    .unwrap_or(size_of::<i64>())
            })
            .sum();
        let Some(total_cells) = steps.checked_mul(keys) else {
            return Ok(None);
        };
        let Some(table_bytes) = total_cells.checked_mul(carried_row_bytes) else {
            return Ok(None);
        };
        let budget = allocator
            .query_limit()
            .map_or(STEP_STATE_BUDGET, |limit| STEP_STATE_BUDGET.min(limit / 4));
        if table_bytes > budget || !allocator.has_room(table_bytes) {
            return Ok(None);
        }

        let mut cur = match start {
            Some(start) => State::copy_in(&start.state, allocator)?,
            None => State::nulls(spec, has_failed, keys, allocator)?,
        };
        let has_var_carried = cur.columns.iter().any(|col| col.ty.is_variable());
        let mut shared_texts = if has_var_carried {
            Some(SharedTexts::new(allocator)?)
        } else {
            None
        };
        if let Some(texts) = shared_texts.as_mut() {
            for col in cur.columns.iter().filter(|col| col.ty.is_variable()) {
                // SAFETY: forwarded to the caller.
                unsafe { col.move_to(texts.arena_mut(), 0..keys as u32) }?;
            }
            if table_bytes.saturating_add(texts.arena().taken()) > budget {
                return Ok(None);
            }
        }

        let mut columns = AcVec::with_capacity_in(carried.len(), allocator.clone())?;
        for own in carried {
            let ty = spec
                .columns
                .get(own.column as usize)
                .copied()
                .unwrap_or(SqlType::LONG);
            columns.push(Column::with_room(ty, total_cells, allocator)?)?;
        }

        let mut range_idx = 0usize;
        let mut group_idx = 0usize;
        for step in 0..steps {
            for (dst, src) in columns.iter_mut().zip(cur.columns.iter()) {
                dst.append(src.bytes(0..keys))?;
            }
            if step + 1 == steps {
                break;
            }
            let step_u64 = step as u64;
            while cuts
                .get(range_idx + 1)
                .is_some_and(|cut| cut.part <= step_u64)
            {
                range_idx += 1;
                group_idx = 0;
            }
            let Some(range_data) = data.get(range_idx) else {
                continue;
            };
            while range_data
                .groups
                .get(group_idx)
                .is_some_and(|group| group.step < step_u64)
            {
                group_idx += 1;
            }
            let Some(group) = range_data
                .groups
                .get(group_idx)
                .filter(|group| group.step == step_u64 && group.block == 0)
            else {
                continue;
            };
            let first = group_idx
                .checked_sub(1)
                .and_then(|at| range_data.groups.get(at))
                .map_or(0, |it| it.end);
            let rows = range_data
                .lasts
                .get(first as usize..group.end as usize)
                .unwrap_or_default();
            let pairs = rows.iter().filter_map(|&row| {
                let key = range_data.keys.get(row as usize)?;
                Some((*key, row))
            });
            cur.read(spec, range_data, carried, pairs.clone())?;
            if let Some(texts) = shared_texts.as_mut() {
                for col in cur.columns.iter().filter(|col| col.ty.is_variable()) {
                    // SAFETY: forwarded to the caller; texts of `range_data` stay live for the call.
                    unsafe { col.move_to(texts.arena_mut(), pairs.clone().map(|(k, _)| k)) }?;
                }
                if table_bytes.saturating_add(texts.arena().taken()) > budget {
                    return Ok(None);
                }
            }
        }

        let texts = shared_texts
            .filter(|texts| texts.arena().taken() > 0)
            .map(|texts| texts.hold());
        Ok(Some(Self { columns, steps, keys, texts }))
    }

    /// Lock-free O(1) read of the carried boundary state at the start of `step` into `own`.
    fn load(
        &self,
        step: u64,
        allocator: &QdbAllocator,
        own: &mut Option<State>,
    ) -> KernelResult<()> {
        let step = usize::try_from(step)
            .ok()
            .filter(|&s| s < self.steps)
            .ok_or_else(|| KernelError::invalid(format!("no step {step} of a FILL")))?;
        let start = step * self.keys;
        let range = start..start + self.keys;
        match own {
            Some(state) if state.columns.len() == self.columns.len() => {
                let reuse_in_place = state.keys() == self.keys;
                for (dst, src) in state.columns.iter_mut().zip(self.columns.iter()) {
                    if reuse_in_place {
                        dst.write(0, src.bytes(range.clone()));
                    } else {
                        dst.renew(&mut Excess::new(0));
                        dst.append(src.bytes(range.clone()))?;
                    }
                }
                state.texts.clone_from(&self.texts);
            }
            slot => {
                let mut columns = AcVec::with_capacity_in(self.columns.len(), allocator.clone())?;
                for src in self.columns.iter() {
                    let mut col = Column::with_room(src.ty, self.keys, allocator)?;
                    col.append(src.bytes(range.clone()))?;
                    columns.push(col)?;
                }
                *slot = Some(State { columns, texts: self.texts.clone() });
            }
        }
        Ok(())
    }
}

/// The rows of data of a range of parts.
struct Range {
    first_part: u64,
    /// `None` once nobody needs them any more.
    data: Mutex<Option<Arc<Data, QdbAllocator>>>,
    /// The parts that no reader began yet, and the chains that did not pass the range.
    waiting: AtomicU64,
}

/// The last values of the keys of a block from step to step.
struct Chain {
    /// The step before whose rows `state` is.
    step: u64,
    /// Whether the reader of that step has taken it.
    is_taken: bool,
    /// The range of the rows of that step.
    range: usize,
    /// `None` until the first reader comes.
    state: Option<State>,
    /// Its texts, when there are several ranges.
    texts: Option<StateTexts>,
    /// What the readers of earlier steps still have to take, by their steps.
    left: AcVec<(u64, Option<State>)>,
}

pub(super) struct Ranges {
    ranges: AcVec<Range>,
    /// Immutable lock-free boundary states for single-block multi-step parallel fills within budget.
    step_states: Option<StepStates>,
    /// By block, none when no row reads those before it, when `step_states` is present, or when
    /// only a single step exists. Each, or the error that broke it.
    chains: AcVec<Mutex<KernelResult<Chain>>>,
    /// By block when there are lines.
    linked: AcVec<Linked>,
    has_failed: bool,
}

impl Ranges {
    /// `cuts` has the start of each of `data`.
    pub fn new(
        plan: Plan,
        cuts: &[Cut],
        data: &[Arc<Data, QdbAllocator>],
        linked: AcVec<Linked>,
        drivers: usize,
    ) -> KernelResult<Self> {
        let Plan { spec, shape, has_failed, .. } = plan;
        let allocator = linked.allocator().clone();
        let has_carried = !spec.carried(false).is_empty();
        let needs_carry_between_steps = has_carried && shape.steps() > 1;
        let step_states = if needs_carry_between_steps && shape.blocks == 1 && drivers > 1 {
            let start = linked.first().map(|l| &l.start);
            // SAFETY: all source data and linked texts stay live during `Ranges::new`.
            match unsafe { StepStates::try_new(plan, cuts, data, start, &allocator) } {
                Ok(states) => states,
                Err(error) if error.is_out_of_memory() => None,
                Err(error) => return Err(error),
            }
        } else {
            None
        };
        let mut chains = AcVec::new_in(allocator.clone());
        if needs_carry_between_steps && step_states.is_none() {
            for _ in 0..shape.blocks {
                chains.push(Mutex::new(Ok(Chain {
                    step: 0,
                    is_taken: false,
                    range: 0,
                    state: None,
                    texts: None,
                    left: AcVec::new_in(allocator.clone()),
                })))?;
            }
        }
        let mut ranges = AcVec::with_capacity_in(data.len(), allocator)?;
        let ends = cuts.iter().skip(1).map(|cut| cut.part).chain([shape.parts]);
        for ((cut, end), data) in cuts.iter().zip(ends).zip(data) {
            ranges.push(Range {
                first_part: cut.part,
                data: Mutex::new(Some(Arc::clone(data))),
                waiting: AtomicU64::new(end - cut.part + chains.len() as u64),
            })?;
        }
        Ok(Self { ranges, step_states, chains, linked, has_failed })
    }

    #[cfg(test)]
    pub(super) fn has_step_states(&self) -> bool {
        self.step_states.is_some()
    }

    /// The rows of data of the range with the part `part`, whose reader begins it, and whether
    /// it is the first part of the range.
    pub fn begin(&self, part: u64) -> KernelResult<(Arc<Data, QdbAllocator>, bool)> {
        let at = self
            .ranges
            .partition_point(|range| range.first_part <= part);
        let range = at.checked_sub(1).and_then(|at| self.ranges.get(at));
        let range =
            range.ok_or_else(|| KernelError::invalid(format!("no part {part} of a FILL")))?;
        let data = range.data()?;
        range.leave()?;
        Ok((data, range.first_part == part))
    }

    /// What the first row of a block reads besides the rows of data, for lines alone.
    pub fn start(&self, block: u32) -> Option<&Start> {
        self.linked.get(block as usize).map(|linked| &linked.start)
    }

    /// Writes to `own` what the rows of a step of a block read of the steps before.
    pub fn enter(
        &self,
        spec: &FillSpec,
        shape: &Shape,
        block: u32,
        step: u64,
        allocator: &QdbAllocator,
        own: &mut Option<State>,
    ) -> KernelResult<()> {
        if spec.carried(false).is_empty() {
            return Ok(());
        }
        if let Some(step_states) = &self.step_states {
            return step_states.load(step, allocator, own);
        }
        if self.chains.is_empty() {
            // Single-step output: step 0 reads only the initial state without any lock.
            if step != 0 {
                return Err(KernelError::invalid(format!("no step {step} of a FILL")));
            }
            if let Some(start) = self.start(block) {
                match own {
                    Some(own) if own.columns.len() == start.state.columns.len() => {
                        own.set(&start.state)?
                    }
                    own => *own = Some(State::copy_in(&start.state, allocator)?),
                }
            } else {
                let keys = shape.keys_of(block).len as usize;
                let cols = spec.carried(self.has_failed).len();
                match own {
                    Some(own) if own.columns.len() == cols => {
                        own.texts = None;
                        for column in own.columns.iter_mut() {
                            column.resize_nulls(keys)?;
                        }
                    }
                    own => *own = Some(State::nulls(spec, self.has_failed, keys, allocator)?),
                }
            }
            return Ok(());
        }
        let Some(chain) = self.chains.get(block as usize) else {
            return Ok(());
        };
        let mut chain = lock(chain)?;
        let result = match &mut *chain {
            Ok(chain) => self.go_to(spec, shape, (block, step), chain, allocator, own),
            Err(error) => Err(error.clone()),
        };
        if let Err(error) = &result {
            // some of its values may point at texts that go before it
            *chain = Err(error.clone());
        }
        result
    }

    /// Brings `chain` to the start of the step `step`, and writes to `own` what
    /// [`Ranges::enter`] returns.
    fn go_to(
        &self,
        spec: &FillSpec,
        shape: &Shape,
        (block, step): (u32, u64),
        chain: &mut Chain,
        allocator: &QdbAllocator,
        own: &mut Option<State>,
    ) -> KernelResult<()> {
        let Chain { step: next, is_taken, range, state, texts, left } = chain;
        let state = match state {
            Some(state) => state,
            none => {
                // the first step of the block may lie behind the first range
                self.go_on(shape, block, *next, range)?;
                none.insert(match self.start(block) {
                    Some(start) => State::copy(&start.state)?,
                    None => {
                        let keys = shape.keys_of(block).len as usize;
                        State::nulls(spec, self.has_failed, keys, left.allocator())?
                    }
                })
            }
        };
        if step < *next {
            let left = left.iter_mut().filter(|left| left.0 == step);
            let saved = left.filter_map(|left| left.1.take()).next();
            return match saved {
                Some(saved) => {
                    match own {
                        Some(own) if own.columns.len() == saved.columns.len() => own.set(&saved)?,
                        own => *own = Some(State::copy_in(&saved, allocator)?),
                    }
                    Ok(())
                }
                None => Err(KernelError::invalid("a part of a FILL that is read twice")),
            };
        }
        while *next < step {
            if !*is_taken {
                let copy = (*next, Some(State::copy(state)?));
                match left.iter_mut().find(|left| left.1.is_none()) {
                    Some(free) => *free = copy,
                    None => left.push(copy)?,
                }
            }
            self.pass(spec, shape, (block, *next), state, texts, *range)?;
            *next += 1;
            *is_taken = false;
            self.go_on(shape, block, *next, range)?;
        }
        *is_taken = true;
        match own {
            Some(own) if own.columns.len() == state.columns.len() => own.set(state)?,
            own => *own = Some(State::copy_in(state, allocator)?),
        }
        Ok(())
    }

    /// Has the chain of a block go on from `range` to the range with the rows of the step
    /// `step`, and leave those before it.
    fn go_on(&self, shape: &Shape, block: u32, step: u64, range: &mut usize) -> KernelResult<()> {
        let part = shape.part_at(step, block);
        while self
            .ranges
            .get(*range + 1)
            .is_some_and(|range| range.first_part <= part)
        {
            if let Some(range) = self.ranges.get(*range) {
                range.leave()?;
            }
            *range += 1;
        }
        Ok(())
    }

    /// Brings `state` from the start of the step `step` to its end.
    fn pass(
        &self,
        spec: &FillSpec,
        shape: &Shape,
        (block, step): (u32, u64),
        state: &mut State,
        texts: &mut Option<StateTexts>,
        range: usize,
    ) -> KernelResult<()> {
        let Some(range) = self.ranges.get(range) else {
            return Ok(());
        };
        let data = range.data()?;
        let place = |group: &Group| (group.step, group.block);
        let at = data
            .groups
            .partition_point(|group| place(group) < (step, block));
        let Some(group) = data
            .groups
            .get(at)
            .filter(|group| place(group) == (step, block))
        else {
            return Ok(());
        };
        let first = at
            .checked_sub(1)
            .and_then(|at| data.groups.get(at))
            .map_or(0, |it| it.end);
        let rows = data
            .lasts
            .get(first as usize..group.end as usize)
            .unwrap_or_default();
        let first_key = shape.keys_of(block).first;
        let pairs = rows.iter().filter_map(|&row| {
            let key = data.keys.get(row as usize)?;
            Some((key.wrapping_sub(first_key), row))
        });
        let carried = spec.carried(self.has_failed);
        match &*self.ranges {
            // its texts last as long as the state
            [_] => state.read(spec, &data, carried, pairs),
            _ => {
                let texts = match texts {
                    Some(texts) => texts,
                    // SAFETY: the texts of the start last as long as the fill.
                    none => none.insert(unsafe { state.own_texts() }?),
                };
                // SAFETY: the texts of the rows are in the range or last longer.
                unsafe { state.keep(spec, &data, carried, pairs, texts) }
            }
        }
    }
}

impl Range {
    fn data(&self) -> KernelResult<Arc<Data, QdbAllocator>> {
        let data = lock(&self.data)?;
        data.clone()
            .ok_or_else(|| KernelError::invalid("rows of a FILL that are read twice"))
    }

    /// Notes that one of those who wait for the rows has them, and frees them after the last.
    fn leave(&self) -> KernelResult<()> {
        if self.waiting.fetch_sub(1, Ordering::AcqRel) == 1 {
            drop(lock(&self.data)?.take());
        }
        Ok(())
    }
}
