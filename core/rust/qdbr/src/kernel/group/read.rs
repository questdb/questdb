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
//! Groups as columns of a batch.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::States;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::group::hash::Grouping;
use crate::kernel::group::spec::GroupSpec;
use crate::kernel::group::table::{address_run, GroupPart};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::progress::Progress;
use crate::kernel::row_store::{split_id, FailedCells, RowBatch, RowFetch};
use crate::kernel::BATCH_ROWS;
use std::sync::Arc;

/// Turns groups into columns of a batch: the keys, then the aggregates. A SYMBOL column has
/// no dictionary: the reader of the batch knows whose keys they are.
pub(crate) struct GroupColumns {
    /// The keys, by their index in the rows that hold them.
    keys: AcVec<u32>,
    /// The calls, by their place in [`GroupSpec::results`], each with memory where a result may lie
    /// until the batch is read.
    calls: AcVec<(u32, Heap)>,
    /// No cell of a key failed: the row did.
    no_errors: FailedCells,
}

impl Renew for GroupColumns {
    fn renew(&mut self, excess: &mut Excess) {
        self.calls.iter_mut().for_each(|(_, own)| own.renew(excess));
    }
}

impl GroupColumns {
    /// The columns at `picked` among those of the result, or all of them.
    pub fn new(
        spec: &GroupSpec,
        picked: Option<&[u32]>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let is_picked =
            |column: usize| picked.is_none_or(|picked| picked.contains(&(column as u32)));
        let fields = spec.keys.as_ref().map_or(&[][..], |key| &key.fields);
        let mut keys = AcVec::with_capacity_in(fields.len(), allocator.clone())?;
        let own = fields.iter().enumerate().filter(|(at, _)| is_picked(*at));
        keys.extend(own.map(|(_, &field)| field))?;
        let mut calls = AcVec::with_capacity_in(spec.results.len(), allocator.clone())?;
        let own = (0..spec.results.len()).filter(|call| is_picked(fields.len() + call));
        calls.extend(own.map(|call| (call as u32, Heap::new(allocator.clone()))))?;
        Ok(Self {
            keys,
            calls,
            no_errors: FailedCells::new(allocator),
        })
    }

    /// Adds the columns of the groups whose keys and states lie at `keys` and `states` to
    /// `batch`. With `is_far` the keys lie apart, see [`RowBatch::gather`].
    ///
    /// # Safety
    /// The addresses are those of groups of `spec` that no one writes.
    pub unsafe fn write(
        &mut self,
        spec: &GroupSpec,
        keys: &[u64],
        states: &[u64],
        is_far: bool,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        if let Some(key) = spec.keys.as_ref().filter(|_| !self.keys.is_empty()) {
            let failed = &self.no_errors;
            // SAFETY: forwarded to the caller.
            unsafe { batch.gather(&key.layout, &self.keys, keys, &[], failed, is_far) }?;
        }
        for (call, heap) in self.calls.iter_mut() {
            let results = &spec.results[*call as usize];
            let aggregation = spec.aggregations.get(results.aggregation as usize);
            let aggregation =
                aggregation.ok_or_else(|| KernelError::invalid("the results of no aggregation"))?;
            batch.compute(results.ty, 0, |out, errors| {
                // SAFETY: forwarded to the caller.
                let groups = unsafe { States::new(states, aggregation.offset) };
                results.located(match &results.finish {
                    Some(finish) => finish.finish(groups, out, heap, errors),
                    None => aggregation.aggregate.finish(groups, out, heap, errors),
                })
            })?;
        }
        Ok(())
    }
}

/// Reads the result of a hash GROUP BY: its parts, one after the other, or groups of any parts by
/// their ids. One per thread.
pub struct GroupReader {
    spec: Arc<GroupSpec, QdbAllocator>,
    columns: GroupColumns,
    keys: AcVec<u64>,
    states: AcVec<u64>,
    /// The part, and the groups of it that a batch returned.
    part: Option<(usize, usize)>,
    /// When true, copy external VARCHAR texts into each output batch so batches stay valid after
    /// the grouping is renewed or restarted per morsel.
    keeps_texts: bool,
}

impl Renew for GroupReader {
    fn renew(&mut self, excess: &mut Excess) {
        self.columns.renew(excess);
        self.keys.renew(excess);
        self.states.renew(excess);
        self.part = None;
    }
}

impl GroupReader {
    /// A reader of the columns at `picked` among those of the result, or of all of them.
    pub fn new(
        spec: Arc<GroupSpec, QdbAllocator>,
        picked: Option<&[u32]>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Ok(Self {
            columns: GroupColumns::new(&spec, picked, allocator)?,
            spec,
            keys: AcVec::new_in(allocator.clone()),
            states: AcVec::new_in(allocator.clone()),
            part: None,
            keeps_texts: false,
        })
    }

    /// Configures whether output batches copy external VARCHAR texts into their own arena.
    pub fn set_keep_texts(&mut self, keeps_texts: bool) {
        self.keeps_texts = keeps_texts;
    }

    /// Begins the part `part` of a result.
    pub fn begin(&mut self, part: usize) {
        self.part = Some((part, 0));
    }

    /// Returns the index of the active part started by [`GroupReader::begin`].
    pub(crate) fn active_part(&self) -> KernelResult<usize> {
        self.part
            .map(|(index, _)| index)
            .ok_or_else(|| KernelError::invalid("a reader of groups without a part"))
    }

    /// Writes the next groups of the part to `batch`: the keys, then the aggregates. Any
    /// number of readers may read any parts at once, but only one at a time reads a group whose
    /// aggregates keep memory for it: they put that in order to compute the result.
    ///
    /// # Safety
    /// The memory of the texts that the aggregates kept the address of is still there, and the
    /// grouping stays for as long as the batch is read.
    pub unsafe fn next(
        &mut self,
        grouping: &Grouping,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        let index = self
            .part
            .ok_or_else(|| KernelError::invalid("a reader of groups without a part"))?
            .0;
        let part = grouping.part(index)?;
        let part = GroupPart {
            run: part.run,
            first: part.first,
            groups: part.groups,
        };
        // SAFETY: forwarded to the caller.
        unsafe { self.next_part(&grouping.spec, part, batch) }
    }

    /// Writes the next groups of `part`, belonging to `spec`, to `batch`.
    ///
    /// # Safety
    /// As for [`GroupReader::next`], and `part` belongs to `spec`.
    pub(crate) unsafe fn next_part(
        &mut self,
        spec: &Arc<GroupSpec, QdbAllocator>,
        part: GroupPart,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        if !Arc::ptr_eq(&self.spec, spec) {
            return Err(KernelError::invalid("a reader of another GROUP BY"));
        }
        let (index, from) = self
            .part
            .ok_or_else(|| KernelError::invalid("a reader of groups without a part"))?;
        let rows = BATCH_ROWS.min(part.groups - from.min(part.groups));
        let (groups, first) = (part.run, part.first + from);
        if self.spec.keys.is_some() && !self.columns.keys.is_empty() {
            self.keys.resize(rows, 0)?;
            address_run(groups.key(first), groups.key_stride, &mut self.keys);
        }
        if !self.columns.calls.is_empty() {
            self.states.resize(rows, 0)?;
            address_run(groups.state(first), groups.state_stride, &mut self.states);
        }
        batch.clear();
        // SAFETY: the groups are complete; the rest is forwarded to the caller.
        unsafe {
            self.columns
                .write(&self.spec, &self.keys, &self.states, false, batch)?;
            if self.keeps_texts {
                batch.keep_texts()?;
                debug_assert!(batch.owns_all_varchar_texts());
            }
        }
        batch.end(rows, None)?;
        self.part = Some((index, from + rows));
        Ok(if from + rows < part.groups {
            Progress::HasOutput
        } else {
            Progress::NeedsInput
        })
    }

    /// Writes the groups added to `fetch` to `batch`. The id of a group has its part in place of a
    /// frame, and its place among those that [`GroupReader::next`] returns of the part.
    ///
    /// # Safety
    /// As for [`GroupReader::next`].
    pub unsafe fn fetch(
        &mut self,
        grouping: &Grouping,
        fetch: &mut RowFetch,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        if !Arc::ptr_eq(&self.spec, &grouping.spec) {
            return Err(KernelError::invalid("a reader of another GROUP BY"));
        }
        let Self { spec, columns, keys, states, keeps_texts, .. } = self;
        let keeps_texts = *keeps_texts;
        fetch.read_with(batch, |ids, batch| {
            let reads_keys = !columns.keys.is_empty();
            let reads_calls = !columns.calls.is_empty();
            if reads_keys {
                keys.resize(ids.len(), 0)?;
            }
            if reads_calls {
                states.resize(ids.len(), 0)?;
            }
            for (at, &id) in ids.iter().enumerate() {
                let (part, group) = split_id(id);
                let part = grouping.part(part)?;
                if group >= part.groups {
                    return Err(KernelError::invalid(format!(
                        "group {group} of {} of a part",
                        part.groups
                    )));
                }
                if reads_keys {
                    keys[at] = part.run.key(part.first + group);
                }
                if reads_calls {
                    let state = part.run.state(part.first + group);
                    states[at] = state;
                    prefetch_read(state as *const u8);
                }
            }
            // SAFETY: the groups are complete; the rest is forwarded to the caller.
            unsafe {
                columns.write(spec, keys, states, true, batch)?;
                if keeps_texts {
                    batch.keep_texts()?;
                    debug_assert!(batch.owns_all_varchar_texts());
                }
            }
            Ok(())
        })
    }
}
