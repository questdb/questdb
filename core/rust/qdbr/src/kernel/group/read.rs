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
use crate::kernel::agg::{FinishStep, States};
use crate::kernel::error::{KernelError, KernelErrorKind, KernelResult};
use crate::kernel::group::hash::Grouping;
use crate::kernel::group::spec::GroupSpec;
use crate::kernel::group::table::{address_run, GroupPart};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::progress::Progress;
use crate::kernel::row_store::{split_id, FailedCells, RowBatch, RowFetch};
use crate::kernel::BATCH_ROWS;
use std::sync::Arc;

struct CallColumn {
    call: u32,
    heap: Heap,
    resume: Option<Box<dyn FinishStep, QdbAllocator>>,
}

/// Turns groups into columns of a batch: the keys, then the aggregates. A SYMBOL column has
/// no dictionary: the reader of the batch knows whose keys they are.
pub(crate) struct GroupColumns {
    /// The keys, by their index in the rows that hold them.
    keys: AcVec<u32>,
    /// The calls, by their place in [`GroupSpec::results`], each with memory where a result may lie
    /// until the batch is read and optional resumable finalize state for bounded steps.
    calls: AcVec<CallColumn>,
    /// Next aggregate call index to write while resuming a bounded `Progress::NotDone` batch.
    write_next_call: usize,
    /// Next aggregate call index to prepare before writing a bounded `fetch_step` batch.
    prepare_next_call: usize,
    /// Whether keys have already been gathered into the current output batch.
    has_written_keys: bool,
    /// No cell of a key failed: the row did.
    no_errors: FailedCells,
}

impl Renew for GroupColumns {
    fn renew(&mut self, excess: &mut Excess) {
        self.reset_write_progress();
        self.calls.iter_mut().for_each(|col| col.heap.renew(excess));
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
        calls.extend(own.map(|call| CallColumn {
            call: call as u32,
            heap: Heap::new(allocator.clone()),
            resume: None,
        }))?;
        Ok(Self {
            keys,
            calls,
            write_next_call: 0,
            prepare_next_call: 0,
            has_written_keys: false,
            no_errors: FailedCells::new(allocator),
        })
    }

    pub fn has_no_keys(&self) -> bool {
        self.keys.is_empty()
    }

    pub fn has_no_calls(&self) -> bool {
        self.calls.is_empty()
    }

    pub fn clear_heaps(&mut self) {
        for col in self.calls.iter_mut() {
            col.heap.clear(true);
        }
    }

    pub fn is_write_in_progress(&self) -> bool {
        self.has_written_keys
            || self.write_next_call > 0
            || self.prepare_next_call > 0
            || self.calls.iter().any(|col| col.resume.is_some())
    }

    pub fn reset_write_progress(&mut self) {
        self.write_next_call = 0;
        self.prepare_next_call = 0;
        self.has_written_keys = false;
        for col in self.calls.iter_mut() {
            col.resume = None;
        }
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
        self.reset_write_progress();
        if let Some(key) = spec.keys.as_ref().filter(|_| !self.keys.is_empty()) {
            let failed = &self.no_errors;
            // SAFETY: forwarded to the caller.
            unsafe { batch.gather(&key.layout, &self.keys, keys, &[], failed, is_far) }?;
        }
        for col in self.calls.iter_mut() {
            let results = &spec.results[col.call as usize];
            let aggregation = spec.aggregations.get(results.aggregation as usize);
            let aggregation =
                aggregation.ok_or_else(|| KernelError::invalid("the results of no aggregation"))?;
            batch.compute(results.ty, 0, |out, errors| {
                // SAFETY: forwarded to the caller.
                let groups = unsafe { States::new(states, aggregation.offset) };
                results.located(match &results.finish {
                    Some(finish) => finish.finish(groups, out, &mut col.heap, errors),
                    None => aggregation
                        .aggregate
                        .finish(groups, out, &mut col.heap, errors),
                })
            })?;
        }
        Ok(())
    }

    /// Bounded cooperative version of [`GroupColumns::write`]. Returns `Ok(true)` once all columns
    /// have been written to `batch`, or `Ok(false)` when a long aggregate finalizer yielded so the
    /// caller can check cancellation and resume with the same `keys`, `states`, and `batch`.
    ///
    /// # Safety
    /// The addresses are those of groups of `spec` that no one writes.
    pub unsafe fn write_step(
        &mut self,
        spec: &GroupSpec,
        keys: &[u64],
        states: &[u64],
        is_far: bool,
        batch: &mut RowBatch,
    ) -> KernelResult<bool> {
        if !self.has_written_keys {
            if let Some(key) = spec.keys.as_ref().filter(|_| !self.keys.is_empty()) {
                let failed = &self.no_errors;
                // SAFETY: forwarded to the caller.
                unsafe { batch.gather(&key.layout, &self.keys, keys, &[], failed, is_far) }?;
            }
            self.has_written_keys = true;
        }
        while self.write_next_call < self.calls.len() {
            let col = &mut self.calls[self.write_next_call];
            let results = &spec.results[col.call as usize];
            let aggregation = spec.aggregations.get(results.aggregation as usize);
            let aggregation =
                aggregation.ok_or_else(|| KernelError::invalid("the results of no aggregation"))?;
            // SAFETY: forwarded to the caller.
            let groups = unsafe { States::new(states, aggregation.offset) };
            let ready = results.located(match &results.finish {
                Some(finish) => finish.prepare_finish_step(groups, &mut col.heap, &mut col.resume),
                None => aggregation.aggregate.prepare_finish_step(
                    groups,
                    &mut col.heap,
                    &mut col.resume,
                ),
            })?;
            if !ready {
                return Ok(false);
            }
            batch.compute(results.ty, 0, |out, errors| {
                results.located(match &results.finish {
                    Some(finish) => finish.complete_finish_step(
                        groups,
                        out,
                        &mut col.heap,
                        errors,
                        &mut col.resume,
                    ),
                    None => aggregation.aggregate.complete_finish_step(
                        groups,
                        out,
                        &mut col.heap,
                        errors,
                        &mut col.resume,
                    ),
                })
            })?;
            self.write_next_call += 1;
        }
        self.write_next_call = 0;
        self.has_written_keys = false;
        Ok(true)
    }

    /// Advances bounded cooperative preparation for all aggregate calls without touching `batch`.
    /// Returns `Ok(true)` once every call is ready for [`GroupColumns::complete_prepared`], or
    /// `Ok(false)` when a long aggregate finalizer yielded so the caller can check cancellation
    /// and resume with the same `states`.
    ///
    /// # Safety
    /// The addresses in `states` are those of groups of `spec` that no one writes.
    pub unsafe fn prepare_step(&mut self, spec: &GroupSpec, states: &[u64]) -> KernelResult<bool> {
        while self.prepare_next_call < self.calls.len() {
            let col = &mut self.calls[self.prepare_next_call];
            let results = &spec.results[col.call as usize];
            let aggregation = spec.aggregations.get(results.aggregation as usize);
            let aggregation =
                aggregation.ok_or_else(|| KernelError::invalid("the results of no aggregation"))?;
            // SAFETY: forwarded to the caller.
            let groups = unsafe { States::new(states, aggregation.offset) };
            let ready = results.located(match &results.finish {
                Some(finish) => finish.prepare_finish_step(groups, &mut col.heap, &mut col.resume),
                None => aggregation.aggregate.prepare_finish_step(
                    groups,
                    &mut col.heap,
                    &mut col.resume,
                ),
            })?;
            if !ready {
                return Ok(false);
            }
            self.prepare_next_call += 1;
        }
        Ok(true)
    }

    /// Emits keys and all aggregate calls prepared by [`GroupColumns::prepare_step`] into `batch`.
    ///
    /// # Safety
    /// The addresses in `keys` and `states` are those of groups of `spec` that no one writes,
    /// and `prepare_step` returned `Ok(true)` for the same `states`.
    pub unsafe fn complete_prepared(
        &mut self,
        spec: &GroupSpec,
        keys: &[u64],
        states: &[u64],
        is_far: bool,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        self.prepare_next_call = 0;
        if let Some(key) = spec.keys.as_ref().filter(|_| !self.keys.is_empty()) {
            let failed = &self.no_errors;
            // SAFETY: forwarded to the caller.
            unsafe { batch.gather(&key.layout, &self.keys, keys, &[], failed, is_far) }?;
        }
        for col in self.calls.iter_mut() {
            let results = &spec.results[col.call as usize];
            let aggregation = spec.aggregations.get(results.aggregation as usize);
            let aggregation =
                aggregation.ok_or_else(|| KernelError::invalid("the results of no aggregation"))?;
            batch.compute(results.ty, 0, |out, errors| {
                // SAFETY: forwarded to the caller.
                let groups = unsafe { States::new(states, aggregation.offset) };
                results.located(match &results.finish {
                    Some(finish) => finish.complete_finish_step(
                        groups,
                        out,
                        &mut col.heap,
                        errors,
                        &mut col.resume,
                    ),
                    None => aggregation.aggregate.complete_finish_step(
                        groups,
                        out,
                        &mut col.heap,
                        errors,
                        &mut col.resume,
                    ),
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
    /// Whether `keys` and `states` are populated for a yielded [`GroupReader::fetch_step`] call.
    has_pending_fetch: bool,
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
        self.has_pending_fetch = false;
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
            has_pending_fetch: false,
            keeps_texts: false,
        })
    }

    /// Configures whether output batches copy external VARCHAR texts into their own arena.
    pub fn set_keep_texts(&mut self, keeps_texts: bool) {
        self.keeps_texts = keeps_texts;
    }

    /// Begins the part `part` of a result.
    pub fn begin(&mut self, part: usize) {
        self.columns.reset_write_progress();
        self.has_pending_fetch = false;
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
        loop {
            // SAFETY: forwarded to the caller.
            let progress = unsafe { self.next_step(grouping, batch) }?;
            if progress != Progress::NotDone {
                return Ok(progress);
            }
        }
    }

    /// Bounded cooperative version of [`GroupReader::next`]. May return [`Progress::NotDone`]
    /// while finalizing a large aggregate state (such as `mode()` with many distinct values);
    /// the caller checks cancellation and calls again with the same `grouping` and `batch`.
    ///
    /// # Safety
    /// As for [`GroupReader::next`].
    pub unsafe fn next_step(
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
        unsafe { self.next_part_step(&grouping.spec, part, batch) }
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
        loop {
            // SAFETY: forwarded to the caller.
            let progress = unsafe { self.next_part_step(spec, part, batch) }?;
            if progress != Progress::NotDone {
                return Ok(progress);
            }
        }
    }

    /// Bounded cooperative step of [`GroupReader::next_part`].
    ///
    /// # Safety
    /// As for [`GroupReader::next_part`].
    pub(crate) unsafe fn next_part_step(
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
        if !self.columns.is_write_in_progress() {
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
        }
        // SAFETY: the groups are complete; the rest is forwarded to the caller.
        let done = match unsafe {
            self.columns
                .write_step(&self.spec, &self.keys, &self.states, false, batch)
        } {
            Ok(done) => done,
            Err(err) => {
                self.columns.reset_write_progress();
                return Err(err);
            }
        };
        if !done {
            return Ok(Progress::NotDone);
        }
        // SAFETY: forwarded to the caller.
        unsafe {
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
        loop {
            // SAFETY: forwarded to the caller.
            let progress = unsafe { self.fetch_step(grouping, fetch, batch) }?;
            if progress != Progress::NotDone {
                return Ok(());
            }
        }
    }

    /// Bounded cooperative version of [`GroupReader::fetch`]. May return [`Progress::NotDone`]
    /// while finalizing a large aggregate state (such as `mode()` with many distinct values);
    /// the caller checks cancellation and calls again with the same `grouping`, `fetch`, and
    /// `batch`. Returns [`Progress::HasOutput`] once the batch is complete.
    ///
    /// # Safety
    /// As for [`GroupReader::next`].
    pub unsafe fn fetch_step(
        &mut self,
        grouping: &Grouping,
        fetch: &mut RowFetch,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        if !Arc::ptr_eq(&self.spec, &grouping.spec) {
            return Err(KernelError::invalid("a reader of another GROUP BY"));
        }
        if self.has_pending_fetch {
            // SAFETY: `self.states` was validated and populated on the first call for this fetch.
            let ready = match unsafe { self.columns.prepare_step(&self.spec, &self.states) } {
                Ok(ready) => ready,
                Err(err) => {
                    self.has_pending_fetch = false;
                    self.columns.reset_write_progress();
                    return Err(err);
                }
            };
            if !ready {
                return Ok(Progress::NotDone);
            }
            let Self { spec, columns, keys, states, keeps_texts, .. } = self;
            let keeps_texts = *keeps_texts;
            let res = fetch.read_with(batch, |_ids, batch| {
                // SAFETY: all calls are prepared and groups are complete.
                unsafe {
                    columns.complete_prepared(spec, keys, states, true, batch)?;
                    if keeps_texts {
                        batch.keep_texts()?;
                        debug_assert!(batch.owns_all_varchar_texts());
                    }
                }
                Ok(())
            });
            self.has_pending_fetch = false;
            if res.is_err() {
                self.columns.reset_write_progress();
            }
            res?;
            return Ok(Progress::HasOutput);
        }

        let Self {
            spec,
            columns,
            keys,
            states,
            has_pending_fetch,
            keeps_texts,
            ..
        } = self;
        let keeps_texts = *keeps_texts;
        let res = fetch.read_with(batch, |ids, batch| {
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
            columns.reset_write_progress();
            // SAFETY: the groups are complete; the rest is forwarded to the caller.
            let ready = unsafe { columns.prepare_step(spec, states) }?;
            if !ready {
                *has_pending_fetch = true;
                return Err(KernelError::cut(0));
            }
            // SAFETY: all calls are prepared and groups are complete.
            unsafe {
                columns.complete_prepared(spec, keys, states, true, batch)?;
                if keeps_texts {
                    batch.keep_texts()?;
                    debug_assert!(batch.owns_all_varchar_texts());
                }
            }
            Ok(())
        });
        match res {
            Ok(()) => Ok(Progress::HasOutput),
            Err(err) if self.has_pending_fetch && matches!(err.kind(), KernelErrorKind::Cut) => {
                Ok(Progress::NotDone)
            }
            Err(err) => {
                self.has_pending_fetch = false;
                self.columns.reset_write_progress();
                Err(err)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::GroupReader;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::agg::create::Function;
    use crate::kernel::expr::tests::fixed;
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::group::{AggregateCall, GroupDriver, GroupInput, GroupSpec, Grouping};
    use crate::kernel::progress::Progress;
    use crate::kernel::row_store::{RowBatch, RowFetch};
    use crate::kernel::tokens::Tokens;
    use std::sync::Arc;

    /// Scheduler F5 + M5: `GroupReader::fetch_step` yields `Progress::NotDone` cooperatively while
    /// finishing a large `mode()` state so query cancellation can interrupt finish within bounded
    /// work, then completes with exact output and zero memory leaks.
    #[test]
    fn round2_fetch_step_yields_cooperatively_on_large_mode_finish() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let calls = [AggregateCall {
            function: Function::Mode,
            args: &[(1, SqlType::LONG)],
            result: SqlType::LONG,
            params: &[f64::to_bits(0.6) as i64],
            condition: None,
            position: 0,
        }];
        let keys = [(0, SqlType::INT)];
        let spec = Arc::try_new_in(
            GroupSpec::new(&keys, &calls, &allocator).unwrap(),
            allocator.clone(),
        )
        .unwrap();
        let grouping = Grouping::new(Arc::clone(&spec), 1, 1, 0, &allocator).unwrap();
        let mut driver = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();

        // Insert 120,000 distinct values into 1 group (with value 4242 repeated 3x as the mode)
        // so `mode::finish_step` exceeds its per-step work budget and yields `Progress::NotDone`.
        const N: usize = 120_000;
        let g = vec![1i32; N];
        let mut v: Vec<i64> = (0..N as i64).collect();
        v[0] = 4242;
        v[1] = 4242;
        v[2] = 4242;
        let cols = [fixed(SqlType::INT, &g), fixed(SqlType::LONG, &v)];
        let input = GroupInput {
            columns: &cols,
            rows: N,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        // SAFETY: `cols` stays alive for the call.
        unsafe { driver.push(&grouping, &input) }.unwrap();
        grouping.finish(&mut driver).unwrap();
        while grouping.next_round().unwrap() > 0 {
            grouping.merge(&mut driver, 0).unwrap();
        }

        let mut reader = GroupReader::new(Arc::clone(&spec), None, &allocator).unwrap();
        let mut out = RowBatch::new(&allocator);
        let mut fetch = RowFetch::new(false, None, &allocator);
        let ids = [0u64];
        let id_col = crate::kernel::expr::input::ColumnDesc {
            layout: crate::kernel::expr::input::layout::ROW_ID,
            data: ids.as_ptr() as u64,
            data_size: 8,
            identity_step: 1,
            ..crate::kernel::expr::input::ColumnDesc::default()
        };
        // SAFETY: `id_col` holds 1 valid group ID.
        unsafe { fetch.add(&id_col, 1) }.unwrap();
        let mut not_done_steps = 0usize;
        loop {
            // SAFETY: `grouping` is complete and `fetch` holds valid group ID 0.
            let p = unsafe { reader.fetch_step(&grouping, &mut fetch, &mut out) }.unwrap();
            match p {
                Progress::NotDone => {
                    not_done_steps += 1;
                    assert!(not_done_steps < 10_000, "fetch_step failed to terminate");
                }
                Progress::HasOutput => break,
                other => panic!("unexpected progress from fetch_step: {other:?}"),
            }
        }
        assert!(
            not_done_steps >= 1,
            "expected fetch_step to yield Progress::NotDone at least once on {N} distinct mode keys"
        );
        assert_eq!(out.rows(), 1);
        // SAFETY: output column 1 is a single i64 mode value.
        let got_mode = unsafe { *(out.columns()[1].data as *const i64) };
        assert_eq!(got_mode, 4242);

        drop((fetch, out, reader, driver, grouping, spec, allocator));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
