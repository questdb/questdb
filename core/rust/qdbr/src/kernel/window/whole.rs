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

//! Aggregates of whole partitions as those of [`agg`](crate::kernel::agg) compute them for a
//! group, whatever a state is: the functions of a GROUP BY whose states grow with the group,
//! and any aggregate routed through [`WholePartition`]. The others are
//! [`totals`](crate::kernel::window::totals) where there is a PARTITION BY, and exact
//! percentiles use [`percentile`](crate::kernel::window::percentile).
//!
//! Local partitions (length `<= SPAN_THRESHOLD`, or any partition when running with a single
//! worker) are computed directly in the task where they start with zero task-splitting or merge
//! overhead. When multiple workers are available, partitions longer than `SPAN_THRESHOLD`
//! compute per-task partial states in parallel during [`Function::prepare`], merge them in
//! [`Function::link`] (deferring large hash-set unions to parallel [`Function::go_on`] rounds
//! via [`agg::union::Waiting`]), and broadcast results in parallel.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::union::Waiting;
use crate::kernel::agg::{self, SharedStates, States};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{OwnedVector, Sel, Value};
use crate::kernel::simd::Tier;
use crate::kernel::window::arguments::{Argument, Loaded};
use crate::kernel::window::failures::Failures;
use crate::kernel::window::memory::{with_width, Buffer, Cells};
use crate::kernel::window::{pieces, task_positions, tasks_of, Function, Pass, Rows, PIECE, TASK};
use alloc_checked::claim::Claim;
use std::ops::Range;
use std::sync::{Mutex, PoisonError};

/// Partitions longer than this cross at least one `TASK` boundary and split across tasks when
/// multiple workers are available.
pub(crate) const SPAN_THRESHOLD: usize = if cfg!(test) { TASK } else { 2 * TASK };

/// A partition whose length exceeds [`SPAN_THRESHOLD`] and therefore spans multiple tasks.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) struct SpanPartition {
    pub start: usize,
    pub end: usize,
    pub first_task: usize,
    pub last_task: usize,
}

impl Claim for SpanPartition {}

pub(crate) type SpanningPartitions = (AcVec<SpanPartition>, AcVec<[Option<u32>; 2]>);

/// Discovers all partitions longer than [`SPAN_THRESHOLD`] in `O(tasks)` time by probing task
/// boundaries `k * TASK`. Returns `(spans, task_spans)`, where `task_spans[t]` holds
/// `[left_span, right_span]` for task `t` (at most 2 spanning partitions can intersect any task).
///
/// When `workers <= 1` or no partition exceeds `SPAN_THRESHOLD`, returns empty vectors with zero
/// heap allocations so single-thread execution pays zero overhead.
pub(crate) fn find_spanning_partitions(
    rows: &Rows,
    workers: usize,
    allocator: &QdbAllocator,
) -> KernelResult<SpanningPartitions> {
    if workers <= 1 || rows.len() <= SPAN_THRESHOLD {
        return Ok((
            AcVec::new_in(allocator.clone()),
            AcVec::new_in(allocator.clone()),
        ));
    }
    let tasks = tasks_of(rows.len());
    let mut spans: AcVec<SpanPartition> = AcVec::new_in(allocator.clone());
    for k in 1..tasks {
        let pos = k * TASK;
        if !rows.partitions.is_marked(pos) {
            let start = rows.partitions.last_before(pos);
            if spans.last().is_some_and(|prev| prev.start == start) {
                continue;
            }
            let end = rows.partitions.next(pos).min(rows.len());
            if end - start > SPAN_THRESHOLD {
                spans.push(SpanPartition {
                    start,
                    end,
                    first_task: start / TASK,
                    last_task: (end - 1) / TASK,
                })?;
            }
        }
    }
    if spans.is_empty() {
        return Ok((spans, AcVec::new_in(allocator.clone())));
    }
    let mut task_spans = AcVec::new_in(allocator.clone());
    task_spans.resize(tasks, [None, None])?;
    for (idx, sp) in spans.iter().enumerate() {
        let idx =
            u32::try_from(idx).map_err(|_| KernelError::invalid("too many spanning partitions"))?;
        for task in sp.first_task..=sp.last_task {
            if sp.start < task * TASK {
                task_spans[task][0] = Some(idx);
            } else {
                task_spans[task][1] = Some(idx);
            }
        }
    }
    Ok((spans, task_spans))
}

/// The results of the local partitions that start in a task, plus up to 2 partial states for
/// spanning partitions intersecting that task.
struct Finished {
    /// How many partitions start before the task.
    before: usize,
    results: OwnedVector,
    errors: CellErrors,
    /// Backing memory for local states (holds variable-width result targets).
    _states: AcVec<u64>,
    /// Per-task partial states for `[left_span, right_span]`, if any.
    span_partials: [Option<AcVec<u64>>; 2],
    /// Heap backing both local states and spanning partial states (kept alive until drop).
    heap: Heap,
}

// SAFETY: errors, results, and partial states point into memory owned by this struct.
unsafe impl Send for Finished {}
// SAFETY: once published in `link`, nothing mutates `Finished`.
unsafe impl Sync for Finished {}

/// Merged state buffers and heap for spanning partitions (kept alive until drop).
struct SpanStates {
    _memory: AcVec<u64>,
    addrs: AcVec<u64>,
    heap: Heap,
}

// SAFETY: `addrs` point into `_memory`, and `heap` owns its chunks; `Waiting::run` is thread-safe
// during union rounds and read-only afterward.
unsafe impl Send for SpanStates {}
// SAFETY: as above; `heap` is never mutated concurrently.
unsafe impl Sync for SpanStates {}

/// Finalized results of spanning partitions.
struct SpanFinished {
    results: OwnedVector,
    errors: CellErrors,
}

// SAFETY: `results` and `errors` point into owned vectors or `SpanStates`/`Finished` heaps.
unsafe impl Send for SpanFinished {}
// SAFETY: read-only once published.
unsafe impl Sync for SpanFinished {}

#[derive(Copy, Clone, PartialEq, Eq)]
enum Stage {
    /// All results finalized in `link`; `evaluate` writes outputs in parallel.
    Ready,
    /// Deferred large hash-set unions waiting in `span_states.heap.waiting`.
    Union,
    /// Unions finalized; `go_on` writes outputs in parallel.
    Write,
    /// Output writing complete.
    Done,
}

#[derive(Copy, Clone)]
struct UnionTask {
    merge: Waiting,
    task: usize,
}

impl Claim for UnionTask {}

pub struct WholePartition {
    aggregate: Box<dyn agg::Aggregate>,
    arguments: AcVec<Argument>,
    results: Cells,
    width: usize,
    tasks: usize,
    tier: Tier,
    spans: AcVec<SpanPartition>,
    task_spans: AcVec<[Option<u32>; 2]>,
    /// By task, from [`Function::prepare`] until [`Function::link`] takes them.
    computed: AcVec<Mutex<Option<Finished>>>,
    finished: AcVec<Finished>,
    span_states: Option<SpanStates>,
    span_finished: Option<SpanFinished>,
    union_tasks: AcVec<UnionTask>,
    stage: Stage,
    failures: Failures,
    allocator: QdbAllocator,
}

impl WholePartition {
    /// The function that writes the `result` of `aggregate` to each row of a partition: a
    /// [`View`](crate::kernel::expr::view::View) for a type whose values vary in size,
    /// which lasts as long as the function.
    ///
    /// # Safety
    /// The function runs over `rows` alone. Each of them has a readable value of the type
    /// that `aggregate` reads in each of `arguments`, and a cell for its result.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn new(
        aggregate: Box<dyn agg::Aggregate>,
        arguments: AcVec<Argument>,
        result: SqlType,
        results: Cells,
        rows: &Rows,
        tier: Tier,
        workers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let tasks = tasks_of(rows.len());
        let mut computed = AcVec::new_in(allocator.clone());
        computed.resize_with(tasks, || Mutex::new(None))?;
        let width = result.vector_width();
        let (spans, task_spans) = find_spanning_partitions(rows, workers, allocator)?;
        Ok(Self {
            aggregate,
            arguments,
            results,
            width: width.ok_or_else(|| KernelError::invalid("a result without a width"))?,
            tasks,
            tier,
            spans,
            task_spans,
            computed,
            finished: AcVec::new_in(allocator.clone()),
            span_states: None,
            span_finished: None,
            union_tasks: AcVec::new_in(allocator.clone()),
            stage: Stage::Ready,
            failures: Failures::new(allocator),
            allocator: allocator.clone(),
        })
    }

    #[inline(always)]
    fn span_of(&self, run_lo: usize, run_start: usize) -> Option<usize> {
        if self.task_spans.is_empty() {
            return None;
        }
        let ts = self.task_spans[run_lo / TASK];
        if let Some(s) = ts[0] {
            if self.spans[s as usize].start == run_start {
                return Some(s as usize);
            }
        }
        if let Some(s) = ts[1] {
            if self.spans[s as usize].start == run_start {
                return Some(s as usize);
            }
        }
        None
    }

    fn write<T: Value>(
        &self,
        rows: &Rows,
        piece: &Range<usize>,
        buffer: &mut Buffer,
    ) -> KernelResult<()> {
        let fill = |out: &mut [T]| {
            rows.partitions.for_each_run(piece.clone(), |run| {
                let lost = || KernelError::invalid("a partition without a result");
                let (results, errors, idx) = if let Some(span_idx) = self.span_of(run.lo, run.start)
                {
                    let sf = self.span_finished.as_ref().ok_or_else(lost)?;
                    (sf.results.values::<T>()?, sf.errors.records(), span_idx)
                } else {
                    let finished = self.finished.get(run.start / TASK).ok_or_else(lost)?;
                    let partition = rows.partitions.count_before(run.start) - finished.before;
                    (
                        finished.results.values::<T>()?,
                        finished.errors.records(),
                        partition,
                    )
                };
                let result = results.get(idx).ok_or_else(lost)?;
                out[run.lo - piece.start..run.hi - piece.start].fill(*result);
                if let Ok(at) = errors.binary_search_by_key(&(idx as u32), |error| error.row) {
                    let failed = (run.lo..run.hi).map(|position| rows.order.row(position));
                    // SAFETY: the errors keep their data.
                    unsafe { self.failures.push(failed, errors[at]) }?;
                }
                Ok(())
            })
        };
        // SAFETY: `new` asked for a cell per result, and a position is in one task.
        unsafe {
            self.results
                .write_all(rows.output_order(), piece.clone(), buffer, fill)
        }
    }

    fn finish_spans(&mut self) -> KernelResult<()> {
        let span_states = self
            .span_states
            .as_mut()
            .ok_or_else(|| KernelError::invalid("missing span states"))?;
        let mut results = OwnedVector::new(self.width, self.allocator.clone());
        let mut errors = CellErrors::new(self.allocator.clone());
        // SAFETY: `addrs` point into `span_states._memory` and all union rounds completed.
        let states = unsafe { States::new(&span_states.addrs, 0) };
        self.aggregate
            .finish(states, &mut results, &mut span_states.heap, &mut errors)?;
        errors.sort();
        self.span_finished = Some(SpanFinished { results, errors });
        Ok(())
    }
}

impl Function for WholePartition {
    fn is_prepared(&self) -> bool {
        true
    }

    fn prepare(&self, rows: &Rows, task: usize) -> KernelResult<()> {
        let positions = task_positions(task, rows.len());
        let before = rows.partitions.count_before(positions.start);
        let mut count = rows.partitions.count_before(positions.end) - before;
        let task_span = self.task_spans.get(task).copied().unwrap_or([None, None]);
        if task_span[1].is_some() {
            // The right-spanning partition is always the last partition starting in `task`.
            count = count.saturating_sub(1);
        }
        let size = self.aggregate.state_size().div_ceil(8);
        let mut heap = Heap::new(self.allocator.clone());
        let mut loaded = Loaded::new(&self.arguments, &self.allocator)?;

        let mut memory = AcVec::new_in(self.allocator.clone());
        let mut results = OwnedVector::new(self.width, self.allocator.clone());
        let mut errors = CellErrors::new(self.allocator.clone());
        if count > 0 {
            memory.resize(count * size, 0u64)?;
            let mut addresses = AcVec::with_capacity_in(count, self.allocator.clone())?;
            let first = memory.as_mut_ptr() as u64;
            addresses.extend((0..count).map(|state| first + (state * size * 8) as u64))?;
            // SAFETY: each address is that of memory for a state, which nothing else uses.
            let states = unsafe { States::new(&addresses, 0) };
            self.aggregate.init(states);
            let mut start = rows.partitions.next(positions.start);
            for state in states.iter() {
                let end = rows.partitions.next(start + 1).min(rows.len());
                for piece in pieces(start..end) {
                    // with the partitions after a short one
                    if !loaded.has(&piece) {
                        let ahead = piece.start..(piece.start + PIECE).min(rows.len());
                        // SAFETY: `new` asked for readable arguments.
                        unsafe { loaded.load(rows.order, ahead) }?;
                    }
                    let len = piece.len();
                    self.aggregate.update_all(
                        loaded.slice(&piece)?,
                        Sel::All(len),
                        state,
                        &mut heap,
                    )?;
                }
                start = end;
            }
            self.aggregate
                .finish(states, &mut results, &mut heap, &mut errors)?;
            errors.sort();
        }

        let mut span_partials: [Option<AcVec<u64>>; 2] = [None, None];
        for (side, maybe_span) in task_span.into_iter().enumerate() {
            let Some(span_idx) = maybe_span else {
                continue;
            };
            let sp = self.spans[span_idx as usize];
            let range = positions.start.max(sp.start)..positions.end.min(sp.end);
            let mut part_mem = AcVec::new_in(self.allocator.clone());
            part_mem.resize(size.max(1), 0u64)?;
            let addr = [part_mem.as_mut_ptr() as u64];
            // SAFETY: `addr` points into `part_mem`, owned exclusively here.
            let states = unsafe { States::new(&addr, 0) };
            self.aggregate.init(states);
            if let Some(state) = states.get(0) {
                for piece in pieces(range) {
                    if !loaded.has(&piece) {
                        let ahead = piece.start..(piece.start + PIECE).min(rows.len());
                        // SAFETY: `new` asked for readable arguments.
                        unsafe { loaded.load(rows.order, ahead) }?;
                    }
                    self.aggregate.update_all(
                        loaded.slice(&piece)?,
                        Sel::All(piece.len()),
                        state,
                        &mut heap,
                    )?;
                }
            }
            span_partials[side] = Some(part_mem);
        }

        let finished = Finished {
            before,
            results,
            errors,
            _states: memory,
            span_partials,
            heap,
        };
        let mut computed = self.computed[task]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *computed = Some(finished);
        Ok(())
    }

    fn link(&mut self, _rows: &Rows) -> KernelResult<()> {
        for computed in self.computed.iter_mut() {
            let computed = computed
                .get_mut()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            let lost = || KernelError::invalid("a task that nobody prepared");
            self.finished.push(computed.ok_or_else(lost)?)?;
        }
        let total_bytes: i64 = self
            .finished
            .iter()
            .map(|f| f.heap.text_bytes)
            .fold(0i64, i64::saturating_add);
        self.aggregate.check_texts(total_bytes)?;
        if self.spans.is_empty() {
            self.stage = Stage::Ready;
            return Ok(());
        }

        let size = self.aggregate.state_size().div_ceil(8);
        let span_count = self.spans.len();
        let mut memory = AcVec::new_in(self.allocator.clone());
        memory.resize(span_count * size.max(1), 0u64)?;
        let mut addrs = AcVec::with_capacity_in(span_count, self.allocator.clone())?;
        let first = memory.as_mut_ptr() as u64;
        addrs.extend((0..span_count).map(|s| first + (s * size.max(1) * 8) as u64))?;
        // SAFETY: `addrs` point into `memory`, exclusively owned here.
        let init_states = unsafe { States::new(&addrs, 0) };
        self.aggregate.init(init_states);

        let mut heap = Heap::new(self.allocator.clone());
        heap.defer_large_merges();
        let lost = || KernelError::invalid("missing spanning partition partial state");
        for (s, sp) in self.spans.iter().enumerate() {
            let dst = [addrs[s]];
            for t in sp.first_task..=sp.last_task {
                let side = usize::from(self.task_spans[t][1] == Some(s as u32));
                let src_mem = self.finished[t].span_partials[side]
                    .as_ref()
                    .ok_or_else(lost)?;
                let src = [src_mem.as_ptr() as u64];
                // SAFETY: `dst` points into `memory`, `src` points into `finished[t].span_partials`
                // whose `Heap` stays alive until `WholePartition` drops.
                unsafe {
                    self.aggregate.merge(
                        States::new(&dst, 0),
                        SharedStates::new(&src, 0),
                        &mut heap,
                    )?;
                }
            }
        }
        self.aggregate
            .check_texts(total_bytes.saturating_add(heap.text_bytes))?;
        let has_waiting = heap.waiting.as_ref().is_some_and(|w| !w.is_empty());
        self.span_states = Some(SpanStates { _memory: memory, addrs, heap });
        if has_waiting {
            self.stage = Stage::Union;
        } else {
            self.finish_spans()?;
            self.stage = Stage::Ready;
        }
        Ok(())
    }

    fn evaluate<'a>(&'a self, rows: &'a Rows<'a>, _task: usize) -> KernelResult<Option<Pass<'a>>> {
        if self.stage != Stage::Ready {
            return Ok(None);
        }
        let mut buffer = Buffer::new(self.allocator.clone());
        Ok(Some(Box::new(
            move |piece, _| with_width!(self.width, T => self.write::<T>(rows, piece, &mut buffer)),
        )))
    }

    fn rest(&mut self) -> KernelResult<usize> {
        match self.stage {
            Stage::Ready | Stage::Done => {
                self.stage = Stage::Done;
                Ok(0)
            }
            Stage::Union => {
                self.union_tasks.clear();
                if let Some(waiting) = self
                    .span_states
                    .as_ref()
                    .and_then(|s| s.heap.waiting.as_ref())
                {
                    for &merge in waiting.iter() {
                        // SAFETY: `span_states.heap` owns `merge` and no task of the last round runs.
                        let count = unsafe { merge.plan() };
                        for task in 0..count {
                            self.union_tasks.push(UnionTask { merge, task })?;
                        }
                    }
                }
                if !self.union_tasks.is_empty() {
                    return Ok(self.union_tasks.len());
                }
                self.finish_spans()?;
                self.stage = Stage::Write;
                Ok(self.tasks)
            }
            Stage::Write => {
                self.stage = Stage::Done;
                Ok(0)
            }
        }
    }

    fn go_on(&self, rows: &Rows, call: usize) -> KernelResult<()> {
        match self.stage {
            Stage::Union => {
                let ut = self
                    .union_tasks
                    .get(call)
                    .ok_or_else(|| KernelError::invalid("union task out of bounds"))?;
                let mut scratch = AcVec::new_in(self.allocator.clone());
                // SAFETY: `span_states.heap` owns `ut.merge`, and each `call` is unique in this round.
                unsafe { ut.merge.run(self.tier, ut.task, &mut scratch) }
            }
            Stage::Write => {
                let mut buffer = Buffer::new(self.allocator.clone());
                for piece in pieces(task_positions(call, rows.len())) {
                    with_width!(self.width, T => self.write::<T>(rows, &piece, &mut buffer))?;
                }
                Ok(())
            }
            Stage::Ready | Stage::Done => Ok(()),
        }
    }

    fn failures(&mut self) -> Option<&mut Failures> {
        Some(&mut self.failures)
    }
}
