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

//! Neighbouring steps of a pipeline, which one call takes a batch through: filters,
//! projections and the probes of joins.
//!
//! [`Pipeline::begin`] takes a batch. [`Pipeline::next`] then returns the output of the last
//! step, batch by batch. A step passes a batch of its output on at once, before it goes on
//! with its input, so there is one batch between two steps, however many rows a join returns,
//! and it is still in the caches when the next step reads it.
//!
//! The first step may take many times [`BATCH_ROWS`] rows, such as a range of a table. A
//! filter then goes on over them until it has rows enough for the steps behind it, so that a
//! selective one hands on few batches, and not many of a row or two. Rows are enough where the
//! caller needs no more, see [`Use::rows`], and where they fill a batch.
//!
//! # Memory
//!
//! No step copies a value that it passes on. So a column of the output may lie in the input,
//! in what a step before the last one computed, or in the build side of a join. A caller that
//! keeps the output past the next call says so with [`Lifetime::Values`]: the output then
//! [holds](RowBatch::hold) the batches between the steps, and the steps go on with others.
//!
//! A join makes many rows of one, and the values that a projection computes for them may be
//! wide. So under a memory limit a projection takes as many rows of its input at once as fit
//! [`Sizing::bytes`] at the width of the rows before them.
//!
//! # Errors
//!
//! A filter and a projection pass on the rows before the one that fails. The error follows
//! once the later steps are done with these rows, so that a caller that needs no more rows
//! never sees it.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::output::Lifetime;
use crate::kernel::expr::pieces::columns_from;
use crate::kernel::expr::program::flags;
use crate::kernel::expr::rows::{self, FilterMaskCapture};
use crate::kernel::expr::state::{Filtered, Known, Options, State};
use crate::kernel::group::{GroupDriver, GroupInput, Grouping};
use crate::kernel::held::shared;
use crate::kernel::join::{EitherBuild, EitherProbe};
use crate::kernel::lists::{pop, renew_room, renew_swapped, Excess, Renew};
use crate::kernel::pipeline::few::FewRows;
use crate::kernel::progress::Progress;
use crate::kernel::row_store::{FilterMask, RowBatch};
use crate::kernel::runtime_filter::probe::ProbeScratch;
use crate::kernel::runtime_filter::{FilterState, RuntimeFilter};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::tokens::Tokens;
use crate::kernel::BATCH_ROWS;
use std::ops::Range;
use std::sync::Arc;

mod few;
#[cfg(feature = "jni-exports")]
pub mod ffi;
#[cfg(test)]
mod tests;

/// The batches that one call hands to the steps at most.
const ROUNDS: usize = 64;
/// The rows that tell a projection under a memory limit how wide its values are.
const FIRST_ROWS: usize = 32;
/// The rows that a filter passes on without a look at more of its input. The rows that it looks
/// at next always fit in its batch, and are as many again at least.
const ENOUGH_ROWS: usize = BATCH_ROWS / 2;
/// The most rows of a batch that wait for more: copying up to 256 rows costs less than
/// delivering an extra batch across stages and Java delivery.
const FEW_ROWS: usize = BATCH_ROWS / 8;

/// What a step does with a batch.
pub enum Step<'a> {
    /// Keeps the rows for which the only root of the program holds. The values between the
    /// columns and the root may take `share` bytes, see [`Options::share`].
    Filter { state: &'a mut State, share: usize },
    /// Counts the rows for which the only root of the program holds without materializing a row
    /// index list or column descriptors when no error can occur (`expr.md` #2).
    FilterCount { state: &'a mut State, share: usize },
    /// Returns for each of `columns` the input column with this index, or the values of the
    /// root `!column` of the program, which only a step that computes none does without.
    Project {
        state: Option<&'a mut State>,
        share: usize,
        columns: &'a [i32],
    },
    /// Probes `build`. The columns are those of `columns` among what the probe returns, see
    /// [`RowBatch::arrange`].
    Probe {
        probe: &'a mut EitherProbe,
        build: &'a EitherBuild,
        residual: Option<&'a mut State>,
        columns: &'a [i32],
    },
    /// Keeps the rows that pass the runtime dynamic `filter` on `key_columns`.
    DynamicFilter {
        filter: &'a RuntimeFilter,
        key_columns: &'a [u32],
    },
    /// Pushes each intermediate batch directly into `driver` of `grouping` inside the same
    /// pipeline call, avoiding intermediate batch handoff and a second FFI call.
    GroupPush {
        grouping: &'a Grouping,
        driver: &'a mut GroupDriver,
        /// Per-column lasting flags (0 or 1); empty when no column's texts outlive the batch.
        lasting: &'a [u8],
        /// First row token of the current input batch (`(morsel << 32) | morsel_rows`).
        first_token: u64,
        /// Whether tokens count down (`!token`) for backward scans.
        is_backward: bool,
    },
}

/// What the caller of [`Pipeline::next`] does with the output.
#[derive(Copy, Clone, Debug)]
pub struct Use {
    pub lifetime: Lifetime,
    /// The rows with which the caller has enough. A filter that has them looks at no more of its
    /// input, and a probe tests no more pairs, unless a step behind it may drop some of them.
    pub rows: usize,
}

/// The size of the batches that a step computes.
#[derive(Copy, Clone, Debug)]
pub struct Sizing {
    /// The bytes that the values of a batch are to take at most, or 0 for as many as they need.
    pub bytes: usize,
    /// Whether an execution starts, for which the rows of the one before tell nothing.
    pub is_first: bool,
}

/// The batches between the steps of one driver.
pub struct Pipeline {
    allocator: QdbAllocator,
    /// The batch that the first step reads.
    columns: AcVec<ColumnDesc>,
    rows: usize,
    /// See [`Sizing::bytes`].
    batch_bytes: usize,
    /// Total rows pushed into a trailing [`Step::GroupPush`] during the current input batch.
    group_pushed_rows: u64,
    /// Scratch buffer for per-column `group_lasting` flags when column count exceeds stack room.
    lasting_scratch: AcVec<u8>,
    stages: AcVec<Stage>,
}

/// Which batch slot of a [`Stage`] holds the output that the next stage reads.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Active {
    Output,
    Next,
    Few,
}

/// Lazily allocated small-batch collector and deferred batch slot for a [`Stage`].
struct StageFew {
    /// The rows of small outputs, accumulated directly in their own `RowBatch`.
    few: FewRows,
    /// The output behind those rows, which the reader gets after them.
    next: Option<Arc<RowBatch, QdbAllocator>>,
    /// Earlier `next` batches that a reader kept.
    next_kept: AcVec<Arc<RowBatch, QdbAllocator>>,
}

impl StageFew {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            few: FewRows::new(allocator),
            next: None,
            next_kept: AcVec::new_in(allocator.clone()),
        }
    }

    fn renew(&mut self, excess: &mut Excess) {
        for output in self.next_kept.iter_mut() {
            if let Some(output) = Arc::get_mut(output) {
                output.renew(excess);
            }
        }
        if let Some(next) = self.next.as_mut().and_then(Arc::get_mut) {
            next.renew(excess);
            if excess.takes(size_of::<RowBatch>()) {
                self.next = None;
            }
        }
        self.few.renew(excess);
        renew_room(&mut self.next_kept, excess);
    }
}

/// A step between two calls.
struct Stage {
    input: Input,
    /// What the step returned last, unless it is the last step.
    output: Arc<RowBatch, QdbAllocator>,
    /// The outputs before, which a reader kept.
    kept: AcVec<Arc<RowBatch, QdbAllocator>>,
    /// Lazily allocated collector and deferred batch slot; stays `None` until a selective step
    /// produces a small batch.
    few: Option<Box<StageFew, QdbAllocator>>,
    /// Which slot currently holds the output for the stage behind this one.
    active: Active,
    has_next: bool,
}

/// Where a step stands in its input.
struct Input {
    /// The rows that the step took, or [`usize::MAX`] once it is done with a batch that has no
    /// more of them for it.
    taken: usize,
    /// Whether the step has more output for the rows that it took last.
    is_open: bool,
    /// The bytes that a projection computed for a row, in the last batch of the execution that
    /// had any.
    row_bytes: Option<usize>,
    /// The error of the row behind those that the step passed on.
    failure: CellErrors,
    /// The columns from the first row on that the step has not taken.
    rest: AcVec<ColumnDesc>,
    /// The rows that a filter keeps.
    selected: AcVec<u32>,
    /// See [`RowBatch::arrange`].
    scratch: AcVec<ColumnDesc>,
    /// Scratch column descriptors for pre-filter dense projection evaluation (`expr.md` #1).
    dense_cols: AcVec<ColumnDesc>,
    /// 64-row filter bitmask captured alongside `selected` during a filter pass.
    mask_capture: FilterMaskCapture,
    /// Lazily allocated scratch space for [`Step::DynamicFilter`] stages.
    rf_scratch: Option<Box<ProbeScratch, QdbAllocator>>,
}

impl Renew for Pipeline {
    fn renew(&mut self, excess: &mut Excess) {
        self.columns.renew(excess);
        (self.rows, self.batch_bytes, self.group_pushed_rows) = (0, 0, 0);
        self.lasting_scratch.renew(excess);
        self.stages.iter_mut().for_each(|stage| stage.renew(excess));
        self.stop();
    }
}

impl Renew for Stage {
    fn renew(&mut self, excess: &mut Excess) {
        let input = &mut self.input;
        input.row_bytes = None;
        input.failure.renew(excess);
        input.rest.renew(excess);
        let allocator = input.rest.allocator();
        renew_swapped(&mut input.selected, allocator, excess);
        renew_swapped(&mut input.scratch, allocator, excess);
        input.dense_cols.renew(excess);
        input.mask_capture.reset();
        if let Some(rf_scratch) = &mut input.rf_scratch {
            rf_scratch.renew(excess);
            if excess.takes(size_of::<ProbeScratch>()) {
                input.rf_scratch = None;
            }
        }
        // a reader that holds an output yet frees it, or leaves it to the next execution
        for output in self.kept.iter_mut().chain([&mut self.output]) {
            if let Some(output) = Arc::get_mut(output) {
                output.renew(excess);
            }
        }
        if let Some(stage_few) = &mut self.few {
            stage_few.renew(excess);
            if excess.takes(size_of::<StageFew>()) {
                self.few = None;
            }
        }
        self.active = Active::Output;
        self.has_next = false;
        renew_room(&mut self.kept, excess);
    }
}

impl Pipeline {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            allocator: allocator.clone(),
            columns: AcVec::new_in(allocator.clone()),
            rows: 0,
            batch_bytes: 0,
            group_pushed_rows: 0,
            lasting_scratch: AcVec::new_in(allocator.clone()),
            stages: AcVec::new_in(allocator.clone()),
        }
    }

    /// Total rows pushed into a trailing [`Step::GroupPush`] during the current input batch.
    pub fn group_pushed_rows(&self) -> u64 {
        self.group_pushed_rows
    }

    /// Takes a batch for `steps` steps, and forgets the last one.
    ///
    /// # Safety
    /// The columns describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), until the batch is done and its
    /// output read.
    pub unsafe fn begin(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
        steps: usize,
        sizing: Sizing,
    ) -> KernelResult<()> {
        if rows > u32::MAX as usize {
            return Err(KernelError::invalid(format!(
                "pipeline batch has too many rows ({rows})"
            )));
        }
        self.columns.clear();
        self.columns.extend_from_slice(columns)?;
        self.rows = rows;
        self.batch_bytes = sizing.bytes;
        self.group_pushed_rows = 0;
        while self.stages.len() < steps {
            self.stages.push(Stage::new(&self.allocator)?)?;
        }
        self.stages.truncate(steps);
        if sizing.is_first {
            for stage in self.stages.iter_mut() {
                stage.input.row_bytes = None;
            }
        }
        self.stop();
        if let Some(first) = self.stages.first_mut() {
            first.input.begin();
        }
        Ok(())
    }

    /// Goes on with the batch, and writes output of the last step to `target`. `step` returns
    /// the step with an index for one use of it. The output may point at what the pipeline
    /// holds until the next call, or with [`Lifetime::Values`] until `target` is written again.
    /// It has [`BATCH_ROWS`] rows at most.
    ///
    /// # Safety
    /// The input of [`Pipeline::begin`] is still there. Each call for a batch passes the same
    /// steps, which are open, and whose builds are complete. What they point at lasts as long as
    /// the output.
    pub unsafe fn next<'a>(
        &mut self,
        step: &mut dyn FnMut(usize) -> KernelResult<Step<'a>>,
        usage: Use,
        target: &mut RowBatch,
    ) -> KernelResult<Progress> {
        target.clear();
        let steps = self.stages.len();
        for _ in 0..ROUNDS {
            let Some(turn) = self.next_turn() else {
                target.end(0, None)?;
                return Ok(Progress::NeedsInput);
            };
            let (Turn::Run(at) | Turn::PassOn(at) | Turn::Fail(at)) = turn;
            let stage_usage = Use {
                rows: wanted_of(step, at + 1..steps, usage.rows)?,
                ..usage
            };
            let (before, stages) = self.stages.split_at_mut(at);
            let Some((stage, after)) = stages.split_first_mut() else {
                break;
            };
            if let Turn::Fail(_) = turn {
                target.clear();
                target.end(0, stage.input.failure.records().first())?;
                self.stop();
                return Ok(Progress::Failed);
            }
            let Stage { input, output, kept, few, active, has_next } = stage;
            let is_last = after.is_empty();
            let mut progress = Progress::HasOutput;
            // whether the output is self-contained (does not point into `before` outputs)
            let mut is_apart = true;
            // which stage-owned batch `target` points into when `is_last`
            let mut holds_source: Option<Active> = None;
            let produced_rows: usize;
            if let Turn::PassOn(_) = turn {
                let stage_few = few
                    .as_mut()
                    .ok_or_else(|| KernelError::invalid("missing collected rows"))?;
                let batch = stage_few.few.finish()?;
                produced_rows = batch.rows();
                if is_last {
                    expose_to_target(batch, target)?;
                    holds_source = Some(Active::Few);
                } else {
                    *active = Active::Few;
                }
            } else if std::mem::take(has_next) {
                let batch = few
                    .as_ref()
                    .and_then(|stage_few| stage_few.next.as_ref())
                    .ok_or_else(|| KernelError::invalid("missing deferred batch"))?;
                produced_rows = batch.rows();
                if is_last {
                    expose_to_target(batch, target)?;
                    holds_source = Some(Active::Next);
                } else {
                    *active = Active::Next;
                }
                is_apart = false;
            } else {
                let (columns, rows, before_mask) = match before.last() {
                    Some(before) => {
                        let out = before.active_output();
                        (out.columns(), out.rows(), out.filter_mask())
                    }
                    None => (self.columns.as_slice(), self.rows, None),
                };
                let step = step(at)?;
                if let Step::GroupPush {
                    grouping,
                    driver,
                    lasting,
                    first_token,
                    is_backward,
                } = step
                {
                    if !is_last {
                        return Err(KernelError::invalid("group push must be the last step"));
                    }
                    if rows == 0 {
                        input.taken = 0;
                        input.is_open = false;
                        continue;
                    }
                    let base = first_token.wrapping_add(self.group_pushed_rows);
                    let tokens = if is_backward {
                        Tokens::Down(!base)
                    } else {
                        Tokens::From(base)
                    };
                    // StageFew keeps pass-through pipeline input columns pointing at `self.columns`
                    // (only replacing `desc.index`), while materialized columns (`Source::Values`)
                    // live in stage-owned buffers reused on later batches. Preserve `lasting[i]`
                    // only for columns whose storage still matches `self.columns`.
                    let mut lasting_stack = [0u8; 64];
                    let group_lasting: &[u8] = if lasting.is_empty()
                        || !before.iter().any(|s| matches!(s.active, Active::Few))
                    {
                        lasting
                    } else if !lasting.iter().any(|&f| f != 0) {
                        &[]
                    } else {
                        let count = columns.len().min(lasting.len());
                        let buf: &mut [u8] = if count <= lasting_stack.len() {
                            &mut lasting_stack[..count]
                        } else {
                            self.lasting_scratch.clear();
                            self.lasting_scratch.resize(count, 0)?;
                            &mut self.lasting_scratch[..]
                        };
                        for (i, slot) in buf.iter_mut().enumerate() {
                            if lasting[i] != 0 {
                                let desc = &columns[i];
                                let is_input = self
                                    .columns
                                    .get(i)
                                    .is_some_and(|own| few::is_same_column(own, desc))
                                    || self
                                        .columns
                                        .iter()
                                        .any(|own| few::is_same_column(own, desc));
                                *slot = u8::from(is_input);
                            }
                        }
                        buf
                    };
                    let group_input = GroupInput { columns, rows, tokens, lasting: group_lasting };
                    let active_mask =
                        before_mask.filter(|mask| input.taken == 0 && rows == mask.kept_rows);
                    let _index_cache = crate::kernel::expr::input::enter_index_cache();
                    // SAFETY: `before_mask.words` stays live inside `before.last().active_output()`
                    // across `push_step`, `columns` stay valid for the call, and `driver` belongs
                    // exclusively to this thread.
                    let _mask_guard = active_mask.map(|mask| unsafe {
                        crate::kernel::expr::input::enter_active_mask(
                            crate::kernel::expr::input::ActiveMask {
                                index_ptr: mask.index_ptr,
                                base_row: mask.base_row,
                                total_rows: mask.total_rows,
                                kept_rows: mask.kept_rows,
                                words: mask.words.as_ptr(),
                            },
                        )
                    });
                    let group_progress = unsafe { driver.push_step(grouping, &group_input) }?;
                    match group_progress {
                        Progress::NeedsInput => {
                            self.group_pushed_rows =
                                self.group_pushed_rows.wrapping_add(rows as u64);
                            input.taken = rows;
                            input.is_open = false;
                            continue;
                        }
                        Progress::NotDone => {
                            // S4 bounded compaction quantum: input is already ingested; re-entry
                            // resumes compaction without re-pushing the rows.
                            input.is_open = true;
                            target.clear();
                            target.end(0, None)?;
                            return Ok(Progress::NotDone);
                        }
                        Progress::Failed => {
                            let err = driver.failure().copied();
                            target.clear();
                            target.end(0, err.as_ref())?;
                            self.stop();
                            return Ok(Progress::Failed);
                        }
                        _ => {
                            return Err(KernelError::invalid(
                                "unexpected progress from group push",
                            ));
                        }
                    }
                }
                // a projection leaves as many rows as it reads; a count-only filter emits no columns
                let is_selective = !matches!(step, Step::Project { .. } | Step::FilterCount { .. });
                let options = (stage_usage, self.batch_bytes);
                let had_few = few.as_ref().is_some_and(|sf| sf.few.rows() > 0);
                // Bound small-batch collection by the caller's LIMIT (`usage.rows`), not `stage_usage.rows`:
                // when a caller only needs a few rows (e.g. LIMIT 5), an earlier step must pass on as soon as
                // it has `usage.rows` rows rather than buffering an entire morsel before a downstream filter.
                let enough = usage.rows.min(ENOUGH_ROWS);
                let has_more = |input: &Input| input.has_more(rows) || has_open(before, self.rows);
                if had_few {
                    let sf = few
                        .as_mut()
                        .ok_or_else(|| KernelError::invalid("missing collected rows"))?;
                    let StageFew { few: stage_few, next, next_kept } = &mut **sf;
                    let run_dst = writable_opt(next, next_kept, &self.allocator)?;
                    // SAFETY: forwarded to the caller.
                    progress =
                        unsafe { input.run(step, columns, rows, before_mask, options, run_dst) }?;
                    is_apart = false;
                    let count = run_dst.rows();
                    let is_small = is_selective && count < FEW_ROWS.min(enough);
                    if count > 0
                        && is_small
                        // SAFETY: forwarded to the caller.
                        && unsafe { stage_few.add(run_dst.columns(), count, &self.columns) }?
                    {
                        run_dst.clear();
                        run_dst.end(0, None)?;
                        if stage_few.rows() >= enough
                            || stage_few.has_bytes(most_bytes(self.batch_bytes))
                        {
                            let batch = stage_few.finish()?;
                            produced_rows = batch.rows();
                            if is_last {
                                expose_to_target(batch, target)?;
                                holds_source = Some(Active::Few);
                            } else {
                                *active = Active::Few;
                            }
                            is_apart = true;
                        } else {
                            produced_rows = 0;
                        }
                    } else if count > 0 {
                        *has_next = true;
                        let batch = stage_few.finish()?;
                        produced_rows = batch.rows();
                        if is_last {
                            expose_to_target(batch, target)?;
                            holds_source = Some(Active::Few);
                        } else {
                            *active = Active::Few;
                        }
                        is_apart = true;
                    } else {
                        produced_rows = 0;
                    }
                } else {
                    let run_dst = if is_last {
                        &mut *target
                    } else {
                        writable(output, kept, &self.allocator)?
                    };
                    // SAFETY: forwarded to the caller.
                    progress =
                        unsafe { input.run(step, columns, rows, before_mask, options, run_dst) }?;
                    is_apart = false;
                    let count = run_dst.rows();
                    let is_small = is_selective && count < FEW_ROWS.min(enough);
                    if count > 0 && is_small && has_more(input) {
                        let stage_few = match few {
                            Some(sf) => &mut sf.few,
                            None => {
                                &mut few
                                    .insert(Box::try_new_in(
                                        StageFew::new(&self.allocator),
                                        self.allocator.clone(),
                                    )?)
                                    .few
                            }
                        };
                        // SAFETY: forwarded to the caller.
                        if unsafe { stage_few.add(run_dst.columns(), count, &self.columns) }? {
                            run_dst.clear();
                            run_dst.end(0, None)?;
                            if stage_few.rows() >= enough
                                || stage_few.has_bytes(most_bytes(self.batch_bytes))
                            {
                                let batch = stage_few.finish()?;
                                produced_rows = batch.rows();
                                if is_last {
                                    expose_to_target(batch, target)?;
                                    holds_source = Some(Active::Few);
                                } else {
                                    *active = Active::Few;
                                }
                                is_apart = true;
                            } else {
                                produced_rows = 0;
                            }
                        } else {
                            if !is_last {
                                *active = Active::Output;
                            }
                            produced_rows = count;
                        }
                    } else {
                        if count > 0 && !is_last {
                            *active = Active::Output;
                        }
                        produced_rows = count;
                    }
                }
            }
            if let Some(after) = after.first_mut() {
                if produced_rows > 0 {
                    after.input.begin();
                } else {
                    after.input.taken = usize::MAX;
                }
                if progress == Progress::NotDone {
                    break;
                }
                continue;
            }
            if produced_rows > 0 {
                if let Some(src) = holds_source {
                    let batch = match src {
                        Active::Few => few.as_ref().and_then(|sf| sf.few.batch()),
                        Active::Next => few.as_ref().and_then(|sf| sf.next.as_ref()),
                        Active::Output => Some(&*output),
                    };
                    if let Some(batch) = batch {
                        match usage.lifetime {
                            Lifetime::Values => target.hold(batch)?,
                            Lifetime::Batch => target.count(batch),
                        }
                    }
                }
                // the caller sizes its next input by the bytes of all steps
                for before_stage in before.iter() {
                    let out = before_stage.active_output();
                    match usage.lifetime {
                        Lifetime::Values if !is_apart => target.hold(out)?,
                        _ => target.count(out),
                    }
                }
                return Ok(match self.next_turn() {
                    None => Progress::NeedsInput,
                    Some(_) => Progress::HasOutput,
                });
            }
            if progress == Progress::NotDone {
                target.clear();
                target.end(0, None)?;
                return Ok(progress);
            }
        }
        target.clear();
        target.end(0, None)?;
        Ok(Progress::NotDone)
    }

    /// What the pipeline does next, or `None` when it is done with its batch. The batches between
    /// the steps are done from the last to the first. The rows that wait behind a step go on once
    /// none before has more of them, or before the error of one that comes behind them.
    fn next_turn(&self) -> Option<Turn> {
        let waits = |at: &usize| {
            self.stages
                .get(*at)
                .is_some_and(|stage| stage.few_rows() > 0)
        };
        let steps = 0..self.stages.len();
        let Some(at) = last_open(&self.stages, self.rows) else {
            return steps.clone().find(waits).map(Turn::PassOn);
        };
        let stage = self.stages.get(at)?;
        if stage.has_next || stage.input.failure.records().is_empty() {
            return Some(Turn::Run(at));
        }
        let waiting = (at..steps.end).find(waits);
        Some(waiting.map_or(Turn::Fail(at), Turn::PassOn))
    }

    /// Leaves the steps nothing to do.
    fn stop(&mut self) {
        for stage in self.stages.iter_mut() {
            stage.input.begin();
            stage.input.taken = usize::MAX;
            if let Some(sf) = &mut stage.few {
                sf.few.clear();
            }
            stage.active = Active::Output;
            stage.has_next = false;
        }
    }
}

/// What a pipeline does next with the step of this index.
#[derive(Copy, Clone, Debug)]
enum Turn {
    /// The step goes on with its input, or its reader gets [`Stage::next`].
    Run(usize),
    /// Its reader gets the rows that wait behind it.
    PassOn(usize),
    /// The caller gets its error.
    Fail(usize),
}

/// The last step with something left to do for a batch of `rows` rows.
fn last_open(stages: &[Stage], rows: usize) -> Option<usize> {
    (0..stages.len()).rev().find(|&at| {
        let rows = match at.checked_sub(1).and_then(|at| stages.get(at)) {
            Some(before) => before.active_output().rows(),
            None => rows,
        };
        stages
            .get(at)
            .is_some_and(|stage| stage.has_next || stage.input.has_more(rows))
    })
}

/// Whether some of `stages` may have more rows for the step behind them.
fn has_open(stages: &[Stage], rows: usize) -> bool {
    last_open(stages, rows).is_some() || stages.iter().any(|stage| stage.few_rows() > 0)
}

/// The most bytes of texts that wait, where the values of a batch are to take `batch_bytes`, or
/// as many as they need for 0.
fn most_bytes(batch_bytes: usize) -> usize {
    match batch_bytes {
        0 => usize::MAX,
        bytes => bytes,
    }
}

impl Stage {
    fn new(allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            input: Input {
                taken: 0,
                is_open: false,
                row_bytes: None,
                failure: CellErrors::new(allocator.clone()),
                rest: AcVec::new_in(allocator.clone()),
                selected: AcVec::new_in(allocator.clone()),
                scratch: AcVec::new_in(allocator.clone()),
                dense_cols: AcVec::new_in(allocator.clone()),
                mask_capture: FilterMaskCapture::new(),
                rf_scratch: None,
            },
            output: shared(RowBatch::new(allocator), allocator)?,
            kept: AcVec::new_in(allocator.clone()),
            few: None,
            active: Active::Output,
            has_next: false,
        })
    }

    fn few_rows(&self) -> usize {
        self.few.as_ref().map_or(0, |sf| sf.few.rows())
    }

    fn active_output(&self) -> &Arc<RowBatch, QdbAllocator> {
        match self.active {
            Active::Output => &self.output,
            Active::Next => self
                .few
                .as_ref()
                .and_then(|sf| sf.next.as_ref())
                .unwrap_or(&self.output),
            Active::Few => self
                .few
                .as_ref()
                .and_then(|sf| sf.few.batch())
                .unwrap_or(&self.output),
        }
    }
}

/// Exposes the column descriptors of `source` in `target` without copying data or swapping
/// across allocators.
fn expose_to_target(source: &RowBatch, target: &mut RowBatch) -> KernelResult<()> {
    target.clear();
    for col in source.columns() {
        target.add(*col)?;
    }
    target.end(source.rows(), None)
}

/// `slot`, allocating or recycling from `kept` when absent or held by a reader.
fn writable_opt<'a>(
    slot: &'a mut Option<Arc<RowBatch, QdbAllocator>>,
    kept: &mut AcVec<Arc<RowBatch, QdbAllocator>>,
    allocator: &QdbAllocator,
) -> KernelResult<&'a mut RowBatch> {
    let needs_new = slot
        .as_mut()
        .is_none_or(|batch| Arc::get_mut(batch).is_none());
    if needs_new {
        let replacement = match kept
            .iter_mut()
            .position(|batch| Arc::get_mut(batch).is_some())
        {
            Some(idx) => {
                if let Some(held) = slot.take() {
                    std::mem::replace(&mut kept[idx], held)
                } else {
                    let last = kept.len() - 1;
                    kept.swap(idx, last);
                    pop(kept).ok_or_else(|| KernelError::invalid("missing kept batch"))?
                }
            }
            None => {
                if let Some(held) = slot.take() {
                    kept.push(held)?;
                }
                shared(RowBatch::new(allocator), allocator)?
            }
        };
        *slot = Some(replacement);
    }
    slot.as_mut()
        .and_then(Arc::get_mut)
        .ok_or_else(|| KernelError::invalid("a batch that a reader keeps"))
}

/// `output`, or in its place one that no reader kept.
fn writable<'a>(
    output: &'a mut Arc<RowBatch, QdbAllocator>,
    kept: &mut AcVec<Arc<RowBatch, QdbAllocator>>,
    allocator: &QdbAllocator,
) -> KernelResult<&'a mut RowBatch> {
    if Arc::get_mut(output).is_none() {
        match kept
            .iter_mut()
            .find_map(|batch| Arc::get_mut(batch).is_some().then_some(batch))
        {
            Some(batch) => std::mem::swap(batch, output),
            None => {
                let batch = shared(RowBatch::new(allocator), allocator)?;
                kept.push(std::mem::replace(output, batch))?;
            }
        }
    }
    Arc::get_mut(output).ok_or_else(|| KernelError::invalid("a batch that a reader keeps"))
}

impl Input {
    /// Starts with the first row of a batch.
    fn begin(&mut self) {
        self.taken = 0;
        self.is_open = false;
        self.failure.clear();
    }

    /// Whether the step has something left to do with its input of `rows` rows.
    fn has_more(&self, rows: usize) -> bool {
        self.is_open || !self.failure.records().is_empty() || self.taken < rows
    }

    /// The rows whose values a projection computes at once, so that they take `batch_bytes`.
    fn fitting_rows(&self, batch_bytes: usize) -> usize {
        match self.row_bytes {
            _ if batch_bytes == 0 => BATCH_ROWS,
            None => FIRST_ROWS,
            Some(row_bytes) => (batch_bytes / row_bytes.max(1)).clamp(1, BATCH_ROWS),
        }
    }

    /// Runs `step` over the next rows of its input, the `rows` rows of `columns`, and writes its
    /// output to `output`, whose computed values are to take `batch_bytes` at most, see
    /// [`Sizing::bytes`].
    ///
    /// # Safety
    /// As for [`Pipeline::next`].
    unsafe fn run(
        &mut self,
        step: Step,
        columns: &[ColumnDesc],
        rows: usize,
        before_mask: Option<&FilterMask>,
        (usage, batch_bytes): (Use, usize),
        output: &mut RowBatch,
    ) -> KernelResult<Progress> {
        match step {
            Step::Filter { state, share } => {
                // SAFETY: forwarded to the caller.
                return unsafe { self.filter(state, share, columns, rows, usage.rows, output) };
            }
            Step::FilterCount { state, share } => {
                // SAFETY: forwarded to the caller.
                return unsafe {
                    self.filter_count(state, share, columns, rows, usage.rows, output)
                };
            }
            Step::DynamicFilter { filter, key_columns } => {
                // SAFETY: forwarded to the caller.
                return unsafe {
                    self.dynamic_filter(filter, key_columns, columns, rows, usage.rows, output)
                };
            }
            Step::Project { state: Some(state), share, columns: picked } => {
                let most = self.fitting_rows(batch_bytes);
                let options = Options {
                    share,
                    lifetime: usage.lifetime,
                    ..Options::default()
                };
                // Weak-filter dense eval + in-place SIMD mask compaction (`expr.md` #1):
                // when >= 50% of rows survived the upstream filter and the projection is strictly
                // infallible, deterministic, non-cutting, and fixed-width, evaluate directly on
                // lent pre-filter columns (zero gathers) and compact outputs with the 64-row mask.
                if let Some(mask) = before_mask {
                    if self.taken == 0
                        && rows == mask.kept_rows
                        && most >= rows
                        && rows > 0
                        && mask.kept_rows * 2 >= mask.total_rows
                        && can_eval_dense_masked(state, columns, mask, &mut self.dense_cols)?
                    {
                        output.clear();
                        // SAFETY: forwarded to the caller; `dense_cols` was reconstructed from
                        // `columns` matching `mask.index_ptr` with verified `mask.base_row`.
                        if unsafe {
                            output.evaluate_dense_masked(
                                state,
                                &self.dense_cols,
                                columns,
                                mask,
                                options,
                                picked,
                            )
                        }? {
                            self.taken = rows;
                            output.end(rows, None)?;
                            self.row_bytes = Some(output.written().div_ceil(rows));
                            return Ok(Progress::NeedsInput);
                        }
                    }
                }
                let active_mask = before_mask
                    .filter(|mask| self.taken == 0 && rows == mask.kept_rows && most >= rows);
                let (columns, taken) = take(&mut self.taken, &mut self.rest, columns, rows, most)?;
                output.clear();
                // SAFETY: forwarded to the caller.
                let (mut rows, failure) = unsafe {
                    output.evaluate_with_mask(state, columns, taken, options, picked, active_mask)
                }?;
                // the rows that took too long for this call are the first of the next
                let is_done = rows == taken;
                self.taken -= taken - rows;
                if let Some(error) = failure {
                    rows = error.row as usize;
                    // SAFETY: the batch holds its error until it is written again.
                    unsafe { self.failure.push(*error) }?;
                }
                output.end(rows, None)?;
                if is_done && rows > 0 {
                    self.row_bytes = Some(output.written().div_ceil(rows));
                }
                if !is_done {
                    return Ok(Progress::NotDone);
                }
            }
            Step::Project { state: None, columns: picked, .. } => {
                let (columns, rows) =
                    take(&mut self.taken, &mut self.rest, columns, rows, BATCH_ROWS)?;
                output.clear();
                for &column in picked {
                    let column = usize::try_from(column).ok().and_then(|at| columns.get(at));
                    output.add(*column.ok_or_else(|| KernelError::invalid("no such column"))?)?;
                }
                output.end(rows, None)?;
            }
            Step::Probe { probe, build, residual, columns: picked } => {
                // SAFETY: forwarded to the caller, in this block.
                let progress = unsafe {
                    if !self.is_open {
                        let (columns, rows) =
                            take(&mut self.taken, &mut self.rest, columns, rows, BATCH_ROWS)?;
                        probe.begin(build, columns, rows)?;
                    }
                    probe.next(build, residual, usage.rows, output)
                }?;
                self.is_open = matches!(progress, Progress::HasOutput | Progress::NotDone);
                match progress {
                    Progress::Failed => {
                        if let Some(error) = output.failure() {
                            // SAFETY: as for a projection.
                            unsafe { self.failure.push(*error) }?;
                        }
                        output.clear();
                        output.end(0, None)?;
                    }
                    Progress::Evaluate => {
                        return Err(KernelError::invalid(
                            "a residual that the kernel cannot test",
                        ));
                    }
                    _ if output.rows() > 0 => output.arrange(picked, &mut self.scratch)?,
                    _ => {}
                }
                return Ok(progress);
            }
            Step::GroupPush { .. } => {
                return Err(KernelError::invalid(
                    "group push must run at the pipeline tail",
                ));
            }
        }
        Ok(Progress::NeedsInput)
    }

    /// Writes to `output` the next of the `rows` rows of `columns` for which the root of `state`
    /// holds, until they are [`ENOUGH_ROWS`] or `wanted`, or one fails. Returns
    /// [`Progress::NotDone`] when it found none in many rows, or the rows take long.
    ///
    /// # Safety
    /// As for [`Pipeline::next`].
    unsafe fn filter(
        &mut self,
        state: &mut State,
        share: usize,
        columns: &[ColumnDesc],
        rows: usize,
        wanted: usize,
        output: &mut RowBatch,
    ) -> KernelResult<Progress> {
        let first = self.taken;
        let numbers = first_physical(columns, rows);
        let room = rows.saturating_sub(first).min(BATCH_ROWS);
        self.selected.resize(room.max(self.selected.len()), 0)?;
        let enough = wanted.clamp(1, ENOUGH_ROWS);
        let mut count = 0;
        let mut is_slow = false;
        let is_capturing =
            !state.program().may_cut() && columns.iter().all(|column| column.error_count == 0);
        self.mask_capture.reset();
        let _capture_guard = is_capturing.then(|| {
            // SAFETY: `self.mask_capture` stays valid and exclusively accessed on this thread
            // for the duration of the loop below before `_capture_guard` drops.
            unsafe { rows::enter_capture_mask(&mut self.mask_capture) }
        });
        for _ in 0..ROUNDS {
            let is_enough = count >= enough || is_slow;
            if self.taken == rows || is_enough || !self.failure.records().is_empty() {
                break;
            }
            let at = self.taken;
            let slots = count..count + rows.min(at + room - count) - at;
            let selected = self.selected.get_mut(slots).unwrap_or_default();
            let (rows, columns) = (selected.len(), columns_at(columns, at, &mut self.rest)?);
            let known = Known { first: numbers + at as u32, ..Known::default() };
            let start = Filtered::default();
            // SAFETY: forwarded to the caller.
            let Filtered { tested, passed } = unsafe {
                state.filter_next::<false>(columns, rows, share, known, start, selected)
            }?;
            self.taken = at + tested;
            is_slow = tested < rows;
            count += passed;
            if let Some(error) = state.errors().first() {
                // SAFETY: the state holds its error until the next call.
                unsafe { self.failure.push(*error) }?;
            }
        }
        drop(_capture_guard);
        output.clear();
        let tested_total = self.taken - first;
        if count == tested_total {
            for column in columns_at(columns, first, &mut self.rest)? {
                output.add(*column)?;
            }
        } else if count > 0 {
            output.take_rows_from(&mut self.selected, count, numbers)?;
            for column in columns {
                // SAFETY: forwarded to the caller.
                unsafe { output.select(column) }?;
            }
            if is_capturing
                && self.failure.records().is_empty()
                && self.mask_capture.is_valid
                && self.mask_capture.total_rows == tested_total
                && self.mask_capture.kept_rows == count
            {
                if let Some(base_row) = numbers.checked_add(first as u32) {
                    let index_ptr = output.rows_ptr();
                    if index_ptr != 0 {
                        output.set_filter_mask(FilterMask {
                            index_ptr,
                            base_row,
                            total_rows: self.mask_capture.total_rows,
                            kept_rows: count,
                            words: self.mask_capture.words,
                        });
                    }
                }
            }
        }
        output.end(count, None)?;
        Ok(if is_slow || count == 0 && self.taken < rows {
            Progress::NotDone
        } else {
            Progress::NeedsInput
        })
    }

    /// Counts rows passing `state`'s filter via popcnt without materializing a selection row list
    /// or column descriptors (`expr.md` #2). Falls back to [`Self::filter`] if any row can fail.
    ///
    /// # Safety
    /// As for [`Pipeline::next`].
    unsafe fn filter_count(
        &mut self,
        state: &mut State,
        share: usize,
        columns: &[ColumnDesc],
        rows: usize,
        wanted: usize,
        output: &mut RowBatch,
    ) -> KernelResult<Progress> {
        let program = state.program();
        if program.can_fail()
            || program.can_fail_row()
            || columns.iter().any(|column| column.error_count > 0)
        {
            // SAFETY: forwarded to the caller.
            return unsafe { self.filter(state, share, columns, rows, wanted, output) };
        }
        let max_count = wanted.clamp(1, i32::MAX as usize);
        let mut count = 0usize;
        let mut is_slow = false;
        let _count_guard = rows::enter_count_only();
        for _ in 0..ROUNDS {
            if self.taken == rows || count >= max_count || is_slow {
                break;
            }
            let at = self.taken;
            let rem = rows - at;
            let slice_len = rem.min(BATCH_ROWS).min(max_count - count);
            let slice_cols = columns_at(columns, at, &mut self.rest)?;
            let known = Known::default();
            let start = Filtered::default();
            // SAFETY: forwarded to the caller; count-only mode never writes to `target`.
            let Filtered { tested, passed } = unsafe {
                state.filter_next::<false>(slice_cols, slice_len, share, known, start, &mut [])
            }?;
            self.taken = at + tested;
            is_slow = tested < slice_len;
            count += passed;
        }
        drop(_count_guard);
        output.clear();
        output.end(count, None)?;
        Ok(if is_slow || count == 0 && self.taken < rows {
            Progress::NotDone
        } else {
            Progress::NeedsInput
        })
    }

    /// Writes to `output` the next of the `rows` rows of `columns` that pass the runtime dynamic
    /// `filter` on `key_columns`, until [`ENOUGH_ROWS`] or `wanted` rows are collected.
    ///
    /// # Safety
    /// As for [`Pipeline::next`].
    unsafe fn dynamic_filter(
        &mut self,
        filter: &RuntimeFilter,
        key_columns: &[u32],
        columns: &[ColumnDesc],
        rows: usize,
        wanted: usize,
        output: &mut RowBatch,
    ) -> KernelResult<Progress> {
        fn pass_through(
            taken: &mut usize,
            rest: &mut AcVec<ColumnDesc>,
            columns: &[ColumnDesc],
            rows: usize,
            output: &mut RowBatch,
        ) -> KernelResult<Progress> {
            let (slice_cols, count) = take(taken, rest, columns, rows, BATCH_ROWS)?;
            output.clear();
            for column in slice_cols {
                output.add(*column)?;
            }
            output.end(count, None)?;
            Ok(Progress::NeedsInput)
        }

        filter.validate_probe_inputs(columns, key_columns, rows)?;
        match filter.state() {
            FilterState::Unbuilt => {
                return Err(KernelError::invalid("probing an unbuilt runtime filter"));
            }
            FilterState::Empty => {
                let has_key_error = key_columns
                    .iter()
                    .any(|&col_idx| columns[col_idx as usize].error_count > 0);
                if !has_key_error {
                    self.taken = rows;
                    output.clear();
                    output.end(0, None)?;
                    return Ok(Progress::NeedsInput);
                }
            }
            FilterState::Bypassed => {
                return pass_through(&mut self.taken, &mut self.rest, columns, rows, output);
            }
            FilterState::Ready | FilterState::MinMaxOnly => {}
        }

        let first = self.taken;
        let numbers = first_physical(columns, rows);
        let room = rows.saturating_sub(first).min(BATCH_ROWS);
        if self
            .selected
            .resize(room.max(self.selected.len()), 0)
            .is_err()
        {
            return pass_through(&mut self.taken, &mut self.rest, columns, rows, output);
        }
        let enough = wanted.clamp(1, ENOUGH_ROWS);
        let allocator = self.rest.allocator().clone();
        let rf_scratch = match &mut self.rf_scratch {
            Some(s) => s,
            none => match Box::try_new_in(ProbeScratch::new(&allocator), allocator) {
                Ok(scratch) => none.insert(scratch),
                Err(_) => {
                    return pass_through(&mut self.taken, &mut self.rest, columns, rows, output);
                }
            },
        };

        let mut count = 0usize;
        for _ in 0..ROUNDS {
            if self.taken == rows || count >= enough {
                break;
            }
            let at = self.taken;
            let slice_len = rows.min(at + room - count) - at;
            let piece_cols = columns_at(columns, at, &mut self.rest)?;
            let dst = self
                .selected
                .get_mut(count..count + slice_len)
                .unwrap_or_default();
            // SAFETY: forwarded to the caller.
            let passed = match unsafe {
                filter.probe_batch(piece_cols, key_columns, slice_len, None, dst, rf_scratch)
            } {
                Ok(passed) => passed,
                Err(err) if err.is_out_of_memory() => {
                    if count == 0 {
                        return pass_through(
                            &mut self.taken,
                            &mut self.rest,
                            columns,
                            rows,
                            output,
                        );
                    }
                    break;
                }
                Err(err) => return Err(err),
            };
            self.taken = at + slice_len;
            shift(
                dst.get_mut(..passed).unwrap_or_default(),
                numbers as usize + at,
                slice_len,
            )?;
            count += passed;
        }
        output.clear();
        if count == self.taken - first {
            for column in columns_at(columns, first, &mut self.rest)? {
                output.add(*column)?;
            }
        } else if count > 0 {
            output.take_rows_from(&mut self.selected, count, numbers)?;
            for column in columns {
                // SAFETY: forwarded to the caller.
                unsafe { output.select(column) }?;
            }
        }
        output.end(count, None)?;
        Ok(if count == 0 && self.taken < rows {
            Progress::NotDone
        } else {
            Progress::NeedsInput
        })
    }
}

/// The physical row in which the first of `columns` that lies in one piece has the first of the
/// `rows` rows of a batch, or 0. The columns of a range of a table all start with the same one, so
/// a list of rows that count from it maps each of them onto its memory as it is.
fn first_physical(columns: &[ColumnDesc], rows: usize) -> u32 {
    let mut starts = columns
        .iter()
        .filter(|column| column.index == 0 && column.identity_step == 1)
        .filter(|column| !matches!(column.layout, layout::ABSENT | layout::UNREAD));
    let start = starts.next().map_or(0, |column| column.identity_start);
    match usize::try_from(start) {
        Ok(first)
            if first
                .checked_add(rows)
                .is_some_and(|end| end <= i32::MAX as usize) =>
        {
            first as u32
        }
        _ => 0,
    }
}

/// Checks whether a projection `state` over `columns` (filtered by `mask`) is safe and eligible
/// for dense pre-filter evaluation followed by in-place SIMD mask compaction, populating
/// `dense_cols` with the reconstructed pre-filter column descriptors when eligible.
fn can_eval_dense_masked(
    state: &State,
    columns: &[ColumnDesc],
    mask: &FilterMask,
    dense_cols: &mut AcVec<ColumnDesc>,
) -> KernelResult<bool> {
    let program = state.program();
    if program.can_fail()
        || program.can_fail_row()
        || program.may_cut()
        || state.is_by_row()
        || !program.root_types().iter().all(|ty| !ty.is_variable())
        || program.instrs().iter().any(|instr| {
            instr.ty.is_variable() || instr.flags & (flags::NON_DETERMINISTIC | flags::RANDOM) != 0
        })
    {
        return Ok(false);
    }
    let Ok(base_start) = i32::try_from(mask.base_row) else {
        return Ok(false);
    };
    if (mask.base_row as usize)
        .checked_add(mask.total_rows)
        .is_none_or(|end| end > i32::MAX as usize)
    {
        return Ok(false);
    }
    dense_cols.clear();
    dense_cols.reserve(columns.len())?;
    for col in columns {
        if col.error_count != 0 {
            return Ok(false);
        }
        if matches!(col.layout, layout::ABSENT | layout::UNREAD)
            || (col.index == 0 && col.identity_step == 0)
        {
            dense_cols.push(*col)?;
        } else if col.index == mask.index_ptr {
            dense_cols.push(ColumnDesc {
                index: 0,
                identity_start: base_start,
                identity_step: 1,
                ..*col
            })?;
        } else {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Counts `selected`, some of the `rows` rows from row `first` on, from row 0.
fn shift(selected: &mut [u32], first: usize, rows: usize) -> KernelResult<()> {
    if first == 0 {
        return Ok(());
    }
    // one test for the last of them, as a test of each keeps the compiler from adding several at once
    if first
        .checked_add(rows)
        .is_none_or(|end| end > u32::MAX as usize)
    {
        return Err(KernelError::invalid(format!(
            "too many rows in a batch [first={first}, rows={rows}]"
        )));
    }
    struct ShiftTask<'a> {
        selected: &'a mut [u32],
        delta: u32,
    }
    impl SimdTask for ShiftTask<'_> {
        type Output = ();

        #[inline(always)]
        fn run<S: Simd>(self, _: S) {
            let delta = self.delta;
            for row in self.selected {
                *row = row.wrapping_add(delta);
            }
        }
    }
    dispatch(Tier::detect(), ShiftTask { selected, delta: first as u32 });
    Ok(())
}

/// The rows with which the `later` steps have enough, whose caller has enough with `rows`: as
/// many while each step returns a row for each one of its input. Another may drop any number.
fn wanted_of<'a>(
    step: &mut dyn FnMut(usize) -> KernelResult<Step<'a>>,
    later: Range<usize>,
    rows: usize,
) -> KernelResult<usize> {
    if rows != usize::MAX {
        for at in later {
            if !matches!(step(at)?, Step::Project { .. }) {
                return Ok(usize::MAX);
            }
        }
    }
    Ok(rows)
}

/// The next rows of a batch of `rows` rows, of which a step took the first `taken`: at most
/// `most` of them, in columns that start with the first one.
fn take<'a>(
    taken: &mut usize,
    rest: &'a mut AcVec<ColumnDesc>,
    columns: &'a [ColumnDesc],
    rows: usize,
    most: usize,
) -> KernelResult<(&'a [ColumnDesc], usize)> {
    let first = *taken;
    let count = rows.saturating_sub(first).min(most);
    *taken = first + count;
    Ok((columns_at(columns, first, rest)?, count))
}

/// `columns` from row `first` on.
fn columns_at<'a>(
    columns: &'a [ColumnDesc],
    first: usize,
    rest: &'a mut AcVec<ColumnDesc>,
) -> KernelResult<&'a [ColumnDesc]> {
    if first == 0 {
        Ok(columns)
    } else {
        columns_from(columns, first, rest)
    }
}

#[cfg(test)]
mod unread_tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::program::Program;
    use crate::kernel::expr::tests::Writer;
    use crate::kernel::expr::types::SqlType;
    use std::sync::Arc;

    #[test]
    fn pipeline_plumbing_skips_layout_unread_while_value_reader_rejects_it() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        let unread = ColumnDesc {
            layout: layout::UNREAD,
            ty: SqlType::LONG.code(),
            index: 0,
            identity_start: 777,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let vals = [10i64, 20, 30, 40];
        let mut live = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: vals.as_ptr() as u64,
            data_size: std::mem::size_of_val(&vals) as u64,
            identity_start: 5,
            identity_step: 1,
            ..ColumnDesc::default()
        };

        // `first_physical` must skip `layout::UNREAD` and read `identity_start` from `live`.
        assert_eq!(first_physical(&[unread, live], 4), 5);

        // `can_eval_dense_masked` must preserve `layout::UNREAD` without disqualifying dense eval.
        let mut w = Writer::default();
        let c1 = w.column(1, SqlType::LONG);
        let one = w.long(1);
        let sum = w.call("ADD_LONG", SqlType::LONG, &[c1, one]);
        w.root(sum);
        let bytes = w.bytes();
        let program = Arc::try_new_in(
            Program::parse(&bytes, alloc.clone()).unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let state = State::new(program, Tier::detect(), alloc.clone()).unwrap();

        let idx = [0i32, 2];
        live.index = idx.as_ptr() as u64;
        live.identity_start = 0;
        live.identity_step = 0;
        let mut words = [0u64; 32];
        words[0] = 0b0101;
        let mask = FilterMask {
            index_ptr: idx.as_ptr() as u64,
            base_row: 0,
            total_rows: 4,
            kept_rows: 2,
            words,
        };
        let mut dense_cols = AcVec::new_in(alloc.clone());
        let ok = can_eval_dense_masked(&state, &[unread, live], &mask, &mut dense_cols).unwrap();
        assert!(ok, "layout::UNREAD must not break dense masked evaluation");
        assert_eq!(dense_cols[0].layout, layout::UNREAD);
        assert_eq!(dense_cols[1].index, 0);
        assert_eq!(dense_cols[1].identity_step, 1);

        // Actual value evaluation MUST strictly reject reading a `layout::UNREAD` column.
        let mut w0 = Writer::default();
        let c0 = w0.column(0, SqlType::LONG);
        w0.root(c0);
        let bytes0 = w0.bytes();
        let prog0 = Arc::try_new_in(
            Program::parse(&bytes0, alloc.clone()).unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let mut state0 = State::new(prog0, Tier::detect(), alloc.clone()).unwrap();
        let mut out_batch = RowBatch::new(&alloc);
        // SAFETY: `unread` and `live` stay live across `evaluate_with_mask`.
        let err = unsafe {
            out_batch.evaluate_with_mask(
                &mut state0,
                &[unread, live],
                4,
                Options::default(),
                &[0],
                None,
            )
        };
        assert!(
            err.is_err(),
            "expression evaluation must reject layout::UNREAD"
        );
    }

    #[test]
    fn dynamic_filter_degrades_to_passthrough_on_oom() {
        use crate::kernel::runtime_filter::{RuntimeFilterKeySpec, RuntimeFilterSpec};
        use crate::kernel::simd::KeyRange;

        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();
        let spec = RuntimeFilterSpec::new(
            &[RuntimeFilterKeySpec { ty: SqlType::LONG, is_null_equal: true }],
            &alloc,
        )
        .unwrap();
        let rf = RuntimeFilter::new(spec, &alloc);
        rf.begin_join_build_with_budget(
            10,
            Some(KeyRange { min: 100, max: 200, has_sentinel: false }),
            0,
        );
        assert_eq!(rf.state(), FilterState::MinMaxOnly);

        let vals = [1i64, 2, 3, 4];
        let desc = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: vals.as_ptr() as u64,
            data_size: std::mem::size_of_val(&vals) as u64,
            identity_start: 0,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let mut pipe = Pipeline::new(&alloc);
        let mut out = RowBatch::new(&alloc);
        // Pre-warm output column vector and pipeline step state so pass-through allocates 0 bytes.
        out.add(desc).unwrap();
        out.clear();
        // SAFETY: `vals` outlives `pipe` calls.
        unsafe {
            pipe.begin(&[desc], vals.len(), 1, Sizing { bytes: 0, is_first: true })
                .unwrap();
        }
        // Cap query tracker at current usage so `selected` / `ProbeScratch` allocation fails OOM.
        tas.set_tracker_limit(tas.tracker_used());
        // SAFETY: `vals` and `rf` outlive `next`.
        let prog = unsafe {
            pipe.next(
                &mut |_| Ok(Step::DynamicFilter { filter: &rf, key_columns: &[0] }),
                Use { lifetime: Lifetime::Batch, rows: usize::MAX },
                &mut out,
            )
        }
        .expect("OOM during dynamic filter probe must degrade to pass-through");
        assert_eq!(prog, Progress::NeedsInput);
        assert_eq!(out.rows(), vals.len());
    }
}
