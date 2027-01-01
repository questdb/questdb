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

//! Narrow per-partition fused `Merge -> Consume -> Destroy` consumers for hash GROUP BY:
//!
//! 1. [`FusedTopN`]: streams each L2-hot merged partition directly into a worker-local
//!    [`OrderBy`] bounded Top-N heap (copying surviving variable-width values into owned memory),
//!    then drops the partition immediately.
//! 2. [`FusedOuterAgg`]: streams each L2-hot merged partition directly into a worker-local unkeyed
//!    outer [`GroupDriver`], then drops the partition immediately.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::types::SqlType;
use crate::kernel::group::hash::{GroupDriver, Grouping, RoundStep};
use crate::kernel::group::inplace::{
    ArgGatherWork, ArgGroupLocation, InPlaceArgGroups, InPlaceStateGroups,
};
use crate::kernel::group::inputs::GroupInput;
use crate::kernel::group::read::{GroupColumns, GroupReader};
use crate::kernel::group::spec::{ArgRowSpec, GroupSpec};
use crate::kernel::group::spec_reads_tokens;
use crate::kernel::group::table::{address_run, GroupRun};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::order_by::{self, OrderBy};
use crate::kernel::progress::Progress;
use crate::kernel::rounds::lock;
use crate::kernel::row_store::{RowBatch, RowLayout};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::sort::driver::Limit;
use crate::kernel::sort::keys::{flags as key_flags, KeyDesc};
use crate::kernel::tokens::Tokens;
use crate::kernel::BATCH_ROWS;
use alloc_checked::claim::Claim;
use std::simd::cmp::SimdPartialOrd;
use std::simd::i64x8;
use std::sync::{Arc, Mutex};

const EMPTY_COLUMN_DESC: ColumnDesc = ColumnDesc {
    layout: 0,
    ty: 0,
    data: 0,
    data_size: 0,
    aux: 0,
    aux_size: 0,
    index: 0,
    identity_start: 0,
    identity_step: 0,
    errors: 0,
    error_count: 0,
    symbols: 0,
    slice_pages: 0,
    slice_pages_count: 0,
};

/// Synthetic identity sequence `0, 1, 2, ...` used with `id_base` to pass group indices into the
/// worker-local key-only Top-N pruner without allocating a locator column.
const COUNTING_IDS: ColumnDesc = ColumnDesc {
    layout: layout::FIXED,
    ty: SqlType::LONG.code(),
    data: 0,
    data_size: 0,
    aux: 0,
    aux_size: 0,
    index: 0,
    identity_start: 0,
    identity_step: 1,
    errors: 0,
    error_count: 0,
    symbols: 0,
    slice_pages: 0,
    slice_pages_count: 0,
};

/// L1/L2-hot chunk width for small-LIMIT Top-N streaming so per-worker staging buffers stay tiny.
const TOPN_SMALL_CHUNK_ROWS: usize = 1_024;
const TOPN_SMALL_LIMIT_THRESHOLD: u64 = 256;
/// Maximum `LIMIT` rows eligible for two-stage sort-key pruning inside [`FusedTopN`].
const TOPN_TWO_STAGE_MAX_LIMIT: u64 = 4_096;
/// Minimum partition group count and pruning ratio for two-stage pruning on cheap (non-costly)
/// wide output columns.
const TOPN_CHEAP_PRUNE_MIN_GROUPS: usize = 256;
const TOPN_CHEAP_PRUNE_RATIO: usize = 4;

/// Progress returned by [`FusedConsumer::consume_slice_step`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum ConsumeStep {
    /// A cooperative bounded aggregate-finish quantum yielded for cancellation checks.
    NotDone,
    /// The entire slice was consumed cleanly.
    Done,
    /// A cell error was recorded in the grouping's failure slot.
    CellFailed,
}

#[derive(Copy, Clone, Debug)]
enum ConsumeStage {
    Single {
        offset: usize,
        in_chunk: bool,
    },
    TwoStageKeys {
        offset: usize,
        in_chunk: bool,
    },
    TwoStagePayload {
        kept: usize,
        offset: usize,
        in_chunk: bool,
    },
}

/// Resumable progress cursor for [`FusedConsumer::consume_slice_step`].
///
/// Owns per-task staging scratch (`ChunkReader`, two-stage local `OrderBy`, and surviving
/// locators) while a slice is active so concurrent or interleaved tasks mapped to the same worker
/// slot never corrupt one another across [`ConsumeStep::NotDone`] yields. Scratch is checked out
/// from the worker slot when a slice starts and returned on completion, preserving zero-allocation
/// reuse in the uncontended case and automatic cleanup on drop/cancellation.
pub(super) struct ConsumeCursor {
    slot: Option<usize>,
    stage: ConsumeStage,
    full: Option<Box<ChunkReader, QdbAllocator>>,
    keys: Option<Box<ChunkReader, QdbAllocator>>,
    local_order: Option<Box<OrderBy, QdbAllocator>>,
    locators: Option<AcVec<u64>>,
    direct_heap: Option<Box<DirectI64Heap, QdbAllocator>>,
}

// SAFETY: `ConsumeCursor` exclusively owns its staging buffers; raw pointers inside `ChunkReader`
// only reference the live `GroupRun` owned by the task's active merge state.
unsafe impl Send for ConsumeCursor {}

impl ConsumeCursor {
    pub(super) const fn new() -> Self {
        Self {
            slot: None,
            stage: ConsumeStage::Single { offset: 0, in_chunk: false },
            full: None,
            keys: None,
            local_order: None,
            locators: None,
            direct_heap: None,
        }
    }
}

/// Progress returned by [`FusedConsumer::finish_step`].
pub(super) enum FinishProgress {
    /// A cooperative bounded step yielded for cancellation checks.
    NotDone,
    /// The consumer needs `tasks` parallel `finish_part` calls before the next step.
    Tasks(usize),
    /// Finalization completed and results are ready to read.
    Done,
}

/// Lightweight tag identifying the active [`FusedConsumer`] variant without locking.
#[derive(Copy, Clone, PartialEq, Eq)]
pub(super) enum ConsumerKind {
    None,
    CountOnly,
    TopN,
    OuterAgg,
}

impl ConsumerKind {
    #[inline]
    pub(super) fn is_count_only(self) -> bool {
        self == Self::CountOnly
    }

    #[inline]
    pub(super) fn is_streaming(self) -> bool {
        matches!(self, Self::TopN | Self::OuterAgg)
    }
}

/// Records the first [`CellError`] produced by any fused consumer worker without reallocating on
/// later concurrent failures, keeping the returned pointer immutable until `Grouping::renew`.
pub(super) fn record_fused_failure(
    slot: &Mutex<CellErrors>,
    error: &CellError,
) -> KernelResult<()> {
    let mut guard = lock(slot)?;
    if guard.records().is_empty() {
        // SAFETY: `error` and any payload bytes it references stay live for this call, and
        // `CellErrors::push` copies them into its own arena.
        unsafe { guard.push(*error) }?;
    }
    Ok(())
}

/// Optional consumer fused directly into hash GROUP BY partition merges.
pub(super) enum FusedConsumer {
    None,
    CountOnly,
    TopN(Box<FusedTopN, QdbAllocator>),
    OuterAgg(Box<FusedOuterAgg, QdbAllocator>),
}

impl FusedConsumer {
    #[inline]
    pub(super) fn kind(&self) -> ConsumerKind {
        match self {
            Self::None => ConsumerKind::None,
            Self::CountOnly => ConsumerKind::CountOnly,
            Self::TopN(_) => ConsumerKind::TopN,
            Self::OuterAgg(_) => ConsumerKind::OuterAgg,
        }
    }

    /// Cooperative bounded version of slice streaming: advances `cursor` over
    /// `run[from..from + groups]` into worker slot `worker_id` and returns [`ConsumeStep::NotDone`]
    /// when a heavy aggregate finalizer yields for cancellation checks.
    ///
    /// # Safety
    /// The groups in `run[from..from + groups]` belong to `spec`, stay valid while `cursor` is
    /// active, and any dictionaries registered on the consumer stay live for the call.
    #[allow(clippy::too_many_arguments)]
    pub(super) unsafe fn consume_slice_step(
        &self,
        spec: &GroupSpec,
        run: GroupRun,
        from: usize,
        groups: usize,
        worker_id: usize,
        cursor: &mut ConsumeCursor,
        failure: &Mutex<CellErrors>,
    ) -> KernelResult<ConsumeStep> {
        if groups == 0 {
            return Ok(ConsumeStep::Done);
        }
        match self {
            Self::TopN(topn) => unsafe {
                topn.consume_slice_step(spec, run, from, groups, worker_id, cursor, failure)
            },
            Self::OuterAgg(outer) => unsafe {
                outer.consume_slice_step(spec, run, from, groups, worker_id, cursor, failure)
            },
            Self::None | Self::CountOnly => Ok(ConsumeStep::Done),
        }
    }

    /// Streams a G-1 in-place merged `(key, state)` partition directly into this consumer.
    ///
    /// # Safety
    /// `in_place` belongs to `spec` and stays live for this call, along with any registered
    /// dictionaries.
    pub(super) unsafe fn consume_inplace_state(
        &self,
        spec: &GroupSpec,
        in_place: &InPlaceStateGroups,
        worker_id: usize,
        failure: &Mutex<CellErrors>,
    ) -> KernelResult<ConsumeStep> {
        if in_place.len() == 0 {
            return Ok(ConsumeStep::Done);
        }
        match self {
            Self::TopN(topn) => unsafe {
                topn.consume_inplace_state(spec, in_place, worker_id, failure)
            },
            Self::OuterAgg(outer) => unsafe {
                outer.consume_inplace_state(spec, in_place, worker_id, failure)
            },
            Self::None | Self::CountOnly => Ok(ConsumeStep::Done),
        }
    }

    /// Streams a G-1/G-3 in-place merged compact argument-row partition (with lazy singleton
    /// states) directly into this consumer.
    ///
    /// # Safety
    /// `in_place` belongs to `spec` and `arg_row` and stays live for this call, along with any
    /// registered dictionaries.
    pub(super) unsafe fn consume_inplace_arg(
        &self,
        spec: &GroupSpec,
        arg_row: &ArgRowSpec,
        in_place: &InPlaceArgGroups,
        worker_id: usize,
        failure: &Mutex<CellErrors>,
    ) -> KernelResult<ConsumeStep> {
        if in_place.len() == 0 {
            return Ok(ConsumeStep::Done);
        }
        match self {
            Self::TopN(topn) => unsafe {
                topn.consume_inplace_arg(spec, arg_row, in_place, worker_id, failure)
            },
            Self::OuterAgg(outer) => unsafe {
                outer.consume_inplace_arg(spec, arg_row, in_place, worker_id, failure)
            },
            Self::None | Self::CountOnly => Ok(ConsumeStep::Done),
        }
    }

    /// Advances single-threaded finalization cooperatively after all partitions are consumed.
    ///
    /// # Safety
    /// No concurrent [`FusedConsumer::consume_slice`] or [`FusedConsumer::finish_part`] calls
    /// overlap, and registered dictionaries remain valid until finalization finishes.
    pub(super) unsafe fn finish_step(&mut self) -> KernelResult<FinishProgress> {
        match self {
            Self::TopN(topn) => unsafe { topn.finish_step() },
            Self::OuterAgg(outer) => outer.finish_step(),
            Self::None | Self::CountOnly => Ok(FinishProgress::Done),
        }
    }

    /// Runs one parallel task scheduled by [`FusedConsumer::finish_step`].
    ///
    /// # Safety
    /// Each `part` runs once in the active round, and `worker_id` identifies the caller.
    pub(super) unsafe fn finish_part(&self, part: usize, worker_id: usize) -> KernelResult<()> {
        match self {
            Self::TopN(topn) => unsafe { topn.finish_part(part) },
            Self::OuterAgg(outer) => outer.finish_part(part, worker_id),
            Self::None | Self::CountOnly => Err(KernelError::invalid("no fused finish task")),
        }
    }

    /// Clears transient state and zeroes borrowed dictionary addresses on generic `Grouping::renew`.
    pub(super) fn park(&mut self, excess: &mut Excess) {
        match self {
            Self::TopN(topn) => topn.park(excess),
            Self::OuterAgg(outer) => outer.park(excess),
            Self::None | Self::CountOnly => {}
        }
    }

    pub(super) fn topn_rows(&self) -> KernelResult<usize> {
        match self {
            Self::TopN(topn) => Ok(topn.rows()),
            _ => Err(KernelError::invalid("GROUP BY has no fused Top-N consumer")),
        }
    }

    #[cfg(test)]
    pub(super) fn has_direct_count_topn(&self) -> bool {
        matches!(self, Self::TopN(topn) if topn.direct_count.is_some())
    }

    pub(super) fn topn_read(
        &self,
        from: usize,
        rows: usize,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        match self {
            Self::TopN(topn) => topn.read(from, rows, batch),
            _ => Err(KernelError::invalid("GROUP BY has no fused Top-N consumer")),
        }
    }

    pub(super) fn outer_read(&self, batch: &mut RowBatch) -> KernelResult<()> {
        match self {
            Self::OuterAgg(outer) => outer.read(batch),
            _ => Err(KernelError::invalid(
                "GROUP BY has no fused outer aggregate consumer",
            )),
        }
    }
}

/// Column projection plan mapping materialized `GroupColumns` output slots onto consumer inputs.
struct ChunkPlan {
    /// Sorted unique inner column indices materialized by `GroupColumns`.
    picked: AcVec<u32>,
    /// For each consumer input column `i`, `Some((dense_idx, inner_col))` or `None` if unreferenced.
    out_map: AcVec<Option<(u32, u32)>>,
    /// True when `picked` matches `0..inner_col_count` verbatim with identical output indices.
    is_identity: bool,
}

impl ChunkPlan {
    fn from_used_outer(
        inner_col_count: usize,
        used_outer_cols: &[u32],
        input_map: &[u32],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut picked = AcVec::with_capacity_in(used_outer_cols.len(), allocator.clone())?;
        let mut max_outer = 0usize;
        for &outer_col in used_outer_cols {
            max_outer = max_outer.max(outer_col as usize + 1);
            let inner_col = if input_map.is_empty() {
                outer_col
            } else {
                *input_map
                    .get(outer_col as usize)
                    .ok_or_else(|| KernelError::invalid("fused input column out of range"))?
            };
            if inner_col as usize >= inner_col_count {
                return Err(KernelError::invalid("fused inner column out of range"));
            }
            picked.push(inner_col)?;
        }
        picked.sort_unstable();
        let mut unique_len = 0usize;
        for i in 0..picked.len() {
            if unique_len == 0 || picked[i] != picked[unique_len - 1] {
                picked[unique_len] = picked[i];
                unique_len += 1;
            }
        }
        picked.truncate(unique_len);
        let mut out_map = AcVec::new_in(allocator.clone());
        out_map.resize_with(max_outer, || None)?;
        for &outer_col in used_outer_cols {
            let inner_col = if input_map.is_empty() {
                outer_col
            } else {
                input_map[outer_col as usize]
            };
            let dense_idx = picked
                .binary_search(&inner_col)
                .map_err(|_| KernelError::invalid("fused column plan mismatch"))?
                as u32;
            out_map[outer_col as usize] = Some((dense_idx, inner_col));
        }
        let is_identity = picked.len() == inner_col_count
            && out_map.len() == inner_col_count
            && out_map
                .iter()
                .enumerate()
                .all(|(i, slot)| *slot == Some((i as u32, i as u32)));
        Ok(Self { picked, out_map, is_identity })
    }
}

/// Reusable per-worker scratch for materializing a merged partition chunk into a `RowBatch`.
struct ChunkReader {
    columns: GroupColumns,
    keys: AcVec<u64>,
    states: AcVec<u64>,
    batch: RowBatch,
    patched: AcVec<ColumnDesc>,
}

impl ChunkReader {
    fn new(spec: &GroupSpec, plan: &ChunkPlan, allocator: &QdbAllocator) -> KernelResult<Self> {
        let picked = if plan.is_identity {
            None
        } else {
            Some(&plan.picked[..])
        };
        Ok(Self {
            columns: GroupColumns::new(spec, picked, allocator)?,
            keys: AcVec::new_in(allocator.clone()),
            states: AcVec::new_in(allocator.clone()),
            batch: RowBatch::new(allocator),
            patched: AcVec::new_in(allocator.clone()),
        })
    }

    /// Cooperative bounded chunk materializer for `len` contiguous groups starting at `first` in
    /// `run`. Returns `Ok(None)` when a heavy aggregate finalizer (such as `mode()`) yielded so
    /// the caller can check cancellation and call again with the exact same arguments.
    ///
    /// # Safety
    /// The groups in `run[first..first + len]` belong to `spec` and stay valid until completion.
    unsafe fn write_chunk_step(
        &mut self,
        spec: &GroupSpec,
        plan: &ChunkPlan,
        run: GroupRun,
        first: usize,
        len: usize,
        col_dicts: &[u64],
    ) -> KernelResult<Option<&[ColumnDesc]>> {
        if plan.picked.is_empty() {
            return Ok(Some(&[]));
        }
        if !self.columns.is_write_in_progress() {
            if spec.keys.is_some() && !self.columns.has_no_keys() {
                self.keys.resize(len, 0)?;
                address_run(run.key(first), run.key_stride, &mut self.keys);
            }
            if !self.columns.has_no_calls() {
                self.states.resize(len, 0)?;
                address_run(run.state(first), run.state_stride, &mut self.states);
            }
            self.batch.clear();
        }
        // SAFETY: forwarded to the caller.
        let done = match unsafe {
            self.columns
                .write_step(spec, &self.keys, &self.states, false, &mut self.batch)
        } {
            Ok(done) => done,
            Err(err) => {
                self.columns.reset_write_progress();
                return Err(err);
            }
        };
        if !done {
            return Ok(None);
        }
        self.batch.end(len, None)?;
        debug_assert!(self.batch.failure().is_none());
        Ok(Some(self.patch_columns(plan, col_dicts)?))
    }

    /// Cooperative bounded materializer for arbitrary selected group indices `indices` inside
    /// `run`. Returns `Ok(None)` when a heavy aggregate finalizer yielded for cancellation checks.
    ///
    /// # Safety
    /// Every index in `indices` is `< run.rows`, and `run` stays valid until completion.
    unsafe fn write_selected_step(
        &mut self,
        spec: &GroupSpec,
        plan: &ChunkPlan,
        run: GroupRun,
        indices: &[u64],
        col_dicts: &[u64],
    ) -> KernelResult<Option<&[ColumnDesc]>> {
        if plan.picked.is_empty() {
            return Ok(Some(&[]));
        }
        let len = indices.len();
        if !self.columns.is_write_in_progress() {
            if spec.keys.is_some() && !self.columns.has_no_keys() {
                self.keys.resize(len, 0)?;
                for (dst, &idx) in self.keys.iter_mut().zip(indices.iter()) {
                    *dst = run.key(idx as usize);
                }
            }
            if !self.columns.has_no_calls() {
                self.states.resize(len, 0)?;
                for (dst, &idx) in self.states.iter_mut().zip(indices.iter()) {
                    *dst = run.state(idx as usize);
                }
            }
            self.batch.clear();
        }
        // SAFETY: forwarded to the caller.
        let done = match unsafe {
            self.columns
                .write_step(spec, &self.keys, &self.states, true, &mut self.batch)
        } {
            Ok(done) => done,
            Err(err) => {
                self.columns.reset_write_progress();
                return Err(err);
            }
        };
        if !done {
            return Ok(None);
        }
        self.batch.end(len, None)?;
        debug_assert!(self.batch.failure().is_none());
        Ok(Some(self.patch_columns(plan, col_dicts)?))
    }

    /// Materializes `len` groups whose key/state addresses are already populated in `self.keys`
    /// and `self.states`, with an optional `key_layout` override for G-3 hashless compact pairs.
    ///
    /// # Safety
    /// `self.keys[..len]` and `self.states[..len]` hold valid addresses for `spec` and `key_layout`
    /// (when non-empty).
    unsafe fn write_own_addrs(
        &mut self,
        spec: &GroupSpec,
        plan: &ChunkPlan,
        key_layout: Option<&RowLayout>,
        len: usize,
        is_far: bool,
        col_dicts: &[u64],
    ) -> KernelResult<&[ColumnDesc]> {
        if plan.picked.is_empty() {
            return Ok(&[]);
        }
        self.batch.clear();
        self.columns.reset_write_progress();
        loop {
            // SAFETY: forwarded to the caller.
            let done = match unsafe {
                self.columns.write_step_with_layout(
                    spec,
                    key_layout,
                    &self.keys,
                    &self.states,
                    is_far,
                    &mut self.batch,
                )
            } {
                Ok(done) => done,
                Err(err) => {
                    self.columns.reset_write_progress();
                    return Err(err);
                }
            };
            if done {
                break;
            }
        }
        self.batch.end(len, None)?;
        debug_assert!(self.batch.failure().is_none());
        self.patch_columns(plan, col_dicts)
    }

    /// Materializes `len` groups from [`InPlaceArgGroups`] via direct zero-state singleton
    /// evaluation (`self.keys[..len]` holds compact arg-row addresses, `self.states[..len]` holds
    /// non-zero duplicate state addresses or `0` for singletons).
    ///
    /// # Safety
    /// `self.keys[..len]` holds valid compact arg rows of `arg_row` and non-zero entries of
    /// `self.states[..len]` hold valid finalized state rows of `spec`.
    #[allow(clippy::too_many_arguments)]
    unsafe fn write_own_arg_direct(
        &mut self,
        spec: &GroupSpec,
        arg_row: &ArgRowSpec,
        plan: &ChunkPlan,
        key_layout: Option<&RowLayout>,
        batch_dup_count: usize,
        reads_keys: bool,
        len: usize,
        is_far: bool,
        col_dicts: &[u64],
    ) -> KernelResult<&[ColumnDesc]> {
        if plan.picked.is_empty() {
            return Ok(&[]);
        }
        self.batch.clear();
        // SAFETY: forwarded to the caller.
        unsafe {
            self.columns.write_inplace_arg_direct(
                spec,
                arg_row,
                key_layout,
                &self.keys,
                &self.states,
                batch_dup_count,
                reads_keys,
                is_far,
                &mut self.batch,
            )?;
        }
        self.batch.end(len, None)?;
        debug_assert!(self.batch.failure().is_none());
        self.patch_columns(plan, col_dicts)
    }

    fn patch_columns(
        &mut self,
        plan: &ChunkPlan,
        col_dicts: &[u64],
    ) -> KernelResult<&[ColumnDesc]> {
        let raw = self.batch.columns();
        let has_dicts = col_dicts.iter().any(|&addr| addr != 0);
        if plan.is_identity && !has_dicts {
            return Ok(raw);
        }
        self.patched.clear();
        self.patched.reserve(plan.out_map.len())?;
        for &slot in plan.out_map.iter() {
            let col = match slot {
                Some((dense_idx, inner_col)) => {
                    let mut col = *raw
                        .get(dense_idx as usize)
                        .ok_or_else(|| KernelError::invalid("fused input column out of range"))?;
                    if let Some(&dict) = col_dicts.get(inner_col as usize) {
                        if dict != 0 {
                            col.symbols = dict;
                        }
                    }
                    col
                }
                None => EMPTY_COLUMN_DESC,
            };
            self.patched.push(col)?;
        }
        Ok(&self.patched)
    }

    fn clear_chunk(&mut self) {
        self.batch.clear();
        self.columns.clear_heaps();
    }

    fn reset_chunk(&mut self) {
        self.batch.clear();
        self.columns.reset_write_progress();
        self.columns.clear_heaps();
    }
}

impl Renew for ChunkReader {
    fn renew(&mut self, excess: &mut Excess) {
        self.columns.renew(excess);
        self.keys.renew(excess);
        self.states.renew(excess);
        self.batch.renew(excess);
        self.patched.renew(excess);
    }
}

fn inner_column_count(spec: &GroupSpec) -> usize {
    let key_cols = spec.keys.as_ref().map_or(0, |k| k.fields.len());
    key_cols + spec.results.len()
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum TopNFinishStage {
    FinishWorkers,
    Rounds,
    Done,
}

/// Direct SIMD Top-K scanner descriptor for single-key `ORDER BY COUNT(...) [ASC|DESC] LIMIT K`.
#[derive(Copy, Clone, Debug)]
struct DirectCountTopK {
    state_offset: u64,
    is_desc: bool,
}

/// Tag stored in [`DirectI64Heap`] entries that were already materialized and pushed in an earlier
/// slice, so only winners from the current slice are materialized.
const DIRECT_HEAP_PUSHED: u64 = u64::MAX;

/// Entry in [`DirectI64Heap`]: compares `(val, seq)` so ties always prefer the group with the
/// smaller arrival sequence (`seq`), matching row-order tie-breaking across paged `LIMIT` queries.
#[derive(Copy, Clone)]
struct HeapEntry {
    val: i64,
    seq: u64,
    group: u64,
}

impl Claim for HeapEntry {}

/// Persistent per-worker bounded `i64` heap that filters non-NULL count states across slices before
/// materializing surviving rows into [`OrderBy`].
///
/// For `is_desc == true`, this is a min-heap whose root is the worst (smallest count, largest
/// `seq`) of the top `K` seen so far; for `is_desc == false`, a max-heap whose root is the worst
/// (largest count, largest `seq`) of the bottom `K`.
struct DirectI64Heap {
    entries: AcVec<HeapEntry>,
    limit: usize,
    is_desc: bool,
    next_seq: u64,
}

impl DirectI64Heap {
    fn new(limit: usize, is_desc: bool, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut entries = AcVec::with_capacity_in(limit, allocator.clone())?;
        entries.clear();
        Ok(Self { entries, limit, is_desc, next_seq: 0 })
    }

    fn reset(&mut self, limit: usize, is_desc: bool) -> KernelResult<()> {
        self.entries.clear();
        self.limit = limit;
        self.is_desc = is_desc;
        self.next_seq = 0;
        if self.entries.capacity() < limit {
            self.entries.reserve(limit)?;
        }
        Ok(())
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.next_seq = 0;
    }

    fn renew(&mut self, excess: &mut Excess) {
        self.entries.renew(excess);
        self.next_seq = 0;
    }

    fn heapify(&mut self) {
        let len = self.entries.len();
        for i in (0..len / 2).rev() {
            if self.is_desc {
                sift_down::<true>(&mut self.entries, i);
            } else {
                sift_down::<false>(&mut self.entries, i);
            }
        }
    }

    /// Feeds one candidate `(val, group)` into this persistent Top-K heap.
    #[inline(always)]
    fn push_candidate(&mut self, val: i64, group: u64) -> KernelResult<()> {
        if self.limit == 0 {
            return Ok(());
        }
        if self.entries.len() < self.limit {
            let seq = self.next_seq;
            self.next_seq += 1;
            self.entries.push(HeapEntry { val, seq, group })?;
            if self.entries.len() == self.limit {
                self.heapify();
            }
            return Ok(());
        }
        let seq = self.next_seq;
        self.next_seq += 1;
        let cutoff = self.entries[0].val;
        if self.is_desc {
            if val > cutoff {
                replace_root::<true>(&mut self.entries, HeapEntry { val, seq, group });
            }
        } else if val < cutoff {
            replace_root::<false>(&mut self.entries, HeapEntry { val, seq, group });
        }
        Ok(())
    }

    /// Scans flat `u32` `arg_counts` (`0` = empty/evicted, `1` = singleton, `>= 2` = duplicate)
    /// into this persistent Top-K heap, safely handling any pre-existing `i64` cutoffs `>= 2^32`.
    fn scan_arg_counts(
        &mut self,
        counts: &[u32],
        tag_dup: u64,
        tag_singleton: u64,
    ) -> KernelResult<()> {
        let limit = self.limit;
        if limit == 0 {
            return Ok(());
        }
        if self.is_desc {
            // DESC: linear branch-light scan of flat `arg_counts` for duplicates (`>= 2`).
            let mut skip_scan = false;
            let mut min_needed: u32 = if self.entries.len() >= limit {
                let cutoff = self.entries[0].val;
                if cutoff >= u32::MAX as i64 {
                    skip_scan = true;
                    u32::MAX
                } else if cutoff >= 1 {
                    (cutoff as u32).saturating_add(1).max(2)
                } else {
                    2
                }
            } else {
                2
            };
            if !skip_scan {
                for (arg_id, &cnt) in counts.iter().enumerate() {
                    if cnt >= min_needed {
                        self.push_candidate(cnt as i64, tag_dup | (arg_id as u64))?;
                        if self.entries.len() >= limit {
                            let cutoff = self.entries[0].val;
                            if cutoff >= u32::MAX as i64 {
                                break;
                            }
                            if cutoff >= 1 {
                                min_needed = (cutoff as u32).saturating_add(1).max(2);
                            }
                        }
                    }
                }
            }
            // DESC: only touch at most `limit - self.entries.len()` singletons (`== 1`).
            let mut need = limit.saturating_sub(self.entries.len());
            if need > 0 {
                for (arg_id, &cnt) in counts.iter().enumerate() {
                    if cnt == 1 {
                        self.push_candidate(1, tag_singleton | (arg_id as u64))?;
                        need -= 1;
                        if need == 0 {
                            break;
                        }
                    }
                }
            }
        } else {
            // ASC: singletons have minimum possible count == 1; probe up to `limit` first.
            if self.entries.len() < limit || self.entries[0].val > 1 {
                let mut taken = 0usize;
                for (arg_id, &cnt) in counts.iter().enumerate() {
                    if cnt == 1 {
                        self.push_candidate(1, tag_singleton | (arg_id as u64))?;
                        taken += 1;
                        if taken >= limit
                            || (self.entries.len() >= limit && self.entries[0].val <= 1)
                        {
                            break;
                        }
                    }
                }
            }
            // ASC: scan duplicates (`>= 2`) only if heap isn't already full of `1`s.
            if self.entries.len() < limit || self.entries[0].val > 2 {
                let mut max_allowed: u32 = if self.entries.len() >= limit {
                    u32::try_from(self.entries[0].val).map_or(u32::MAX, |c| c.saturating_sub(1))
                } else {
                    u32::MAX
                };
                for (arg_id, &cnt) in counts.iter().enumerate() {
                    if cnt >= 2 && cnt <= max_allowed {
                        self.push_candidate(cnt as i64, tag_dup | (arg_id as u64))?;
                        if self.entries.len() >= limit {
                            let cutoff = self.entries[0].val;
                            if cutoff <= 2 {
                                break;
                            }
                            max_allowed =
                                u32::try_from(cutoff).map_or(u32::MAX, |c| c.saturating_sub(1));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Drains all newly added group identifiers (those not yet marked `DIRECT_HEAP_PUSHED`) into
    /// `locators` in ascending order and marks them pushed.
    fn drain_new(&mut self, locators: &mut AcVec<u64>) -> KernelResult<()> {
        locators.clear();
        for entry in self.entries.iter_mut() {
            if entry.group != DIRECT_HEAP_PUSHED {
                locators.push(entry.group)?;
                entry.group = DIRECT_HEAP_PUSHED;
            }
        }
        locators.sort_unstable();
        Ok(())
    }

    /// Scans `run[from..from + groups]` at `state_offset` using SIMD `i64x8` comparisons against
    /// the heap cutoff, then drains newly surviving group indices into `locators` in ascending
    /// group order so equal counts never duplicate or drop across paged `LIMIT` queries.
    ///
    /// # Safety
    /// Every group in `run[from..from + groups]` holds a valid `i64` at `state_offset`.
    unsafe fn scan_and_collect(
        &mut self,
        tier: Tier,
        run: GroupRun,
        from: usize,
        groups: usize,
        state_offset: u64,
        locators: &mut AcVec<u64>,
    ) -> KernelResult<()> {
        locators.clear();
        if self.limit == 0 || groups == 0 {
            return Ok(());
        }
        let mut i = 0usize;
        if self.entries.len() < self.limit {
            let need = (self.limit - self.entries.len()).min(groups);
            self.entries.reserve(need)?;
            while i < need {
                let idx = from + i;
                // SAFETY: `idx < run.rows` and `state_offset` holds an `i64` count state.
                let val =
                    unsafe { ((run.state(idx) + state_offset) as *const i64).read_unaligned() };
                let seq = self.next_seq;
                self.next_seq += 1;
                self.entries
                    .push(HeapEntry { val, seq, group: idx as u64 })?;
                i += 1;
            }
            if self.entries.len() == self.limit {
                self.heapify();
            }
        }
        if i < groups && self.entries.len() == self.limit {
            let start_addr = run.state(from + i) + state_offset;
            let remaining = groups - i;
            let first_group = (from + i) as u64;
            let first_seq = self.next_seq;
            self.next_seq += remaining as u64;
            if self.is_desc {
                dispatch(
                    tier,
                    ScanDirectI64TopK::<true> {
                        start_addr,
                        stride: run.state_stride as u64,
                        first_group,
                        first_seq,
                        remaining,
                        entries: &mut self.entries,
                    },
                );
            } else {
                dispatch(
                    tier,
                    ScanDirectI64TopK::<false> {
                        start_addr,
                        stride: run.state_stride as u64,
                        first_group,
                        first_seq,
                        remaining,
                        entries: &mut self.entries,
                    },
                );
            }
        }
        for entry in self.entries.iter_mut() {
            if entry.group != DIRECT_HEAP_PUSHED {
                locators.push(entry.group)?;
                entry.group = DIRECT_HEAP_PUSHED;
            }
        }
        locators.sort_unstable();
        Ok(())
    }
}

#[inline(always)]
fn is_worse<const IS_DESC: bool>(a: HeapEntry, b: HeapEntry) -> bool {
    if IS_DESC {
        a.val < b.val || (a.val == b.val && a.seq > b.seq)
    } else {
        a.val > b.val || (a.val == b.val && a.seq > b.seq)
    }
}

#[inline(always)]
fn sift_down<const IS_DESC: bool>(entries: &mut [HeapEntry], mut idx: usize) {
    let len = entries.len();
    loop {
        let left = idx * 2 + 1;
        if left >= len {
            break;
        }
        let right = left + 1;
        // SAFETY: `left < len` and `right < len` when guarded, `idx < len`.
        unsafe {
            let worst = if right < len
                && is_worse::<IS_DESC>(*entries.get_unchecked(right), *entries.get_unchecked(left))
            {
                right
            } else {
                left
            };
            if is_worse::<IS_DESC>(*entries.get_unchecked(worst), *entries.get_unchecked(idx)) {
                entries.swap(idx, worst);
                idx = worst;
            } else {
                break;
            }
        }
    }
}

#[inline(always)]
fn replace_root<const IS_DESC: bool>(entries: &mut [HeapEntry], entry: HeapEntry) -> i64 {
    // SAFETY: caller ensures `entries.len() == limit >= 1`.
    unsafe {
        *entries.get_unchecked_mut(0) = entry;
        sift_down::<IS_DESC>(entries, 0);
        entries.get_unchecked(0).val
    }
}

struct ScanDirectI64TopK<'a, const IS_DESC: bool> {
    start_addr: u64,
    stride: u64,
    first_group: u64,
    first_seq: u64,
    remaining: usize,
    entries: &'a mut [HeapEntry],
}

impl<const IS_DESC: bool> SimdTask for ScanDirectI64TopK<'_, IS_DESC> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        if self.entries.is_empty() || self.remaining == 0 {
            return;
        }
        let Self {
            start_addr,
            stride,
            first_group,
            first_seq,
            remaining,
            entries,
        } = self;
        // Incoming groups arrive with strictly increasing `seq` (> every `seq` already in the
        // heap), so an equal `val` is always strictly worse than the root and cannot enter; strict
        // `>` (DESC) / `<` (ASC) on `cutoff` is therefore exact.
        let mut cutoff = entries[0].val;
        let mut cutoff_v = i64x8::splat(cutoff);
        let mut offset = 0usize;
        while offset + 8 <= remaining {
            let base = start_addr + (offset as u64) * stride;
            let (vals, arr) = if stride == 8 {
                // SAFETY: `offset + 8 <= remaining` contiguous 8-byte `i64` states.
                let v = unsafe { (base as *const i64x8).read_unaligned() };
                (v, v.to_array())
            } else {
                // SAFETY: `offset + 8 <= remaining` strided `i64` states.
                let a = unsafe {
                    [
                        (base as *const i64).read_unaligned(),
                        ((base + stride) as *const i64).read_unaligned(),
                        ((base + stride * 2) as *const i64).read_unaligned(),
                        ((base + stride * 3) as *const i64).read_unaligned(),
                        ((base + stride * 4) as *const i64).read_unaligned(),
                        ((base + stride * 5) as *const i64).read_unaligned(),
                        ((base + stride * 6) as *const i64).read_unaligned(),
                        ((base + stride * 7) as *const i64).read_unaligned(),
                    ]
                };
                (i64x8::from_array(a), a)
            };
            let mut mask = if IS_DESC {
                vals.simd_gt(cutoff_v).to_bitmask()
            } else {
                vals.simd_lt(cutoff_v).to_bitmask()
            };
            while mask != 0 {
                let lane = mask.trailing_zeros() as usize;
                mask &= mask - 1;
                let val = arr[lane];
                if (IS_DESC && val > cutoff) || (!IS_DESC && val < cutoff) {
                    let pos = (offset + lane) as u64;
                    cutoff = replace_root::<IS_DESC>(
                        entries,
                        HeapEntry {
                            val,
                            seq: first_seq + pos,
                            group: first_group + pos,
                        },
                    );
                    cutoff_v = i64x8::splat(cutoff);
                }
            }
            offset += 8;
        }
        while offset < remaining {
            let addr = start_addr + (offset as u64) * stride;
            // SAFETY: `offset < remaining` points to a readable `i64` count state.
            let val = unsafe { (addr as *const i64).read_unaligned() };
            if (IS_DESC && val > cutoff) || (!IS_DESC && val < cutoff) {
                let pos = offset as u64;
                cutoff = replace_root::<IS_DESC>(
                    entries,
                    HeapEntry {
                        val,
                        seq: first_seq + pos,
                        group: first_group + pos,
                    },
                );
            }
            offset += 1;
        }
    }
}

struct TopNWorker {
    full: Option<Box<ChunkReader, QdbAllocator>>,
    keys: Option<Box<ChunkReader, QdbAllocator>>,
    local_order: Option<Box<OrderBy, QdbAllocator>>,
    locators: Option<AcVec<u64>>,
    direct_heap: Option<Box<DirectI64Heap, QdbAllocator>>,
    arg_work: Option<Box<ArgGatherWork, QdbAllocator>>,
    singleton_ids: Option<AcVec<u32>>,
}

impl TopNWorker {
    fn new() -> Self {
        Self {
            full: None,
            keys: None,
            local_order: None,
            locators: None,
            direct_heap: None,
            arg_work: None,
            singleton_ids: None,
        }
    }

    fn clear_chunks(&mut self) {
        if let Some(full) = self.full.as_mut() {
            full.reset_chunk();
        }
        if let Some(keys) = self.keys.as_mut() {
            keys.reset_chunk();
        }
        if let Some(local) = self.local_order.as_mut() {
            if local.trim_idle().is_err() {
                self.local_order = None;
            }
        }
        if let Some(locators) = self.locators.as_mut() {
            locators.clear();
        }
        if let Some(heap) = self.direct_heap.as_mut() {
            heap.clear();
        }
        if let Some(ids) = self.singleton_ids.as_mut() {
            ids.clear();
        }
    }

    fn drop_all(&mut self) {
        self.full = None;
        self.keys = None;
        self.local_order = None;
        self.locators = None;
        self.direct_heap = None;
        self.arg_work = None;
        self.singleton_ids = None;
    }

    fn renew(&mut self, excess: &mut Excess) {
        if let Some(local) = self.local_order.as_mut() {
            if local.trim_idle().is_err() || excess.takes(size_of::<OrderBy>()) {
                self.local_order = None;
            }
        }
        if let Some(locators) = self.locators.as_mut() {
            locators.renew(excess);
            if excess.has_more() {
                self.locators = None;
            }
        }
        if let Some(heap) = self.direct_heap.as_mut() {
            heap.renew(excess);
            if excess.takes(size_of::<DirectI64Heap>()) {
                self.direct_heap = None;
            }
        }
        if let Some(full) = self.full.as_mut() {
            full.renew(excess);
            if excess.takes(size_of::<ChunkReader>()) {
                self.full = None;
            }
        }
        if let Some(keys) = self.keys.as_mut() {
            keys.renew(excess);
            if excess.takes(size_of::<ChunkReader>()) {
                self.keys = None;
            }
        }
        if let Some(work) = self.arg_work.as_mut() {
            work.renew(excess);
            if excess.takes(size_of::<ArgGatherWork>()) {
                self.arg_work = None;
            }
        }
        if let Some(ids) = self.singleton_ids.as_mut() {
            ids.renew(excess);
            if excess.has_more() {
                self.singleton_ids = None;
            }
        }
    }
}

/// Fused per-partition `Merge -> OrderBy(Top-N) -> Destroy` consumer.
pub(super) struct FusedTopN {
    inner_spec: Arc<GroupSpec, QdbAllocator>,
    tier: Tier,
    plan: ChunkPlan,
    key_plan: ChunkPlan,
    sort_keys: AcVec<KeyDesc>,
    limit: Limit,
    extra_cols: usize,
    has_costly_extra: bool,
    has_costly_keys: bool,
    has_costly_any: bool,
    can_two_stage: bool,
    direct_count: Option<DirectCountTopK>,
    order_by: OrderBy,
    chunk_rows: usize,
    key_dictionaries: AcVec<u64>,
    column_dictionaries: AcVec<u64>,
    workers: AcVec<Mutex<TopNWorker>>,
    finish_stage: TopNFinishStage,
    rows: usize,
    is_parked: bool,
}

// SAFETY: `OrderBy` and `Mutex<TopNWorker>` are thread-safe under the Rounds protocol;
// raw dictionary addresses are read-only and guaranteed live by Java for the duration of the execution.
unsafe impl Send for FusedTopN {}
// SAFETY: as above.
unsafe impl Sync for FusedTopN {}

impl FusedTopN {
    fn build_plan(
        inner_spec: &GroupSpec,
        order_spec: &order_by::Spec,
        allocator: &QdbAllocator,
    ) -> KernelResult<ChunkPlan> {
        let mut used: AcVec<u32> = AcVec::with_capacity_in(
            order_spec.keys.len() + order_spec.columns.len(),
            allocator.clone(),
        )?;
        for key in order_spec.keys {
            let col = u32::try_from(key.column)
                .map_err(|_| KernelError::invalid("fused Top-N key column is negative"))?;
            used.push(col)?;
        }
        for col in order_spec.columns {
            let idx = u32::try_from(col.column)
                .map_err(|_| KernelError::invalid("fused Top-N output column is negative"))?;
            used.push(idx)?;
        }
        ChunkPlan::from_used_outer(inner_column_count(inner_spec), &used, &[], allocator)
    }

    fn build_key_plan(
        inner_spec: &GroupSpec,
        order_spec: &order_by::Spec,
        allocator: &QdbAllocator,
    ) -> KernelResult<ChunkPlan> {
        let mut used: AcVec<u32> =
            AcVec::with_capacity_in(order_spec.keys.len(), allocator.clone())?;
        for key in order_spec.keys {
            let col = u32::try_from(key.column)
                .map_err(|_| KernelError::invalid("fused Top-N key column is negative"))?;
            used.push(col)?;
        }
        ChunkPlan::from_used_outer(inner_column_count(inner_spec), &used, &[], allocator)
    }

    fn compute_can_two_stage(
        extra_cols: usize,
        sort_keys_len: usize,
        limit: Limit,
        tie_mask: u64,
    ) -> bool {
        extra_cols > 0
            && sort_keys_len > 0
            && limit.rows > 0
            && limit.rows <= TOPN_TWO_STAGE_MAX_LIMIT
            && !limit.is_presorted
            && tie_mask == 0
    }

    fn compute_direct_count(
        inner_spec: &GroupSpec,
        order_spec: &order_by::Spec,
    ) -> Option<DirectCountTopK> {
        if order_spec.keys.len() != 1
            || order_spec.tie_mask != 0
            || order_spec.limit.rows == 0
            || order_spec.limit.rows > TOPN_TWO_STAGE_MAX_LIMIT
            || !order_spec.limit.is_first
            || order_spec.limit.is_presorted
            || order_spec.skip_last != 0
        {
            return None;
        }
        let key = order_spec.keys[0];
        if key.ty != SqlType::LONG.code() || (key.flags & key_flags::IS_RANKED) != 0 {
            return None;
        }
        let col = usize::try_from(key.column).ok()?;
        let state_offset = inner_spec.direct_i64_count_offset(col)?;
        Some(DirectCountTopK {
            state_offset,
            is_desc: (key.flags & key_flags::DESC) != 0,
        })
    }

    fn should_two_stage(&self, groups: usize) -> bool {
        if !self.can_two_stage {
            return false;
        }
        let limit = self.limit.rows as usize;
        if groups <= limit {
            return false;
        }
        if self.has_costly_extra {
            return true;
        }
        self.extra_cols >= 2
            && groups
                >= limit
                    .saturating_mul(TOPN_CHEAP_PRUNE_RATIO)
                    .max(TOPN_CHEAP_PRUNE_MIN_GROUPS)
    }

    fn fill_column_dictionaries(
        inner_cols: usize,
        sort_keys: &[KeyDesc],
        key_dictionaries: &[u64],
        column_dictionaries: &[u64],
        out: &mut AcVec<u64>,
    ) -> KernelResult<()> {
        let len = column_dictionaries.len().max(inner_cols);
        out.clear();
        out.resize(len, 0)?;
        out[..column_dictionaries.len()].copy_from_slice(column_dictionaries);
        for (idx, key) in sort_keys.iter().enumerate() {
            if let Some(&dict) = key_dictionaries.get(idx) {
                if dict != 0 {
                    if let Some(slot) = out.get_mut(key.column as usize) {
                        if *slot == 0 {
                            *slot = dict;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn local_order_spec(&self, groups: usize) -> order_by::Spec<'_> {
        order_by::Spec {
            keys: &self.sort_keys,
            dictionaries: &self.key_dictionaries,
            columns: &[],
            locator: Some(0),
            has_ids: true,
            tie_mask: 0,
            is_reversed: false,
            limit: Limit {
                rows: self.limit.rows,
                is_first: self.limit.is_first,
                is_presorted: false,
            },
            skip_first: 0,
            skip_last: 0,
            drivers: 1,
            expected_rows: groups as u64,
        }
    }

    fn chunk_rows_for(limit_rows: u64) -> usize {
        if limit_rows <= TOPN_SMALL_LIMIT_THRESHOLD {
            TOPN_SMALL_CHUNK_ROWS
        } else {
            BATCH_ROWS
        }
    }

    fn bounded_expected(order_spec: &order_by::Spec, chunk_rows: usize) -> u64 {
        let cap = order_spec
            .limit
            .rows
            .saturating_mul(2)
            .saturating_add(chunk_rows as u64);
        if order_spec.expected_rows == 0 {
            0
        } else {
            order_spec.expected_rows.min(cap)
        }
    }

    /// # Safety
    /// `order_spec.dictionaries` and `column_dictionaries` are 0 or valid `SymbolsDesc` pointers
    /// that stay live until the execution finishes or is parked/renewed.
    pub(super) unsafe fn new(
        inner_spec: Arc<GroupSpec, QdbAllocator>,
        order_spec: &order_by::Spec,
        column_dictionaries: &[u64],
        drivers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Box<Self, QdbAllocator>> {
        if inner_spec.keys.is_none() {
            return Err(KernelError::invalid(
                "fused Top-N requires a keyed GROUP BY",
            ));
        }
        if order_spec.limit.rows == u64::MAX {
            return Err(KernelError::invalid("fused Top-N requires a bounded LIMIT"));
        }
        if order_spec.locator.is_some() || order_spec.has_ids || order_spec.is_reversed {
            return Err(KernelError::invalid(
                "fused Top-N does not support locators, row ids, or reversed scans",
            ));
        }
        let worker_count = drivers.max(1);
        let chunk_rows = Self::chunk_rows_for(order_spec.limit.rows);
        let inner_cols = inner_column_count(&inner_spec);
        let plan = Self::build_plan(&inner_spec, order_spec, allocator)?;
        let key_plan = Self::build_key_plan(&inner_spec, order_spec, allocator)?;
        let extra_cols = plan.picked.len().saturating_sub(key_plan.picked.len());
        let has_costly_extra = plan.picked.iter().any(|&col| {
            key_plan.picked.binary_search(&col).is_err()
                && inner_spec.is_output_costly(col as usize)
        });
        let has_costly_keys = key_plan
            .picked
            .iter()
            .any(|&col| inner_spec.is_output_costly(col as usize));
        let has_costly_any = has_costly_extra || has_costly_keys;
        let can_two_stage = Self::compute_can_two_stage(
            extra_cols,
            order_spec.keys.len(),
            order_spec.limit,
            order_spec.tie_mask,
        );
        let direct_count = Self::compute_direct_count(&inner_spec, order_spec);
        let mut sort_keys = AcVec::with_capacity_in(order_spec.keys.len(), allocator.clone())?;
        sort_keys.extend_from_slice(order_spec.keys)?;
        let adjusted_spec = order_by::Spec {
            keys: order_spec.keys,
            dictionaries: order_spec.dictionaries,
            columns: order_spec.columns,
            locator: None,
            has_ids: false,
            tie_mask: order_spec.tie_mask,
            is_reversed: false,
            limit: order_spec.limit,
            skip_first: order_spec.skip_first,
            skip_last: order_spec.skip_last,
            drivers: worker_count,
            expected_rows: Self::bounded_expected(order_spec, chunk_rows),
        };
        // SAFETY: forwarded to the caller.
        let order_by = unsafe { OrderBy::new(&adjusted_spec, allocator) }?;
        let mut key_dictionaries =
            AcVec::with_capacity_in(order_spec.dictionaries.len(), allocator.clone())?;
        key_dictionaries.extend_from_slice(order_spec.dictionaries)?;
        let mut col_dicts = AcVec::new_in(allocator.clone());
        Self::fill_column_dictionaries(
            inner_cols,
            &sort_keys,
            &key_dictionaries,
            column_dictionaries,
            &mut col_dicts,
        )?;
        let mut workers = AcVec::with_capacity_in(worker_count, allocator.clone())?;
        for _ in 0..worker_count {
            workers.push(Mutex::new(TopNWorker::new()))?;
        }
        Ok(Box::try_new_in(
            Self {
                inner_spec,
                tier: Tier::detect(),
                plan,
                key_plan,
                sort_keys,
                limit: order_spec.limit,
                extra_cols,
                has_costly_extra,
                has_costly_keys,
                has_costly_any,
                can_two_stage,
                direct_count,
                order_by,
                chunk_rows,
                key_dictionaries,
                column_dictionaries: col_dicts,
                workers,
                finish_stage: TopNFinishStage::FinishWorkers,
                rows: 0,
                is_parked: false,
            },
            allocator.clone(),
        )?)
    }

    /// # Safety
    /// As for [`FusedTopN::new`], and no other thread uses this consumer.
    pub(super) unsafe fn renew(
        &mut self,
        order_spec: &order_by::Spec,
        column_dictionaries: &[u64],
        drivers: usize,
        excess: &mut Excess,
    ) -> KernelResult<()> {
        if order_spec.limit.rows == u64::MAX {
            return Err(KernelError::invalid("fused Top-N requires a bounded LIMIT"));
        }
        if order_spec.locator.is_some() || order_spec.has_ids || order_spec.is_reversed {
            return Err(KernelError::invalid(
                "fused Top-N does not support locators, row ids, or reversed scans",
            ));
        }
        let worker_count = drivers.max(1);
        let chunk_rows = Self::chunk_rows_for(order_spec.limit.rows);
        self.chunk_rows = chunk_rows;
        self.limit = order_spec.limit;
        self.sort_keys.clear();
        self.sort_keys.extend_from_slice(order_spec.keys)?;
        self.can_two_stage = Self::compute_can_two_stage(
            self.extra_cols,
            order_spec.keys.len(),
            order_spec.limit,
            order_spec.tie_mask,
        );
        self.direct_count = Self::compute_direct_count(&self.inner_spec, order_spec);
        let adjusted_spec = order_by::Spec {
            keys: order_spec.keys,
            dictionaries: order_spec.dictionaries,
            columns: order_spec.columns,
            locator: None,
            has_ids: false,
            tie_mask: order_spec.tie_mask,
            is_reversed: false,
            limit: order_spec.limit,
            skip_first: order_spec.skip_first,
            skip_last: order_spec.skip_last,
            drivers: worker_count,
            expected_rows: Self::bounded_expected(order_spec, chunk_rows),
        };
        // SAFETY: forwarded to the caller.
        unsafe { self.order_by.renew(&adjusted_spec) }?;
        self.key_dictionaries.clear();
        self.key_dictionaries
            .extend_from_slice(order_spec.dictionaries)?;
        Self::fill_column_dictionaries(
            inner_column_count(&self.inner_spec),
            &self.sort_keys,
            &self.key_dictionaries,
            column_dictionaries,
            &mut self.column_dictionaries,
        )?;
        for worker in self.workers.iter_mut().rev() {
            if let Ok(slot) = worker.get_mut() {
                slot.renew(excess);
            }
        }
        while self.workers.len() < worker_count {
            self.workers.push(Mutex::new(TopNWorker::new()))?;
        }
        self.workers.truncate(worker_count);
        self.finish_stage = TopNFinishStage::FinishWorkers;
        self.rows = 0;
        self.is_parked = false;
        Ok(())
    }

    fn park(&mut self, excess: &mut Excess) {
        self.key_dictionaries.fill(0);
        self.column_dictionaries.fill(0);
        let _ = self.order_by.trim_idle();
        for worker in self.workers.iter_mut().rev() {
            if let Ok(slot) = worker.get_mut() {
                slot.renew(excess);
            }
        }
        if excess.has_more() {
            self.order_by.trim_extra_drivers(excess);
        }
        self.rows = 0;
        self.finish_stage = TopNFinishStage::FinishWorkers;
        self.is_parked = true;
    }

    fn return_scratch(&self, slot: usize, cursor: &mut ConsumeCursor, drop_local_order: bool) {
        if let Some(full) = cursor.full.as_mut() {
            full.reset_chunk();
        }
        if let Some(keys) = cursor.keys.as_mut() {
            keys.reset_chunk();
        }
        if let Some(locators) = cursor.locators.as_mut() {
            locators.clear();
        }
        if drop_local_order {
            cursor.local_order = None;
            cursor.direct_heap = None;
        }
        if let Ok(mut worker) = self.workers[slot].lock() {
            if worker.full.is_none() {
                worker.full = cursor.full.take();
            }
            if worker.keys.is_none() {
                worker.keys = cursor.keys.take();
            }
            if !drop_local_order && worker.local_order.is_none() {
                worker.local_order = cursor.local_order.take();
            }
            if !drop_local_order && worker.direct_heap.is_none() {
                worker.direct_heap = cursor.direct_heap.take();
            }
            if worker.locators.is_none() {
                worker.locators = cursor.locators.take();
            }
        }
        cursor.full = None;
        cursor.keys = None;
        cursor.local_order = None;
        cursor.locators = None;
        cursor.direct_heap = None;
    }

    #[allow(clippy::too_many_arguments)]
    unsafe fn consume_slice_step(
        &self,
        spec: &GroupSpec,
        run: GroupRun,
        from: usize,
        groups: usize,
        worker_id: usize,
        cursor: &mut ConsumeCursor,
        failure: &Mutex<CellErrors>,
    ) -> KernelResult<ConsumeStep> {
        if self.is_parked {
            return Err(KernelError::invalid(
                "fused Top-N must be renewed with fresh order spec before reuse",
            ));
        }
        if self.order_by.is_limit_zero() || groups == 0 {
            return Ok(ConsumeStep::Done);
        }
        let allocator = self.workers.allocator();
        let is_fresh = cursor.slot.is_none();
        let slot = *cursor.slot.get_or_insert(worker_id % self.workers.len());
        if is_fresh {
            if let Some(direct) = self.direct_count {
                {
                    let mut worker = lock(&self.workers[slot])?;
                    cursor.direct_heap = worker.direct_heap.take();
                    cursor.locators = worker.locators.take();
                    cursor.full = worker.full.take();
                }
                let limit = self.limit.rows as usize;
                let heap = match cursor.direct_heap.as_deref_mut() {
                    Some(heap) => {
                        if heap.limit != limit || heap.is_desc != direct.is_desc {
                            heap.reset(limit, direct.is_desc)?;
                        }
                        heap
                    }
                    None => cursor.direct_heap.insert(Box::try_new_in(
                        DirectI64Heap::new(limit, direct.is_desc, allocator)?,
                        allocator.clone(),
                    )?),
                };
                let locators = cursor
                    .locators
                    .get_or_insert_with(|| AcVec::new_in(allocator.clone()));
                // SAFETY: `direct.state_offset` points to a non-NULL `i64` count state in `run`.
                unsafe {
                    heap.scan_and_collect(
                        self.tier,
                        run,
                        from,
                        groups,
                        direct.state_offset,
                        locators,
                    )?;
                }
                let kept = locators.len();
                if kept == 0 {
                    self.return_scratch(slot, cursor, false);
                    return Ok(ConsumeStep::Done);
                }
                if let Some(full_reader) = cursor.full.as_mut() {
                    full_reader.reset_chunk();
                }
                cursor.stage = ConsumeStage::TwoStagePayload { kept, offset: 0, in_chunk: false };
            } else if self.should_two_stage(groups) {
                {
                    let mut worker = lock(&self.workers[slot])?;
                    cursor.keys = worker.keys.take();
                    cursor.local_order = worker.local_order.take();
                    cursor.locators = worker.locators.take();
                    cursor.full = worker.full.take();
                }
                let local_spec = self.local_order_spec(groups);
                match cursor.local_order.as_mut() {
                    Some(local) => {
                        // SAFETY: `self.key_dictionaries` stay live until execution completes or parks.
                        unsafe { local.renew(&local_spec) }?;
                    }
                    None => {
                        // SAFETY: `self.key_dictionaries` stay live until execution completes or parks.
                        let local = unsafe { OrderBy::new(&local_spec, allocator) }?;
                        cursor.local_order = Some(Box::try_new_in(local, allocator.clone())?);
                    }
                }
                if let Some(keys_reader) = cursor.keys.as_mut() {
                    keys_reader.reset_chunk();
                }
                if let Some(full_reader) = cursor.full.as_mut() {
                    full_reader.reset_chunk();
                }
                if let Some(locators) = cursor.locators.as_mut() {
                    locators.clear();
                }
                cursor.stage = ConsumeStage::TwoStageKeys { offset: 0, in_chunk: false };
            } else {
                {
                    let mut worker = lock(&self.workers[slot])?;
                    cursor.full = worker.full.take();
                }
                if let Some(full_reader) = cursor.full.as_mut() {
                    full_reader.reset_chunk();
                }
                cursor.stage = ConsumeStage::Single { offset: 0, in_chunk: false };
            }
        }

        loop {
            match cursor.stage {
                ConsumeStage::Single { mut offset, mut in_chunk } => {
                    let reader = match cursor.full.as_deref_mut() {
                        Some(reader) => reader,
                        None => cursor.full.insert(Box::try_new_in(
                            ChunkReader::new(spec, &self.plan, allocator)?,
                            allocator.clone(),
                        )?),
                    };
                    while offset < groups {
                        let len = self.chunk_rows.min(groups - offset);
                        if !in_chunk {
                            reader.reset_chunk();
                        }
                        // SAFETY: forwarded to the caller.
                        let cols = match unsafe {
                            reader.write_chunk_step(
                                spec,
                                &self.plan,
                                run,
                                from + offset,
                                len,
                                &self.column_dictionaries,
                            )
                        }? {
                            Some(cols) => cols,
                            None => {
                                cursor.stage = ConsumeStage::Single { offset, in_chunk: true };
                                return Ok(ConsumeStep::NotDone);
                            }
                        };
                        let batch =
                            order_by::Batch { columns: cols, rows: len, ids: None, id_base: 0 };
                        let push_outcome = {
                            let _guard = lock(&self.workers[slot])?;
                            // SAFETY: `slot` is guarded by `self.workers[slot]` so no concurrent
                            // `push` uses the same OrderBy driver; `cols` stay live until `clear_chunk()`.
                            let progress =
                                unsafe { self.order_by.push(slot, slot as u64, &batch) }?;
                            match progress {
                                Progress::NeedsInput => Ok(None),
                                Progress::DoneEarly => Ok(Some(ConsumeStep::Done)),
                                Progress::Failed => {
                                    // SAFETY: `self.workers[slot]` is held exclusively.
                                    let err = unsafe { self.order_by.failure(slot)? };
                                    if let Some(error) = err {
                                        record_fused_failure(failure, error)?;
                                        Ok(Some(ConsumeStep::CellFailed))
                                    } else {
                                        Err(KernelError::invalid(
                                            "fused Top-N push failed without cell error",
                                        ))
                                    }
                                }
                                _ => Err(KernelError::invalid(
                                    "unexpected progress from fused Top-N push",
                                )),
                            }
                        };
                        reader.clear_chunk();
                        if let Some(done_step) = push_outcome? {
                            self.return_scratch(slot, cursor, done_step == ConsumeStep::CellFailed);
                            return Ok(done_step);
                        }
                        offset += len;
                        in_chunk = false;
                        if offset < groups && self.has_costly_any {
                            cursor.stage = ConsumeStage::Single { offset, in_chunk: false };
                            return Ok(ConsumeStep::NotDone);
                        }
                    }
                    self.return_scratch(slot, cursor, false);
                    return Ok(ConsumeStep::Done);
                }
                ConsumeStage::TwoStageKeys { mut offset, mut in_chunk } => {
                    if cursor.keys.is_none() {
                        cursor.keys = Some(Box::try_new_in(
                            ChunkReader::new(spec, &self.key_plan, allocator)?,
                            allocator.clone(),
                        )?);
                    }
                    let (Some(keys_reader), Some(local_order)) = (
                        cursor.keys.as_deref_mut(),
                        cursor.local_order.as_deref_mut(),
                    ) else {
                        return Err(KernelError::invalid(
                            "fused Top-N two-stage cursor not initialized",
                        ));
                    };
                    while offset < groups {
                        let len = self.chunk_rows.min(groups - offset);
                        if !in_chunk {
                            keys_reader.reset_chunk();
                        }
                        // SAFETY: forwarded to the caller.
                        let cols = match unsafe {
                            keys_reader.write_chunk_step(
                                spec,
                                &self.key_plan,
                                run,
                                from + offset,
                                len,
                                &self.column_dictionaries,
                            )
                        }? {
                            Some(cols) => cols,
                            None => {
                                cursor.stage =
                                    ConsumeStage::TwoStageKeys { offset, in_chunk: true };
                                return Ok(ConsumeStep::NotDone);
                            }
                        };
                        let batch = order_by::Batch {
                            columns: cols,
                            rows: len,
                            ids: Some(&COUNTING_IDS),
                            id_base: (from + offset) as u64,
                        };
                        // SAFETY: `local_order` is exclusively owned by `cursor`; `cols` stay live
                        // until `clear_chunk()`.
                        let progress = unsafe { local_order.push(0, 0, &batch) }?;
                        match progress {
                            Progress::NeedsInput => {
                                keys_reader.clear_chunk();
                            }
                            Progress::DoneEarly => {
                                keys_reader.clear_chunk();
                                break;
                            }
                            Progress::Failed => {
                                // SAFETY: `local_order` is exclusively owned by `cursor`.
                                let err = unsafe { local_order.failure(0)? };
                                if let Some(error) = err {
                                    record_fused_failure(failure, error)?;
                                    keys_reader.clear_chunk();
                                    self.return_scratch(slot, cursor, true);
                                    return Ok(ConsumeStep::CellFailed);
                                }
                                keys_reader.clear_chunk();
                                cursor.local_order = None;
                                return Err(KernelError::invalid(
                                    "fused Top-N key prune push failed without cell error",
                                ));
                            }
                            _ => {
                                keys_reader.clear_chunk();
                                cursor.local_order = None;
                                return Err(KernelError::invalid(
                                    "unexpected progress from fused Top-N key prune push",
                                ));
                            }
                        }
                        offset += len;
                        in_chunk = false;
                        if offset < groups && self.has_costly_keys {
                            cursor.stage = ConsumeStage::TwoStageKeys { offset, in_chunk: false };
                            return Ok(ConsumeStep::NotDone);
                        }
                    }
                    // Finalize cursor-owned key-only Top-N and read the <= K surviving group indices.
                    // SAFETY: `local_order` is exclusively owned by `cursor` and `self.key_dictionaries`
                    // remain live until execution completes or parks.
                    unsafe {
                        local_order.finish(0)?;
                        loop {
                            let parts = local_order.next_round(&self.key_dictionaries)?;
                            if parts == 0 {
                                break;
                            }
                            for p in 0..parts {
                                local_order.merge(p)?;
                            }
                        }
                    }
                    let kept = local_order.rows();
                    let locators = cursor
                        .locators
                        .get_or_insert_with(|| AcVec::new_in(allocator.clone()));
                    locators.resize(kept, 0)?;
                    if kept > 0 {
                        local_order.read_locators(0, &mut locators[..kept])?;
                    }
                    cursor.stage =
                        ConsumeStage::TwoStagePayload { kept, offset: 0, in_chunk: false };
                }
                ConsumeStage::TwoStagePayload { kept, mut offset, mut in_chunk } => {
                    if kept == 0 {
                        self.return_scratch(slot, cursor, false);
                        return Ok(ConsumeStep::Done);
                    }
                    if cursor.full.is_none() {
                        cursor.full = Some(Box::try_new_in(
                            ChunkReader::new(spec, &self.plan, allocator)?,
                            allocator.clone(),
                        )?);
                    }
                    let (Some(full_reader), Some(locators)) =
                        (cursor.full.as_deref_mut(), cursor.locators.as_ref())
                    else {
                        return Err(KernelError::invalid(
                            "fused Top-N payload cursor not initialized",
                        ));
                    };
                    while offset < kept {
                        let len = BATCH_ROWS.min(kept - offset);
                        if !in_chunk {
                            full_reader.reset_chunk();
                        }
                        // SAFETY: every locator in `locators[..kept]` is a valid group index in
                        // `run[from..from + groups]`.
                        let cols = match unsafe {
                            full_reader.write_selected_step(
                                spec,
                                &self.plan,
                                run,
                                &locators[offset..offset + len],
                                &self.column_dictionaries,
                            )
                        }? {
                            Some(cols) => cols,
                            None => {
                                cursor.stage =
                                    ConsumeStage::TwoStagePayload { kept, offset, in_chunk: true };
                                return Ok(ConsumeStep::NotDone);
                            }
                        };
                        let batch =
                            order_by::Batch { columns: cols, rows: len, ids: None, id_base: 0 };
                        let push_outcome = {
                            let _guard = lock(&self.workers[slot])?;
                            // SAFETY: `slot` is guarded by `self.workers[slot]`; `cols` stay live
                            // until `clear_chunk()`.
                            let progress =
                                unsafe { self.order_by.push(slot, slot as u64, &batch) }?;
                            match progress {
                                Progress::NeedsInput => Ok(None),
                                Progress::DoneEarly => Ok(Some(ConsumeStep::Done)),
                                Progress::Failed => {
                                    // SAFETY: `self.workers[slot]` is held exclusively.
                                    let err = unsafe { self.order_by.failure(slot)? };
                                    if let Some(error) = err {
                                        record_fused_failure(failure, error)?;
                                        Ok(Some(ConsumeStep::CellFailed))
                                    } else {
                                        Err(KernelError::invalid(
                                            "fused Top-N payload push failed without cell error",
                                        ))
                                    }
                                }
                                _ => Err(KernelError::invalid(
                                    "unexpected progress from fused Top-N payload push",
                                )),
                            }
                        };
                        full_reader.clear_chunk();
                        if let Some(done_step) = push_outcome? {
                            self.return_scratch(slot, cursor, done_step == ConsumeStep::CellFailed);
                            return Ok(done_step);
                        }
                        offset += len;
                        in_chunk = false;
                        if offset < kept && self.has_costly_any {
                            cursor.stage =
                                ConsumeStage::TwoStagePayload { kept, offset, in_chunk: false };
                            return Ok(ConsumeStep::NotDone);
                        }
                    }
                    self.return_scratch(slot, cursor, false);
                    return Ok(ConsumeStep::Done);
                }
            }
        }
    }

    /// Pushes one materialized chunk into `self.order_by` under `self.workers[slot]`.
    unsafe fn push_topn_chunk(
        &self,
        slot: usize,
        cols: &[ColumnDesc],
        rows: usize,
        failure: &Mutex<CellErrors>,
    ) -> KernelResult<Option<ConsumeStep>> {
        let batch = order_by::Batch { columns: cols, rows, ids: None, id_base: 0 };
        let _guard = lock(&self.workers[slot])?;
        // SAFETY: `slot` is guarded by `self.workers[slot]` and `cols` stay live for the call.
        let progress = unsafe { self.order_by.push(slot, slot as u64, &batch) }?;
        match progress {
            Progress::NeedsInput => Ok(None),
            Progress::DoneEarly => Ok(Some(ConsumeStep::Done)),
            Progress::Failed => {
                // SAFETY: `self.workers[slot]` is held exclusively.
                let err = unsafe { self.order_by.failure(slot)? };
                if let Some(error) = err {
                    record_fused_failure(failure, error)?;
                    Ok(Some(ConsumeStep::CellFailed))
                } else {
                    Err(KernelError::invalid(
                        "fused Top-N push failed without cell error",
                    ))
                }
            }
            _ => Err(KernelError::invalid(
                "unexpected progress from fused Top-N push",
            )),
        }
    }

    /// Streams a G-1 in-place `(key, state)` partition directly into `self.order_by`.
    ///
    /// # Safety
    /// `in_place` belongs to `spec` and stays live for this call, along with any dictionaries.
    unsafe fn consume_inplace_state(
        &self,
        spec: &GroupSpec,
        in_place: &InPlaceStateGroups,
        worker_id: usize,
        failure: &Mutex<CellErrors>,
    ) -> KernelResult<ConsumeStep> {
        if self.is_parked {
            return Err(KernelError::invalid(
                "fused Top-N must be renewed with fresh order spec before reuse",
            ));
        }
        let total = in_place.len();
        if self.order_by.is_limit_zero() || total == 0 {
            return Ok(ConsumeStep::Done);
        }
        let allocator = self.workers.allocator();
        let slot = worker_id % self.workers.len();
        let (mut full_opt, mut keys_opt, mut local_order_opt, mut heap_opt, mut locators_opt) = {
            let mut worker = lock(&self.workers[slot])?;
            (
                worker.full.take(),
                worker.keys.take(),
                worker.local_order.take(),
                worker.direct_heap.take(),
                worker.locators.take(),
            )
        };
        let res = (|| -> KernelResult<ConsumeStep> {
            let full = match full_opt.as_deref_mut() {
                Some(r) => r,
                None => full_opt.insert(Box::try_new_in(
                    ChunkReader::new(spec, &self.plan, allocator)?,
                    allocator.clone(),
                )?),
            };
            let reads_keys = spec.keys.is_some() && !full.columns.has_no_keys();
            let reads_calls = !full.columns.has_no_calls();
            if let Some(direct) = self.direct_count {
                let limit = self.limit.rows as usize;
                let heap = match heap_opt.as_deref_mut() {
                    Some(h) => {
                        if h.limit != limit || h.is_desc != direct.is_desc {
                            h.reset(limit, direct.is_desc)?;
                        }
                        h
                    }
                    None => heap_opt.insert(Box::try_new_in(
                        DirectI64Heap::new(limit, direct.is_desc, allocator)?,
                        allocator.clone(),
                    )?),
                };
                let mut offset = 0usize;
                let mut cursor = None;
                while offset < total {
                    let count = in_place.collect_range_cursor(
                        offset,
                        BATCH_ROWS,
                        false,
                        true,
                        &mut cursor,
                        &mut full.keys,
                        &mut full.states,
                    )?;
                    for (i, &state_addr) in full.states.iter().take(count).enumerate() {
                        // SAFETY: `direct.state_offset` holds a valid `i64` count state.
                        let val = unsafe {
                            ((state_addr + direct.state_offset) as *const i64).read_unaligned()
                        };
                        heap.push_candidate(val, (offset + i) as u64)?;
                    }
                    offset += count;
                }
                let locators = locators_opt.get_or_insert_with(|| AcVec::new_in(allocator.clone()));
                heap.drain_new(locators)?;
                let kept = locators.len();
                let mut pos = 0usize;
                while pos < kept {
                    let len = BATCH_ROWS.min(kept - pos);
                    full.keys.clear();
                    full.states.clear();
                    if reads_keys {
                        full.keys.reserve(len)?;
                    }
                    if reads_calls {
                        full.states.reserve(len)?;
                    }
                    for &rank in &locators[pos..pos + len] {
                        let (k, s) = in_place.locate(rank as usize).ok_or_else(|| {
                            KernelError::invalid("in-place top-n group rank out of bounds")
                        })?;
                        if reads_keys {
                            full.keys.push(k)?;
                        }
                        if reads_calls {
                            full.states.push(s)?;
                        }
                    }
                    full.reset_chunk();
                    // SAFETY: addresses live in `in_place` for the duration of this call.
                    let cols = unsafe {
                        full.write_own_addrs(
                            spec,
                            &self.plan,
                            None,
                            len,
                            true,
                            &self.column_dictionaries,
                        )?
                    };
                    // SAFETY: `cols` stay live until `clear_chunk`.
                    let outcome = unsafe { self.push_topn_chunk(slot, cols, len, failure) }?;
                    full.clear_chunk();
                    if let Some(step) = outcome {
                        return Ok(step);
                    }
                    pos += len;
                }
                return Ok(ConsumeStep::Done);
            }

            if self.should_two_stage(total) {
                let local_spec = self.local_order_spec(total);
                let local_order = match local_order_opt.as_deref_mut() {
                    Some(local) => {
                        // SAFETY: `self.key_dictionaries` stay live until execution completes or parks.
                        unsafe { local.renew(&local_spec) }?;
                        local
                    }
                    None => {
                        // SAFETY: `self.key_dictionaries` stay live until execution completes or parks.
                        let local = unsafe { OrderBy::new(&local_spec, allocator) }?;
                        local_order_opt.insert(Box::try_new_in(local, allocator.clone())?)
                    }
                };
                let keys_reader = match keys_opt.as_deref_mut() {
                    Some(r) => r,
                    None => keys_opt.insert(Box::try_new_in(
                        ChunkReader::new(spec, &self.key_plan, allocator)?,
                        allocator.clone(),
                    )?),
                };
                let k_reads_keys = spec.keys.is_some() && !keys_reader.columns.has_no_keys();
                let k_reads_calls = !keys_reader.columns.has_no_calls();
                let mut offset = 0usize;
                let mut cursor = None;
                while offset < total {
                    let len = self.chunk_rows.min(total - offset);
                    let collected = in_place.collect_range_cursor(
                        offset,
                        len,
                        k_reads_keys,
                        k_reads_calls,
                        &mut cursor,
                        &mut keys_reader.keys,
                        &mut keys_reader.states,
                    )?;
                    debug_assert_eq!(collected, len);
                    keys_reader.reset_chunk();
                    // SAFETY: addresses live in `in_place` for this call.
                    let cols = unsafe {
                        keys_reader.write_own_addrs(
                            spec,
                            &self.key_plan,
                            None,
                            len,
                            true,
                            &self.column_dictionaries,
                        )?
                    };
                    let batch = order_by::Batch {
                        columns: cols,
                        rows: len,
                        ids: Some(&COUNTING_IDS),
                        id_base: offset as u64,
                    };
                    // SAFETY: `local_order` is exclusively owned here; `cols` stay live until `clear_chunk`.
                    let progress = unsafe { local_order.push(0, 0, &batch) }?;
                    match progress {
                        Progress::NeedsInput => keys_reader.clear_chunk(),
                        Progress::DoneEarly => {
                            keys_reader.clear_chunk();
                            break;
                        }
                        Progress::Failed => {
                            // SAFETY: `local_order` is exclusively owned here.
                            let err = unsafe { local_order.failure(0)? };
                            keys_reader.clear_chunk();
                            if let Some(error) = err {
                                record_fused_failure(failure, error)?;
                                return Ok(ConsumeStep::CellFailed);
                            }
                            return Err(KernelError::invalid(
                                "fused Top-N key prune push failed without cell error",
                            ));
                        }
                        _ => {
                            keys_reader.clear_chunk();
                            return Err(KernelError::invalid(
                                "unexpected progress from fused Top-N key prune push",
                            ));
                        }
                    }
                    offset += len;
                }
                // SAFETY: `local_order` is exclusively owned here and dictionaries stay live.
                unsafe {
                    local_order.finish(0)?;
                    loop {
                        let parts = local_order.next_round(&self.key_dictionaries)?;
                        if parts == 0 {
                            break;
                        }
                        for p in 0..parts {
                            local_order.merge(p)?;
                        }
                    }
                }
                let kept = local_order.rows();
                let locators = locators_opt.get_or_insert_with(|| AcVec::new_in(allocator.clone()));
                locators.resize(kept, 0)?;
                if kept > 0 {
                    local_order.read_locators(0, &mut locators[..kept])?;
                }
                let mut pos = 0usize;
                while pos < kept {
                    let len = BATCH_ROWS.min(kept - pos);
                    full.keys.clear();
                    full.states.clear();
                    if reads_keys {
                        full.keys.reserve(len)?;
                    }
                    if reads_calls {
                        full.states.reserve(len)?;
                    }
                    for &rank in &locators[pos..pos + len] {
                        let (k, s) = in_place.locate(rank as usize).ok_or_else(|| {
                            KernelError::invalid("in-place two-stage group rank out of bounds")
                        })?;
                        if reads_keys {
                            full.keys.push(k)?;
                        }
                        if reads_calls {
                            full.states.push(s)?;
                        }
                    }
                    full.reset_chunk();
                    // SAFETY: addresses live in `in_place` for this call.
                    let cols = unsafe {
                        full.write_own_addrs(
                            spec,
                            &self.plan,
                            None,
                            len,
                            true,
                            &self.column_dictionaries,
                        )?
                    };
                    let outcome = unsafe { self.push_topn_chunk(slot, cols, len, failure) }?;
                    full.clear_chunk();
                    if let Some(step) = outcome {
                        return Ok(step);
                    }
                    pos += len;
                }
                return Ok(ConsumeStep::Done);
            }

            let mut offset = 0usize;
            let mut cursor = None;
            while offset < total {
                let len = self.chunk_rows.min(total - offset);
                let collected = in_place.collect_range_cursor(
                    offset,
                    len,
                    reads_keys,
                    reads_calls,
                    &mut cursor,
                    &mut full.keys,
                    &mut full.states,
                )?;
                debug_assert_eq!(collected, len);
                full.reset_chunk();
                // SAFETY: addresses live in `in_place` for this call.
                let cols = unsafe {
                    full.write_own_addrs(
                        spec,
                        &self.plan,
                        None,
                        len,
                        true,
                        &self.column_dictionaries,
                    )?
                };
                // SAFETY: `cols` stay live until `clear_chunk`.
                let outcome = unsafe { self.push_topn_chunk(slot, cols, len, failure) }?;
                full.clear_chunk();
                if let Some(step) = outcome {
                    return Ok(step);
                }
                offset += len;
            }
            Ok(ConsumeStep::Done)
        })();
        let is_dropping_state = matches!(res, Ok(ConsumeStep::CellFailed) | Err(_));
        if let Some(f) = full_opt.as_mut() {
            f.reset_chunk();
        }
        if let Some(k) = keys_opt.as_mut() {
            k.reset_chunk();
        }
        if let Some(l) = locators_opt.as_mut() {
            l.clear();
        }
        if let Ok(mut worker) = self.workers[slot].lock() {
            if worker.full.is_none() {
                worker.full = full_opt;
            }
            if worker.keys.is_none() {
                worker.keys = keys_opt;
            }
            if !is_dropping_state && worker.local_order.is_none() {
                worker.local_order = local_order_opt;
            }
            if !is_dropping_state && worker.direct_heap.is_none() {
                worker.direct_heap = heap_opt;
            }
            if worker.locators.is_none() {
                worker.locators = locators_opt;
            }
        }
        res
    }

    /// Streams a G-1/G-3 in-place compact argument-row partition directly into `self.order_by`,
    /// using zero-singleton-materialization Top-K pruning on `ORDER BY COUNT(*) [ASC|DESC] LIMIT K`
    /// and two-stage key-only pruning when [`Self::should_two_stage`] applies.
    ///
    /// # Safety
    /// `in_place` belongs to `spec` and `arg_row` and stays live for this call, along with any
    /// registered dictionaries.
    unsafe fn consume_inplace_arg(
        &self,
        spec: &GroupSpec,
        arg_row: &ArgRowSpec,
        in_place: &InPlaceArgGroups,
        worker_id: usize,
        failure: &Mutex<CellErrors>,
    ) -> KernelResult<ConsumeStep> {
        const TAG_SHIFT: u32 = 62;
        const TAG_STATE: u64 = 0 << TAG_SHIFT;
        const TAG_DUP: u64 = 1 << TAG_SHIFT;
        const TAG_SINGLETON: u64 = 2 << TAG_SHIFT;
        const PAYLOAD_MASK: u64 = (1u64 << TAG_SHIFT) - 1;

        if self.is_parked {
            return Err(KernelError::invalid(
                "fused Top-N must be renewed with fresh order spec before reuse",
            ));
        }
        let total = in_place.len();
        if self.order_by.is_limit_zero() || total == 0 {
            return Ok(ConsumeStep::Done);
        }
        let allocator = self.workers.allocator();
        let slot = worker_id % self.workers.len();
        let (
            mut full_opt,
            mut keys_opt,
            mut local_order_opt,
            mut heap_opt,
            mut locators_opt,
            mut work_opt,
            mut sing_ids_opt,
        ) = {
            let mut worker = lock(&self.workers[slot])?;
            (
                worker.full.take(),
                worker.keys.take(),
                worker.local_order.take(),
                worker.direct_heap.take(),
                worker.locators.take(),
                worker.arg_work.take(),
                worker.singleton_ids.take(),
            )
        };
        let res = (|| -> KernelResult<ConsumeStep> {
            let full = match full_opt.as_deref_mut() {
                Some(r) => r,
                None => full_opt.insert(Box::try_new_in(
                    ChunkReader::new(spec, &self.plan, allocator)?,
                    allocator.clone(),
                )?),
            };
            let reads_keys = spec.keys.is_some() && !full.columns.has_no_keys();
            let reads_calls = !full.columns.has_no_calls();
            let is_full_direct = reads_calls && full.columns.has_direct_singletons(spec);
            let arg_key_layout = if in_place.is_hashless_pair() {
                arg_row.compact_key_layout.as_ref()
            } else {
                None
            };

            if let Some(direct) = self
                .direct_count
                .filter(|d| spec.is_unfiltered_count_star_at(d.state_offset))
            {
                let limit = self.limit.rows as usize;
                let heap = match heap_opt.as_deref_mut() {
                    Some(h) => {
                        if h.limit != limit || h.is_desc != direct.is_desc {
                            h.reset(limit, direct.is_desc)?;
                        }
                        h
                    }
                    None => heap_opt.insert(Box::try_new_in(
                        DirectI64Heap::new(limit, direct.is_desc, allocator)?,
                        allocator.clone(),
                    )?),
                };
                // 1) Scan live early state rows.
                let state_live = in_place.state_live_count();
                let mut soff = 0usize;
                let mut scursor = None;
                while soff < state_live {
                    let count = in_place.collect_state_range_cursor(
                        soff,
                        BATCH_ROWS,
                        false,
                        true,
                        &mut scursor,
                        &mut full.keys,
                        &mut full.states,
                    )?;
                    for (i, &state_addr) in full.states.iter().take(count).enumerate() {
                        // SAFETY: `direct.state_offset` holds an `i64` COUNT(*) state.
                        let val = unsafe {
                            ((state_addr + direct.state_offset) as *const i64).read_unaligned()
                        };
                        heap.push_candidate(val, TAG_STATE | ((soff + i) as u64))?;
                    }
                    soff += count;
                }
                if in_place.has_arg_counts() {
                    heap.scan_arg_counts(in_place.arg_counts(), TAG_DUP, TAG_SINGLETON)?;
                } else if direct.is_desc {
                    // 2) DESC: scan all duplicate groups (`count >= 2`) first.
                    for dup_idx in 0..in_place.dup_count() {
                        let state_addr = in_place.dup_state_addr(dup_idx);
                        // SAFETY: `direct.state_offset` holds an `i64` COUNT(*) state.
                        let val = unsafe {
                            ((state_addr + direct.state_offset) as *const i64).read_unaligned()
                        };
                        heap.push_candidate(val, TAG_DUP | (dup_idx as u64))?;
                    }
                    // 3) DESC: only touch at most `limit - heap.entries.len()` singletons (count == 1).
                    let need = limit.saturating_sub(heap.entries.len());
                    if need > 0 {
                        let ids =
                            sing_ids_opt.get_or_insert_with(|| AcVec::new_in(allocator.clone()));
                        in_place.collect_first_singleton_arg_ids(need, ids)?;
                        for &arg_id in ids.iter() {
                            heap.push_candidate(1, TAG_SINGLETON | (arg_id as u64))?;
                        }
                    }
                } else {
                    // 2) ASC: singletons have minimum possible count == 1; probe up to `limit` first.
                    if heap.entries.len() < limit || heap.entries[0].val > 1 {
                        let ids =
                            sing_ids_opt.get_or_insert_with(|| AcVec::new_in(allocator.clone()));
                        in_place.collect_first_singleton_arg_ids(limit, ids)?;
                        for &arg_id in ids.iter() {
                            heap.push_candidate(1, TAG_SINGLETON | (arg_id as u64))?;
                        }
                    }
                    // 3) ASC: skip all `dup_states` (`count >= 2`) if heap is already full of `1`s.
                    if heap.entries.len() < limit || heap.entries[0].val > 2 {
                        for dup_idx in 0..in_place.dup_count() {
                            let state_addr = in_place.dup_state_addr(dup_idx);
                            // SAFETY: `direct.state_offset` holds an `i64` COUNT(*) state.
                            let val = unsafe {
                                ((state_addr + direct.state_offset) as *const i64).read_unaligned()
                            };
                            heap.push_candidate(val, TAG_DUP | (dup_idx as u64))?;
                        }
                    }
                }

                let locators = locators_opt.get_or_insert_with(|| AcVec::new_in(allocator.clone()));
                heap.drain_new(locators)?;
                if locators.is_empty() {
                    return Ok(ConsumeStep::Done);
                }
                // `locators` is sorted ascending: `TAG_STATE` first, then `TAG_DUP`, then `TAG_SINGLETON`.
                let state_end = locators.partition_point(|&id| (id >> TAG_SHIFT) == 0);
                // Materialize surviving state-row winners with `&key.layout`.
                let mut pos = 0usize;
                while pos < state_end {
                    let len = BATCH_ROWS.min(state_end - pos);
                    full.keys.clear();
                    full.states.clear();
                    if reads_keys {
                        full.keys.reserve(len)?;
                    }
                    if reads_calls {
                        full.states.reserve(len)?;
                    }
                    for &id in &locators[pos..pos + len] {
                        let rank = (id & PAYLOAD_MASK) as usize;
                        let (k, s) = in_place.locate_state_group(rank).ok_or_else(|| {
                            KernelError::invalid("in-place arg state rank out of bounds")
                        })?;
                        if reads_keys {
                            full.keys.push(k)?;
                        }
                        if reads_calls {
                            full.states.push(s)?;
                        }
                    }
                    full.reset_chunk();
                    // SAFETY: `in_place` stays live for this call.
                    let cols = unsafe {
                        full.write_own_addrs(
                            spec,
                            &self.plan,
                            None,
                            len,
                            true,
                            &self.column_dictionaries,
                        )?
                    };
                    let outcome = unsafe { self.push_topn_chunk(slot, cols, len, failure) }?;
                    full.clear_chunk();
                    if let Some(step) = outcome {
                        return Ok(step);
                    }
                    pos += len;
                }
                // Materialize surviving dup + singleton arg-row winners with `arg_key_layout`.
                let arg_total_kept = locators.len() - state_end;
                let mut apos = 0usize;
                while apos < arg_total_kept {
                    let len = BATCH_ROWS.min(arg_total_kept - apos);
                    full.keys.clear();
                    full.states.clear();
                    let need_arg_addrs = reads_keys || is_full_direct;
                    if need_arg_addrs {
                        full.keys.reserve(len)?;
                    }
                    if reads_calls {
                        full.states.reserve(len)?;
                    }
                    if let Some(work) = work_opt.as_deref_mut() {
                        work.singleton_slots.clear();
                    }
                    let mut batch_dups = 0usize;
                    for (batch_i, &id) in locators[state_end + apos..state_end + apos + len]
                        .iter()
                        .enumerate()
                    {
                        let tag = id >> TAG_SHIFT;
                        let payload = (id & PAYLOAD_MASK) as usize;
                        if in_place.has_arg_counts() {
                            let arg_addr = in_place.arg_row_addr(payload);
                            if need_arg_addrs {
                                full.keys.push(arg_addr)?;
                            }
                            if reads_calls {
                                full.states.push(in_place.arg_count(payload) as u64)?;
                            }
                        } else if tag == 1 {
                            let (k, s) = in_place.dup_key_and_state(payload);
                            if need_arg_addrs {
                                full.keys.push(k)?;
                            }
                            if reads_calls {
                                full.states.push(s)?;
                                batch_dups += 1;
                            }
                        } else {
                            let arg_addr = in_place.arg_row_addr(payload);
                            if need_arg_addrs {
                                full.keys.push(arg_addr)?;
                            }
                            if reads_calls {
                                if is_full_direct {
                                    full.states.push(0)?;
                                } else {
                                    let work = match work_opt.as_deref_mut() {
                                        Some(w) => w,
                                        None => work_opt.insert(Box::try_new_in(
                                            ArgGatherWork::new(spec, arg_row, allocator)?,
                                            allocator.clone(),
                                        )?),
                                    };
                                    work.singleton_slots.push((batch_i, arg_addr))?;
                                    full.states.push(0)?;
                                }
                            }
                        }
                    }
                    full.reset_chunk();
                    let cols = if is_full_direct {
                        // SAFETY: `in_place` stays live for this call.
                        unsafe {
                            full.write_own_arg_direct(
                                spec,
                                arg_row,
                                &self.plan,
                                arg_key_layout,
                                batch_dups,
                                reads_keys,
                                len,
                                true,
                                &self.column_dictionaries,
                            )?
                        }
                    } else {
                        if reads_calls {
                            if let Some(work) = work_opt.as_deref_mut() {
                                if !work.singleton_slots.is_empty() {
                                    // SAFETY: every queued `arg_addr` lives in `in_place`.
                                    unsafe {
                                        work.materialize_singletons(
                                            spec,
                                            arg_row,
                                            self.tier,
                                            &mut full.states,
                                        )?;
                                    }
                                }
                            }
                        }
                        // SAFETY: `in_place` and `work.singleton_states` stay live for this call.
                        unsafe {
                            full.write_own_addrs(
                                spec,
                                &self.plan,
                                arg_key_layout,
                                len,
                                true,
                                &self.column_dictionaries,
                            )?
                        }
                    };
                    let outcome = unsafe { self.push_topn_chunk(slot, cols, len, failure) }?;
                    full.clear_chunk();
                    if let Some(step) = outcome {
                        return Ok(step);
                    }
                    apos += len;
                }
                return Ok(ConsumeStep::Done);
            }

            if self.should_two_stage(total) {
                let local_spec = self.local_order_spec(total);
                let local_order = match local_order_opt.as_deref_mut() {
                    Some(local) => {
                        // SAFETY: `self.key_dictionaries` stay live until execution completes or parks.
                        unsafe { local.renew(&local_spec) }?;
                        local
                    }
                    None => {
                        // SAFETY: `self.key_dictionaries` stay live until execution completes or parks.
                        let local = unsafe { OrderBy::new(&local_spec, allocator) }?;
                        local_order_opt.insert(Box::try_new_in(local, allocator.clone())?)
                    }
                };
                let keys_reader = match keys_opt.as_deref_mut() {
                    Some(r) => r,
                    None => keys_opt.insert(Box::try_new_in(
                        ChunkReader::new(spec, &self.key_plan, allocator)?,
                        allocator.clone(),
                    )?),
                };
                let k_reads_keys = spec.keys.is_some() && !keys_reader.columns.has_no_keys();
                let k_reads_calls = !keys_reader.columns.has_no_calls();
                let is_key_direct =
                    k_reads_calls && keys_reader.columns.has_direct_singletons(spec);
                let state_live = in_place.state_live_count();
                let mut done_early = false;
                let mut soff = 0usize;
                let mut scursor = None;
                while soff < state_live {
                    let len = self.chunk_rows.min(state_live - soff);
                    let collected = in_place.collect_state_range_cursor(
                        soff,
                        len,
                        k_reads_keys,
                        k_reads_calls,
                        &mut scursor,
                        &mut keys_reader.keys,
                        &mut keys_reader.states,
                    )?;
                    debug_assert_eq!(collected, len);
                    keys_reader.reset_chunk();
                    // SAFETY: `in_place` stays live for this call.
                    let cols = unsafe {
                        keys_reader.write_own_addrs(
                            spec,
                            &self.key_plan,
                            None,
                            len,
                            true,
                            &self.column_dictionaries,
                        )?
                    };
                    let batch = order_by::Batch {
                        columns: cols,
                        rows: len,
                        ids: Some(&COUNTING_IDS),
                        id_base: soff as u64,
                    };
                    // SAFETY: `local_order` is exclusively owned here; `cols` stay live until `clear_chunk`.
                    let progress = unsafe { local_order.push(0, 0, &batch) }?;
                    match progress {
                        Progress::NeedsInput => keys_reader.clear_chunk(),
                        Progress::DoneEarly => {
                            keys_reader.clear_chunk();
                            done_early = true;
                            break;
                        }
                        Progress::Failed => {
                            // SAFETY: `local_order` is exclusively owned here.
                            let err = unsafe { local_order.failure(0)? };
                            keys_reader.clear_chunk();
                            if let Some(error) = err {
                                record_fused_failure(failure, error)?;
                                return Ok(ConsumeStep::CellFailed);
                            }
                            return Err(KernelError::invalid(
                                "fused Top-N key prune push failed without cell error",
                            ));
                        }
                        _ => {
                            keys_reader.clear_chunk();
                            return Err(KernelError::invalid(
                                "unexpected progress from fused Top-N key prune push",
                            ));
                        }
                    }
                    soff += len;
                }
                if !done_early {
                    let arg_live = in_place.arg_live_count();
                    let mut empty_slots = AcVec::new_in(allocator.clone());
                    let mut aoff = 0usize;
                    let mut acursor = None;
                    while aoff < arg_live {
                        let len = self.chunk_rows.min(arg_live - aoff);
                        let cols = if is_key_direct {
                            let (collected, batch_dups) = in_place.collect_arg_range_cursor(
                                aoff,
                                len,
                                true,
                                true,
                                false,
                                &mut acursor,
                                &mut keys_reader.keys,
                                &mut keys_reader.states,
                                &mut empty_slots,
                            )?;
                            debug_assert_eq!(collected, len);
                            keys_reader.reset_chunk();
                            // SAFETY: `in_place` stays live for this call.
                            unsafe {
                                keys_reader.write_own_arg_direct(
                                    spec,
                                    arg_row,
                                    &self.key_plan,
                                    arg_key_layout,
                                    batch_dups,
                                    k_reads_keys,
                                    len,
                                    true,
                                    &self.column_dictionaries,
                                )?
                            }
                        } else if k_reads_calls && !spec.aggregations.is_empty() {
                            let work = match work_opt.as_deref_mut() {
                                Some(w) => w,
                                None => work_opt.insert(Box::try_new_in(
                                    ArgGatherWork::new(spec, arg_row, allocator)?,
                                    allocator.clone(),
                                )?),
                            };
                            let (collected, _) = in_place.collect_arg_range_cursor(
                                aoff,
                                len,
                                k_reads_keys,
                                true,
                                true,
                                &mut acursor,
                                &mut keys_reader.keys,
                                &mut keys_reader.states,
                                &mut work.singleton_slots,
                            )?;
                            debug_assert_eq!(collected, len);
                            // SAFETY: `in_place` stays live for this call.
                            unsafe {
                                work.materialize_singletons(
                                    spec,
                                    arg_row,
                                    self.tier,
                                    &mut keys_reader.states,
                                )?;
                            }
                            keys_reader.reset_chunk();
                            // SAFETY: `in_place` and `work.singleton_states` stay live.
                            unsafe {
                                keys_reader.write_own_addrs(
                                    spec,
                                    &self.key_plan,
                                    arg_key_layout,
                                    len,
                                    true,
                                    &self.column_dictionaries,
                                )?
                            }
                        } else {
                            let (collected, _) = in_place.collect_arg_range_cursor(
                                aoff,
                                len,
                                k_reads_keys,
                                false,
                                false,
                                &mut acursor,
                                &mut keys_reader.keys,
                                &mut keys_reader.states,
                                &mut empty_slots,
                            )?;
                            debug_assert_eq!(collected, len);
                            keys_reader.reset_chunk();
                            // SAFETY: `in_place` stays live for this call.
                            unsafe {
                                keys_reader.write_own_addrs(
                                    spec,
                                    &self.key_plan,
                                    arg_key_layout,
                                    len,
                                    true,
                                    &self.column_dictionaries,
                                )?
                            }
                        };
                        let batch = order_by::Batch {
                            columns: cols,
                            rows: len,
                            ids: Some(&COUNTING_IDS),
                            id_base: (state_live + aoff) as u64,
                        };
                        // SAFETY: `local_order` is exclusively owned here; `cols` live until `clear_chunk`.
                        let progress = unsafe { local_order.push(0, 0, &batch) }?;
                        match progress {
                            Progress::NeedsInput => keys_reader.clear_chunk(),
                            Progress::DoneEarly => {
                                keys_reader.clear_chunk();
                                break;
                            }
                            Progress::Failed => {
                                // SAFETY: `local_order` is exclusively owned here.
                                let err = unsafe { local_order.failure(0)? };
                                keys_reader.clear_chunk();
                                if let Some(error) = err {
                                    record_fused_failure(failure, error)?;
                                    return Ok(ConsumeStep::CellFailed);
                                }
                                return Err(KernelError::invalid(
                                    "fused Top-N key prune push failed without cell error",
                                ));
                            }
                            _ => {
                                keys_reader.clear_chunk();
                                return Err(KernelError::invalid(
                                    "unexpected progress from fused Top-N key prune push",
                                ));
                            }
                        }
                        aoff += len;
                    }
                }
                // SAFETY: `local_order` is exclusively owned here and dictionaries stay live.
                unsafe {
                    local_order.finish(0)?;
                    loop {
                        let parts = local_order.next_round(&self.key_dictionaries)?;
                        if parts == 0 {
                            break;
                        }
                        for p in 0..parts {
                            local_order.merge(p)?;
                        }
                    }
                }
                let kept = local_order.rows();
                let locators = locators_opt.get_or_insert_with(|| AcVec::new_in(allocator.clone()));
                locators.resize(kept, 0)?;
                if kept > 0 {
                    local_order.read_locators(0, &mut locators[..kept])?;
                    locators[..kept].sort_unstable();
                }
                let state_end = locators[..kept].partition_point(|&r| (r as usize) < state_live);
                let mut pos = 0usize;
                while pos < state_end {
                    let len = BATCH_ROWS.min(state_end - pos);
                    full.keys.clear();
                    full.states.clear();
                    if reads_keys {
                        full.keys.reserve(len)?;
                    }
                    if reads_calls {
                        full.states.reserve(len)?;
                    }
                    for &rank in &locators[pos..pos + len] {
                        let (k, s) =
                            in_place.locate_state_group(rank as usize).ok_or_else(|| {
                                KernelError::invalid("in-place two-stage state rank out of bounds")
                            })?;
                        if reads_keys {
                            full.keys.push(k)?;
                        }
                        if reads_calls {
                            full.states.push(s)?;
                        }
                    }
                    full.reset_chunk();
                    // SAFETY: `in_place` stays live for this call.
                    let cols = unsafe {
                        full.write_own_addrs(
                            spec,
                            &self.plan,
                            None,
                            len,
                            true,
                            &self.column_dictionaries,
                        )?
                    };
                    let outcome = unsafe { self.push_topn_chunk(slot, cols, len, failure) }?;
                    full.clear_chunk();
                    if let Some(step) = outcome {
                        return Ok(step);
                    }
                    pos += len;
                }
                let arg_kept = kept - state_end;
                let mut apos = 0usize;
                while apos < arg_kept {
                    let len = BATCH_ROWS.min(arg_kept - apos);
                    full.keys.clear();
                    full.states.clear();
                    let need_arg_addrs = reads_keys || is_full_direct;
                    if need_arg_addrs {
                        full.keys.reserve(len)?;
                    }
                    if reads_calls {
                        full.states.reserve(len)?;
                    }
                    if let Some(work) = work_opt.as_deref_mut() {
                        work.singleton_slots.clear();
                    }
                    let mut batch_dups = 0usize;
                    for (batch_i, &rank) in locators[state_end + apos..state_end + apos + len]
                        .iter()
                        .enumerate()
                    {
                        match in_place.locate_group(rank as usize).ok_or_else(|| {
                            KernelError::invalid("in-place two-stage arg rank out of bounds")
                        })? {
                            ArgGroupLocation::DupArg { arg_addr, state_addr } => {
                                if need_arg_addrs {
                                    full.keys.push(arg_addr)?;
                                }
                                if reads_calls {
                                    full.states.push(state_addr)?;
                                    batch_dups += 1;
                                }
                            }
                            ArgGroupLocation::CountedArg { arg_addr, count } => {
                                if need_arg_addrs {
                                    full.keys.push(arg_addr)?;
                                }
                                if reads_calls {
                                    full.states.push(count as u64)?;
                                }
                            }
                            ArgGroupLocation::SingletonArg { arg_addr } => {
                                if need_arg_addrs {
                                    full.keys.push(arg_addr)?;
                                }
                                if reads_calls {
                                    if is_full_direct {
                                        full.states.push(0)?;
                                    } else {
                                        let work = match work_opt.as_deref_mut() {
                                            Some(w) => w,
                                            None => work_opt.insert(Box::try_new_in(
                                                ArgGatherWork::new(spec, arg_row, allocator)?,
                                                allocator.clone(),
                                            )?),
                                        };
                                        work.singleton_slots.push((batch_i, arg_addr))?;
                                        full.states.push(0)?;
                                    }
                                }
                            }
                            ArgGroupLocation::State { .. } => {
                                return Err(KernelError::invalid(
                                    "unexpected state group in arg locator slice",
                                ));
                            }
                        }
                    }
                    full.reset_chunk();
                    let cols = if is_full_direct {
                        // SAFETY: `in_place` stays live for this call.
                        unsafe {
                            full.write_own_arg_direct(
                                spec,
                                arg_row,
                                &self.plan,
                                arg_key_layout,
                                batch_dups,
                                reads_keys,
                                len,
                                true,
                                &self.column_dictionaries,
                            )?
                        }
                    } else {
                        if reads_calls {
                            if let Some(work) = work_opt.as_deref_mut() {
                                if !work.singleton_slots.is_empty() {
                                    // SAFETY: every queued `arg_addr` lives in `in_place`.
                                    unsafe {
                                        work.materialize_singletons(
                                            spec,
                                            arg_row,
                                            self.tier,
                                            &mut full.states,
                                        )?;
                                    }
                                }
                            }
                        }
                        // SAFETY: `in_place` and `work.singleton_states` stay live.
                        unsafe {
                            full.write_own_addrs(
                                spec,
                                &self.plan,
                                arg_key_layout,
                                len,
                                true,
                                &self.column_dictionaries,
                            )?
                        }
                    };
                    let outcome = unsafe { self.push_topn_chunk(slot, cols, len, failure) }?;
                    full.clear_chunk();
                    if let Some(step) = outcome {
                        return Ok(step);
                    }
                    apos += len;
                }
                return Ok(ConsumeStep::Done);
            }

            // General streaming path (non-COUNT(*)-TopK, non-two-stage): stream state_live, then arg_live.
            let state_live = in_place.state_live_count();
            let mut soff = 0usize;
            let mut scursor = None;
            while soff < state_live {
                let len = self.chunk_rows.min(state_live - soff);
                let collected = in_place.collect_state_range_cursor(
                    soff,
                    len,
                    reads_keys,
                    reads_calls,
                    &mut scursor,
                    &mut full.keys,
                    &mut full.states,
                )?;
                debug_assert_eq!(collected, len);
                full.reset_chunk();
                // SAFETY: `in_place` stays live for this call.
                let cols = unsafe {
                    full.write_own_addrs(
                        spec,
                        &self.plan,
                        None,
                        len,
                        true,
                        &self.column_dictionaries,
                    )?
                };
                let outcome = unsafe { self.push_topn_chunk(slot, cols, len, failure) }?;
                full.clear_chunk();
                if let Some(step) = outcome {
                    return Ok(step);
                }
                soff += len;
            }
            let arg_live = in_place.arg_live_count();
            let mut empty_slots = AcVec::new_in(allocator.clone());
            let mut aoff = 0usize;
            let mut acursor = None;
            while aoff < arg_live {
                let len = self.chunk_rows.min(arg_live - aoff);
                let cols = if is_full_direct {
                    let (collected, batch_dups) = in_place.collect_arg_range_cursor(
                        aoff,
                        len,
                        true,
                        true,
                        false,
                        &mut acursor,
                        &mut full.keys,
                        &mut full.states,
                        &mut empty_slots,
                    )?;
                    debug_assert_eq!(collected, len);
                    full.reset_chunk();
                    // SAFETY: `in_place` stays live for this call.
                    unsafe {
                        full.write_own_arg_direct(
                            spec,
                            arg_row,
                            &self.plan,
                            arg_key_layout,
                            batch_dups,
                            reads_keys,
                            len,
                            true,
                            &self.column_dictionaries,
                        )?
                    }
                } else if reads_calls && !spec.aggregations.is_empty() {
                    let work = match work_opt.as_deref_mut() {
                        Some(w) => w,
                        None => work_opt.insert(Box::try_new_in(
                            ArgGatherWork::new(spec, arg_row, allocator)?,
                            allocator.clone(),
                        )?),
                    };
                    let (collected, _) = in_place.collect_arg_range_cursor(
                        aoff,
                        len,
                        reads_keys,
                        true,
                        true,
                        &mut acursor,
                        &mut full.keys,
                        &mut full.states,
                        &mut work.singleton_slots,
                    )?;
                    debug_assert_eq!(collected, len);
                    // SAFETY: `in_place` stays live for this call.
                    unsafe {
                        work.materialize_singletons(spec, arg_row, self.tier, &mut full.states)?;
                    }
                    full.reset_chunk();
                    // SAFETY: `in_place` and `work.singleton_states` stay live for this call.
                    unsafe {
                        full.write_own_addrs(
                            spec,
                            &self.plan,
                            arg_key_layout,
                            len,
                            true,
                            &self.column_dictionaries,
                        )?
                    }
                } else {
                    let (collected, _) = in_place.collect_arg_range_cursor(
                        aoff,
                        len,
                        reads_keys,
                        false,
                        false,
                        &mut acursor,
                        &mut full.keys,
                        &mut full.states,
                        &mut empty_slots,
                    )?;
                    debug_assert_eq!(collected, len);
                    full.reset_chunk();
                    // SAFETY: `in_place` stays live for this call.
                    unsafe {
                        full.write_own_addrs(
                            spec,
                            &self.plan,
                            arg_key_layout,
                            len,
                            true,
                            &self.column_dictionaries,
                        )?
                    }
                };
                let outcome = unsafe { self.push_topn_chunk(slot, cols, len, failure) }?;
                full.clear_chunk();
                if let Some(step) = outcome {
                    return Ok(step);
                }
                aoff += len;
            }
            Ok(ConsumeStep::Done)
        })();
        let is_dropping_state = matches!(res, Ok(ConsumeStep::CellFailed) | Err(_));
        if let Some(f) = full_opt.as_mut() {
            f.reset_chunk();
        }
        if let Some(k) = keys_opt.as_mut() {
            k.reset_chunk();
        }
        if let Some(l) = locators_opt.as_mut() {
            l.clear();
        }
        if let Some(ids) = sing_ids_opt.as_mut() {
            ids.clear();
        }
        if let Ok(mut worker) = self.workers[slot].lock() {
            if worker.full.is_none() {
                worker.full = full_opt;
            }
            if worker.keys.is_none() {
                worker.keys = keys_opt;
            }
            if !is_dropping_state && worker.local_order.is_none() {
                worker.local_order = local_order_opt;
            }
            if !is_dropping_state && worker.direct_heap.is_none() {
                worker.direct_heap = heap_opt;
            }
            if worker.locators.is_none() {
                worker.locators = locators_opt;
            }
            if worker.arg_work.is_none() {
                worker.arg_work = work_opt;
            }
            if worker.singleton_ids.is_none() {
                worker.singleton_ids = sing_ids_opt;
            }
        }
        res
    }

    unsafe fn finish_step(&mut self) -> KernelResult<FinishProgress> {
        if self.is_parked {
            return Err(KernelError::invalid(
                "fused Top-N must be renewed with fresh order spec before reuse",
            ));
        }
        if self.finish_stage == TopNFinishStage::FinishWorkers {
            let has_query_limit = self.workers.allocator().query_limit().is_some();
            for worker in self.workers.iter_mut() {
                if let Ok(slot) = worker.get_mut() {
                    if has_query_limit {
                        slot.drop_all();
                    } else {
                        slot.clear_chunks();
                    }
                }
            }
            for slot in 0..self.workers.len() {
                // SAFETY: exclusive `&mut self` guarantees no concurrent worker access.
                unsafe { self.order_by.finish(slot) }?;
            }
            self.finish_stage = TopNFinishStage::Rounds;
        }
        if self.finish_stage == TopNFinishStage::Rounds {
            // SAFETY: dictionaries stay live until finalization completes.
            let parts = unsafe { self.order_by.next_round(&self.key_dictionaries) }?;
            if parts > 0 {
                return Ok(FinishProgress::Tasks(parts));
            }
            self.rows = self.order_by.rows();
            self.finish_stage = TopNFinishStage::Done;
        }
        Ok(FinishProgress::Done)
    }

    unsafe fn finish_part(&self, part: usize) -> KernelResult<()> {
        // SAFETY: each part runs once during the round.
        unsafe { self.order_by.merge(part) }
    }

    fn rows(&self) -> usize {
        self.rows
    }

    fn read(&self, from: usize, rows: usize, batch: &mut RowBatch) -> KernelResult<()> {
        if self.finish_stage != TopNFinishStage::Done {
            return Err(KernelError::invalid(
                "fused Top-N read before finalization finished",
            ));
        }
        self.order_by.read(from, rows, batch)
    }
}

struct OuterWorker {
    chunk: Option<Box<ChunkReader, QdbAllocator>>,
    arg_work: Option<Box<ArgGatherWork, QdbAllocator>>,
    driver: Option<GroupDriver>,
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum OuterFinishStage {
    FinishWorkers,
    Rounds,
    Done,
}

/// Fused per-partition `Merge -> unkeyed outer GroupDriver -> Destroy` consumer.
pub(super) struct FusedOuterAgg {
    plan: ChunkPlan,
    outer_spec: Arc<GroupSpec, QdbAllocator>,
    outer: Grouping,
    column_dictionaries: AcVec<u64>,
    workers: AcVec<Mutex<OuterWorker>>,
    reader: Mutex<GroupReader>,
    finish_stage: OuterFinishStage,
    is_parked: bool,
}

// SAFETY: `Grouping` is `Send + Sync`, and mutable worker/reader access is serialized by `Mutex`.
unsafe impl Send for FusedOuterAgg {}
// SAFETY: as above.
unsafe impl Sync for FusedOuterAgg {}

impl FusedOuterAgg {
    fn build_plan(
        inner_spec: &GroupSpec,
        outer_spec: &GroupSpec,
        input_map: &[u32],
        allocator: &QdbAllocator,
    ) -> KernelResult<ChunkPlan> {
        let mut used = AcVec::with_capacity_in(
            outer_spec.inputs.len() + outer_spec.conditions.len(),
            allocator.clone(),
        )?;
        for inp in outer_spec.inputs.iter() {
            used.push(inp.column)?;
        }
        for &cond in outer_spec.conditions.iter() {
            used.push(cond)?;
        }
        ChunkPlan::from_used_outer(inner_column_count(inner_spec), &used, input_map, allocator)
    }

    /// # Safety
    /// `column_dictionaries` entries are 0 or valid `SymbolsDesc` pointers live for the execution.
    pub(super) unsafe fn new(
        inner_spec: Arc<GroupSpec, QdbAllocator>,
        outer_spec: Arc<GroupSpec, QdbAllocator>,
        input_map: &[u32],
        column_dictionaries: &[u64],
        drivers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Box<Self, QdbAllocator>> {
        if inner_spec.keys.is_none() {
            return Err(KernelError::invalid(
                "fused outer aggregate requires a keyed inner GROUP BY",
            ));
        }
        if outer_spec.keys.is_some() {
            return Err(KernelError::invalid(
                "fused outer aggregate must be unkeyed",
            ));
        }
        if outer_spec.aggregations.is_empty() {
            return Err(KernelError::invalid(
                "fused outer aggregate requires at least one aggregate",
            ));
        }
        if outer_spec.merges_in_order || spec_reads_tokens(&outer_spec) {
            return Err(KernelError::invalid(
                "fused outer aggregate requires order-independent aggregates",
            ));
        }
        let worker_count = drivers.max(1);
        let plan = Self::build_plan(&inner_spec, &outer_spec, input_map, allocator)?;
        let outer = Grouping::new(Arc::clone(&outer_spec), worker_count, 1, 0, allocator)?;
        let mut col_dicts = AcVec::with_capacity_in(column_dictionaries.len(), allocator.clone())?;
        col_dicts.extend_from_slice(column_dictionaries)?;
        let mut workers = AcVec::with_capacity_in(worker_count, allocator.clone())?;
        for _ in 0..worker_count {
            workers.push(Mutex::new(OuterWorker {
                chunk: None,
                arg_work: None,
                driver: None,
            }))?;
        }
        let reader = Mutex::new(GroupReader::new(Arc::clone(&outer_spec), None, allocator)?);
        Ok(Box::try_new_in(
            Self {
                plan,
                outer_spec,
                outer,
                column_dictionaries: col_dicts,
                workers,
                reader,
                finish_stage: OuterFinishStage::FinishWorkers,
                is_parked: false,
            },
            allocator.clone(),
        )?)
    }

    /// # Safety
    /// `column_dictionaries` entries are 0 or valid `SymbolsDesc` pointers live for the execution,
    /// and no other thread uses this consumer.
    pub(super) unsafe fn renew(
        &mut self,
        column_dictionaries: &[u64],
        drivers: usize,
        excess: &mut Excess,
    ) -> KernelResult<()> {
        let worker_count = drivers.max(1);
        self.outer.renew(worker_count, excess);
        self.column_dictionaries.clear();
        self.column_dictionaries
            .extend_from_slice(column_dictionaries)?;
        for (idx, worker) in self.workers.iter_mut().enumerate() {
            if let Ok(worker) = worker.get_mut() {
                if idx == 0 {
                    if let Some(chunk) = worker.chunk.as_mut() {
                        chunk.renew(excess);
                    }
                    if let Some(work) = worker.arg_work.as_mut() {
                        work.renew(excess);
                        if excess.takes(size_of::<ArgGatherWork>()) {
                            worker.arg_work = None;
                        }
                    }
                } else {
                    worker.chunk = None;
                    worker.arg_work = None;
                }
                if let Some(driver) = worker.driver.as_mut() {
                    driver.renew(&mut self.outer, excess);
                }
            }
        }
        while self.workers.len() < worker_count {
            self.workers.push(Mutex::new(OuterWorker {
                chunk: None,
                arg_work: None,
                driver: None,
            }))?;
        }
        self.workers.truncate(worker_count);
        if let Ok(reader) = self.reader.get_mut() {
            reader.renew(excess);
        }
        self.finish_stage = OuterFinishStage::FinishWorkers;
        self.is_parked = false;
        Ok(())
    }

    fn park(&mut self, excess: &mut Excess) {
        self.column_dictionaries.fill(0);
        let worker_count = self.workers.len().max(1);
        self.outer.renew(worker_count, excess);
        for (idx, worker) in self.workers.iter_mut().enumerate() {
            if let Ok(worker) = worker.get_mut() {
                if idx == 0 {
                    if let Some(chunk) = worker.chunk.as_mut() {
                        chunk.renew(excess);
                        if excess.has_more() {
                            worker.chunk = None;
                        }
                    }
                    if let Some(work) = worker.arg_work.as_mut() {
                        work.renew(excess);
                        if excess.takes(size_of::<ArgGatherWork>()) {
                            worker.arg_work = None;
                        }
                    }
                } else {
                    worker.chunk = None;
                    worker.arg_work = None;
                }
                if let Some(driver) = worker.driver.as_mut() {
                    driver.renew(&mut self.outer, excess);
                }
            }
        }
        if let Ok(reader) = self.reader.get_mut() {
            reader.renew(excess);
        }
        self.finish_stage = OuterFinishStage::FinishWorkers;
        self.is_parked = true;
    }

    fn return_scratch(&self, slot: usize, cursor: &mut ConsumeCursor) {
        if let Some(chunk) = cursor.full.as_mut() {
            chunk.reset_chunk();
        }
        if let Ok(mut worker) = self.workers[slot].lock() {
            if worker.chunk.is_none() {
                worker.chunk = cursor.full.take();
            }
        }
        cursor.full = None;
    }

    #[allow(clippy::too_many_arguments)]
    unsafe fn consume_slice_step(
        &self,
        spec: &GroupSpec,
        run: GroupRun,
        from: usize,
        groups: usize,
        worker_id: usize,
        cursor: &mut ConsumeCursor,
        failure: &Mutex<CellErrors>,
    ) -> KernelResult<ConsumeStep> {
        if self.is_parked {
            return Err(KernelError::invalid(
                "fused outer aggregate must be renewed before reuse",
            ));
        }
        if groups == 0 {
            return Ok(ConsumeStep::Done);
        }
        let allocator = self.workers.allocator();
        let is_fresh = cursor.slot.is_none();
        let slot = *cursor.slot.get_or_insert(worker_id % self.workers.len());
        if is_fresh {
            {
                let mut worker = lock(&self.workers[slot])?;
                cursor.full = worker.chunk.take();
            }
            if let Some(chunk) = cursor.full.as_mut() {
                chunk.reset_chunk();
            }
            cursor.stage = ConsumeStage::Single { offset: 0, in_chunk: false };
        }
        let ConsumeStage::Single { mut offset, mut in_chunk } = cursor.stage else {
            return Err(KernelError::invalid(
                "invalid consume stage for fused outer aggregate",
            ));
        };
        let chunk = match cursor.full.as_deref_mut() {
            Some(chunk) => chunk,
            None => cursor.full.insert(Box::try_new_in(
                ChunkReader::new(spec, &self.plan, allocator)?,
                allocator.clone(),
            )?),
        };
        while offset < groups {
            let len = BATCH_ROWS.min(groups - offset);
            if !in_chunk {
                chunk.reset_chunk();
            }
            // SAFETY: forwarded to the caller.
            let cols = match unsafe {
                chunk.write_chunk_step(
                    spec,
                    &self.plan,
                    run,
                    from + offset,
                    len,
                    &self.column_dictionaries,
                )
            }? {
                Some(cols) => cols,
                None => {
                    cursor.stage = ConsumeStage::Single { offset, in_chunk: true };
                    return Ok(ConsumeStep::NotDone);
                }
            };
            let input = GroupInput {
                columns: cols,
                rows: len,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            let push_outcome = {
                let mut worker = lock(&self.workers[slot])?;
                let driver = match worker.driver.as_mut() {
                    Some(driver) => driver,
                    None => worker
                        .driver
                        .insert(GroupDriver::new(Arc::clone(&self.outer_spec), allocator)?),
                };
                // SAFETY: `cols` stay live until `clear_chunk()`, and `lasting` is empty so all
                // variable-width values retained by `min`/`max` are copied into `outer`'s own heap.
                let progress = unsafe { driver.push(&self.outer, &input) }?;
                match progress {
                    Progress::NeedsInput => Ok(None),
                    Progress::Failed => {
                        if let Some(error) = driver.failure() {
                            record_fused_failure(failure, error)?;
                            Ok(Some(ConsumeStep::CellFailed))
                        } else {
                            Err(KernelError::invalid(
                                "fused outer aggregate push failed without cell error",
                            ))
                        }
                    }
                    _ => Err(KernelError::invalid(
                        "unexpected progress from fused outer aggregate push",
                    )),
                }
            };
            chunk.clear_chunk();
            if let Some(done_step) = push_outcome? {
                self.return_scratch(slot, cursor);
                return Ok(done_step);
            }
            offset += len;
            in_chunk = false;
            if offset < groups && spec.has_growing_aggs {
                cursor.stage = ConsumeStage::Single { offset, in_chunk: false };
                return Ok(ConsumeStep::NotDone);
            }
        }
        self.return_scratch(slot, cursor);
        Ok(ConsumeStep::Done)
    }

    unsafe fn push_outer_chunk(
        &self,
        slot: usize,
        cols: &[ColumnDesc],
        rows: usize,
        failure: &Mutex<CellErrors>,
    ) -> KernelResult<Option<ConsumeStep>> {
        let allocator = self.workers.allocator();
        let input = GroupInput {
            columns: cols,
            rows,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        let mut worker = lock(&self.workers[slot])?;
        let driver = match worker.driver.as_mut() {
            Some(driver) => driver,
            None => worker
                .driver
                .insert(GroupDriver::new(Arc::clone(&self.outer_spec), allocator)?),
        };
        // SAFETY: `cols` stay live for the call and `lasting` is empty.
        let progress = unsafe { driver.push(&self.outer, &input) }?;
        match progress {
            Progress::NeedsInput => Ok(None),
            Progress::Failed => {
                if let Some(error) = driver.failure() {
                    record_fused_failure(failure, error)?;
                    Ok(Some(ConsumeStep::CellFailed))
                } else {
                    Err(KernelError::invalid(
                        "fused outer aggregate push failed without cell error",
                    ))
                }
            }
            _ => Err(KernelError::invalid(
                "unexpected progress from fused outer aggregate push",
            )),
        }
    }

    unsafe fn consume_inplace_state(
        &self,
        spec: &GroupSpec,
        in_place: &InPlaceStateGroups,
        worker_id: usize,
        failure: &Mutex<CellErrors>,
    ) -> KernelResult<ConsumeStep> {
        if self.is_parked {
            return Err(KernelError::invalid(
                "fused outer aggregate must be renewed before reuse",
            ));
        }
        let total = in_place.len();
        if total == 0 {
            return Ok(ConsumeStep::Done);
        }
        let allocator = self.workers.allocator();
        let slot = worker_id % self.workers.len();
        let mut chunk_opt = lock(&self.workers[slot])?.chunk.take();
        let res = (|| -> KernelResult<ConsumeStep> {
            let chunk = match chunk_opt.as_deref_mut() {
                Some(c) => c,
                None => chunk_opt.insert(Box::try_new_in(
                    ChunkReader::new(spec, &self.plan, allocator)?,
                    allocator.clone(),
                )?),
            };
            let reads_keys = spec.keys.is_some() && !chunk.columns.has_no_keys();
            let reads_calls = !chunk.columns.has_no_calls();
            let mut offset = 0usize;
            let mut cursor = None;
            while offset < total {
                let len = BATCH_ROWS.min(total - offset);
                let collected = in_place.collect_range_cursor(
                    offset,
                    len,
                    reads_keys,
                    reads_calls,
                    &mut cursor,
                    &mut chunk.keys,
                    &mut chunk.states,
                )?;
                debug_assert_eq!(collected, len);
                chunk.reset_chunk();
                // SAFETY: `in_place` stays live for this call.
                let cols = unsafe {
                    chunk.write_own_addrs(
                        spec,
                        &self.plan,
                        None,
                        len,
                        true,
                        &self.column_dictionaries,
                    )?
                };
                let outcome = unsafe { self.push_outer_chunk(slot, cols, len, failure) }?;
                chunk.clear_chunk();
                if let Some(step) = outcome {
                    return Ok(step);
                }
                offset += len;
            }
            Ok(ConsumeStep::Done)
        })();
        if let Some(c) = chunk_opt.as_mut() {
            c.reset_chunk();
        }
        if let Ok(mut worker) = self.workers[slot].lock() {
            if worker.chunk.is_none() {
                worker.chunk = chunk_opt;
            }
        }
        res
    }

    unsafe fn consume_inplace_arg(
        &self,
        spec: &GroupSpec,
        arg_row: &ArgRowSpec,
        in_place: &InPlaceArgGroups,
        worker_id: usize,
        failure: &Mutex<CellErrors>,
    ) -> KernelResult<ConsumeStep> {
        if self.is_parked {
            return Err(KernelError::invalid(
                "fused outer aggregate must be renewed before reuse",
            ));
        }
        if in_place.len() == 0 {
            return Ok(ConsumeStep::Done);
        }
        let allocator = self.workers.allocator();
        let tier = Tier::detect();
        let slot = worker_id % self.workers.len();
        let (mut chunk_opt, mut work_opt) = {
            let mut worker = lock(&self.workers[slot])?;
            (worker.chunk.take(), worker.arg_work.take())
        };
        let res = (|| -> KernelResult<ConsumeStep> {
            let chunk = match chunk_opt.as_deref_mut() {
                Some(c) => c,
                None => chunk_opt.insert(Box::try_new_in(
                    ChunkReader::new(spec, &self.plan, allocator)?,
                    allocator.clone(),
                )?),
            };
            let reads_keys = spec.keys.is_some() && !chunk.columns.has_no_keys();
            let reads_calls = !chunk.columns.has_no_calls();
            let arg_key_layout = if in_place.is_hashless_pair() {
                arg_row.compact_key_layout.as_ref()
            } else {
                None
            };

            let state_live = in_place.state_live_count();
            let mut soff = 0usize;
            let mut scursor = None;
            while soff < state_live {
                let len = BATCH_ROWS.min(state_live - soff);
                let collected = in_place.collect_state_range_cursor(
                    soff,
                    len,
                    reads_keys,
                    reads_calls,
                    &mut scursor,
                    &mut chunk.keys,
                    &mut chunk.states,
                )?;
                debug_assert_eq!(collected, len);
                chunk.reset_chunk();
                // SAFETY: `in_place` stays live for this call.
                let cols = unsafe {
                    chunk.write_own_addrs(
                        spec,
                        &self.plan,
                        None,
                        len,
                        true,
                        &self.column_dictionaries,
                    )?
                };
                let outcome = unsafe { self.push_outer_chunk(slot, cols, len, failure) }?;
                chunk.clear_chunk();
                if let Some(step) = outcome {
                    return Ok(step);
                }
                soff += len;
            }
            let arg_live = in_place.arg_live_count();
            let is_direct = reads_calls && chunk.columns.has_direct_singletons(spec);
            let mut empty_slots = AcVec::new_in(allocator.clone());
            let mut aoff = 0usize;
            let mut acursor = None;
            while aoff < arg_live {
                let len = BATCH_ROWS.min(arg_live - aoff);
                let cols = if is_direct {
                    let (collected, batch_dups) = in_place.collect_arg_range_cursor(
                        aoff,
                        len,
                        true,
                        true,
                        false,
                        &mut acursor,
                        &mut chunk.keys,
                        &mut chunk.states,
                        &mut empty_slots,
                    )?;
                    debug_assert_eq!(collected, len);
                    chunk.reset_chunk();
                    // SAFETY: `in_place` stays live for this call.
                    unsafe {
                        chunk.write_own_arg_direct(
                            spec,
                            arg_row,
                            &self.plan,
                            arg_key_layout,
                            batch_dups,
                            reads_keys,
                            len,
                            true,
                            &self.column_dictionaries,
                        )?
                    }
                } else if reads_calls && !spec.aggregations.is_empty() {
                    let work = match work_opt.as_deref_mut() {
                        Some(w) => w,
                        None => work_opt.insert(Box::try_new_in(
                            ArgGatherWork::new(spec, arg_row, allocator)?,
                            allocator.clone(),
                        )?),
                    };
                    let (collected, _) = in_place.collect_arg_range_cursor(
                        aoff,
                        len,
                        reads_keys,
                        true,
                        true,
                        &mut acursor,
                        &mut chunk.keys,
                        &mut chunk.states,
                        &mut work.singleton_slots,
                    )?;
                    debug_assert_eq!(collected, len);
                    // SAFETY: `in_place` stays live for this call.
                    unsafe {
                        work.materialize_singletons(spec, arg_row, tier, &mut chunk.states)?;
                    }
                    chunk.reset_chunk();
                    // SAFETY: `in_place` and `work.singleton_states` stay live for this call.
                    unsafe {
                        chunk.write_own_addrs(
                            spec,
                            &self.plan,
                            arg_key_layout,
                            len,
                            true,
                            &self.column_dictionaries,
                        )?
                    }
                } else {
                    let (collected, _) = in_place.collect_arg_range_cursor(
                        aoff,
                        len,
                        reads_keys,
                        false,
                        false,
                        &mut acursor,
                        &mut chunk.keys,
                        &mut chunk.states,
                        &mut empty_slots,
                    )?;
                    debug_assert_eq!(collected, len);
                    chunk.reset_chunk();
                    // SAFETY: `in_place` stays live for this call.
                    unsafe {
                        chunk.write_own_addrs(
                            spec,
                            &self.plan,
                            arg_key_layout,
                            len,
                            true,
                            &self.column_dictionaries,
                        )?
                    }
                };
                let outcome = unsafe { self.push_outer_chunk(slot, cols, len, failure) }?;
                chunk.clear_chunk();
                if let Some(step) = outcome {
                    return Ok(step);
                }
                aoff += len;
            }
            Ok(ConsumeStep::Done)
        })();
        if let Some(c) = chunk_opt.as_mut() {
            c.reset_chunk();
        }
        if let Ok(mut worker) = self.workers[slot].lock() {
            if worker.chunk.is_none() {
                worker.chunk = chunk_opt;
            }
            if worker.arg_work.is_none() {
                worker.arg_work = work_opt;
            }
        }
        res
    }

    fn finish_step(&mut self) -> KernelResult<FinishProgress> {
        if self.is_parked {
            return Err(KernelError::invalid(
                "fused outer aggregate must be renewed before reuse",
            ));
        }
        if self.finish_stage == OuterFinishStage::FinishWorkers {
            for (idx, worker) in self.workers.iter_mut().enumerate() {
                let worker = worker
                    .get_mut()
                    .map_err(|_| KernelError::invalid("fused outer worker poisoned"))?;
                if idx == 0 {
                    if let Some(chunk) = worker.chunk.as_mut() {
                        chunk.reset_chunk();
                    }
                    worker.arg_work = None;
                } else {
                    worker.chunk = None;
                    worker.arg_work = None;
                }
                if let Some(driver) = worker.driver.as_mut() {
                    self.outer.finish(driver)?;
                }
            }
            self.finish_stage = OuterFinishStage::Rounds;
        }
        if self.finish_stage == OuterFinishStage::Rounds {
            match self.outer.next_round_step()? {
                RoundStep::NotDone => return Ok(FinishProgress::NotDone),
                RoundStep::Tasks(0) => {
                    self.finish_stage = OuterFinishStage::Done;
                }
                RoundStep::Tasks(tasks) => return Ok(FinishProgress::Tasks(tasks)),
                RoundStep::CellFailed => {
                    return Err(KernelError::invalid(
                        "unexpected cell error in unkeyed outer finish",
                    ));
                }
            }
        }
        Ok(FinishProgress::Done)
    }

    fn finish_part(&self, part: usize, worker_id: usize) -> KernelResult<()> {
        let slot = worker_id % self.workers.len();
        let mut worker = lock(&self.workers[slot])?;
        let driver = match worker.driver.as_mut() {
            Some(driver) => driver,
            None => worker.driver.insert(GroupDriver::new(
                Arc::clone(&self.outer_spec),
                self.workers.allocator(),
            )?),
        };
        self.outer.merge(driver, part)
    }

    fn read(&self, batch: &mut RowBatch) -> KernelResult<()> {
        if self.finish_stage != OuterFinishStage::Done {
            return Err(KernelError::invalid(
                "fused outer aggregate read before finalization finished",
            ));
        }
        let mut reader = lock(&self.reader)?;
        reader.begin(0);
        // SAFETY: `self.outer` is finalized and stays live while `batch` is read.
        // Aggregate finalization errors travel on per-column `ColumnDesc.errors`.
        let progress = unsafe { reader.next(&self.outer, batch) }?;
        debug_assert_ne!(progress, Progress::Failed);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::agg::create::Function;
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::expr::tests::layouts::utf16;
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::fixtures::{self, Relation};

    fn int_cell(v: i32) -> Option<Vec<u8>> {
        Some(v.to_le_bytes().to_vec())
    }
    use crate::kernel::group::spec::AggregateCall;
    use crate::kernel::held::TypedColumn;
    use crate::kernel::sort::driver::Limit;
    use crate::kernel::sort::keys::{flags as key_flags, KeyDesc};
    use rand::rngs::StdRng;
    use rand::SeedableRng;

    fn run_rounds(
        grouping: &Grouping,
        spec: &Arc<GroupSpec, QdbAllocator>,
        alloc: &QdbAllocator,
        workers: usize,
    ) {
        loop {
            match grouping.next_round_step().unwrap() {
                RoundStep::NotDone => {}
                RoundStep::Tasks(0) => break,
                RoundStep::Tasks(tasks) => {
                    std::thread::scope(|scope| {
                        let count = workers.max(1);
                        let per_worker = tasks.div_ceil(count);
                        for w in 0..count {
                            let lo = w * per_worker;
                            let hi = ((w + 1) * per_worker).min(tasks);
                            if lo >= hi {
                                continue;
                            }
                            let spec = Arc::clone(spec);
                            let alloc = alloc.clone();
                            scope.spawn(move || {
                                let mut driver = GroupDriver::new(spec, &alloc).unwrap();
                                for task in lo..hi {
                                    assert!(grouping.merge_worker(&mut driver, task, w).unwrap());
                                }
                            });
                        }
                    });
                }
                RoundStep::CellFailed => panic!("unexpected cell error in test"),
            }
        }
    }

    #[test]
    fn fused_topn_multi_partition_varchar_desc_nulls_offset_limit_zero_and_renew() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut rng = StdRng::seed_from_u64(0x5b2_0001);
        let inner_spec = Arc::try_new_in(
            GroupSpec::new(
                &[(0, SqlType::VARCHAR)],
                &[
                    AggregateCall {
                        function: Function::CountStar,
                        args: &[],
                        result: SqlType::LONG,
                        params: &[],
                        condition: None,
                        position: 0,
                    },
                    AggregateCall {
                        function: Function::Sum,
                        args: &[(1, SqlType::LONG)],
                        result: SqlType::LONG,
                        params: &[],
                        condition: None,
                        position: 0,
                    },
                ],
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        // Build 30_000 distinct VARCHAR keys across 4 drivers so hashing spills and merges many partitions.
        let n_groups = 30_000usize;
        let mut all_rows = Vec::with_capacity(n_groups * 2);
        for i in 0..n_groups {
            let key_cell = if i == 0 {
                None
            } else {
                Some(format!("long_varchar_group_key_{i:06}_payload_data").into_bytes())
            };
            all_rows.push(vec![key_cell.clone(), fixtures::long((i as i64) * 3)]);
            if i % 5 == 0 {
                all_rows.push(vec![key_cell, fixtures::long(10)]);
            }
        }
        let table = Relation::new(
            vec![SqlType::VARCHAR, SqlType::LONG],
            all_rows.clone(),
            1,
            &mut rng,
        );

        // Order by sum(v) DESC NULLS LAST, key ASC NULLS FIRST, LIMIT offset=2, count=5 (limit=7, skip_first=2).
        let sort_keys = [
            KeyDesc {
                column: 2,
                ty: SqlType::LONG.code(),
                flags: key_flags::DESC | key_flags::HAS_NULL_ORDER,
                symbol_count: 0,
            },
            KeyDesc {
                column: 0,
                ty: SqlType::VARCHAR.code(),
                flags: key_flags::HAS_NULL_ORDER | key_flags::NULLS_FIRST,
                symbol_count: 0,
            },
        ];
        let dicts = [0u64; 2];
        let out_cols = [
            TypedColumn { column: 0, ty: SqlType::VARCHAR.code() },
            TypedColumn { column: 1, ty: SqlType::LONG.code() },
            TypedColumn { column: 2, ty: SqlType::LONG.code() },
        ];
        let order_spec = order_by::Spec {
            keys: &sort_keys,
            dictionaries: &dicts,
            columns: &out_cols,
            locator: None,
            has_ids: false,
            tie_mask: 0,
            is_reversed: false,
            limit: Limit { rows: 7, is_first: true, is_presorted: false },
            skip_first: 2,
            skip_last: 0,
            drivers: 4,
            expected_rows: 0,
        };

        let mut grouping = unsafe {
            Grouping::new_topn(
                Arc::clone(&inner_spec),
                &order_spec,
                &[0, 0, 0],
                4,
                0,
                0,
                &alloc,
            )
        }
        .unwrap();
        let mut drivers: Vec<GroupDriver> = (0..4)
            .map(|_| GroupDriver::new(Arc::clone(&inner_spec), &alloc).unwrap())
            .collect();

        // Feed in 4 driver chunks.
        let chunk_sz = all_rows.len().div_ceil(4);
        for (d, driver) in drivers.iter_mut().enumerate() {
            let lo = d * chunk_sz;
            let hi = ((d + 1) * chunk_sz).min(all_rows.len());
            if lo >= hi {
                continue;
            }
            let batch = table.batch(&all_rows[lo..hi], &mut rng);
            let input = GroupInput {
                columns: &batch.descs,
                rows: hi - lo,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { driver.push(&grouping, &input) }.unwrap();
            batch.end();
        }
        for driver in drivers.iter_mut() {
            grouping.finish(driver).unwrap();
        }
        run_rounds(&grouping, &inner_spec, &alloc, 4);

        // Zero partitions retained!
        assert_eq!(grouping.parts().unwrap(), 0);
        assert_eq!(grouping.count().unwrap(), n_groups);
        assert_eq!(grouping.topn_rows().unwrap(), 5);

        let mut out = RowBatch::new(&alloc);
        grouping.topn_read(0, 5, &mut out).unwrap();
        assert_eq!(out.rows(), 5);
        let decoded = fixtures::read(out.columns(), out.rows());
        // Sorted DESC: 29999(89997), 29995(89995), 29998(89994), 29997(89991), 29996(89988), 29994(89982), 29990(89980).
        // Skipping first 2 gives: [29998(89994), 29997(89991), 29996(89988), 29994(89982), 29990(89980)].
        let expected = vec![
            vec![
                Some(b"long_varchar_group_key_029998_payload_data".to_vec()),
                fixtures::long(1),
                fixtures::long(89994),
            ],
            vec![
                Some(b"long_varchar_group_key_029997_payload_data".to_vec()),
                fixtures::long(1),
                fixtures::long(89991),
            ],
            vec![
                Some(b"long_varchar_group_key_029996_payload_data".to_vec()),
                fixtures::long(1),
                fixtures::long(89988),
            ],
            vec![
                Some(b"long_varchar_group_key_029994_payload_data".to_vec()),
                fixtures::long(1),
                fixtures::long(89982),
            ],
            vec![
                Some(b"long_varchar_group_key_029990_payload_data".to_vec()),
                fixtures::long(2),
                fixtures::long(89980),
            ],
        ];
        assert_eq!(decoded, expected);
        drop(out);

        // Test renew with LIMIT 0 + empty input.
        let zero_spec = order_by::Spec {
            limit: Limit { rows: 0, is_first: true, is_presorted: false },
            skip_first: 0,
            ..order_spec
        };
        let mut excess = Excess::new(0);
        unsafe { grouping.renew_topn(4, &mut excess, &zero_spec, &[0, 0, 0]) }.unwrap();
        for driver in drivers.iter_mut() {
            driver.renew(&mut grouping, &mut excess);
            grouping.finish(driver).unwrap();
        }
        run_rounds(&grouping, &inner_spec, &alloc, 4);
        assert_eq!(grouping.topn_rows().unwrap(), 0);

        drop(drivers);
        drop(grouping);
        drop(inner_spec);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn fused_outer_agg_empty_and_multi_partition_and_renew() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let inner_spec = Arc::try_new_in(
            GroupSpec::new(
                &[(0, SqlType::LONG)],
                &[
                    AggregateCall {
                        function: Function::CountStar,
                        args: &[],
                        result: SqlType::LONG,
                        params: &[],
                        condition: None,
                        position: 0,
                    },
                    AggregateCall {
                        function: Function::Sum,
                        args: &[(1, SqlType::LONG)],
                        result: SqlType::LONG,
                        params: &[],
                        condition: None,
                        position: 0,
                    },
                ],
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();
        // Outer agg over inner outputs [0: k, 1: cnt, 2: sum_v]: count(*), sum(cnt), min(sum_v), max(sum_v)
        let outer_spec = Arc::try_new_in(
            GroupSpec::new(
                &[],
                &[
                    AggregateCall {
                        function: Function::CountStar,
                        args: &[],
                        result: SqlType::LONG,
                        params: &[],
                        condition: None,
                        position: 0,
                    },
                    AggregateCall {
                        function: Function::Sum,
                        args: &[(1, SqlType::LONG)],
                        result: SqlType::LONG,
                        params: &[],
                        condition: None,
                        position: 0,
                    },
                    AggregateCall {
                        function: Function::Min,
                        args: &[(2, SqlType::LONG)],
                        result: SqlType::LONG,
                        params: &[],
                        condition: None,
                        position: 0,
                    },
                    AggregateCall {
                        function: Function::Max,
                        args: &[(2, SqlType::LONG)],
                        result: SqlType::LONG,
                        params: &[],
                        condition: None,
                        position: 0,
                    },
                ],
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        let mut grouping = unsafe {
            Grouping::new_outer_agg(
                Arc::clone(&inner_spec),
                Arc::clone(&outer_spec),
                &[],
                &[0, 0, 0],
                4,
                0,
                0,
                &alloc,
            )
        }
        .unwrap();
        let mut drivers: Vec<GroupDriver> = (0..4)
            .map(|_| GroupDriver::new(Arc::clone(&inner_spec), &alloc).unwrap())
            .collect();

        // 1) Empty input -> 1 row: count(*) = 0, sum/min/max = LONG_NULL.
        for driver in drivers.iter_mut() {
            grouping.finish(driver).unwrap();
        }
        run_rounds(&grouping, &inner_spec, &alloc, 4);
        let mut out = RowBatch::new(&alloc);
        grouping.outer_read(&mut out).unwrap();
        assert_eq!(out.rows(), 1);
        let c0 = unsafe { *(out.columns()[0].data as *const i64) };
        let c1 = unsafe { *(out.columns()[1].data as *const i64) };
        let c2 = unsafe { *(out.columns()[2].data as *const i64) };
        let c3 = unsafe { *(out.columns()[3].data as *const i64) };
        assert_eq!(c0, 0);
        assert_eq!(c1, i64::MIN);
        assert_eq!(c2, i64::MIN);
        assert_eq!(c3, i64::MIN);

        // 2) Renew and push 25_000 distinct keys across 4 drivers (spills & merges partitions).
        let mut excess = Excess::new(0);
        unsafe { grouping.renew_outer_agg(4, &mut excess, &[0, 0, 0]) }.unwrap();
        for driver in drivers.iter_mut() {
            driver.renew(&mut grouping, &mut excess);
        }
        let n = 25_000i64;
        let keys: Vec<i64> = (1..=n).chain(1..=n).collect();
        let vals: Vec<i64> = (1..=n).chain(1..=n).collect();
        let chunk = keys.len().div_ceil(4);
        for (d, driver) in drivers.iter_mut().enumerate() {
            let lo = d * chunk;
            let hi = ((d + 1) * chunk).min(keys.len());
            let cols = [
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::LONG.code(),
                    data: keys[lo..hi].as_ptr() as u64,
                    data_size: ((hi - lo) * 8) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::LONG.code(),
                    data: vals[lo..hi].as_ptr() as u64,
                    data_size: ((hi - lo) * 8) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
            ];
            let input = GroupInput {
                columns: &cols,
                rows: hi - lo,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { driver.push(&grouping, &input) }.unwrap();
            grouping.finish(driver).unwrap();
        }
        run_rounds(&grouping, &inner_spec, &alloc, 4);
        assert_eq!(grouping.parts().unwrap(), 0);
        grouping.outer_read(&mut out).unwrap();
        assert_eq!(out.rows(), 1);
        let c0 = unsafe { *(out.columns()[0].data as *const i64) };
        let c1 = unsafe { *(out.columns()[1].data as *const i64) };
        let c2 = unsafe { *(out.columns()[2].data as *const i64) };
        let c3 = unsafe { *(out.columns()[3].data as *const i64) };
        assert_eq!(c0, n);
        assert_eq!(c1, 2 * n);
        assert_eq!(c2, 2);
        assert_eq!(c3, 2 * n);

        drop(out);
        drop(drivers);
        drop(grouping);
        drop(inner_spec);
        drop(outer_spec);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn fused_topn_and_outer_agg_propagate_decimal256_overflow_cell_error() {
        use crate::kernel::expr::errors::ErrorKind;
        use crate::kernel::expr::tests::decimal::Paper;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let dec256 = SqlType::decimal(76, 0);
        let err_pos = 42i32;
        let inner_spec = Arc::try_new_in(
            GroupSpec::new(
                &[(0, SqlType::LONG)],
                &[AggregateCall {
                    function: Function::Sum,
                    args: &[(1, dec256)],
                    result: dec256,
                    params: &[err_pos as i64],
                    condition: None,
                    position: err_pos,
                }],
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        // Two rows with the same key and maximum DECIMAL(76, 0) value overflow sum(d) on finish.
        let keys = [1i64, 1i64];
        let largest = Paper::power(76).minus(&Paper::of(1)).words();
        let vals: [[u64; 4]; 2] = [largest, largest];
        let cols = [
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: keys.as_ptr() as u64,
                data_size: 16,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: dec256.code(),
                data: vals.as_ptr() as u64,
                data_size: 64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
        ];
        let input = GroupInput {
            columns: &cols,
            rows: 2,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        let decode_msg = |err: CellError| -> String {
            let bytes = unsafe {
                std::slice::from_raw_parts(err.data as *const u8, err.data_size as usize)
            };
            let units: Vec<u16> = bytes
                .as_chunks::<2>()
                .0
                .iter()
                .map(|&c| u16::from_le_bytes(c))
                .collect();
            String::from_utf16(&units).unwrap()
        };

        // 1) Fused Top-N sorting on overflowing inner sum(d) must report RoundStep::CellFailed
        //    with the exact CellError position and message instead of KernelError::invalid.
        let sort_keys = [KeyDesc {
            column: 1,
            ty: dec256.code(),
            flags: key_flags::DESC,
            symbol_count: 0,
        }];
        let dicts = [0u64];
        let out_cols = [
            TypedColumn { column: 0, ty: SqlType::LONG.code() },
            TypedColumn { column: 1, ty: dec256.code() },
        ];
        let order_spec = order_by::Spec {
            keys: &sort_keys,
            dictionaries: &dicts,
            columns: &out_cols,
            locator: None,
            has_ids: false,
            tie_mask: 0,
            is_reversed: false,
            limit: Limit { rows: 5, is_first: true, is_presorted: false },
            skip_first: 0,
            skip_last: 0,
            drivers: 1,
            expected_rows: 0,
        };
        let mut topn = unsafe {
            Grouping::new_topn(
                Arc::clone(&inner_spec),
                &order_spec,
                &[0, 0],
                1,
                0,
                0,
                &alloc,
            )
        }
        .unwrap();
        let mut driver = GroupDriver::new(Arc::clone(&inner_spec), &alloc).unwrap();
        unsafe { driver.push(&topn, &input) }.unwrap();
        topn.finish(&mut driver).unwrap();
        assert_eq!(topn.next_round_step().unwrap(), RoundStep::CellFailed);
        let err_ptr = topn.fused_failure().unwrap().expect("expected CellError");
        let err = unsafe { *err_ptr };
        assert_eq!(err.kind, ErrorKind::Message as u16);
        assert_eq!(err.position, err_pos);
        assert_eq!(
            decode_msg(err),
            "sum aggregation failed: an overflow occurred"
        );

        // Renew after CellError abort must keep FusedTopN intact and succeed on clean input.
        let mut excess = Excess::new(0);
        unsafe { topn.renew_topn(1, &mut excess, &order_spec, &[0, 0]) }.unwrap();
        driver.renew(&mut topn, &mut excess);
        topn.finish(&mut driver).unwrap();
        run_rounds(&topn, &inner_spec, &alloc, 1);
        assert_eq!(topn.topn_rows().unwrap(), 0);
        drop(topn);

        // 2) Fused OuterAgg reading overflowing inner sum(d) must report RoundStep::CellFailed
        //    with the exact CellError position and message instead of KernelError::invalid.
        let outer_spec = Arc::try_new_in(
            GroupSpec::new(
                &[],
                &[AggregateCall {
                    function: Function::Sum,
                    args: &[(1, dec256)],
                    result: dec256,
                    params: &[],
                    condition: None,
                    position: 99,
                }],
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let mut outer = unsafe {
            Grouping::new_outer_agg(
                Arc::clone(&inner_spec),
                Arc::clone(&outer_spec),
                &[],
                &[0, 0],
                1,
                0,
                0,
                &alloc,
            )
        }
        .unwrap();
        driver.renew(&mut outer, &mut excess);
        unsafe { driver.push(&outer, &input) }.unwrap();
        outer.finish(&mut driver).unwrap();
        assert_eq!(outer.next_round_step().unwrap(), RoundStep::CellFailed);
        let err_ptr = outer.fused_failure().unwrap().expect("expected CellError");
        let err = unsafe { *err_ptr };
        assert_eq!(err.kind, ErrorKind::Message as u16);
        assert_eq!(err.position, err_pos);
        assert_eq!(
            decode_msg(err),
            "sum aggregation failed: an overflow occurred"
        );

        // Renew after CellError abort must keep FusedOuterAgg intact and succeed on clean input.
        unsafe { outer.renew_outer_agg(1, &mut excess, &[0, 0]) }.unwrap();
        driver.renew(&mut outer, &mut excess);
        outer.finish(&mut driver).unwrap();
        run_rounds(&outer, &inner_spec, &alloc, 1);
        let mut out = RowBatch::new(&alloc);
        outer.outer_read(&mut out).unwrap();
        assert_eq!(out.rows(), 1);

        drop((out, driver, outer, outer_spec, inner_spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn fused_topn_two_stage_prunes_costly_mode_and_yields_bounded_steps() {
        use crate::kernel::group::hash::MergeTaskStep;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut rng = StdRng::seed_from_u64(0x53_0001);

        // Inner GROUP BY: key `k` (INT), aggregates `mode(mv)` (costly), `count()` (cheap).
        let inner_spec = Arc::try_new_in(
            GroupSpec::new(
                &[(0, SqlType::INT)],
                &[
                    AggregateCall {
                        function: Function::Mode,
                        args: &[(1, SqlType::LONG)],
                        result: SqlType::LONG,
                        params: &[0.5f64.to_bits() as i64, 0],
                        condition: None,
                        position: 10,
                    },
                    AggregateCall {
                        function: Function::CountStar,
                        args: &[],
                        result: SqlType::LONG,
                        params: &[],
                        condition: None,
                        position: 20,
                    },
                ],
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        // 1) Two-stage pruning correctness with offset and negative LIMIT over 2,000 groups:
        //    group k gets (k % 11) + 2 rows; value `k * 100 + 7` appears twice so it is the
        //    unique mode of group k, while remaining values are distinct.
        let n_groups = 2_000usize;
        let mut rows_data = Vec::new();
        for k in 0..n_groups as i32 {
            let winner = (k as i64) * 100 + 7;
            rows_data.push(vec![int_cell(k), fixtures::long(winner)]);
            rows_data.push(vec![int_cell(k), fixtures::long(winner)]);
            let extra = (k as usize) % 11;
            for j in 0..extra {
                rows_data.push(vec![
                    int_cell(k),
                    fixtures::long(10_000_000 + (k as i64) * 100 + j as i64),
                ]);
            }
        }
        let rel = Relation::new(
            vec![SqlType::INT, SqlType::LONG],
            rows_data.clone(),
            1,
            &mut rng,
        );

        // ORDER BY count() DESC, k ASC LIMIT 3, 7 (limit=10, skip_first=3) -> mode() is NOT a sort key!
        let sort_keys = [
            KeyDesc {
                column: 2,
                ty: SqlType::LONG.code(),
                flags: key_flags::DESC | key_flags::HAS_NULL_ORDER,
                symbol_count: 0,
            },
            KeyDesc {
                column: 0,
                ty: SqlType::INT.code(),
                flags: key_flags::HAS_NULL_ORDER,
                symbol_count: 0,
            },
        ];
        let dicts = [0u64; 2];
        let out_cols = [
            TypedColumn { column: 0, ty: SqlType::INT.code() },
            TypedColumn { column: 1, ty: SqlType::LONG.code() },
            TypedColumn { column: 2, ty: SqlType::LONG.code() },
        ];
        let order_spec = order_by::Spec {
            keys: &sort_keys,
            dictionaries: &dicts,
            columns: &out_cols,
            locator: None,
            has_ids: false,
            tie_mask: 0,
            is_reversed: false,
            limit: Limit { rows: 10, is_first: true, is_presorted: false },
            skip_first: 3,
            skip_last: 0,
            drivers: 4,
            expected_rows: 0,
        };
        let mut grouping = unsafe {
            Grouping::new_topn(
                Arc::clone(&inner_spec),
                &order_spec,
                &[0, 0, 0],
                4,
                0,
                0,
                &alloc,
            )
        }
        .unwrap();
        let mut drivers: Vec<GroupDriver> = (0..4)
            .map(|_| GroupDriver::new(Arc::clone(&inner_spec), &alloc).unwrap())
            .collect();
        let chunk_sz = rows_data.len().div_ceil(4);
        for (d, driver) in drivers.iter_mut().enumerate() {
            let lo = d * chunk_sz;
            let hi = ((d + 1) * chunk_sz).min(rows_data.len());
            if lo < hi {
                let batch = rel.batch(&rows_data[lo..hi], &mut rng);
                let input = GroupInput {
                    columns: &batch.descs,
                    rows: hi - lo,
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                unsafe { driver.push(&grouping, &input) }.unwrap();
                batch.end();
            }
            grouping.finish(driver).unwrap();
        }
        run_rounds(&grouping, &inner_spec, &alloc, 4);
        assert_eq!(grouping.topn_rows().unwrap(), 7);
        let mut out = RowBatch::new(&alloc);
        grouping.topn_read(0, 7, &mut out).unwrap();
        let decoded = fixtures::read(out.columns(), out.rows());
        // Highest count is 12 (for k % 11 == 10: k = 10, 21, 32, 43, 54, 65, 76, 87, 98, 109...).
        // Skipping first 3 gives k = 43, 54, 65, 76, 87, 98, 109.
        for (idx, row) in decoded.iter().enumerate() {
            let k = 43i32 + (idx as i32) * 11;
            assert_eq!(row[0], int_cell(k));
            assert_eq!(row[1], fixtures::long((k as i64) * 100 + 7));
            assert_eq!(row[2], fixtures::long(12));
        }

        // Test negative LIMIT (-5, is_first = false) via renew_topn on the same grouping.
        let neg_spec = order_by::Spec {
            limit: Limit { rows: 5, is_first: false, is_presorted: false },
            skip_first: 0,
            skip_last: 0,
            ..order_spec
        };
        let mut excess = Excess::new(0);
        unsafe { grouping.renew_topn(4, &mut excess, &neg_spec, &[0, 0, 0]) }.unwrap();
        for (d, driver) in drivers.iter_mut().enumerate() {
            driver.renew(&mut grouping, &mut excess);
            let lo = d * chunk_sz;
            let hi = ((d + 1) * chunk_sz).min(rows_data.len());
            if lo < hi {
                let batch = rel.batch(&rows_data[lo..hi], &mut rng);
                let input = GroupInput {
                    columns: &batch.descs,
                    rows: hi - lo,
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                unsafe { driver.push(&grouping, &input) }.unwrap();
                batch.end();
            }
            grouping.finish(driver).unwrap();
        }
        run_rounds(&grouping, &inner_spec, &alloc, 4);
        assert_eq!(grouping.topn_rows().unwrap(), 5);
        grouping.topn_read(0, 5, &mut out).unwrap();
        let neg_decoded = fixtures::read(out.columns(), out.rows());
        // Smallest count is 2 (k % 11 == 0), largest k values: 1947, 1958, 1969, 1980, 1991.
        for (idx, row) in neg_decoded.iter().enumerate() {
            let k = 1947i32 + (idx as i32) * 11;
            assert_eq!(row[0], int_cell(k));
            assert_eq!(row[1], fixtures::long((k as i64) * 100 + 7));
            assert_eq!(row[2], fixtures::long(2));
        }
        drop((out, drivers, grouping));

        // 2) F5 bounded cooperative step test: heavy mode() in 3 groups across 2 drivers
        //    must yield NotDone repeatedly during merge_worker_step AND drop cleanly mid-step.
        let per_group = 25_000usize;
        let total_rows = per_group * 3;
        let mut ks = Vec::with_capacity(total_rows);
        let mut vs = Vec::with_capacity(total_rows);
        for i in 0..total_rows {
            let g = (i % 3) as i32;
            ks.push(g);
            // Winner value 42 repeats 5 times in each group; all others are unique.
            vs.push(if i < 15 { 42i64 } else { 1_000 + i as i64 });
        }
        let key_sort = [KeyDesc {
            column: 0,
            ty: SqlType::INT.code(),
            flags: key_flags::HAS_NULL_ORDER,
            symbol_count: 0,
        }];
        let key_dicts = [0u64; 1];
        let heavy_spec = order_by::Spec {
            keys: &key_sort,
            dictionaries: &key_dicts,
            columns: &out_cols,
            locator: None,
            has_ids: false,
            tie_mask: 0,
            is_reversed: false,
            limit: Limit { rows: 2, is_first: true, is_presorted: false },
            skip_first: 0,
            skip_last: 0,
            drivers: 2,
            expected_rows: 0,
        };

        for abort_early in [false, true] {
            let grouping = unsafe {
                Grouping::new_topn(
                    Arc::clone(&inner_spec),
                    &heavy_spec,
                    &[0, 0, 0],
                    2,
                    0,
                    0,
                    &alloc,
                )
            }
            .unwrap();
            let mut d0 = GroupDriver::new(Arc::clone(&inner_spec), &alloc).unwrap();
            let mut d1 = GroupDriver::new(Arc::clone(&inner_spec), &alloc).unwrap();
            let half = total_rows / 2;
            for (driver, range) in [(&mut d0, 0..half), (&mut d1, half..total_rows)] {
                let len = range.len();
                let cols = [
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::INT.code(),
                        data: ks[range.start..].as_ptr() as u64,
                        data_size: (len * 4) as u64,
                        identity_step: 1,
                        ..EMPTY_COLUMN_DESC
                    },
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::LONG.code(),
                        data: vs[range.start..].as_ptr() as u64,
                        data_size: (len * 8) as u64,
                        identity_step: 1,
                        ..EMPTY_COLUMN_DESC
                    },
                ];
                let input = GroupInput {
                    columns: &cols,
                    rows: len,
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                unsafe { driver.push(&grouping, &input) }.unwrap();
                grouping.finish(driver).unwrap();
            }

            let mut round_not_done = 0usize;
            let mut task_not_done = 0usize;
            let mut aborted = false;
            loop {
                match grouping.next_round_step().unwrap() {
                    RoundStep::NotDone => {
                        round_not_done += 1;
                        if abort_early {
                            break;
                        }
                    }
                    RoundStep::Tasks(0) => break,
                    RoundStep::Tasks(tasks) => {
                        for task in 0..tasks {
                            loop {
                                match grouping.merge_worker_step(&mut d0, task, 0).unwrap() {
                                    MergeTaskStep::NotDone => {
                                        task_not_done += 1;
                                        if abort_early {
                                            aborted = true;
                                            break;
                                        }
                                    }
                                    MergeTaskStep::Done => break,
                                    MergeTaskStep::CellFailed => {
                                        panic!("unexpected cell error in heavy mode test")
                                    }
                                }
                            }
                            if aborted {
                                break;
                            }
                        }
                        if aborted {
                            break;
                        }
                    }
                    RoundStep::CellFailed => panic!("unexpected cell error"),
                }
            }
            assert!(
                round_not_done + task_not_done > 0,
                "expected bounded NotDone yields during heavy mode() merge/finish"
            );
            if !abort_early {
                assert_eq!(grouping.topn_rows().unwrap(), 2);
                let mut out = RowBatch::new(&alloc);
                grouping.topn_read(0, 2, &mut out).unwrap();
                let res = fixtures::read(out.columns(), out.rows());
                assert_eq!(
                    res,
                    vec![
                        vec![
                            int_cell(0),
                            fixtures::long(42),
                            fixtures::long(per_group as i64)
                        ],
                        vec![
                            int_cell(1),
                            fixtures::long(42),
                            fixtures::long(per_group as i64)
                        ],
                    ]
                );
            }
        }

        drop(inner_spec);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    /// Finding #3 & S3: Two-stage `FusedTopN` with a `SYMBOL` sort key must sort by symbol text
    /// (both ranked small-dictionary and unranked large-dictionary fallback paths) even when the
    /// dictionary is passed solely via `order_spec.dictionaries` with zero `column_dictionaries`,
    /// including NULL symbols and pruned costly `mode()`.
    #[test]
    fn fused_topn_two_stage_symbol_sort_key_uses_order_spec_dictionary_and_handles_nulls() {
        use crate::kernel::expr::symbols::SymbolsDesc;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let inner_spec = Arc::try_new_in(
            GroupSpec::new(
                &[(0, SqlType::SYMBOL)],
                &[
                    AggregateCall {
                        function: Function::Mode,
                        args: &[(1, SqlType::LONG)],
                        result: SqlType::LONG,
                        params: &[0.5f64.to_bits() as i64, 0],
                        condition: None,
                        position: 10,
                    },
                    AggregateCall {
                        function: Function::CountStar,
                        args: &[],
                        result: SqlType::LONG,
                        params: &[],
                        condition: None,
                        position: 20,
                    },
                ],
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        // Test both small dictionary (pre-ranked `IS_RANKED`) and large dictionary (unranked
        // text fallback via `ColumnDesc.symbols` when `dict_len * 4 > groups`).
        for (dict_len, present_syms) in [(40usize, 40usize), (600usize, 40usize)] {
            // Assign symbol text in REVERSE order of symbol id so sorting by raw integer key
            // produces the exact opposite order from lexicographic text order!
            let texts: Vec<Vec<u8>> = (0..dict_len)
                .map(|id| utf16(&format!("sym_{:04}", dict_len - 1 - id)))
                .collect();
            let dict = fixtures::Dictionary::new(texts, 100 + dict_len as i64);
            let dict_addr = (&*dict.desc as *const SymbolsDesc) as u64;

            let mut syms = Vec::new();
            let mut vals = Vec::new();
            // Include NULL symbol (`i32::MIN`) with mode 999.
            for _ in 0..3 {
                syms.push(i32::MIN);
                vals.push(999i64);
            }
            for id in 0..present_syms as i32 {
                let winner = (id as i64) * 10 + 3;
                syms.push(id);
                vals.push(winner);
                syms.push(id);
                vals.push(winner);
                syms.push(id);
                vals.push(1_000_000 + id as i64);
            }

            let out_cols = [
                TypedColumn { column: 0, ty: SqlType::SYMBOL.code() },
                TypedColumn { column: 1, ty: SqlType::LONG.code() },
                TypedColumn { column: 2, ty: SqlType::LONG.code() },
            ];
            for is_desc in [false, true] {
                let sort_keys = [KeyDesc {
                    column: 0,
                    ty: SqlType::SYMBOL.code(),
                    flags: key_flags::HAS_NULL_ORDER
                        | if is_desc {
                            key_flags::DESC
                        } else {
                            key_flags::NULLS_FIRST
                        },
                    symbol_count: 0,
                }];
                let key_dicts = [dict_addr];
                let order_spec = order_by::Spec {
                    keys: &sort_keys,
                    dictionaries: &key_dicts,
                    columns: &out_cols,
                    locator: None,
                    has_ids: false,
                    tie_mask: 0,
                    is_reversed: false,
                    limit: Limit { rows: 5, is_first: true, is_presorted: false },
                    skip_first: 0,
                    skip_last: 0,
                    drivers: 2,
                    expected_rows: 0,
                };
                // Intentionally pass all-zero `column_dictionaries` so two-stage pruning MUST
                // obtain the symbol dictionary from `order_spec.dictionaries`!
                let grouping = unsafe {
                    Grouping::new_topn(
                        Arc::clone(&inner_spec),
                        &order_spec,
                        &[0, 0, 0],
                        2,
                        0,
                        0,
                        &alloc,
                    )
                }
                .unwrap();
                let mut d0 = GroupDriver::new(Arc::clone(&inner_spec), &alloc).unwrap();
                let mut d1 = GroupDriver::new(Arc::clone(&inner_spec), &alloc).unwrap();
                let half = syms.len() / 2;
                for (driver, range) in [(&mut d0, 0..half), (&mut d1, half..syms.len())] {
                    let len = range.len();
                    let cols = [
                        ColumnDesc {
                            layout: layout::FIXED,
                            ty: SqlType::SYMBOL.code(),
                            data: syms[range.start..].as_ptr() as u64,
                            data_size: (len * 4) as u64,
                            identity_step: 1,
                            symbols: dict_addr,
                            ..EMPTY_COLUMN_DESC
                        },
                        ColumnDesc {
                            layout: layout::FIXED,
                            ty: SqlType::LONG.code(),
                            data: vals[range.start..].as_ptr() as u64,
                            data_size: (len * 8) as u64,
                            identity_step: 1,
                            ..EMPTY_COLUMN_DESC
                        },
                    ];
                    let input = GroupInput {
                        columns: &cols,
                        rows: len,
                        tokens: Tokens::From(0),
                        lasting: &[],
                    };
                    unsafe { driver.push(&grouping, &input) }.unwrap();
                    grouping.finish(driver).unwrap();
                }
                run_rounds(&grouping, &inner_spec, &alloc, 2);
                assert_eq!(grouping.topn_rows().unwrap(), 5);
                let mut out = RowBatch::new(&alloc);
                grouping.topn_read(0, 5, &mut out).unwrap();
                let res_ids = unsafe {
                    std::slice::from_raw_parts(out.columns()[0].data as *const i32, out.rows())
                };
                let res_modes = unsafe {
                    std::slice::from_raw_parts(out.columns()[1].data as *const i64, out.rows())
                };
                let res_cnts = unsafe {
                    std::slice::from_raw_parts(out.columns()[2].data as *const i64, out.rows())
                };
                if !is_desc {
                    // ASC NULLS FIRST: NULL first, then smallest text = highest present symbol id!
                    assert_eq!(res_ids[0], i32::MIN);
                    assert_eq!(res_modes[0], 999);
                    assert_eq!(res_cnts[0], 3);
                    for i in 0..4 {
                        let expected_id = (present_syms - 1 - i) as i32;
                        assert_eq!(
                            res_ids[i + 1],
                            expected_id,
                            "dict_len={dict_len} ASC row {i}"
                        );
                        assert_eq!(res_modes[i + 1], (expected_id as i64) * 10 + 3);
                        assert_eq!(res_cnts[i + 1], 3);
                    }
                } else {
                    // DESC NULLS LAST: largest text = lowest symbol id (0, 1, 2, 3, 4)!
                    for i in 0..5 {
                        let expected_id = i as i32;
                        assert_eq!(res_ids[i], expected_id, "dict_len={dict_len} DESC row {i}");
                        assert_eq!(res_modes[i], (expected_id as i64) * 10 + 3);
                        assert_eq!(res_cnts[i], 3);
                    }
                }
            }
        }
        drop(inner_spec);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    /// S3: Two-stage `FusedTopN` with inline + heap `VARCHAR`/`STRING` keys, `NULL`s, `ORDER BY`
    /// on aggregate vs key, and `CellError` checks proving pruned groups do not finalize their
    /// non-sort aggregates while surviving payload and sort-key `CellError`s still propagate.
    #[test]
    fn fused_topn_two_stage_varchar_string_order_modes_and_pruned_cell_error() {
        use crate::kernel::expr::errors::ErrorKind;
        use crate::kernel::expr::tests::decimal::Paper;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut rng = StdRng::seed_from_u64(0x53_0002);

        // 1) Inline (<=9B) + heap (>40B) VARCHAR and STRING keys + NULLs, ORDER BY agg vs key.
        for key_ty in [SqlType::VARCHAR, SqlType::STRING] {
            let spec = Arc::try_new_in(
                GroupSpec::new(
                    &[(0, key_ty)],
                    &[
                        AggregateCall {
                            function: Function::Mode,
                            args: &[(1, SqlType::LONG)],
                            result: SqlType::LONG,
                            params: &[0.5f64.to_bits() as i64, 0],
                            condition: None,
                            position: 10,
                        },
                        AggregateCall {
                            function: Function::CountStar,
                            args: &[],
                            result: SqlType::LONG,
                            params: &[],
                            condition: None,
                            position: 20,
                        },
                    ],
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let make_key = |idx: usize| -> Option<Vec<u8>> {
                if idx == 0 {
                    return None;
                }
                let s = if idx.is_multiple_of(2) {
                    format!("s{idx:03}")
                } else {
                    format!("heap_key_prefix_for_two_stage_topn_{idx:04}_tail_payload")
                };
                Some(if key_ty == SqlType::VARCHAR {
                    s.into_bytes()
                } else {
                    utf16(&s)
                })
            };
            let mut rows_data = Vec::new();
            for g in 0..40usize {
                let cell = make_key(g);
                let repeats = if g == 0 { 10 } else { (g % 7) + 2 };
                let winner = (g as i64) * 100 + 5;
                rows_data.push(vec![cell.clone(), fixtures::long(winner)]);
                rows_data.push(vec![cell.clone(), fixtures::long(winner)]);
                for extra in 2..repeats {
                    rows_data.push(vec![cell.clone(), fixtures::long(500_000 + extra as i64)]);
                }
            }
            let rel = Relation::new(vec![key_ty, SqlType::LONG], rows_data.clone(), 1, &mut rng);
            let out_cols = [
                TypedColumn { column: 0, ty: key_ty.code() },
                TypedColumn { column: 1, ty: SqlType::LONG.code() },
                TypedColumn { column: 2, ty: SqlType::LONG.code() },
            ];
            for order_by_agg in [false, true] {
                let sort_keys = if order_by_agg {
                    vec![
                        KeyDesc {
                            column: 2,
                            ty: SqlType::LONG.code(),
                            flags: key_flags::DESC | key_flags::HAS_NULL_ORDER,
                            symbol_count: 0,
                        },
                        KeyDesc {
                            column: 0,
                            ty: key_ty.code(),
                            flags: key_flags::HAS_NULL_ORDER | key_flags::NULLS_FIRST,
                            symbol_count: 0,
                        },
                    ]
                } else {
                    vec![KeyDesc {
                        column: 0,
                        ty: key_ty.code(),
                        flags: key_flags::HAS_NULL_ORDER | key_flags::NULLS_FIRST,
                        symbol_count: 0,
                    }]
                };
                let dicts = vec![0u64; sort_keys.len()];
                let order_spec = order_by::Spec {
                    keys: &sort_keys,
                    dictionaries: &dicts,
                    columns: &out_cols,
                    locator: None,
                    has_ids: false,
                    tie_mask: 0,
                    is_reversed: false,
                    limit: Limit { rows: 4, is_first: true, is_presorted: false },
                    skip_first: 0,
                    skip_last: 0,
                    drivers: 2,
                    expected_rows: 0,
                };
                let grouping = unsafe {
                    Grouping::new_topn(Arc::clone(&spec), &order_spec, &[0, 0, 0], 2, 0, 0, &alloc)
                }
                .unwrap();
                let mut d0 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
                let mut d1 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
                let half = rows_data.len() / 2;
                for (driver, slice) in
                    [(&mut d0, &rows_data[..half]), (&mut d1, &rows_data[half..])]
                {
                    let batch = rel.batch(slice, &mut rng);
                    let input = GroupInput {
                        columns: &batch.descs,
                        rows: slice.len(),
                        tokens: Tokens::From(0),
                        lasting: &[],
                    };
                    unsafe { driver.push(&grouping, &input) }.unwrap();
                    batch.end();
                    grouping.finish(driver).unwrap();
                }
                run_rounds(&grouping, &spec, &alloc, 2);
                assert_eq!(grouping.topn_rows().unwrap(), 4);
                let mut out = RowBatch::new(&alloc);
                grouping.topn_read(0, 4, &mut out).unwrap();
                let decoded = fixtures::read(out.columns(), out.rows());
                // NULL group (g=0) has count=10 (highest) AND is NULLS FIRST in both orderings!
                assert_eq!(decoded[0][0], None);
                assert_eq!(decoded[0][1], fixtures::long(5));
                assert_eq!(decoded[0][2], fixtures::long(10));
                if !order_by_agg {
                    // Lexicographically after NULL come heap_key_..._0001, 0003, 0005.
                    assert_eq!(decoded[1][0], make_key(1));
                    assert_eq!(decoded[1][1], fixtures::long(105));
                    assert_eq!(decoded[2][0], make_key(3));
                    assert_eq!(decoded[2][1], fixtures::long(305));
                    assert_eq!(decoded[3][0], make_key(5));
                    assert_eq!(decoded[3][1], fixtures::long(505));
                } else {
                    // Next highest count is 8 (g % 7 == 6: g = 6, 13, 20, 27, 34);
                    // lexicographically heap keys ("heap_...") precede inline ("s..."), so 13, 27, 20 or 6:
                    // g=13 -> "heap_...0013", g=27 -> "heap_...0027", g=6 -> "s006".
                    assert_eq!(decoded[1][0], make_key(13));
                    assert_eq!(decoded[1][2], fixtures::long(8));
                    assert_eq!(decoded[2][0], make_key(27));
                    assert_eq!(decoded[2][2], fixtures::long(8));
                    assert_eq!(decoded[3][0], make_key(6));
                    assert_eq!(decoded[3][2], fixtures::long(8));
                }
            }
        }

        // 2) Proof of pruning via DECIMAL(76, 0) sum() finalization CellError:
        //    Query: GROUP BY k (INT), mode(mv) (costly extra -> enables two-stage), sum(dec256) (extra).
        let dec256 = SqlType::decimal(76, 0);
        let err_pos = 77i32;
        let dec_spec = Arc::try_new_in(
            GroupSpec::new(
                &[(0, SqlType::INT)],
                &[
                    AggregateCall {
                        function: Function::Mode,
                        args: &[(1, SqlType::LONG)],
                        result: SqlType::LONG,
                        params: &[0.5f64.to_bits() as i64, 0],
                        condition: None,
                        position: 11,
                    },
                    AggregateCall {
                        function: Function::Sum,
                        args: &[(2, dec256)],
                        result: dec256,
                        params: &[err_pos as i64],
                        condition: None,
                        position: err_pos,
                    },
                ],
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let largest = Paper::power(76).minus(&Paper::of(1)).words();
        let one = Paper::of(1).words();
        let out_cols = [
            TypedColumn { column: 0, ty: SqlType::INT.code() },
            TypedColumn { column: 1, ty: SqlType::LONG.code() },
            TypedColumn { column: 2, ty: dec256.code() },
        ];
        let run_dec_case = |overflow_group: i32, sort_on_sum: bool| -> KernelResult<(bool, u64)> {
            let mut ks = Vec::new();
            let mut mvs = Vec::new();
            let mut decs: Vec<[u64; 4]> = Vec::new();
            for g in 0..8i32 {
                let d = if g == overflow_group { largest } else { one };
                for _ in 0..2 {
                    ks.push(g);
                    mvs.push((g as i64) * 10);
                    decs.push(d);
                }
            }
            let sort_keys = if sort_on_sum {
                [KeyDesc {
                    column: 2,
                    ty: dec256.code(),
                    flags: key_flags::DESC | key_flags::HAS_NULL_ORDER,
                    symbol_count: 0,
                }]
            } else {
                [KeyDesc {
                    column: 0,
                    ty: SqlType::INT.code(),
                    flags: key_flags::HAS_NULL_ORDER,
                    symbol_count: 0,
                }]
            };
            let dicts = [0u64];
            let order_spec = order_by::Spec {
                keys: &sort_keys,
                dictionaries: &dicts,
                columns: &out_cols,
                locator: None,
                has_ids: false,
                tie_mask: 0,
                is_reversed: false,
                limit: Limit { rows: 2, is_first: true, is_presorted: false },
                skip_first: 0,
                skip_last: 0,
                drivers: 1,
                expected_rows: 0,
            };
            // Verify both cases (sorting on `k` and sorting on `sum(dec256)`) activate two-stage
            // pruning because `mode(mv)` is a costly non-sort extra column.
            let probe_topn = unsafe {
                FusedTopN::new(Arc::clone(&dec_spec), &order_spec, &[0, 0, 0], 1, &alloc)
            }?;
            assert!(probe_topn.should_two_stage(8));
            drop(probe_topn);

            let grouping = unsafe {
                Grouping::new_topn(
                    Arc::clone(&dec_spec),
                    &order_spec,
                    &[0, 0, 0],
                    1,
                    0,
                    0,
                    &alloc,
                )
            }?;
            let mut driver = GroupDriver::new(Arc::clone(&dec_spec), &alloc)?;
            let cols = [
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::INT.code(),
                    data: ks.as_ptr() as u64,
                    data_size: (ks.len() * 4) as u64,
                    identity_step: 1,
                    ..EMPTY_COLUMN_DESC
                },
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::LONG.code(),
                    data: mvs.as_ptr() as u64,
                    data_size: (mvs.len() * 8) as u64,
                    identity_step: 1,
                    ..EMPTY_COLUMN_DESC
                },
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: dec256.code(),
                    data: decs.as_ptr() as u64,
                    data_size: (decs.len() * 32) as u64,
                    identity_step: 1,
                    ..EMPTY_COLUMN_DESC
                },
            ];
            let input = GroupInput {
                columns: &cols,
                rows: ks.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { driver.push(&grouping, &input) }?;
            grouping.finish(&mut driver)?;
            loop {
                match grouping.next_round_step()? {
                    RoundStep::NotDone => {}
                    RoundStep::Tasks(0) => {
                        assert_eq!(grouping.topn_rows()?, 2);
                        let mut out = RowBatch::new(&alloc);
                        grouping.topn_read(0, 2, &mut out)?;
                        let err_count = out.columns()[2].error_count;
                        if err_count > 0 {
                            let err = unsafe { *(out.columns()[2].errors as *const CellError) };
                            assert_eq!(err.kind, ErrorKind::Message as u16);
                            assert_eq!(err.position, err_pos);
                        }
                        return Ok((false, err_count));
                    }
                    RoundStep::Tasks(tasks) => {
                        for task in 0..tasks {
                            if !grouping.merge_worker(&mut driver, task, 0)? {
                                let err = unsafe { *grouping.fused_failure()?.unwrap() };
                                assert_eq!(err.kind, ErrorKind::Message as u16);
                                assert_eq!(err.position, err_pos);
                                return Ok((true, 0));
                            }
                        }
                    }
                    RoundStep::CellFailed => {
                        let err = unsafe { *grouping.fused_failure()?.unwrap() };
                        assert_eq!(err.kind, ErrorKind::Message as u16);
                        assert_eq!(err.position, err_pos);
                        return Ok((true, 0));
                    }
                }
            }
        };
        // Case A: overflow ONLY in pruned group k=5 under ORDER BY k ASC LIMIT 2 -> NOT finalized!
        assert_eq!(
            run_dec_case(5, false).unwrap(),
            (false, 0),
            "pruned group aggregate must not be finalized or emit CellError"
        );
        // Case B: overflow in surviving group k=1 payload -> carried in output ColumnDesc.errors!
        assert_eq!(
            run_dec_case(1, false).unwrap(),
            (false, 1),
            "surviving payload overflow must carry CellError on output column"
        );
        // Case C: overflow in sort key ORDER BY sum(dec256) DESC LIMIT 2 -> CellFailed!
        assert_eq!(
            run_dec_case(5, true).unwrap(),
            (true, 0),
            "sort key overflow must abort with RoundStep::CellFailed"
        );

        drop(dec_spec);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    /// Finding #1 & F5: Interleaving multiple `merge_worker_step` tasks that collide on the exact
    /// same worker slot (`worker_id % workers.len() == 0`) across `ConsumeStep::NotDone` yields
    /// must never corrupt scratch buffers in `FusedTopN` (two-stage and single-stage) or
    /// `FusedOuterAgg`, must produce exact results, and must leak 0 bytes on mid-yield abort/drop.
    #[test]
    fn fused_topn_and_outer_agg_interleaved_slot_collision_yields_and_cancel() {
        use crate::kernel::group::hash::MergeTaskStep;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        let inner_spec = Arc::try_new_in(
            GroupSpec::new(
                &[(0, SqlType::INT)],
                &[
                    AggregateCall {
                        function: Function::Mode,
                        args: &[(1, SqlType::LONG)],
                        result: SqlType::LONG,
                        params: &[0.5f64.to_bits() as i64, 0],
                        condition: None,
                        position: 10,
                    },
                    AggregateCall {
                        function: Function::CountStar,
                        args: &[],
                        result: SqlType::LONG,
                        params: &[],
                        condition: None,
                        position: 20,
                    },
                ],
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let outer_spec = Arc::try_new_in(
            GroupSpec::new(
                &[],
                &[
                    AggregateCall {
                        function: Function::CountStar,
                        args: &[],
                        result: SqlType::LONG,
                        params: &[],
                        condition: None,
                        position: 0,
                    },
                    AggregateCall {
                        function: Function::Sum,
                        args: &[(1, SqlType::LONG)],
                        result: SqlType::LONG,
                        params: &[],
                        condition: None,
                        position: 0,
                    },
                    AggregateCall {
                        function: Function::Sum,
                        args: &[(2, SqlType::LONG)],
                        result: SqlType::LONG,
                        params: &[],
                        condition: None,
                        position: 0,
                    },
                ],
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        // 24 groups across 4 partitions (`partitioning.bits = 2`), each with 16,000 rows and a
        // unique mode `(g + 1) * 10` so each partition has > LIMIT (2) groups (triggering two-stage
        // pruning in `FusedTopN`) AND yields multiple `NotDone` quanta per partition task.
        let n_groups = 24usize;
        let per_group = 16_000usize;
        let total_rows = n_groups * per_group;
        let mut ks = Vec::with_capacity(total_rows);
        let mut vs = Vec::with_capacity(total_rows);
        for g in 0..n_groups as i32 {
            let winner = ((g as i64) + 1) * 10;
            for r in 0..per_group {
                ks.push(g);
                vs.push(if r < 4 {
                    winner
                } else {
                    1_000_000 + (g as i64) * 100_000 + r as i64
                });
            }
        }
        let expected_mode_sum: i64 = (0..n_groups as i64).map(|g| (g + 1) * 10).sum();

        // Step every round's tasks round-robin ONE step at a time all mapped to `worker_id = 0`
        // (1 worker slot!) so multiple active tasks interleave across `NotDone` on slot 0.
        let run_interleaved = |grouping: &Grouping, abort_after: Option<usize>| -> (usize, usize) {
            let mut d0 = GroupDriver::new(Arc::clone(&inner_spec), &alloc).unwrap();
            let mut d1 = GroupDriver::new(Arc::clone(&inner_spec), &alloc).unwrap();
            let half = total_rows / 2;
            for (driver, range) in [(&mut d0, 0..half), (&mut d1, half..total_rows)] {
                let len = range.len();
                let cols = [
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::INT.code(),
                        data: ks[range.start..].as_ptr() as u64,
                        data_size: (len * 4) as u64,
                        identity_step: 1,
                        ..EMPTY_COLUMN_DESC
                    },
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::LONG.code(),
                        data: vs[range.start..].as_ptr() as u64,
                        data_size: (len * 8) as u64,
                        identity_step: 1,
                        ..EMPTY_COLUMN_DESC
                    },
                ];
                let input = GroupInput {
                    columns: &cols,
                    rows: len,
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                unsafe { driver.push(grouping, &input) }.unwrap();
                grouping.finish(driver).unwrap();
            }

            let mut total_not_done = 0usize;
            let mut max_concurrent_not_done = 0usize;
            loop {
                match grouping.next_round_step().unwrap() {
                    RoundStep::NotDone => {
                        total_not_done += 1;
                        if abort_after.is_some_and(|n| total_not_done >= n) {
                            return (total_not_done, max_concurrent_not_done);
                        }
                    }
                    RoundStep::Tasks(0) => return (total_not_done, max_concurrent_not_done),
                    RoundStep::Tasks(tasks) => {
                        let mut pending: Vec<(usize, GroupDriver)> = (0..tasks)
                            .map(|t| {
                                (
                                    t,
                                    GroupDriver::new(Arc::clone(&inner_spec), &alloc).unwrap(),
                                )
                            })
                            .collect();
                        while !pending.is_empty() {
                            let mut round_yielded = 0usize;
                            let mut next_pending = Vec::with_capacity(pending.len());
                            for (task, mut drv) in pending {
                                // Intentionally pass colliding `worker_id = task` while `workers.len() == 1`!
                                match grouping.merge_worker_step(&mut drv, task, task).unwrap() {
                                    MergeTaskStep::NotDone => {
                                        total_not_done += 1;
                                        round_yielded += 1;
                                        next_pending.push((task, drv));
                                        if abort_after.is_some_and(|n| total_not_done >= n) {
                                            max_concurrent_not_done =
                                                max_concurrent_not_done.max(round_yielded);
                                            return (total_not_done, max_concurrent_not_done);
                                        }
                                    }
                                    MergeTaskStep::Done => {}
                                    MergeTaskStep::CellFailed => panic!("unexpected cell error"),
                                }
                            }
                            max_concurrent_not_done = max_concurrent_not_done.max(round_yielded);
                            pending = next_pending;
                        }
                    }
                    RoundStep::CellFailed => panic!("unexpected cell error"),
                }
            }
        };

        let out_cols = [
            TypedColumn { column: 0, ty: SqlType::INT.code() },
            TypedColumn { column: 1, ty: SqlType::LONG.code() },
            TypedColumn { column: 2, ty: SqlType::LONG.code() },
        ];
        // A) FusedTopN two-stage (sort on k, mode pruned) + single-stage (sort on mode), workers=1
        for sort_on_mode in [false, true] {
            let sort_keys = if sort_on_mode {
                vec![
                    KeyDesc {
                        column: 1,
                        ty: SqlType::LONG.code(),
                        flags: key_flags::DESC | key_flags::HAS_NULL_ORDER,
                        symbol_count: 0,
                    },
                    KeyDesc {
                        column: 0,
                        ty: SqlType::INT.code(),
                        flags: key_flags::HAS_NULL_ORDER,
                        symbol_count: 0,
                    },
                ]
            } else {
                vec![KeyDesc {
                    column: 0,
                    ty: SqlType::INT.code(),
                    flags: key_flags::HAS_NULL_ORDER,
                    symbol_count: 0,
                }]
            };
            let dicts = vec![0u64; sort_keys.len()];
            let order_spec = order_by::Spec {
                keys: &sort_keys,
                dictionaries: &dicts,
                columns: &out_cols,
                locator: None,
                has_ids: false,
                tie_mask: 0,
                is_reversed: false,
                limit: Limit { rows: 2, is_first: true, is_presorted: false },
                skip_first: 0,
                skip_last: 0,
                drivers: 1,
                expected_rows: 0,
            };
            for abort_after in [None, Some(3)] {
                // `drivers = 1` forces every partition task onto slot 0; `partitioning.bits = 2`
                // creates 4 partitions (~6 groups each > limit=2) so colliding tasks interleave
                // across `NotDone` yields on slot 0 in both two-stage and single-stage modes.
                let mut grouping = unsafe {
                    Grouping::new_topn(
                        Arc::clone(&inner_spec),
                        &order_spec,
                        &[0, 0, 0],
                        1,
                        0,
                        0,
                        &alloc,
                    )
                }
                .unwrap();
                grouping.partitioning.bits = 2;
                let (yields, concurrent) = run_interleaved(&grouping, abort_after);
                assert!(
                    yields > 0,
                    "expected NotDone yields (sort_on_mode={sort_on_mode})"
                );
                if abort_after.is_none() {
                    assert!(
                        concurrent >= 2,
                        "expected >= 2 colliding tasks concurrently yielded on slot 0, got {concurrent}"
                    );
                    assert_eq!(grouping.topn_rows().unwrap(), 2);
                    let mut out = RowBatch::new(&alloc);
                    grouping.topn_read(0, 2, &mut out).unwrap();
                    let decoded = fixtures::read(out.columns(), out.rows());
                    for (idx, row) in decoded.iter().enumerate() {
                        let k = if sort_on_mode {
                            (n_groups - 1 - idx) as i32
                        } else {
                            idx as i32
                        };
                        assert_eq!(row[0], int_cell(k));
                        assert_eq!(row[1], fixtures::long(((k as i64) + 1) * 10));
                        assert_eq!(row[2], fixtures::long(per_group as i64));
                    }
                }
            }
        }

        // B) FusedOuterAgg with workers = 1 (colliding tasks interleaved on slot 0 + mid-yield abort)
        for abort_after in [None, Some(3)] {
            let mut grouping = unsafe {
                Grouping::new_outer_agg(
                    Arc::clone(&inner_spec),
                    Arc::clone(&outer_spec),
                    &[],
                    &[0, 0, 0],
                    1,
                    0,
                    0,
                    &alloc,
                )
            }
            .unwrap();
            grouping.partitioning.bits = 2;
            let (yields, concurrent) = run_interleaved(&grouping, abort_after);
            assert!(yields > 0, "expected NotDone yields for FusedOuterAgg");
            if abort_after.is_none() {
                assert!(
                    concurrent >= 2,
                    "expected >= 2 colliding FusedOuterAgg tasks yielded on slot 0, got {concurrent}"
                );
                let mut out = RowBatch::new(&alloc);
                grouping.outer_read(&mut out).unwrap();
                assert_eq!(out.rows(), 1);
                let c0 = unsafe { *(out.columns()[0].data as *const i64) };
                let c1 = unsafe { *(out.columns()[1].data as *const i64) };
                let c2 = unsafe { *(out.columns()[2].data as *const i64) };
                assert_eq!(c0, n_groups as i64);
                assert_eq!(c1, expected_mode_sum);
                assert_eq!(c2, total_rows as i64);
            }
        }

        drop((outer_spec, inner_spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn fused_topn_multi_worker_warm_renewal_and_excess_trimming() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut rng = StdRng::seed_from_u64(0x637_0003);
        let inner_spec = Arc::try_new_in(
            GroupSpec::new(
                &[(0, SqlType::VARCHAR)],
                &[AggregateCall {
                    function: Function::CountStar,
                    args: &[],
                    result: SqlType::LONG,
                    params: &[],
                    condition: None,
                    position: 0,
                }],
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        let sort_keys = [
            KeyDesc {
                column: 1,
                ty: SqlType::LONG.code(),
                flags: key_flags::DESC | key_flags::HAS_NULL_ORDER,
                symbol_count: 0,
            },
            KeyDesc {
                column: 0,
                ty: SqlType::VARCHAR.code(),
                flags: key_flags::HAS_NULL_ORDER,
                symbol_count: 0,
            },
        ];
        let dicts = [0u64; 2];
        let out_cols = [
            TypedColumn { column: 0, ty: SqlType::VARCHAR.code() },
            TypedColumn { column: 1, ty: SqlType::LONG.code() },
        ];
        let make_spec = |limit_rows: u64| order_by::Spec {
            keys: &sort_keys,
            dictionaries: &dicts,
            columns: &out_cols,
            locator: None,
            has_ids: false,
            tie_mask: 0,
            is_reversed: false,
            limit: Limit {
                rows: limit_rows,
                is_first: true,
                is_presorted: false,
            },
            skip_first: 0,
            skip_last: 0,
            drivers: 4,
            expected_rows: 0,
        };

        let mut grouping = unsafe {
            Grouping::new_topn(
                Arc::clone(&inner_spec),
                &make_spec(5),
                &[0, 0],
                4,
                0,
                0,
                &alloc,
            )
        }
        .unwrap();
        grouping.partitioning.bits = 2; // 4 partitions across 4 workers

        let push_and_run =
            |grouping: &Grouping, mult: usize, expected_limit: usize, rng: &mut StdRng| {
                // Push across 2 drivers totaling > PARALLEL_GROUPS (16,384) distinct keys so
                // Merge::new takes parallel partitioned Step::Spread across all 4 workers.
                let half_groups = 9_000usize;
                for half in 0..2 {
                    let mut rows = Vec::with_capacity(half_groups + 64);
                    for local in 0..half_groups {
                        let g = half * half_groups + local;
                        let reps = if g == 16 { 17 * mult } else { mult };
                        let key = format!("https://example.com/u/{g:05}");
                        for _ in 0..reps {
                            rows.push(vec![Some(key.as_bytes().to_vec())]);
                        }
                    }
                    let rel = Relation::new(vec![SqlType::VARCHAR], rows, 1, rng);
                    let batch = rel.batch(&rel.rows, rng);
                    let mut driver = GroupDriver::new(Arc::clone(&inner_spec), &alloc).unwrap();
                    let input = GroupInput {
                        columns: &batch.descs,
                        rows: rel.rows.len(),
                        tokens: Tokens::From((half * 100_000) as u64),
                        lasting: &[0],
                    };
                    unsafe { driver.push(grouping, &input) }.unwrap();
                    grouping.finish(&mut driver).unwrap();
                }
                run_rounds(grouping, &inner_spec, &alloc, 4);
                assert_eq!(grouping.topn_rows().unwrap(), expected_limit);
                let mut out = RowBatch::new(&alloc);
                grouping.topn_read(0, expected_limit, &mut out).unwrap();
                let decoded = fixtures::read(out.columns(), out.rows());
                assert_eq!(decoded[0][1], fixtures::long((17 * mult) as i64));
            };

        // Run 1 (cold): all 4 worker slots populate and stay warm after finish_step.
        push_and_run(&grouping, 1, 5, &mut rng);
        {
            let consumer = grouping.consumer.get_mut().unwrap();
            let FusedConsumer::TopN(topn) = consumer else {
                panic!("expected TopN");
            };
            let warm_workers = topn
                .workers
                .iter()
                .filter(|w| {
                    let s = w.lock().unwrap();
                    s.full.is_some() || s.keys.is_some()
                })
                .count();
            assert!(
                warm_workers >= 2,
                "expected multiple workers to retain warm buffers after finish_step, got {warm_workers}"
            );
        }

        // Park and renew with Excess(0): workers 1..4 must remain warm for Run 2 (with new LIMIT 3).
        let mut zero_excess = Excess::new(0);
        grouping.renew(4, &mut zero_excess);
        unsafe { grouping.renew_topn(4, &mut zero_excess, &make_spec(3), &[0, 0]) }.unwrap();
        grouping.partitioning.bits = 2;
        {
            let consumer = grouping.consumer.get_mut().unwrap();
            let FusedConsumer::TopN(topn) = consumer else {
                panic!("expected TopN");
            };
            let warm_after_renew = topn
                .workers
                .iter()
                .filter(|w| {
                    let s = w.lock().unwrap();
                    s.full.is_some() || s.keys.is_some()
                })
                .count();
            assert!(
                warm_after_renew >= 2,
                "expected warm worker buffers to survive zero-excess park+renew, got {warm_after_renew}"
            );
        }
        push_and_run(&grouping, 2, 3, &mut rng);

        // Park with unbounded Excess: all workers must drop their buffers cleanly.
        let mut trim_all = Excess::new(usize::MAX);
        grouping.renew(4, &mut trim_all);
        {
            let consumer = grouping.consumer.get_mut().unwrap();
            let FusedConsumer::TopN(topn) = consumer else {
                panic!("expected TopN");
            };
            for (idx, w) in topn.workers.iter_mut().enumerate() {
                let s = w.get_mut().unwrap();
                assert!(
                    s.full.is_none()
                        && s.keys.is_none()
                        && s.local_order.is_none()
                        && s.locators.is_none()
                        && s.direct_heap.is_none(),
                    "worker {idx} still held buffers after Excess(usize::MAX)"
                );
            }
        }

        // Run 3 after full trim must still succeed and produce exact results.
        let mut zero_excess2 = Excess::new(0);
        unsafe { grouping.renew_topn(4, &mut zero_excess2, &make_spec(4), &[0, 0]) }.unwrap();
        grouping.partitioning.bits = 2;
        push_and_run(&grouping, 3, 4, &mut rng);

        drop((grouping, inner_spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn fused_topn_two_stage_local_order_renewal_and_query_limit_drop() {
        // Group by VARCHAR key (col 0), aggregate COUNT(*) (col 1) and SUM (col 2), ORDER BY
        // SUM DESC LIMIT 5 so `direct_count` stays `None` while VARCHAR col 0 and COUNT col 1
        // form `extra_cols == 2`, exercising `TopNWorker.local_order` retention and drop paths.
        let run_case = |with_limit: bool| {
            let tas = if with_limit {
                let t = TestAllocatorState::new().with_memory_tracker();
                t.set_tracker_limit(64 << 20);
                t
            } else {
                TestAllocatorState::new()
            };
            let alloc = tas.allocator();
            let mut rng = StdRng::seed_from_u64(0x637_0004);
            let inner_spec = Arc::try_new_in(
                GroupSpec::new(
                    &[(0, SqlType::VARCHAR)],
                    &[
                        AggregateCall {
                            function: Function::CountStar,
                            args: &[],
                            result: SqlType::LONG,
                            params: &[],
                            condition: None,
                            position: 0,
                        },
                        AggregateCall {
                            function: Function::Sum,
                            args: &[(1, SqlType::LONG)],
                            result: SqlType::LONG,
                            params: &[],
                            condition: None,
                            position: 0,
                        },
                    ],
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();

            // Sort ONLY by SUM DESC (col 2) so `direct_i64_count_offset` returns `None`, while
            // VARCHAR col 0 and COUNT col 1 give `extra_cols == 2` (`should_two_stage == true`).
            let sort_keys = [KeyDesc {
                column: 2,
                ty: SqlType::LONG.code(),
                flags: key_flags::DESC | key_flags::HAS_NULL_ORDER,
                symbol_count: 0,
            }];
            let dicts = [0u64; 1];
            let out_cols = [
                TypedColumn { column: 0, ty: SqlType::VARCHAR.code() },
                TypedColumn { column: 1, ty: SqlType::LONG.code() },
                TypedColumn { column: 2, ty: SqlType::LONG.code() },
            ];
            let make_spec = |limit_rows: u64| order_by::Spec {
                keys: &sort_keys,
                dictionaries: &dicts,
                columns: &out_cols,
                locator: None,
                has_ids: false,
                tie_mask: 0,
                is_reversed: false,
                limit: Limit {
                    rows: limit_rows,
                    is_first: true,
                    is_presorted: false,
                },
                skip_first: 0,
                skip_last: 0,
                drivers: 4,
                expected_rows: 0,
            };

            let mut grouping = unsafe {
                Grouping::new_topn(
                    Arc::clone(&inner_spec),
                    &make_spec(5),
                    &[0, 0, 0],
                    4,
                    0,
                    0,
                    &alloc,
                )
            }
            .unwrap();
            grouping.partitioning.bits = 2;

            let push_and_check = |grouping: &Grouping,
                                  mult: usize,
                                  expected_limit: usize,
                                  rng: &mut StdRng| {
                let half_groups = 9_000usize;
                for half in 0..2 {
                    let mut rows = Vec::with_capacity(half_groups + 64);
                    for local in 0..half_groups {
                        let g = half * half_groups + local;
                        let reps = if g == 42 { 25 * mult } else { mult };
                        let sum_arg = if g == 42 { 100_000i64 } else { g as i64 };
                        let key = format!("https://questdb.io/two_stage/{g:05}/payload");
                        for _ in 0..reps {
                            rows.push(vec![Some(key.as_bytes().to_vec()), fixtures::long(sum_arg)]);
                        }
                    }
                    let rel = Relation::new(vec![SqlType::VARCHAR, SqlType::LONG], rows, 1, rng);
                    let batch = rel.batch(&rel.rows, rng);
                    let mut driver = GroupDriver::new(Arc::clone(&inner_spec), &alloc).unwrap();
                    let input = GroupInput {
                        columns: &batch.descs,
                        rows: rel.rows.len(),
                        tokens: Tokens::From((half * 100_000) as u64),
                        lasting: &[0, 0],
                    };
                    unsafe { driver.push(grouping, &input) }.unwrap();
                    grouping.finish(&mut driver).unwrap();
                }
                run_rounds(grouping, &inner_spec, &alloc, 4);
                assert_eq!(grouping.topn_rows().unwrap(), expected_limit);
                let mut out = RowBatch::new(&alloc);
                grouping.topn_read(0, expected_limit, &mut out).unwrap();
                let decoded = fixtures::read(out.columns(), out.rows());
                assert_eq!(decoded[0][1], fixtures::long((25 * mult) as i64));
                assert_eq!(decoded[0][2], fixtures::long((100_000 * 25 * mult) as i64));
            };

            push_and_check(&grouping, 1, 5, &mut rng);
            {
                let consumer = grouping.consumer.get_mut().unwrap();
                let FusedConsumer::TopN(topn) = consumer else {
                    panic!("expected TopN");
                };
                assert!(
                    topn.direct_count.is_none(),
                    "test requires non-direct two-stage TopN"
                );
                assert!(topn.can_two_stage, "test requires two-stage TopN");
                let local_count = topn
                    .workers
                    .iter()
                    .filter(|w| w.lock().unwrap().local_order.is_some())
                    .count();
                if with_limit {
                    assert_eq!(
                        local_count, 0,
                        "query-limited finish_step must drop all workers including worker[0].local_order"
                    );
                    for (idx, w) in topn.workers.iter().enumerate() {
                        let s = w.lock().unwrap();
                        assert!(
                            s.full.is_none()
                                && s.keys.is_none()
                                && s.local_order.is_none()
                                && s.locators.is_none()
                                && s.direct_heap.is_none(),
                            "worker {idx} retained state under query_limit"
                        );
                    }
                } else {
                    assert!(
                        local_count >= 2,
                        "expected >=2 workers to retain trimmed local_order, got {local_count}"
                    );
                }
            }

            if !with_limit {
                // Zero-excess park + renew keeps `local_order` warm across consecutive runs.
                let mut zero = Excess::new(0);
                grouping.renew(4, &mut zero);
                unsafe { grouping.renew_topn(4, &mut zero, &make_spec(3), &[0, 0, 0]) }.unwrap();
                grouping.partitioning.bits = 2;
                {
                    let FusedConsumer::TopN(topn) = grouping.consumer.get_mut().unwrap() else {
                        panic!("expected TopN");
                    };
                    let warm_local = topn
                        .workers
                        .iter()
                        .filter(|w| w.lock().unwrap().local_order.is_some())
                        .count();
                    assert!(
                        warm_local >= 2,
                        "expected trimmed local_order to survive zero-excess renew, got {warm_local}"
                    );
                }
                push_and_check(&grouping, 2, 3, &mut rng);

                // Tiny 1-byte excess drops only enough to satisfy Excess::takes, leaving earlier workers warm.
                let mut tiny = Excess::new(1);
                grouping.renew(4, &mut tiny);
                assert!(
                    !tiny.has_more(),
                    "1-byte excess should be satisfied by dropping one box"
                );

                // Unbounded excess drops all worker boxes and trims extra order_by drivers cleanly.
                let mut all = Excess::new(usize::MAX);
                grouping.renew(4, &mut all);
                {
                    let FusedConsumer::TopN(topn) = grouping.consumer.get_mut().unwrap() else {
                        panic!("expected TopN");
                    };
                    for (idx, w) in topn.workers.iter().enumerate() {
                        let s = w.lock().unwrap();
                        assert!(
                            s.full.is_none()
                                && s.keys.is_none()
                                && s.local_order.is_none()
                                && s.locators.is_none()
                                && s.direct_heap.is_none(),
                            "worker {idx} not dropped under Excess(usize::MAX)"
                        );
                    }
                }
            }

            drop((grouping, inner_spec));
            assert_eq!(tas.rss_mem_used(), 0);
        };

        run_case(false);
        run_case(true);
    }

    #[test]
    fn direct_i64_heap_tie_breaks_by_rising_group_id_for_consistent_paging() {
        // M4 regression: counts `a=1, b=1, c=1, d=2, e=3, f=1` across groups `0..6`.
        // `ORDER BY count DESC LIMIT 4` must pick `(e=3, d=2, a=1, b=1)` (groups `[0, 1, 3, 4]`),
        // and `LIMIT 4, 6` must pick `(c=1, f=1)` so paging never duplicates or drops tied groups.
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let counts: [i64; 6] = [1, 1, 1, 2, 3, 1];
        let run = GroupRun {
            rows: counts.len(),
            keys: 0,
            key_stride: 0,
            states: counts.as_ptr() as u64,
            state_stride: size_of::<i64>(),
        };

        let mut heap_p1 = DirectI64Heap::new(4, true, &alloc).unwrap();
        let mut loc_p1 = AcVec::new_in(alloc.clone());
        unsafe { heap_p1.scan_and_collect(Tier::detect(), run, 0, counts.len(), 0, &mut loc_p1) }
            .unwrap();
        assert_eq!(
            loc_p1.as_slice(),
            &[0, 1, 3, 4],
            "DESC LIMIT 4 must retain earliest tied groups [0, 1] alongside [3, 4] in ascending order"
        );

        let mut heap_p2 = DirectI64Heap::new(6, true, &alloc).unwrap();
        let mut loc_p2 = AcVec::new_in(alloc.clone());
        unsafe { heap_p2.scan_and_collect(Tier::detect(), run, 0, counts.len(), 0, &mut loc_p2) }
            .unwrap();
        assert_eq!(loc_p2.as_slice(), &[0, 1, 2, 3, 4, 5]);

        // ASC with ties: `counts = [3, 3, 3, 2, 1, 3]`, LIMIT 4 must retain `[0, 1, 3, 4]`.
        let asc_counts: [i64; 6] = [3, 3, 3, 2, 1, 3];
        let asc_run = GroupRun {
            rows: asc_counts.len(),
            keys: 0,
            key_stride: 0,
            states: asc_counts.as_ptr() as u64,
            state_stride: size_of::<i64>(),
        };
        let mut heap_asc = DirectI64Heap::new(4, false, &alloc).unwrap();
        let mut loc_asc = AcVec::new_in(alloc.clone());
        unsafe {
            heap_asc.scan_and_collect(
                Tier::detect(),
                asc_run,
                0,
                asc_counts.len(),
                0,
                &mut loc_asc,
            )
        }
        .unwrap();
        assert_eq!(loc_asc.as_slice(), &[0, 1, 3, 4]);
    }

    #[test]
    fn direct_i64_heap_scan_arg_counts_handles_large_i64_cutoffs_and_ties() {
        const TAG_STATE: u64 = 0;
        const TAG_DUP: u64 = 1u64 << 62;
        const TAG_SINGLETON: u64 = 2u64 << 62;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut loc = AcVec::new_in(alloc.clone());

        // 1. ASC with pre-existing `i64` counts `>= 1i64 << 32` (exact power of 2 would truncate
        //    `(cutoff as u32)` to `0` and silently drop all `arg_counts` duplicates!).
        {
            let mut heap = DirectI64Heap::new(3, false, &alloc).unwrap();
            heap.push_candidate(1i64 << 32, TAG_STATE).unwrap();
            heap.push_candidate((1i64 << 32) + 5, TAG_STATE | 1)
                .unwrap();
            heap.push_candidate((1i64 << 32) + 10, TAG_STATE | 2)
                .unwrap();

            // `counts` has no singletons, only duplicates: 7, 3, 3, 9, 2.
            let counts = [0u32, 7, 3, 3, 9, 2];
            heap.scan_arg_counts(&counts, TAG_DUP, TAG_SINGLETON)
                .unwrap();
            heap.drain_new(&mut loc).unwrap();
            // Bottom-3 must replace all 3 huge state rows with `(2, 3, 3)` (arg_ids 5, 2, 3).
            assert_eq!(loc.as_slice(), &[TAG_DUP | 2, TAG_DUP | 3, TAG_DUP | 5]);
        }

        // 2. ASC with `u32::MAX as i64` and `1i64 << 32` mix: `u32::MAX` stays behind `u32::MAX - 1`,
        //    while `(1i64 << 32)` is displaced by `u32::MAX`.
        {
            let mut heap = DirectI64Heap::new(2, false, &alloc).unwrap();
            heap.push_candidate(u32::MAX as i64, TAG_STATE).unwrap();
            heap.push_candidate(1i64 << 32, TAG_STATE | 1).unwrap();
            let counts = [u32::MAX, u32::MAX - 1, u32::MAX];
            heap.scan_arg_counts(&counts, TAG_DUP, TAG_SINGLETON)
                .unwrap();
            heap.drain_new(&mut loc).unwrap();
            // Winners: existing `TAG_STATE | 0` (`u32::MAX`) + `TAG_DUP | 1` (`u32::MAX - 1`),
            // while `TAG_DUP | 0` (`u32::MAX`) displaces `1i64 << 32` first and then gets displaced by `u32::MAX - 1`.
            assert_eq!(loc.as_slice(), &[TAG_STATE, TAG_DUP | 1]);
        }

        // 3. DESC with pre-existing `i64` counts `>= u32::MAX as i64` must skip the `u32` scan
        //    without overflowing `min_needed` or evicting any `>= u32::MAX` state winner.
        {
            let mut heap = DirectI64Heap::new(2, true, &alloc).unwrap();
            heap.push_candidate(1i64 << 32, TAG_STATE).unwrap();
            heap.push_candidate(u32::MAX as i64, TAG_STATE | 1).unwrap();
            let counts = [u32::MAX, 100, 1, u32::MAX];
            heap.scan_arg_counts(&counts, TAG_DUP, TAG_SINGLETON)
                .unwrap();
            heap.drain_new(&mut loc).unwrap();
            assert_eq!(loc.as_slice(), &[TAG_STATE, TAG_STATE | 1]);
        }

        // 4. DESC with pre-existing moderate cutoff (`val = 5`): initializes `min_needed = 6`
        //    so `cnt <= 5` is ignored while `cnt >= 6` replaces the root, and breaks once cutoff
        //    reaches `u32::MAX`.
        {
            let mut heap = DirectI64Heap::new(3, true, &alloc).unwrap();
            heap.push_candidate(5, TAG_STATE).unwrap();
            heap.push_candidate(10, TAG_STATE | 1).unwrap();
            heap.push_candidate(1i64 << 32, TAG_STATE | 2).unwrap();
            let counts = [5u32, 4, 6, u32::MAX, 12, u32::MAX, 1];
            heap.scan_arg_counts(&counts, TAG_DUP, TAG_SINGLETON)
                .unwrap();
            heap.drain_new(&mut loc).unwrap();
            // Top-3: `1 << 32` (`TAG_STATE | 2`), `u32::MAX` (`TAG_DUP | 3`), `u32::MAX` (`TAG_DUP | 5`).
            assert_eq!(loc.as_slice(), &[TAG_STATE | 2, TAG_DUP | 3, TAG_DUP | 5]);
        }

        drop((loc, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
