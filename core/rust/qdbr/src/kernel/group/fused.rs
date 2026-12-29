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
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::group::hash::{GroupDriver, Grouping, RoundStep};
use crate::kernel::group::inputs::GroupInput;
use crate::kernel::group::read::{GroupColumns, GroupReader};
use crate::kernel::group::spec::GroupSpec;
use crate::kernel::group::spec_reads_tokens;
use crate::kernel::group::table::{address_run, GroupRun};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::order_by::{self, OrderBy};
use crate::kernel::progress::Progress;
use crate::kernel::rounds::lock;
use crate::kernel::row_store::RowBatch;
use crate::kernel::tokens::Tokens;
use crate::kernel::BATCH_ROWS;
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
};

/// L1/L2-hot chunk width for small-LIMIT Top-N streaming so per-worker staging buffers stay tiny.
const TOPN_SMALL_CHUNK_ROWS: usize = 1_024;
const TOPN_SMALL_LIMIT_THRESHOLD: u64 = 256;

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

    /// Streams `groups` groups from `run` starting at `from` into worker slot `worker_id`.
    /// Returns `Ok(true)` when streaming succeeded or `Ok(false)` after recording a [`CellError`]
    /// into `failure`.
    ///
    /// # Safety
    /// The groups in `run[from..from + groups]` belong to `spec`, stay valid for the call, and
    /// any dictionaries registered on the consumer stay live for the call.
    pub(super) unsafe fn consume_slice(
        &self,
        spec: &GroupSpec,
        run: GroupRun,
        from: usize,
        groups: usize,
        worker_id: usize,
        failure: &Mutex<CellErrors>,
    ) -> KernelResult<bool> {
        if groups == 0 {
            return Ok(true);
        }
        match self {
            Self::TopN(topn) => unsafe {
                topn.consume_slice(spec, run, from, groups, worker_id, failure)
            },
            Self::OuterAgg(outer) => unsafe {
                outer.consume_slice(spec, run, from, groups, worker_id, failure)
            },
            Self::None | Self::CountOnly => Ok(true),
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

    /// Writes `len` groups starting at `first` in `run` into `self.batch` and optionally patches
    /// static `SYMBOL` dictionary addresses and/or remaps pruned column positions into `self.patched`.
    /// Aggregate finalization errors travel on per-column `ColumnDesc.errors` rather than
    /// `self.batch.failure()`.
    ///
    /// # Safety
    /// The groups in `run[first..first + len]` belong to `spec` and stay valid for the call.
    unsafe fn write_chunk(
        &mut self,
        spec: &GroupSpec,
        plan: &ChunkPlan,
        run: GroupRun,
        first: usize,
        len: usize,
        col_dicts: &[u64],
    ) -> KernelResult<&[ColumnDesc]> {
        if plan.picked.is_empty() {
            return Ok(&[]);
        }
        if spec.keys.is_some() && !self.columns.has_no_keys() {
            self.keys.resize(len, 0)?;
            address_run(run.key(first), run.key_stride, &mut self.keys);
        }
        if !self.columns.has_no_calls() {
            self.states.resize(len, 0)?;
            address_run(run.state(first), run.state_stride, &mut self.states);
        }
        self.batch.clear();
        // SAFETY: forwarded to the caller.
        unsafe {
            self.columns
                .write(spec, &self.keys, &self.states, false, &mut self.batch)
        }?;
        self.batch.end(len, None)?;
        debug_assert!(self.batch.failure().is_none());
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

/// Fused per-partition `Merge -> OrderBy(Top-N) -> Destroy` consumer.
pub(super) struct FusedTopN {
    plan: ChunkPlan,
    order_by: OrderBy,
    chunk_rows: usize,
    key_dictionaries: AcVec<u64>,
    column_dictionaries: AcVec<u64>,
    workers: AcVec<Mutex<Option<ChunkReader>>>,
    finish_stage: TopNFinishStage,
    rows: usize,
    is_parked: bool,
}

// SAFETY: `OrderBy` and `Mutex<Option<ChunkReader>>` are thread-safe under the Rounds protocol;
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
        let plan = Self::build_plan(&inner_spec, order_spec, allocator)?;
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
        let mut col_dicts = AcVec::with_capacity_in(column_dictionaries.len(), allocator.clone())?;
        col_dicts.extend_from_slice(column_dictionaries)?;
        let mut workers = AcVec::with_capacity_in(worker_count, allocator.clone())?;
        for _ in 0..worker_count {
            workers.push(Mutex::new(None))?;
        }
        Ok(Box::try_new_in(
            Self {
                plan,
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
        self.column_dictionaries.clear();
        self.column_dictionaries
            .extend_from_slice(column_dictionaries)?;
        for (idx, worker) in self.workers.iter_mut().enumerate() {
            if let Ok(slot) = worker.get_mut() {
                if idx == 0 {
                    if let Some(chunk) = slot.as_mut() {
                        chunk.renew(excess);
                    }
                } else {
                    *slot = None;
                }
            }
        }
        while self.workers.len() < worker_count {
            self.workers.push(Mutex::new(None))?;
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
        for (idx, worker) in self.workers.iter_mut().enumerate() {
            if let Ok(slot) = worker.get_mut() {
                if idx == 0 {
                    if let Some(chunk) = slot.as_mut() {
                        chunk.renew(excess);
                        if excess.has_more() {
                            *slot = None;
                        }
                    }
                } else {
                    *slot = None;
                }
            }
        }
        self.rows = 0;
        self.finish_stage = TopNFinishStage::FinishWorkers;
        self.is_parked = true;
    }

    unsafe fn consume_slice(
        &self,
        spec: &GroupSpec,
        run: GroupRun,
        from: usize,
        groups: usize,
        worker_id: usize,
        failure: &Mutex<CellErrors>,
    ) -> KernelResult<bool> {
        if self.is_parked {
            return Err(KernelError::invalid(
                "fused Top-N must be renewed with fresh order spec before reuse",
            ));
        }
        if self.order_by.is_limit_zero() || groups == 0 {
            return Ok(true);
        }
        let slot = worker_id % self.workers.len();
        let mut guard = lock(&self.workers[slot])?;
        let reader = match guard.as_mut() {
            Some(reader) => reader,
            None => guard.insert(ChunkReader::new(
                spec,
                &self.plan,
                self.workers.allocator(),
            )?),
        };
        let mut offset = 0usize;
        while offset < groups {
            let len = self.chunk_rows.min(groups - offset);
            // SAFETY: forwarded to the caller.
            let cols = unsafe {
                reader.write_chunk(
                    spec,
                    &self.plan,
                    run,
                    from + offset,
                    len,
                    &self.column_dictionaries,
                )
            }?;
            let batch = order_by::Batch { columns: cols, rows: len, ids: None, id_base: 0 };
            // SAFETY: `slot` is guarded by `self.workers[slot]` so no concurrent `push` uses the
            // same OrderBy driver; `cols` stay live until `clear_chunk()`.
            let progress = unsafe { self.order_by.push(slot, slot as u64, &batch) }?;
            match progress {
                Progress::NeedsInput => {
                    reader.clear_chunk();
                }
                Progress::DoneEarly => {
                    reader.clear_chunk();
                    break;
                }
                Progress::Failed => {
                    // SAFETY: `self.workers[slot]` is held so no concurrent call uses OrderBy driver `slot`.
                    let err = unsafe { self.order_by.failure(slot)? };
                    if let Some(error) = err {
                        record_fused_failure(failure, error)?;
                        reader.clear_chunk();
                        return Ok(false);
                    }
                    reader.clear_chunk();
                    return Err(KernelError::invalid(
                        "fused Top-N push failed without cell error",
                    ));
                }
                _ => {
                    reader.clear_chunk();
                    return Err(KernelError::invalid(
                        "unexpected progress from fused Top-N push",
                    ));
                }
            }
            offset += len;
        }
        Ok(true)
    }

    unsafe fn finish_step(&mut self) -> KernelResult<FinishProgress> {
        if self.is_parked {
            return Err(KernelError::invalid(
                "fused Top-N must be renewed with fresh order spec before reuse",
            ));
        }
        if self.finish_stage == TopNFinishStage::FinishWorkers {
            for (idx, worker) in self.workers.iter_mut().enumerate() {
                if let Ok(slot) = worker.get_mut() {
                    if idx == 0 {
                        if let Some(chunk) = slot.as_mut() {
                            chunk.clear_chunk();
                        }
                    } else {
                        *slot = None;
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
    chunk: Option<ChunkReader>,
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
            workers.push(Mutex::new(OuterWorker { chunk: None, driver: None }))?;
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
                } else {
                    worker.chunk = None;
                }
                if let Some(driver) = worker.driver.as_mut() {
                    driver.renew(&mut self.outer, excess);
                }
            }
        }
        while self.workers.len() < worker_count {
            self.workers
                .push(Mutex::new(OuterWorker { chunk: None, driver: None }))?;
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
                } else {
                    worker.chunk = None;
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

    unsafe fn consume_slice(
        &self,
        spec: &GroupSpec,
        run: GroupRun,
        from: usize,
        groups: usize,
        worker_id: usize,
        failure: &Mutex<CellErrors>,
    ) -> KernelResult<bool> {
        if self.is_parked {
            return Err(KernelError::invalid(
                "fused outer aggregate must be renewed before reuse",
            ));
        }
        if groups == 0 {
            return Ok(true);
        }
        let slot = worker_id % self.workers.len();
        let mut worker = lock(&self.workers[slot])?;
        let allocator = self.workers.allocator();
        if worker.chunk.is_none() {
            worker.chunk = Some(ChunkReader::new(spec, &self.plan, allocator)?);
        }
        if worker.driver.is_none() {
            worker.driver = Some(GroupDriver::new(Arc::clone(&self.outer_spec), allocator)?);
        }
        let OuterWorker { chunk, driver } = &mut *worker;
        let (Some(chunk), Some(driver)) = (chunk.as_mut(), driver.as_mut()) else {
            return Err(KernelError::invalid("fused outer worker not initialized"));
        };
        let mut offset = 0usize;
        while offset < groups {
            let len = BATCH_ROWS.min(groups - offset);
            // SAFETY: forwarded to the caller.
            let cols = unsafe {
                chunk.write_chunk(
                    spec,
                    &self.plan,
                    run,
                    from + offset,
                    len,
                    &self.column_dictionaries,
                )
            }?;
            let input = GroupInput {
                columns: cols,
                rows: len,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            // SAFETY: `cols` stay live until `clear_chunk()`, and `lasting` is empty so all
            // variable-width values retained by `min`/`max` are copied into `outer`'s own heap.
            let progress = unsafe { driver.push(&self.outer, &input) }?;
            match progress {
                Progress::NeedsInput => {
                    chunk.clear_chunk();
                }
                Progress::Failed => {
                    if let Some(error) = driver.failure() {
                        record_fused_failure(failure, error)?;
                        chunk.clear_chunk();
                        return Ok(false);
                    }
                    chunk.clear_chunk();
                    return Err(KernelError::invalid(
                        "fused outer aggregate push failed without cell error",
                    ));
                }
                _ => {
                    chunk.clear_chunk();
                    return Err(KernelError::invalid(
                        "unexpected progress from fused outer aggregate push",
                    ));
                }
            }
            offset += len;
        }
        Ok(true)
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
                        chunk.clear_chunk();
                    }
                } else {
                    worker.chunk = None;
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
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::fixtures::{self, Relation};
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
}
