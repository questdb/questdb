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

//! Zero-materialization fused `HORIZON JOIN + GROUP BY` kernel.
//!
//! Composes [`HorizonDriver`], optional post-horizon native expression stages (`Filter` and
//! `Project` over self-contained [`State`]s), and an aggregate sink in a single Rust loop:
//!
//! - [`SinkMode::DirectSingle`]: ungrouped (`GROUP BY ()`), accumulating directly into a single
//!   state (or per-morsel states when `merges_in_order` / rounded FP ordering applies) via
//!   [`Grouping`] + [`GroupDriver`]. Emits 1 row even on 0 master rows.
//! - [`SinkMode::DirectOffset`]: `GROUP BY h.offset`, indexing directly into a `K`-element
//!   [`RowArray`] with a `K`-bit `seen` bitmask (zero hashing, zero `KeyMap`, `Target::One` SIMD
//!   for `K == 1`, `Target::Numbered` for `K > 1`). Emits only seen offsets in deterministic
//!   ascending `h.offset` order with 0 merge tasks on 1 thread and parallel chunk/state merge on
//!   multiple threads.
//!
//! Both modes share [`GroupReader`] verbatim via [`GroupPart`].

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::union::Waiting;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::state::{Filtered, Known, Options, State};
use crate::kernel::group::{
    add_empty, grouping_spec, merge_states, new_heaps, spec_aggregation_count, spec_check_texts,
    spec_has_keys, spec_merges_in_order, spec_reads_tokens, spec_single_long_key_layout,
    spec_state_size, DirectInputs, GroupDriver, GroupInput, GroupPart, GroupReader, GroupRun,
    GroupSpec, Grouping,
};
use crate::kernel::lists::{renew_all, room_for, Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::rounds::{Next, Round, Rounds};
use crate::kernel::row_store::{copy_row, RowArray, RowBatch};
use crate::kernel::simd::{Tier, CHUNK};
use crate::kernel::time::horizon::{Grid, HorizonDriver, HorizonRight, HorizonSpec};
use crate::kernel::time::table::search::TableSearch;
use crate::kernel::tokens::Tokens;
use std::sync::Arc;

/// Maximum horizon output chunks processed per `step()` call before cooperatively yielding to
/// Java for circuit-breaker / cancellation checks.
pub const MAX_CHUNKS_PER_STEP: usize = 64;

/// Offset chunk size for parallel multi-driver `DirectOffset` merging.
const DIRECT_MERGE_CHUNK: usize = 256;

/// Output rows per part for `DirectOffset` (matches `group::hash::PART_GROUPS`).
const PART_GROUPS: usize = 1 << 16;

/// Aggregation sink mode for a fused `HORIZON JOIN + GROUP BY`.
#[repr(i32)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SinkMode {
    /// Ungrouped (`GROUP BY ()`).
    DirectSingle = 0,
    /// Single grouping key referencing `h.offset` directly.
    DirectOffset = 1,
}

impl SinkMode {
    pub fn from_code(code: i32) -> KernelResult<Self> {
        match code {
            0 => Ok(Self::DirectSingle),
            1 => Ok(Self::DirectOffset),
            _ => Err(KernelError::invalid(format!(
                "invalid horizon aggregate sink mode: {code}"
            ))),
        }
    }
}

/// Cooperative progress returned by [`HorizonAggDriver::step`].
#[repr(i32)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum StepResult {
    /// Current master batch has been completely consumed.
    Done = 0,
    /// Cooperative chunk budget reached; check circuit breaker and re-invoke `step()`.
    Yield = 1,
    /// Slave table needs the frame named by [`HorizonAggDriver::search_ref`].
    NeedFrame = 2,
    /// Slave table filter needs Java to evaluate `chunk_batch` and call [`HorizonAggDriver::resolve`].
    Evaluate = 3,
    /// A cell error stopped the batch; inspect [`HorizonAggDriver::failure`].
    Failed = 4,
}

impl StepResult {
    #[inline(always)]
    pub fn code(self) -> i64 {
        self as i64
    }
}

/// Descriptor for one post-horizon native expression stage built into [`HorizonAggDriver`].
#[derive(Copy, Clone, Debug)]
pub enum StageSpec<'a> {
    /// Evaluates a BOOLEAN filter [`State`] at `state_slot` and compacts surviving rows.
    Filter { state_slot: usize },
    /// Evaluates an optional projection [`State`] at `state_slot` and arranges output columns
    /// (`>= 0`: input column index, `< 0`: `!root_index` from the stage's `State`).
    Project {
        state_slot: Option<usize>,
        columns: &'a [i32],
    },
}

enum Stage {
    Filter {
        state_slot: usize,
        batch_idx: usize,
    },
    Project {
        state_slot: Option<usize>,
        columns: AcVec<i32>,
    },
}

// ---- DirectOffset (Mode A1) zero-hash grouping ----

/// Per-driver state of a `DirectOffset` (`GROUP BY h.offset`) sink.
struct DirectDriver {
    spec: Arc<GroupSpec, QdbAllocator>,
    inputs: DirectInputs,
    /// `K` states initialized lazily on the first pushed row.
    states: RowArray,
    /// `K.div_ceil(64)` bitmask words: bit `k` is set iff offset `k` received >= 1 row.
    seen: AcVec<u64>,
    heaps: AcVec<Heap>,
    /// Scratch buffer of offset indices for `Target::Numbered`.
    offset_ids: AcVec<u32>,
    /// Scratch memory for deferred `Waiting` state merges.
    counted: AcVec<u64>,
    has_rows: bool,
    offset_count: usize,
    tier: Tier,
}

impl Renew for DirectDriver {
    fn renew(&mut self, excess: &mut Excess) {
        let Self {
            spec: _,
            inputs,
            states,
            seen,
            heaps,
            offset_ids,
            counted,
            has_rows,
            offset_count: _,
            tier: _,
        } = self;
        *has_rows = false;
        inputs.renew(excess);
        states.renew(excess);
        seen.renew(excess);
        heaps.iter_mut().for_each(|heap| heap.renew(excess));
        renew_all(&mut [offset_ids], excess);
        renew_all(&mut [counted], excess);
    }
}

impl DirectDriver {
    fn new(
        spec: Arc<GroupSpec, QdbAllocator>,
        offset_count: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let tier = Tier::detect();
        let agg_count = spec_aggregation_count(&spec);
        let state_size = spec_state_size(&spec);
        Ok(Self {
            inputs: DirectInputs::new(&spec, tier, allocator)?,
            states: RowArray::new(state_size, allocator)?,
            seen: AcVec::new_in(allocator.clone()),
            heaps: new_heaps(agg_count, allocator)?,
            offset_ids: AcVec::new_in(allocator.clone()),
            counted: AcVec::new_in(allocator.clone()),
            has_rows: false,
            offset_count,
            tier,
            spec,
        })
    }

    fn allocator(&self) -> &QdbAllocator {
        self.offset_ids.allocator()
    }

    fn ensure_initialized(&mut self) -> KernelResult<()> {
        if !self.has_rows {
            let k = self.offset_count;
            let words = k.div_ceil(64);
            self.seen.clear();
            self.seen.resize(words, 0)?;
            self.states.clear();
            add_empty(&mut self.states, &self.spec, k)?;
            self.has_rows = true;
        }
        Ok(())
    }

    /// Pushes `input` rows (all belonging to `grid`, optionally filtered to `orig_rows`) into the
    /// `K`-slot direct offset table.
    ///
    /// # Safety
    /// As for [`DirectInputs::read`] and [`DirectInputs::add_numbered`].
    unsafe fn push(
        &mut self,
        input: &GroupInput,
        grid: Grid,
        orig_rows: Option<&[u32]>,
    ) -> KernelResult<Option<CellError>> {
        if input.rows == 0 {
            return Ok(None);
        }
        self.ensure_initialized()?;
        // SAFETY: forwarded to the caller.
        if let Some(err) = unsafe { self.inputs.read(&self.spec, input) }? {
            return Ok(Some(err));
        }
        let k = self.offset_count;
        if k == 1 || grid.offsets == 1 {
            let off = grid.offset;
            if off >= k {
                return Err(KernelError::invalid(format!(
                    "horizon offset index {off} out of bounds [k={k}]"
                )));
            }
            self.seen[off >> 6] |= 1u64 << (off & 63);
            let target = self.states.row(off);
            // SAFETY: `off < k == self.states.len()`, and no other thread touches `self.states`.
            return unsafe {
                self.inputs
                    .add_one(&self.spec, input, target, &mut self.heaps)
            };
        }

        let ids = room_for(input.rows, &mut self.offset_ids)?;
        if let Some(selected) = orig_rows {
            for (dst, &orig) in ids.iter_mut().zip(selected.iter()) {
                let off = grid.offset + (orig as usize % grid.offsets);
                if off >= k {
                    return Err(KernelError::invalid(format!(
                        "horizon offset index {off} out of bounds [k={k}]"
                    )));
                }
                *dst = off as u32;
                self.seen[off >> 6] |= 1u64 << (off & 63);
            }
        } else {
            let base = grid.offset;
            let stride = grid.offsets;
            if base + stride > k {
                return Err(KernelError::invalid(format!(
                    "horizon offset slice [{}..{}] out of bounds [k={k}]",
                    base,
                    base + stride
                )));
            }
            if input.rows >= stride {
                // Every offset in [base .. base + stride) is hit at least once.
                mark_range(&mut self.seen, base, base + stride);
            } else {
                mark_range(&mut self.seen, base, base + input.rows);
            }
            if grid.rows == 1 || input.rows <= stride {
                for (i, dst) in ids.iter_mut().enumerate() {
                    *dst = (base + i) as u32;
                }
            } else {
                let mut filled = 0;
                while filled < input.rows {
                    let take = stride.min(input.rows - filled);
                    for j in 0..take {
                        ids[filled + j] = (base + j) as u32;
                    }
                    filled += take;
                }
            }
        }
        // SAFETY: every entry in `self.offset_ids[..input.rows]` is `< k == self.states.len()`.
        unsafe {
            self.inputs.add_numbered(
                &self.spec,
                input,
                &self.offset_ids[..input.rows],
                &self.states,
                &mut self.heaps,
            )
        }
    }

    /// Moves finished per-driver state into a [`DirectFound`] handed to [`DirectGrouping`].
    fn finish(&mut self) -> KernelResult<Option<DirectFound>> {
        if !self.has_rows {
            return Ok(None);
        }
        let allocator = self.allocator().clone();
        let agg_count = spec_aggregation_count(&self.spec);
        let state_size = spec_state_size(&self.spec);
        let empty_states = RowArray::new(state_size, &allocator)?;
        let empty_heaps = new_heaps(agg_count, &allocator)?;
        let states = std::mem::replace(&mut self.states, empty_states);
        let seen = std::mem::replace(&mut self.seen, AcVec::new_in(allocator));
        let heaps = std::mem::replace(&mut self.heaps, empty_heaps);
        self.has_rows = false;
        Ok(Some(DirectFound { states, seen, heaps }))
    }
}

#[inline]
fn mark_range(words: &mut [u64], lo: usize, hi: usize) {
    if lo >= hi {
        return;
    }
    let first_word = lo >> 6;
    let last_word = (hi - 1) >> 6;
    let lo_bit = lo & 63;
    let hi_bit = ((hi - 1) & 63) + 1;
    let lo_mask = !0u64 << lo_bit;
    let hi_mask = if hi_bit == 64 {
        !0u64
    } else {
        (1u64 << hi_bit) - 1
    };
    if first_word == last_word {
        words[first_word] |= lo_mask & hi_mask;
    } else {
        words[first_word] |= lo_mask;
        for word in &mut words[first_word + 1..last_word] {
            *word = !0u64;
        }
        words[last_word] |= hi_mask;
    }
}

struct DirectFound {
    states: RowArray,
    seen: AcVec<u64>,
    heaps: AcVec<Heap>,
}

impl DirectFound {
    #[inline(always)]
    fn is_seen(&self, k: usize) -> bool {
        self.seen
            .get(k >> 6)
            .is_some_and(|&word| (word & (1u64 << (k & 63))) != 0)
    }

    fn seen_count(&self) -> usize {
        self.seen.iter().map(|w| w.count_ones() as usize).sum()
    }
}

struct DirectGrouped {
    whole: GroupRun,
    /// Compact ascending `h.offset` keys for seen offsets.
    _keys: RowArray,
    /// Merged states when multiple drivers merged; empty on 1-driver in-place path.
    _merged_states: RowArray,
    /// Heaps created during parallel chunk merging.
    merged_heaps: AcVec<AcVec<Heap>>,
    /// Per-driver sources whose heaps own variable-size aggregate buffers.
    sources: AcVec<DirectFound>,
}

impl DirectGrouped {
    fn text_bytes(&self, agg: usize) -> i64 {
        let from_sources = self
            .sources
            .iter()
            .filter_map(|s| s.heaps.get(agg))
            .map(|h| h.text_bytes);
        let from_merged = self
            .merged_heaps
            .iter()
            .filter_map(|hs| hs.get(agg))
            .map(|h| h.text_bytes);
        from_sources
            .chain(from_merged)
            .fold(0i64, i64::saturating_add)
    }

    fn check_texts(&self, spec: &GroupSpec) -> KernelResult<()> {
        let count = spec_aggregation_count(spec);
        if count == 0 {
            return Ok(());
        }
        let mut totals = AcVec::with_capacity_in(count, self.sources.allocator().clone())?;
        for agg in 0..count {
            totals.push(self.text_bytes(agg))?;
        }
        spec_check_texts(spec, &totals)
    }
}

enum DirectTask {
    MergeChunk { lo: usize, hi: usize },
    MergeStates { merge: Waiting, task: usize },
}

enum DirectDone {
    MergedChunk(AcVec<Heap>),
    MergedStates,
}

#[derive(Copy, Clone, Eq, PartialEq)]
enum DirectStep {
    MergeChunks,
    MergeStates,
    End,
}

struct DirectMerge {
    step: DirectStep,
    round: Round<DirectTask, DirectDone>,
    /// Ascending offset indices `0..K` present in at least one driver.
    seen_indices: AcVec<u32>,
    /// Pre-allocated destination states (`len == seen_indices.len()`) for parallel chunk merge.
    merged_states: RowArray,
    keys: RowArray,
    merged_heaps: AcVec<AcVec<Heap>>,
    sources: AcVec<DirectFound>,
    whole: GroupRun,
    state_size: usize,
}

impl DirectMerge {
    fn new(
        spec: &GroupSpec,
        horizon_offsets: &[i64],
        key_stride: usize,
        key_offset: usize,
        mut sources: AcVec<DirectFound>,
    ) -> KernelResult<Self> {
        let allocator = sources.allocator().clone();
        let state_size = spec_state_size(spec);
        let mut keys = RowArray::new(key_stride, &allocator)?;
        let mut merged_states = RowArray::new(state_size, &allocator)?;
        let mut seen_indices = AcVec::new_in(allocator.clone());
        let mut merged_heaps = AcVec::new_in(allocator.clone());

        if sources.is_empty() {
            return Ok(Self {
                step: DirectStep::End,
                round: Round::new(&allocator),
                seen_indices,
                merged_states,
                keys,
                merged_heaps,
                sources,
                whole: GroupRun::EMPTY,
                state_size,
            });
        }

        let k = horizon_offsets.len();
        let words = k.div_ceil(64);
        let mut union_seen = AcVec::with_capacity_in(words, allocator.clone())?;
        union_seen.resize(words, 0)?;
        for src in sources.iter() {
            for (dst, &word) in union_seen.iter_mut().zip(src.seen.iter()) {
                *dst |= word;
            }
        }

        for (w_idx, &word) in union_seen.iter().enumerate() {
            let mut bits = word;
            while bits != 0 {
                let tz = bits.trailing_zeros() as usize;
                let off_idx = (w_idx << 6) + tz;
                if off_idx < k {
                    seen_indices.push(off_idx as u32)?;
                }
                bits &= bits - 1;
            }
        }

        let seen_count = seen_indices.len();
        if seen_count == 0 {
            return Ok(Self {
                step: DirectStep::End,
                round: Round::new(&allocator),
                seen_indices,
                merged_states,
                keys,
                merged_heaps,
                sources,
                whole: GroupRun::EMPTY,
                state_size,
            });
        }

        // Write seen offset keys in deterministic ascending h.offset order.
        keys.extend(seen_count)?;
        for (out_idx, &off_idx) in seen_indices.iter().enumerate() {
            let addr = (keys.row(out_idx) + key_offset as u64) as *mut i64;
            // SAFETY: `keys` has `seen_count` rows of `key_stride` bytes and `key_offset` holds an `i64`.
            unsafe { addr.write_unaligned(horizon_offsets[off_idx as usize]) };
        }

        if sources.len() == 1 {
            // 1T / single-active-driver fast path: zero merge tasks!
            let states = &mut sources[0].states;
            if seen_count < k && state_size > 0 {
                for (out_idx, &off_idx) in seen_indices.iter().enumerate() {
                    let src_idx = off_idx as usize;
                    if out_idx != src_idx {
                        // SAFETY: `out_idx < src_idx` strictly, so the two `state_size`-byte slots
                        // do not overlap.
                        unsafe { copy_row(states.row(src_idx), states.row(out_idx), state_size) };
                    }
                }
                states.truncate(seen_count);
            }
            let whole = GroupRun {
                rows: seen_count,
                keys: keys.row(0),
                key_stride,
                states: states.row(0),
                state_stride: state_size,
            };
            return Ok(Self {
                step: DirectStep::MergeStates,
                round: Round::new(&allocator),
                seen_indices,
                merged_states,
                keys,
                merged_heaps,
                sources,
                whole,
                state_size,
            });
        }

        // Multi-driver merge: allocate contiguous `seen_count` destination states.
        merged_states.extend(seen_count)?;
        let whole = GroupRun {
            rows: seen_count,
            keys: keys.row(0),
            key_stride,
            states: merged_states.row(0),
            state_stride: state_size,
        };

        if seen_count >= DIRECT_MERGE_CHUNK {
            return Ok(Self {
                step: DirectStep::MergeChunks,
                round: Round::new(&allocator),
                seen_indices,
                merged_states,
                keys,
                merged_heaps,
                sources,
                whole,
                state_size,
            });
        }

        // Small K (< 256): merge inline right here (parallel `MergeStates` still runs if any
        // aggregate heap defers large state merges).
        let mut heaps = new_heaps(spec_aggregation_count(spec), &allocator)?;
        heaps.iter_mut().for_each(Heap::defer_large_merges);
        // SAFETY: we own `merged_states` and `sources` exclusively.
        unsafe {
            merge_direct_range(
                spec,
                state_size,
                &seen_indices,
                0,
                seen_count,
                &sources,
                &merged_states,
                &mut heaps,
            )?;
        }
        merged_heaps.push(heaps)?;
        Ok(Self {
            step: DirectStep::MergeStates,
            round: Round::new(&allocator),
            seen_indices,
            merged_states,
            keys,
            merged_heaps,
            sources,
            whole,
            state_size,
        })
    }

    fn next_round(mut self, spec: &GroupSpec) -> KernelResult<Next<Self, DirectGrouped>> {
        self.round.end(|done| {
            match done {
                DirectDone::MergedChunk(heaps) => self.merged_heaps.push(heaps)?,
                DirectDone::MergedStates => {}
            }
            Ok(())
        })?;
        while self.round.tasks() == 0 {
            self.step = match self.step {
                DirectStep::MergeChunks => {
                    let total = self.seen_indices.len();
                    let mut lo = 0;
                    while lo < total {
                        let hi = (lo + DIRECT_MERGE_CHUNK).min(total);
                        self.round.push(DirectTask::MergeChunk { lo, hi })?;
                        lo = hi;
                    }
                    DirectStep::MergeStates
                }
                DirectStep::MergeStates => {
                    self.plan_states()?;
                    if self.round.tasks() == 0 {
                        DirectStep::End
                    } else {
                        DirectStep::MergeStates
                    }
                }
                DirectStep::End => {
                    let grouped = DirectGrouped {
                        whole: self.whole,
                        _keys: self.keys,
                        _merged_states: self.merged_states,
                        merged_heaps: self.merged_heaps,
                        sources: self.sources,
                    };
                    grouped.check_texts(spec)?;
                    return Ok(Next::Result(grouped));
                }
            };
        }
        Ok(Next::Tasks(self.round.tasks(), self))
    }

    fn plan_states(&mut self) -> KernelResult<()> {
        let source_heaps = self.sources.iter().flat_map(|s| s.heaps.iter());
        let merge_heaps = self.merged_heaps.iter().flat_map(|hs| hs.iter());
        for waiting in source_heaps
            .chain(merge_heaps)
            .filter_map(|heap| heap.waiting.as_ref())
        {
            for &merge in waiting.iter() {
                // SAFETY: the heap owns the merge, and no task of the last round runs.
                for task in 0..unsafe { merge.plan() } {
                    self.round.push(DirectTask::MergeStates { merge, task })?;
                }
            }
        }
        Ok(())
    }

    fn run(&self, spec: &GroupSpec, task: usize, driver: &mut DirectDriver) -> KernelResult<()> {
        let allocator = driver.allocator().clone();
        let tier = driver.tier;
        self.round.run(task, |task| match task {
            DirectTask::MergeChunk { lo, hi } => {
                let mut heaps = new_heaps(spec_aggregation_count(spec), &allocator)?;
                heaps.iter_mut().for_each(Heap::defer_large_merges);
                // SAFETY: chunks partition `0..seen_indices.len()` into disjoint ranges, so each
                // thread writes strictly disjoint row slots in `self.merged_states` and only reads
                // immutable source states (states owned by `self.sources` are merged into
                // `self.merged_states` without mutating other offsets).
                unsafe {
                    merge_direct_range(
                        spec,
                        self.state_size,
                        &self.seen_indices,
                        lo,
                        hi,
                        &self.sources,
                        &self.merged_states,
                        &mut heaps,
                    )?;
                }
                Ok(DirectDone::MergedChunk(heaps))
            }
            DirectTask::MergeStates { merge, task } => {
                // SAFETY: the heap owns the merge, and each task runs once.
                unsafe { merge.run(tier, task, &mut driver.counted) }?;
                Ok(DirectDone::MergedStates)
            }
        })
    }
}

/// Copies the first driver's state for each offset in `lo..hi` into `merged_states`, then merges
/// every subsequent driver that saw that offset.
///
/// # Safety
/// No other thread accesses `merged_states.row(lo..hi)` or the per-offset source slots for
/// `seen_indices[lo..hi]`.
#[allow(clippy::too_many_arguments)]
unsafe fn merge_direct_range(
    spec: &GroupSpec,
    state_size: usize,
    seen_indices: &[u32],
    lo: usize,
    hi: usize,
    sources: &[DirectFound],
    merged_states: &RowArray,
    heaps: &mut [Heap],
) -> KernelResult<()> {
    let mut into = [0u64; CHUNK];
    let mut from = [0u64; CHUNK];
    let mut pending = 0usize;

    for (out_idx, &off_u32) in seen_indices[lo..hi].iter().enumerate() {
        let out_row = lo + out_idx;
        let off = off_u32 as usize;
        let dst = merged_states.row(out_row);
        let mut initialized = false;
        for src in sources {
            if !src.is_seen(off) {
                continue;
            }
            let src_addr = src.states.row(off);
            if !initialized {
                if state_size > 0 {
                    // SAFETY: `src_addr` and `dst` are disjoint `state_size`-byte state rows.
                    unsafe { copy_row(src_addr, dst, state_size) };
                }
                initialized = true;
            } else {
                into[pending] = dst;
                from[pending] = src_addr;
                pending += 1;
                if pending == CHUNK {
                    // SAFETY: forwarded to the caller.
                    unsafe { merge_states(spec, &into[..pending], &from[..pending], heaps) }?;
                    pending = 0;
                }
            }
        }
    }
    if pending > 0 {
        // SAFETY: forwarded to the caller.
        unsafe { merge_states(spec, &into[..pending], &from[..pending], heaps) }?;
    }
    Ok(())
}

/// Shared execution-level coordinator for Mode A1 (`DirectOffset`).
struct DirectGrouping {
    spec: Arc<GroupSpec, QdbAllocator>,
    horizon_spec: Arc<HorizonSpec, QdbAllocator>,
    key_stride: usize,
    key_offset: usize,
    rounds: Rounds<DirectFound, DirectMerge, DirectGrouped>,
}

// SAFETY: raw pointers inside `DirectGrouped` / `DirectMerge` point to owned memory; methods
// uphold the same phase-separated concurrency rules as `group::Grouping`.
unsafe impl Send for DirectGrouping {}
// SAFETY: as above.
unsafe impl Sync for DirectGrouping {}

impl DirectGrouping {
    fn new(
        spec: Arc<GroupSpec, QdbAllocator>,
        horizon_spec: Arc<HorizonSpec, QdbAllocator>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if spec_merges_in_order(&spec) {
            return Err(KernelError::invalid(
                "direct offset sink does not support merges_in_order aggregates",
            ));
        }
        let (key_stride, key_offset) = spec_single_long_key_layout(&spec)?;
        Ok(Self {
            spec,
            horizon_spec,
            key_stride,
            key_offset,
            rounds: Rounds::new(allocator),
        })
    }

    fn renew(&mut self, _excess: &mut Excess) {
        let empty = AcVec::new_in(Arc::allocator(&self.spec).clone());
        // Drop previous DirectGrouped / DirectFound immediately so no unused allocations linger.
        drop(self.rounds.renew(empty));
    }

    fn finish(&self, driver: &mut DirectDriver) -> KernelResult<usize> {
        let Some(found) = driver.finish()? else {
            return Ok(0);
        };
        let groups = found.seen_count();
        self.rounds.add(found)?;
        Ok(groups)
    }

    fn next_round(&self) -> KernelResult<usize> {
        let offsets = self.horizon_spec.offsets();
        let (key_stride, key_offset) = (self.key_stride, self.key_offset);
        self.rounds.next(
            |sources| DirectMerge::new(&self.spec, offsets, key_stride, key_offset, sources),
            |merge| merge.next_round(&self.spec),
        )
    }

    fn merge(&self, driver: &mut DirectDriver, task: usize) -> KernelResult<()> {
        self.rounds.run(|merge| merge.run(&self.spec, task, driver))
    }

    fn parts(&self) -> KernelResult<usize> {
        let grouped = self.rounds.result()?;
        Ok(grouped.whole.rows.div_ceil(PART_GROUPS))
    }

    fn part(&self, index: usize) -> KernelResult<GroupPart> {
        let grouped = self.rounds.result()?;
        if index >= self.parts()? {
            return Err(KernelError::invalid(format!(
                "direct offset grouping has no part {index}"
            )));
        }
        let run = grouped.whole;
        let first = index * PART_GROUPS;
        Ok(GroupPart {
            run,
            first,
            groups: PART_GROUPS.min(run.rows - first),
        })
    }
}

// ---- Unified HorizonGrouping & HorizonAggDriver ----

// Allocated once per query inside `HorizonGrouping` (behind `QdbAllocator`),
// so keeping both variants inline avoids an extra untracked heap allocation.
#[allow(clippy::large_enum_variant)]
enum GroupingInner {
    Standard(Grouping),
    Direct(DirectGrouping),
}

/// Execution-level grouping coordinator for fused `HORIZON JOIN + GROUP BY`.
pub struct HorizonGrouping {
    mode: SinkMode,
    inner: GroupingInner,
}

impl HorizonGrouping {
    pub fn new(
        group_spec: Arc<GroupSpec, QdbAllocator>,
        horizon_spec: Arc<HorizonSpec, QdbAllocator>,
        mode: SinkMode,
        drivers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let inner = match mode {
            SinkMode::DirectSingle => {
                if spec_has_keys(&group_spec) {
                    return Err(KernelError::invalid(
                        "DirectSingle mode requires a GroupSpec without keys",
                    ));
                }
                GroupingInner::Standard(Grouping::new(group_spec, drivers, 1, 0, allocator)?)
            }
            SinkMode::DirectOffset => {
                GroupingInner::Direct(DirectGrouping::new(group_spec, horizon_spec, allocator)?)
            }
        };
        Ok(Self { mode, inner })
    }

    pub fn mode(&self) -> SinkMode {
        self.mode
    }

    pub fn spec(&self) -> &Arc<GroupSpec, QdbAllocator> {
        match &self.inner {
            GroupingInner::Standard(g) => grouping_spec(g),
            GroupingInner::Direct(g) => &g.spec,
        }
    }

    pub fn renew(&mut self, drivers: usize, excess: &mut Excess) {
        match &mut self.inner {
            GroupingInner::Standard(g) => g.renew(drivers, excess),
            GroupingInner::Direct(g) => g.renew(excess),
        }
    }

    pub fn finish(&self, driver: &mut HorizonAggDriver) -> KernelResult<usize> {
        match (&self.inner, &mut driver.sink) {
            (GroupingInner::Standard(g), SinkDriver::Standard(d)) => g.finish(d),
            (GroupingInner::Direct(g), SinkDriver::Direct(d)) => g.finish(d),
            _ => Err(KernelError::invalid(
                "horizon aggregate driver mode does not match grouping mode",
            )),
        }
    }

    pub fn next_round(&self) -> KernelResult<usize> {
        match &self.inner {
            GroupingInner::Standard(g) => g.next_round(),
            GroupingInner::Direct(g) => g.next_round(),
        }
    }

    pub fn merge(&self, driver: &mut HorizonAggDriver, task: usize) -> KernelResult<()> {
        match (&self.inner, &mut driver.sink) {
            (GroupingInner::Standard(g), SinkDriver::Standard(d)) => g.merge(d, task),
            (GroupingInner::Direct(g), SinkDriver::Direct(d)) => g.merge(d, task),
            _ => Err(KernelError::invalid(
                "horizon aggregate driver mode does not match grouping mode",
            )),
        }
    }

    pub fn parts(&self) -> KernelResult<usize> {
        match &self.inner {
            GroupingInner::Standard(g) => g.parts(),
            GroupingInner::Direct(g) => g.parts(),
        }
    }

    /// Reads the next batch of groups from `reader`'s active part into `batch`.
    ///
    /// # Safety
    /// As for [`GroupReader::next`].
    pub unsafe fn read_next(
        &self,
        reader: &mut GroupReader,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        match &self.inner {
            GroupingInner::Standard(g) => unsafe { reader.next(g, batch) },
            GroupingInner::Direct(g) => {
                let part_idx = reader.active_part()?;
                let part = g.part(part_idx)?;
                // SAFETY: forwarded to the caller.
                unsafe { reader.next_part(&g.spec, part, batch) }
            }
        }
    }
}

#[allow(clippy::large_enum_variant)]
enum SinkDriver {
    Standard(GroupDriver),
    Direct(DirectDriver),
}

/// Saved mid-chunk expression stage cursor when `filter_next` / `evaluate_own` hits `MAX_EFFORT`
/// and yields cooperatively back to the caller via [`StepResult::Yield`].
#[derive(Copy, Clone, Debug)]
struct PendingChunk {
    grid: Grid,
    base_token: u64,
    cur_rows: usize,
    has_filter: bool,
    stage_idx: usize,
    filter_done: Filtered,
    project_first: usize,
}

#[derive(Copy, Clone, Eq, PartialEq)]
enum ChunkStep {
    Done,
    Yield,
    Failed,
}

/// Per-driver fused `HORIZON JOIN -> [Filter/Project stages] -> Aggregate Sink` executor.
pub struct HorizonAggDriver {
    horizon: HorizonDriver,
    sink: SinkDriver,
    mode: SinkMode,
    master_output_cols: usize,
    master_input_cols: usize,
    reads_tokens: bool,
    stages: AcVec<Stage>,
    required_state_slots: usize,
    filter_batches: AcVec<RowBatch>,
    cur_cols: AcVec<ColumnDesc>,
    next_cols: AcVec<ColumnDesc>,
    sel_buf: AcVec<u32>,
    orig_rows: AcVec<u32>,
    filtered_tokens: AcVec<u64>,
    failure: CellErrors,
    pending_chunk: Option<PendingChunk>,
    in_batch: bool,
    is_single_driver: bool,
    morsel: u32,
    morsel_rows: u64,
    flat_token: u64,
    expanded_rows: u64,
    filtered_rows: u64,
}

impl HorizonAggDriver {
    pub fn new(
        horizon_spec: Arc<HorizonSpec, QdbAllocator>,
        group_spec: Arc<GroupSpec, QdbAllocator>,
        mode: SinkMode,
        master_output_cols: usize,
        stage_specs: &[StageSpec<'_>],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let horizon = HorizonDriver::new(Arc::clone(&horizon_spec), allocator)?;
        let reads_tokens = spec_reads_tokens(&group_spec);
        let sink = match mode {
            SinkMode::DirectSingle => {
                if spec_has_keys(&group_spec) {
                    return Err(KernelError::invalid(
                        "DirectSingle driver requires a GroupSpec without keys",
                    ));
                }
                SinkDriver::Standard(GroupDriver::new(group_spec, allocator)?)
            }
            SinkMode::DirectOffset => {
                if spec_merges_in_order(&group_spec) {
                    return Err(KernelError::invalid(
                        "DirectOffset driver does not support merges_in_order aggregates",
                    ));
                }
                let _ = spec_single_long_key_layout(&group_spec)?;
                SinkDriver::Direct(DirectDriver::new(
                    group_spec,
                    horizon_spec.offsets().len(),
                    allocator,
                )?)
            }
        };

        let mut stages = AcVec::with_capacity_in(stage_specs.len(), allocator.clone())?;
        let mut filter_batches = AcVec::new_in(allocator.clone());
        let mut required_state_slots = 0usize;
        for spec in stage_specs {
            match *spec {
                StageSpec::Filter { state_slot } => {
                    required_state_slots = required_state_slots.max(state_slot + 1);
                    let batch_idx = filter_batches.len();
                    filter_batches.push(RowBatch::new(allocator))?;
                    stages.push(Stage::Filter { state_slot, batch_idx })?;
                }
                StageSpec::Project { state_slot, columns } => {
                    if let Some(slot) = state_slot {
                        required_state_slots = required_state_slots.max(slot + 1);
                    }
                    let mut cols = AcVec::with_capacity_in(columns.len(), allocator.clone())?;
                    cols.extend_from_slice(columns)?;
                    stages.push(Stage::Project { state_slot, columns: cols })?;
                }
            }
        }

        Ok(Self {
            horizon,
            sink,
            mode,
            master_output_cols,
            master_input_cols: master_output_cols,
            reads_tokens,
            stages,
            required_state_slots,
            filter_batches,
            cur_cols: AcVec::new_in(allocator.clone()),
            next_cols: AcVec::new_in(allocator.clone()),
            sel_buf: AcVec::new_in(allocator.clone()),
            orig_rows: AcVec::new_in(allocator.clone()),
            filtered_tokens: AcVec::new_in(allocator.clone()),
            failure: CellErrors::new(allocator.clone()),
            pending_chunk: None,
            in_batch: false,
            is_single_driver: false,
            morsel: 0,
            morsel_rows: 0,
            flat_token: 0,
            expanded_rows: 0,
            filtered_rows: 0,
        })
    }

    pub fn mode(&self) -> SinkMode {
        self.mode
    }

    /// Resets per-driver state for a new execution of `grouping`.
    pub fn renew(&mut self, grouping: &mut HorizonGrouping, excess: &mut Excess) {
        self.horizon.renew(excess);
        match (&mut self.sink, &mut grouping.inner) {
            (SinkDriver::Standard(d), GroupingInner::Standard(g)) => d.renew(g, excess),
            (SinkDriver::Direct(d), GroupingInner::Direct(_)) => d.renew(excess),
            _ => {}
        }
        for batch in self.filter_batches.iter_mut() {
            batch.renew(excess);
        }
        let Self {
            cur_cols,
            next_cols,
            sel_buf,
            orig_rows,
            filtered_tokens,
            failure,
            ..
        } = self;
        renew_all(&mut [cur_cols, next_cols], excess);
        renew_all(&mut [sel_buf, orig_rows], excess);
        filtered_tokens.renew(excess);
        failure.renew(excess);
        self.pending_chunk = None;
        self.in_batch = false;
        self.is_single_driver = false;
        self.morsel = 0;
        self.morsel_rows = 0;
        self.flat_token = 0;
        self.expanded_rows = 0;
        self.filtered_rows = 0;
    }

    /// Starts a new morsel. `morsel_ordinal` tags row order tokens on parallel executions; on
    /// single-driver executions (`is_single_driver`), row order tokens advance monotonically across
    /// morsels using the full 64-bit token range. When `is_morsel_ordered` is true (ungrouped
    /// rounded FP or `merges_in_order`), `morsel_order_number` begins a new ordered morsel state
    /// in the underlying `GroupDriver`.
    pub fn begin_morsel(
        &mut self,
        morsel_ordinal: u32,
        morsel_order_number: usize,
        is_morsel_ordered: bool,
        is_single_driver: bool,
    ) -> KernelResult<()> {
        self.is_single_driver = is_single_driver;
        if !is_single_driver {
            self.morsel = morsel_ordinal;
            self.morsel_rows = 0;
        }
        if is_morsel_ordered {
            if let SinkDriver::Standard(d) = &mut self.sink {
                d.begin(morsel_order_number)?;
            }
        }
        Ok(())
    }

    /// Begins a master batch for fused horizon expansion and aggregation.
    ///
    /// # Safety
    /// As for [`HorizonDriver::begin`].
    pub unsafe fn begin(
        &mut self,
        rights: &[HorizonRight],
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<()> {
        if columns.len() < self.master_output_cols {
            return Err(KernelError::invalid(format!(
                "master batch has {} columns, fewer than master_output_cols {}",
                columns.len(),
                self.master_output_cols
            )));
        }
        self.master_input_cols = columns.len();
        self.failure.clear();
        self.pending_chunk = None;
        // SAFETY: forwarded to the caller.
        unsafe { self.horizon.begin(rights, columns, rows) }?;
        self.in_batch = true;
        Ok(())
    }

    /// Advances the current master batch by up to [`MAX_CHUNKS_PER_STEP`] horizon chunks, evaluating
    /// any post-horizon expression stages and accumulating directly into `grouping`'s sink.
    ///
    /// # Safety
    /// As for [`HorizonDriver::next`], and all `states` are open and valid for this execution.
    pub unsafe fn step(
        &mut self,
        grouping: &HorizonGrouping,
        rights: &[HorizonRight],
        states: &mut [&mut State],
        scratch_share: usize,
        chunk_batch: &mut RowBatch,
    ) -> KernelResult<StepResult> {
        if !self.in_batch {
            return Ok(StepResult::Done);
        }
        if states.len() < self.required_state_slots {
            return Err(KernelError::invalid(format!(
                "horizon aggregate received {} expression states, needs at least {}",
                states.len(),
                self.required_state_slots
            )));
        }
        for _ in 0..MAX_CHUNKS_PER_STEP {
            if self.pending_chunk.is_some() {
                // SAFETY: caller keeps `chunk_batch` and `states` live across `StepResult::Yield`.
                match unsafe { self.resume_chunk(grouping, states, scratch_share) }? {
                    ChunkStep::Done => continue,
                    ChunkStep::Yield => return Ok(StepResult::Yield),
                    ChunkStep::Failed => {
                        self.in_batch = false;
                        return Ok(StepResult::Failed);
                    }
                }
            }
            // SAFETY: forwarded to the caller.
            let progress = unsafe { self.horizon.next(rights, chunk_batch) }?;
            match progress {
                Progress::NeedsInput => {
                    if self.horizon.search_ref().is_some() {
                        return Ok(StepResult::NeedFrame);
                    }
                    self.in_batch = false;
                    return Ok(StepResult::Done);
                }
                Progress::Evaluate => return Ok(StepResult::Evaluate),
                Progress::Failed => {
                    self.in_batch = false;
                    if let Some(&err) = chunk_batch.failure() {
                        // SAFETY: error bytes live in `chunk_batch`.
                        unsafe { self.record_failure(err) }?;
                        return Ok(StepResult::Failed);
                    }
                    return Err(KernelError::invalid(
                        "horizon join failed without an error record",
                    ));
                }
                Progress::HasOutput => {
                    let count = chunk_batch.rows();
                    if count == 0 {
                        continue;
                    }
                    let raw_cols = chunk_batch.columns();
                    if raw_cols.len() < self.master_input_cols {
                        return Err(KernelError::invalid(
                            "horizon chunk batch has fewer columns than master input",
                        ));
                    }
                    let grid = self.horizon.last_grid();
                    self.expanded_rows = self.expanded_rows.saturating_add(count as u64);
                    let base_token = self.advance_tokens(count)?;

                    // Strip extra left InputProjection columns (key casts / key checks) so column
                    // indices match `HorizonJoinPlan.getOutput()`.
                    self.cur_cols.clear();
                    self.cur_cols
                        .extend_from_slice(&raw_cols[..self.master_output_cols])?;
                    self.cur_cols
                        .extend_from_slice(&raw_cols[self.master_input_cols..])?;

                    self.pending_chunk = Some(PendingChunk {
                        grid,
                        base_token,
                        cur_rows: count,
                        has_filter: false,
                        stage_idx: 0,
                        filter_done: Filtered::default(),
                        project_first: 0,
                    });
                    // SAFETY: forwarded to the caller; `chunk_batch` holds valid columns until
                    // this chunk completes.
                    match unsafe { self.resume_chunk(grouping, states, scratch_share) }? {
                        ChunkStep::Done => {}
                        ChunkStep::Yield => return Ok(StepResult::Yield),
                        ChunkStep::Failed => {
                            self.in_batch = false;
                            return Ok(StepResult::Failed);
                        }
                    }
                }
                Progress::NotDone | Progress::DoneEarly => {
                    return Err(KernelError::invalid("unexpected horizon driver progress"));
                }
            }
        }
        Ok(StepResult::Yield)
    }

    pub fn search(&mut self) -> Option<(usize, &mut TableSearch)> {
        self.horizon.search()
    }

    pub fn search_ref(&self) -> Option<(usize, &TableSearch)> {
        self.horizon.search_ref()
    }

    pub fn close_frames(&mut self) {
        self.horizon.close_frames();
    }

    pub fn failure(&self) -> Option<&CellError> {
        self.failure.records().first()
    }

    pub fn rows_read(&self) -> u64 {
        self.horizon.rows_read()
    }

    pub fn expanded_rows(&self) -> u64 {
        self.expanded_rows
    }

    pub fn filtered_rows(&self) -> u64 {
        self.filtered_rows
    }

    fn advance_tokens(&mut self, count: usize) -> KernelResult<u64> {
        if self.is_single_driver {
            let first = self.flat_token;
            self.flat_token = first
                .checked_add(count as u64)
                .ok_or_else(|| KernelError::query("horizon aggregate token overflow"))?;
            return Ok(first);
        }
        let first = self.morsel_rows;
        let next = first
            .checked_add(count as u64)
            .ok_or_else(|| KernelError::query("horizon aggregate token overflow"))?;
        if self.reads_tokens && next > (1u64 << 32) {
            return Err(KernelError::query(
                "horizon aggregate expanded morsel exceeds 2^32 row token limit",
            ));
        }
        self.morsel_rows = next;
        Ok(((self.morsel as u64) << 32) | (first & 0xFFFF_FFFF))
    }

    /// # Safety
    /// The error's message bytes are readable.
    unsafe fn record_failure(&mut self, error: CellError) -> KernelResult<()> {
        self.failure.clear();
        // SAFETY: forwarded to the caller.
        unsafe { self.failure.push(error) }
    }

    /// Resumes optional post-horizon stages over the active chunk and pushes surviving rows into
    /// the configured sink. Yields cooperatively ([`ChunkStep::Yield`]) when `filter_next` or
    /// `evaluate_own` hits `MAX_EFFORT`, and returns [`ChunkStep::Failed`] when a [`CellError`]
    /// was recorded in `self.failure`.
    ///
    /// # Safety
    /// `self.cur_cols` references live chunk / filter-batch / state-output columns and `states`
    /// are open for this execution.
    unsafe fn resume_chunk(
        &mut self,
        grouping: &HorizonGrouping,
        states: &mut [&mut State],
        scratch_share: usize,
    ) -> KernelResult<ChunkStep> {
        let mut pending = self
            .pending_chunk
            .take()
            .ok_or_else(|| KernelError::invalid("missing pending horizon chunk"))?;

        while pending.stage_idx < self.stages.len() {
            match &self.stages[pending.stage_idx] {
                Stage::Filter { state_slot, batch_idx } => {
                    let state_slot = *state_slot;
                    let batch_idx = *batch_idx;
                    let state = &mut *states[state_slot];
                    let sel = room_for(pending.cur_rows, &mut self.sel_buf)?;
                    // SAFETY: forwarded to the caller.
                    pending.filter_done = unsafe {
                        state.filter_next::<false>(
                            &self.cur_cols,
                            pending.cur_rows,
                            scratch_share,
                            Known::default(),
                            pending.filter_done,
                            sel,
                        )
                    }?;
                    if let Some(&err) = state.errors().first() {
                        // SAFETY: error lives in `state.own` during this call.
                        unsafe { self.record_failure(err) }?;
                        return Ok(ChunkStep::Failed);
                    }
                    if pending.filter_done.tested < pending.cur_rows {
                        self.pending_chunk = Some(pending);
                        return Ok(ChunkStep::Yield);
                    }
                    let passed = pending.filter_done.passed;
                    pending.filter_done = Filtered::default();
                    if passed == 0 {
                        return Ok(ChunkStep::Done);
                    }
                    if passed < pending.cur_rows {
                        if !pending.has_filter {
                            self.orig_rows.clear();
                            self.orig_rows.extend_from_slice(&self.sel_buf[..passed])?;
                            pending.has_filter = true;
                        } else {
                            for i in 0..passed {
                                let pick = self.sel_buf[i] as usize;
                                self.orig_rows[i] = self.orig_rows[pick];
                            }
                            self.orig_rows.truncate(passed);
                        }
                        let fb = &mut self.filter_batches[batch_idx];
                        fb.clear();
                        fb.copy_rows(&self.sel_buf[..passed])?;
                        for col in self.cur_cols.iter() {
                            // SAFETY: `sel_buf[..passed]` are valid indices in `0..pending.cur_rows`.
                            unsafe { fb.select(col) }?;
                        }
                        fb.end(passed, None)?;
                        self.cur_cols.clear();
                        self.cur_cols.extend_from_slice(fb.columns())?;
                        pending.cur_rows = passed;
                    }
                    pending.stage_idx += 1;
                }
                Stage::Project { state_slot, columns } => {
                    if let Some(slot) = *state_slot {
                        let state = &mut *states[slot];
                        let options = Options {
                            first: pending.project_first,
                            share: scratch_share,
                            ..Options::default()
                        };
                        // SAFETY: forwarded to the caller.
                        pending.project_first = unsafe {
                            state.evaluate_own(&self.cur_cols, pending.cur_rows, options)
                        }?;
                        if let Some(&err) = state.values().failure() {
                            // SAFETY: error lives in `state.own` during this call.
                            unsafe { self.record_failure(err) }?;
                            return Ok(ChunkStep::Failed);
                        }
                        if pending.project_first < pending.cur_rows {
                            self.pending_chunk = Some(pending);
                            return Ok(ChunkStep::Yield);
                        }
                        pending.project_first = 0;
                        self.next_cols.clear();
                        for &col_spec in columns.iter() {
                            let desc = if col_spec < 0 {
                                let root = !col_spec as usize;
                                let out = state.outputs().get(root).ok_or_else(|| {
                                    KernelError::invalid("missing expression root output")
                                })?;
                                let ty = state.root_type(root).ok_or_else(|| {
                                    KernelError::invalid("missing expression root type")
                                })?;
                                out.column(ty)
                            } else {
                                *self.cur_cols.get(col_spec as usize).ok_or_else(|| {
                                    KernelError::invalid("missing stage input column")
                                })?
                            };
                            self.next_cols.push(desc)?;
                        }
                    } else {
                        self.next_cols.clear();
                        for &col_spec in columns.iter() {
                            let idx = usize::try_from(col_spec).map_err(|_| {
                                KernelError::invalid(
                                    "column-selection projection cannot reference computed root",
                                )
                            })?;
                            let desc = *self.cur_cols.get(idx).ok_or_else(|| {
                                KernelError::invalid("missing stage input column")
                            })?;
                            self.next_cols.push(desc)?;
                        }
                    }
                    std::mem::swap(&mut self.cur_cols, &mut self.next_cols);
                    pending.stage_idx += 1;
                }
            }
        }

        let cur_rows = pending.cur_rows;
        self.filtered_rows = self.filtered_rows.saturating_add(cur_rows as u64);

        let tokens = if pending.has_filter && self.reads_tokens {
            self.filtered_tokens.clear();
            self.filtered_tokens.reserve(cur_rows)?;
            for &orig in self.orig_rows.iter() {
                self.filtered_tokens
                    .push(pending.base_token + orig as u64)?;
            }
            Tokens::Each(&self.filtered_tokens)
        } else {
            Tokens::From(pending.base_token)
        };

        let input = GroupInput {
            columns: &self.cur_cols,
            rows: cur_rows,
            tokens,
            lasting: &[],
        };

        match (&mut self.sink, &grouping.inner) {
            (SinkDriver::Standard(driver), GroupingInner::Standard(group)) => {
                // SAFETY: `self.cur_cols` stays valid for the duration of `push`.
                let progress = unsafe { driver.push(group, &input) }?;
                if progress == Progress::Failed {
                    if let Some(&err) = driver.failure() {
                        // SAFETY: error lives in `driver` during this call.
                        unsafe { self.record_failure(err) }?;
                        return Ok(ChunkStep::Failed);
                    }
                    return Err(KernelError::invalid(
                        "group driver failed without an error record",
                    ));
                }
                Ok(ChunkStep::Done)
            }
            (SinkDriver::Direct(driver), GroupingInner::Direct(_)) => {
                let selected = pending.has_filter.then_some(self.orig_rows.as_slice());
                // SAFETY: `self.cur_cols` stays valid for the duration of `push`.
                if let Some(err) = unsafe { driver.push(&input, pending.grid, selected) }? {
                    // SAFETY: error bytes live in `self.cur_cols` / `chunk_batch` during this call.
                    unsafe { self.record_failure(err) }?;
                    return Ok(ChunkStep::Failed);
                }
                Ok(ChunkStep::Done)
            }
            _ => Err(KernelError::invalid(
                "horizon aggregate driver mode does not match grouping mode",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::agg::create::Function;
    use crate::kernel::expr::program::Program;
    use crate::kernel::expr::tests::Writer;
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::group::AggregateCall;
    use crate::kernel::held::Held;
    use crate::kernel::join::KeyColumn;
    use crate::kernel::time::dense;
    use crate::kernel::time::ffi::joins::{
        qdb_time_begin_horizon_agg, qdb_time_begin_horizon_agg_morsel,
        qdb_time_create_horizon_agg_driver, qdb_time_create_horizon_agg_grouping,
        qdb_time_destroy_horizon_agg_driver, qdb_time_destroy_horizon_agg_grouping,
        qdb_time_finish_horizon_agg, qdb_time_horizon_agg_parts, qdb_time_horizon_agg_reader_next,
        qdb_time_merge_horizon_agg, qdb_time_next_horizon_agg_round,
        qdb_time_renew_horizon_agg_driver, qdb_time_renew_horizon_agg_grouping,
        qdb_time_step_horizon_agg, HorizonAggHandle, HorizonAggStageDesc, SideDesc,
    };
    use crate::kernel::time::ffi::qdb_time_desc_size;
    use crate::kernel::time::horizon::HorizonSide;
    use crate::kernel::time::right::{Right, RightDriver, RightParts, RightSpec};
    use crate::kernel::time::side::Side;
    use crate::kernel::BATCH_ROWS;

    fn build_collected_right(
        keys: &[i32],
        times: &[i64],
        prices: &[f64],
        allocator: &QdbAllocator,
    ) -> (Arc<RightSpec, QdbAllocator>, Right) {
        let key_cols = [KeyColumn {
            ty: SqlType::INT,
            build: 0,
            probe: 1,
            is_null_equal: true,
        }];
        let out_cols = [(2u32, SqlType::DOUBLE)];
        let spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &key_cols,
                    columns: 3,
                    time: (1, SqlType::TIMESTAMP_MICRO),
                    output: &out_cols,
                    dense: &[],
                },
                allocator,
            )
            .unwrap(),
            allocator.clone(),
        )
        .unwrap();
        let right = Right::new(Arc::clone(&spec), keys.len() as u64, 1, allocator).unwrap();
        let mut driver = RightDriver::new(Arc::clone(&spec), 0, allocator).unwrap();
        let cols = [
            dense(SqlType::INT, keys),
            dense(SqlType::TIMESTAMP_MICRO, times),
            dense(SqlType::DOUBLE, prices),
        ];
        let lasting = [0u8; 3];
        if !keys.is_empty() {
            assert!(unsafe {
                driver
                    .push(&right, &cols, keys.len(), Tokens::From(0), &lasting)
                    .unwrap()
            });
        }
        right.finish(&mut driver).unwrap();
        loop {
            let tasks = unsafe { right.next_round(&[0, 0, 0]).unwrap() };
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                right.merge(&mut driver, task).unwrap();
            }
        }
        (spec, right)
    }

    fn make_horizon_spec(
        offsets: &[i64],
        right_spec: Arc<RightSpec, QdbAllocator>,
        allocator: &QdbAllocator,
    ) -> Arc<HorizonSpec, QdbAllocator> {
        let sides = [HorizonSide::Collected(right_spec, None)];
        Arc::try_new_in(
            HorizonSpec::new((0, SqlType::TIMESTAMP_MICRO), offsets, &sides, allocator).unwrap(),
            allocator.clone(),
        )
        .unwrap()
    }

    fn read_all_rows(grouping: &HorizonGrouping, allocator: &QdbAllocator) -> Vec<Vec<i64>> {
        let mut reader = GroupReader::new(Arc::clone(grouping.spec()), None, allocator).unwrap();
        let mut batch = RowBatch::new(allocator);
        let mut out = Vec::new();
        for part in 0..grouping.parts().unwrap() {
            reader.begin(part);
            loop {
                let progress = unsafe { grouping.read_next(&mut reader, &mut batch).unwrap() };
                let rows = batch.rows();
                let cols = batch.columns();
                for r in 0..rows {
                    let mut row = Vec::with_capacity(cols.len());
                    for col in cols {
                        if col.ty == SqlType::LONG.code() {
                            let v = unsafe { *(col.data as *const i64).add(r) };
                            row.push(v);
                        } else if col.ty == SqlType::INT.code() {
                            let v = unsafe { *(col.data as *const i32).add(r) };
                            row.push(v as i64);
                        } else if col.ty == SqlType::DOUBLE.code() {
                            let v = unsafe { *(col.data as *const f64).add(r) };
                            row.push(v.to_bits() as i64);
                        }
                    }
                    out.push(row);
                }
                if progress != Progress::HasOutput {
                    break;
                }
            }
        }
        out
    }

    fn drain_driver(
        grouping: &HorizonGrouping,
        driver: &mut HorizonAggDriver,
        rights: &[HorizonRight],
        states: &mut [&mut State],
        chunk_batch: &mut RowBatch,
    ) -> (StepResult, usize) {
        let mut yields = 0;
        loop {
            let step = unsafe {
                driver
                    .step(grouping, rights, states, 0, chunk_batch)
                    .unwrap()
            };
            match step {
                StepResult::Yield => yields += 1,
                other => return (other, yields),
            }
        }
    }

    fn complete_grouping(grouping: &HorizonGrouping, drivers: &mut [HorizonAggDriver]) {
        for d in drivers.iter_mut() {
            grouping.finish(d).unwrap();
        }
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            for t in 0..tasks {
                grouping.merge(&mut drivers[t % drivers.len()], t).unwrap();
            }
        }
    }

    #[test]
    fn direct_single_ungrouped_and_empty_master() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let (r_spec, right) =
            build_collected_right(&[1, 1, 2], &[100, 200, 150], &[10.0, 20.0, 30.0], &alloc);
        let h_spec = make_horizon_spec(&[0, 100], r_spec, &alloc);

        // Master cols: [0: ts, 1: key], Horizon cols: [2: offset, 3: h_ts], Slave cols: [4: price]
        let calls = [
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
                args: &[(4, SqlType::DOUBLE)],
                result: SqlType::DOUBLE,
                params: &[],
                condition: None,
                position: 0,
            },
        ];
        let g_spec =
            Arc::try_new_in(GroupSpec::new(&[], &calls, &alloc).unwrap(), alloc.clone()).unwrap();

        // 1. Empty master -> Mode A0 emits 1 row: (count=0, sum=NaN)
        let grouping = HorizonGrouping::new(
            Arc::clone(&g_spec),
            Arc::clone(&h_spec),
            SinkMode::DirectSingle,
            1,
            &alloc,
        )
        .unwrap();
        let mut driver = HorizonAggDriver::new(
            Arc::clone(&h_spec),
            Arc::clone(&g_spec),
            SinkMode::DirectSingle,
            2,
            &[],
            &alloc,
        )
        .unwrap();
        complete_grouping(&grouping, std::slice::from_mut(&mut driver));
        let rows = read_all_rows(&grouping, &alloc);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], 0);
        assert!(f64::from_bits(rows[0][1] as u64).is_nan());

        // 2. Non-empty master after renew -> (count=4, sum=10+20+NULL+30 = 60.0)
        let mut grouping = grouping;
        let mut excess = Excess::new(0);
        grouping.renew(1, &mut excess);
        driver.renew(&mut grouping, &mut excess);

        let m_ts = [100i64, 100];
        let m_key = [1i32, 2];
        let m_cols = [
            dense(SqlType::TIMESTAMP_MICRO, &m_ts),
            dense(SqlType::INT, &m_key),
        ];
        let rights = [HorizonRight::Collected(&right)];
        let mut chunk_batch = RowBatch::new(&alloc);
        driver.begin_morsel(0, 0, true, true).unwrap();
        unsafe { driver.begin(&rights, &m_cols, 2).unwrap() };
        let (res, _) = drain_driver(&grouping, &mut driver, &rights, &mut [], &mut chunk_batch);
        assert_eq!(res, StepResult::Done);
        assert_eq!(driver.expanded_rows(), 4);
        assert_eq!(driver.filtered_rows(), 4);
        complete_grouping(&grouping, std::slice::from_mut(&mut driver));
        let rows = read_all_rows(&grouping, &alloc);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], 4);
        assert_eq!(f64::from_bits(rows[0][1] as u64), 60.0);
    }

    #[test]
    fn direct_offset_k1_k5_k300_and_empty_master() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let (r_spec, right) =
            build_collected_right(&[1, 1, 1], &[100, 150, 200], &[10.0, 25.0, 40.0], &alloc);

        for &k in &[1usize, 5, 300] {
            let offsets: Vec<i64> = (0..k as i64).map(|i| i * 10).collect();
            let h_spec = make_horizon_spec(&offsets, Arc::clone(&r_spec), &alloc);
            let calls = [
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
                    args: &[(4, SqlType::DOUBLE)],
                    result: SqlType::DOUBLE,
                    params: &[],
                    condition: None,
                    position: 0,
                },
            ];
            let g_spec = Arc::try_new_in(
                GroupSpec::new(&[(2, SqlType::LONG)], &calls, &alloc).unwrap(),
                alloc.clone(),
            )
            .unwrap();

            // Empty master -> 0 rows
            let mut grouping = HorizonGrouping::new(
                Arc::clone(&g_spec),
                Arc::clone(&h_spec),
                SinkMode::DirectOffset,
                2,
                &alloc,
            )
            .unwrap();
            let d0 = HorizonAggDriver::new(
                Arc::clone(&h_spec),
                Arc::clone(&g_spec),
                SinkMode::DirectOffset,
                2,
                &[],
                &alloc,
            )
            .unwrap();
            let mut d1 = HorizonAggDriver::new(
                Arc::clone(&h_spec),
                Arc::clone(&g_spec),
                SinkMode::DirectOffset,
                2,
                &[],
                &alloc,
            )
            .unwrap();
            complete_grouping(&grouping, &mut [d0]);
            assert_eq!(read_all_rows(&grouping, &alloc).len(), 0);

            // Re-create driver 0 and run 2 drivers in parallel
            let mut excess = Excess::new(0);
            grouping.renew(2, &mut excess);
            let mut d0 = HorizonAggDriver::new(
                Arc::clone(&h_spec),
                Arc::clone(&g_spec),
                SinkMode::DirectOffset,
                2,
                &[],
                &alloc,
            )
            .unwrap();
            d1.renew(&mut grouping, &mut excess);

            let rights = [HorizonRight::Collected(&right)];
            let mut cb0 = RowBatch::new(&alloc);
            let mut cb1 = RowBatch::new(&alloc);
            let m0_ts = [100i64];
            let m0_k = [1i32];
            let m0_cols = [
                dense(SqlType::TIMESTAMP_MICRO, &m0_ts),
                dense(SqlType::INT, &m0_k),
            ];
            let m1_ts = [110i64];
            let m1_k = [1i32];
            let m1_cols = [
                dense(SqlType::TIMESTAMP_MICRO, &m1_ts),
                dense(SqlType::INT, &m1_k),
            ];
            d0.begin_morsel(0, 0, false, false).unwrap();
            d1.begin_morsel(1, 1, false, false).unwrap();
            unsafe { d0.begin(&rights, &m0_cols, 1).unwrap() };
            unsafe { d1.begin(&rights, &m1_cols, 1).unwrap() };
            assert_eq!(
                drain_driver(&grouping, &mut d0, &rights, &mut [], &mut cb0).0,
                StepResult::Done
            );
            assert_eq!(
                drain_driver(&grouping, &mut d1, &rights, &mut [], &mut cb1).0,
                StepResult::Done
            );
            complete_grouping(&grouping, &mut [d0, d1]);
            let rows = read_all_rows(&grouping, &alloc);
            assert_eq!(rows.len(), k);
            for (i, row) in rows.iter().enumerate() {
                assert_eq!(row[0], offsets[i], "must be ascending h.offset order");
                assert_eq!(row[1], 2);
                let expected = [100i64 + offsets[i], 110 + offsets[i]]
                    .iter()
                    .map(|&t| {
                        if t >= 200 {
                            40.0
                        } else if t >= 150 {
                            25.0
                        } else {
                            10.0
                        }
                    })
                    .sum::<f64>();
                assert_eq!(f64::from_bits(row[2] as u64), expected);
            }
        }
    }

    #[test]
    fn filter_short_circuits_fallible_project_and_omits_unseen_offsets() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        // Right rows: price=0 (tag='x') at t=100, price=4 (tag='5') at t=200.
        let key_cols = [KeyColumn {
            ty: SqlType::INT,
            build: 0,
            probe: 1,
            is_null_equal: true,
        }];
        let out_cols = [(2u32, SqlType::DOUBLE), (3u32, SqlType::CHAR)];
        let r_spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &key_cols,
                    columns: 4,
                    time: (1, SqlType::TIMESTAMP_MICRO),
                    output: &out_cols,
                    dense: &[],
                },
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let right = Right::new(Arc::clone(&r_spec), 2, 1, &alloc).unwrap();
        let mut r_driver = RightDriver::new(Arc::clone(&r_spec), 0, &alloc).unwrap();
        let r_k = [1i32, 1];
        let r_t = [100i64, 200];
        let r_p = [0.0f64, 4.0];
        let r_c = [b'x' as u16, b'5' as u16];
        let r_cols = [
            dense(SqlType::INT, &r_k),
            dense(SqlType::TIMESTAMP_MICRO, &r_t),
            dense(SqlType::DOUBLE, &r_p),
            dense(SqlType::CHAR, &r_c),
        ];
        unsafe {
            r_driver
                .push(&right, &r_cols, 2, Tokens::From(0), &[0; 4])
                .unwrap();
        }
        right.finish(&mut r_driver).unwrap();
        while unsafe { right.next_round(&[0; 4]) }.unwrap() > 0 {
            right.merge(&mut r_driver, 0).unwrap();
        }

        // Offsets 0 (matches price=0, tag='x' -> filtered out!), 100 (matches price=4, tag='5' -> passes!).
        let h_spec = make_horizon_spec(&[0, 100], r_spec, &alloc);

        // Horizon output cols: [0: m_ts, 1: m_k, 2: h.offset, 3: h.ts, 4: price, 5: tag(CHAR)]
        // Filter program: 0.0 < col[4] (price > 0.0)
        let mut fw = Writer::default();
        let p_col = fw.column(4, SqlType::DOUBLE);
        let zero = fw.constant(SqlType::DOUBLE, &0.0f64.to_le_bytes());
        let gt = fw.call("LT_DOUBLE", SqlType::BOOLEAN, &[zero, p_col]);
        fw.root(gt);
        let filter_prog = Arc::try_new_in(
            Program::parse(&fw.bytes(), alloc.clone()).unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let mut filter_state = State::new(filter_prog, Tier::detect(), alloc.clone()).unwrap();
        filter_state.open().unwrap();

        // Project program: CAST(col[5] (CHAR) AS LONG) -> InconvertibleChar CellError on 'x'!
        let mut pw = Writer::default();
        let c_col = pw.column(5, SqlType::CHAR);
        let c_long = pw.call("CAST", SqlType::LONG, &[c_col]);
        pw.root(c_long);
        let proj_prog = Arc::try_new_in(
            Program::parse(&pw.bytes(), alloc.clone()).unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let mut proj_state = State::new(proj_prog, Tier::detect(), alloc.clone()).unwrap();
        proj_state.open().unwrap();

        // GroupSpec reads offset (col 0 after Project) and SUM(computed col 1).
        let calls = [AggregateCall {
            function: Function::Sum,
            args: &[(1, SqlType::LONG)],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let g_spec = Arc::try_new_in(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, &alloc).unwrap(),
            alloc.clone(),
        )
        .unwrap();

        // Stages: [Filter(slot 0), Project(slot 1, cols=[2 (h.offset), !0 (CAST(tag AS LONG))])]
        let proj_cols = [2i32, !0i32];
        let stages = [
            StageSpec::Filter { state_slot: 0 },
            StageSpec::Project { state_slot: Some(1), columns: &proj_cols },
        ];

        let grouping = HorizonGrouping::new(
            Arc::clone(&g_spec),
            Arc::clone(&h_spec),
            SinkMode::DirectOffset,
            1,
            &alloc,
        )
        .unwrap();
        let mut driver = HorizonAggDriver::new(
            Arc::clone(&h_spec),
            Arc::clone(&g_spec),
            SinkMode::DirectOffset,
            2,
            &stages,
            &alloc,
        )
        .unwrap();

        let m_ts = [100i64];
        let m_k = [1i32];
        let m_cols = [
            dense(SqlType::TIMESTAMP_MICRO, &m_ts),
            dense(SqlType::INT, &m_k),
        ];
        let rights = [HorizonRight::Collected(&right)];
        let mut chunk_batch = RowBatch::new(&alloc);
        driver.begin_morsel(0, 0, false, true).unwrap();
        unsafe { driver.begin(&rights, &m_cols, 1).unwrap() };
        let mut states = [&mut filter_state, &mut proj_state];
        let (res, _) = drain_driver(
            &grouping,
            &mut driver,
            &rights,
            &mut states,
            &mut chunk_batch,
        );
        assert_eq!(res, StepResult::Done);
        assert_eq!(driver.expanded_rows(), 2);
        assert_eq!(driver.filtered_rows(), 1);
        complete_grouping(&grouping, std::slice::from_mut(&mut driver));
        let rows = read_all_rows(&grouping, &alloc);
        // Offset 0 was completely filtered out -> omitted! Only offset 100 (CAST('5' AS LONG) = 5) emitted.
        assert_eq!(rows, vec![vec![100, 5]]);

        // Now run WITHOUT the filter -> CAST('x' AS LONG) must produce StepResult::Failed with CellError!
        let grouping2 = HorizonGrouping::new(
            Arc::clone(&g_spec),
            Arc::clone(&h_spec),
            SinkMode::DirectOffset,
            1,
            &alloc,
        )
        .unwrap();
        let stages_no_filter = [StageSpec::Project { state_slot: Some(0), columns: &proj_cols }];
        let mut driver2 = HorizonAggDriver::new(
            Arc::clone(&h_spec),
            Arc::clone(&g_spec),
            SinkMode::DirectOffset,
            2,
            &stages_no_filter,
            &alloc,
        )
        .unwrap();
        driver2.begin_morsel(0, 0, false, true).unwrap();
        unsafe { driver2.begin(&rights, &m_cols, 1).unwrap() };
        let mut states2 = [&mut proj_state];
        let (res2, _) = drain_driver(
            &grouping2,
            &mut driver2,
            &rights,
            &mut states2,
            &mut chunk_batch,
        );
        assert_eq!(res2, StepResult::Failed);
        assert!(driver2.failure().is_some());
    }

    #[test]
    fn deterministic_tokens_across_out_of_order_morsels_and_filter() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let (r_spec, right) = build_collected_right(
            &[1, 1, 1, 1],
            &[100, 200, 300, 400],
            &[1.0, 2.0, 3.0, 4.0],
            &alloc,
        );
        let h_spec = make_horizon_spec(&[0, 100], r_spec, &alloc);

        // Filter: price != 2.0 (keeps 1.0, 3.0, 4.0)
        let mut fw = Writer::default();
        let p_col = fw.column(4, SqlType::DOUBLE);
        let two = fw.constant(SqlType::DOUBLE, &2.0f64.to_le_bytes());
        let ne = fw.call_flags(
            "EQ_DOUBLE",
            crate::kernel::expr::program::flags::NEGATED,
            SqlType::BOOLEAN,
            &[p_col, two],
        );
        fw.root(ne);
        let filter_prog = Arc::try_new_in(
            Program::parse(&fw.bytes(), alloc.clone()).unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let mut f0 = State::new(Arc::clone(&filter_prog), Tier::detect(), alloc.clone()).unwrap();
        let mut f1 = State::new(filter_prog, Tier::detect(), alloc.clone()).unwrap();
        f0.open().unwrap();
        f1.open().unwrap();

        let calls = [
            AggregateCall {
                function: Function::First,
                args: &[(4, SqlType::DOUBLE)],
                result: SqlType::DOUBLE,
                params: &[],
                condition: None,
                position: 0,
            },
            AggregateCall {
                function: Function::Last,
                args: &[(4, SqlType::DOUBLE)],
                result: SqlType::DOUBLE,
                params: &[],
                condition: None,
                position: 0,
            },
        ];
        let g_spec = Arc::try_new_in(
            GroupSpec::new(&[(2, SqlType::LONG)], &calls, &alloc).unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let stages = [StageSpec::Filter { state_slot: 0 }];

        let grouping = HorizonGrouping::new(
            Arc::clone(&g_spec),
            Arc::clone(&h_spec),
            SinkMode::DirectOffset,
            2,
            &alloc,
        )
        .unwrap();
        let mut d0 = HorizonAggDriver::new(
            Arc::clone(&h_spec),
            Arc::clone(&g_spec),
            SinkMode::DirectOffset,
            2,
            &stages,
            &alloc,
        )
        .unwrap();
        let mut d1 = HorizonAggDriver::new(
            Arc::clone(&h_spec),
            Arc::clone(&g_spec),
            SinkMode::DirectOffset,
            2,
            &stages,
            &alloc,
        )
        .unwrap();

        let rights = [HorizonRight::Collected(&right)];
        let mut cb0 = RowBatch::new(&alloc);
        let mut cb1 = RowBatch::new(&alloc);

        // Process morsel 1 (ts=300) on driver 1 BEFORE morsel 0 (ts=100) on driver 0!
        let m1_ts = [300i64];
        let m1_k = [1i32];
        let m1_cols = [
            dense(SqlType::TIMESTAMP_MICRO, &m1_ts),
            dense(SqlType::INT, &m1_k),
        ];
        d1.begin_morsel(1, 1, false, false).unwrap();
        unsafe { d1.begin(&rights, &m1_cols, 1).unwrap() };
        assert_eq!(
            drain_driver(&grouping, &mut d1, &rights, &mut [&mut f1], &mut cb1).0,
            StepResult::Done
        );

        let m0_ts = [100i64];
        let m0_k = [1i32];
        let m0_cols = [
            dense(SqlType::TIMESTAMP_MICRO, &m0_ts),
            dense(SqlType::INT, &m0_k),
        ];
        d0.begin_morsel(0, 0, false, false).unwrap();
        unsafe { d0.begin(&rights, &m0_cols, 1).unwrap() };
        assert_eq!(
            drain_driver(&grouping, &mut d0, &rights, &mut [&mut f0], &mut cb0).0,
            StepResult::Done
        );

        // Finish driver 1 BEFORE driver 0 to verify merge order independence!
        grouping.finish(&mut d1).unwrap();
        grouping.finish(&mut d0).unwrap();
        while grouping.next_round().unwrap() > 0 {
            grouping.merge(&mut d0, 0).unwrap();
        }
        let rows = read_all_rows(&grouping, &alloc);
        // Offset 0: morsel 0 -> 1.0 (kept), morsel 1 -> 3.0 (kept) => first=1.0, last=3.0
        // Offset 100: morsel 0 -> 2.0 (dropped!), morsel 1 -> 4.0 (kept) => first=4.0, last=4.0
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], 0);
        assert_eq!(f64::from_bits(rows[0][1] as u64), 1.0);
        assert_eq!(f64::from_bits(rows[0][2] as u64), 3.0);
        assert_eq!(rows[1][0], 100);
        assert_eq!(f64::from_bits(rows[1][1] as u64), 4.0);
        assert_eq!(f64::from_bits(rows[1][2] as u64), 4.0);
    }

    #[test]
    fn yield_preemption_and_rejects_removed_hash_mode() {
        assert!(SinkMode::from_code(2).is_err());

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let (r_spec, right) = build_collected_right(&[1, 2], &[100, 100], &[10.0, 20.0], &alloc);
        // K = 200 offsets * 1000 master rows = 200_000 expanded rows => > 64 chunks (BATCH_ROWS=2048)!
        let offsets: Vec<i64> = (0..200).collect();
        let h_spec = make_horizon_spec(&offsets, r_spec, &alloc);

        let calls = [AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let g_spec = Arc::try_new_in(
            GroupSpec::new(&[(2, SqlType::LONG)], &calls, &alloc).unwrap(),
            alloc.clone(),
        )
        .unwrap();

        let grouping = HorizonGrouping::new(
            Arc::clone(&g_spec),
            Arc::clone(&h_spec),
            SinkMode::DirectOffset,
            1,
            &alloc,
        )
        .unwrap();
        let mut driver = HorizonAggDriver::new(
            Arc::clone(&h_spec),
            Arc::clone(&g_spec),
            SinkMode::DirectOffset,
            2,
            &[],
            &alloc,
        )
        .unwrap();

        let n = BATCH_ROWS.min(1000);
        let m_ts = vec![100i64; n];
        let m_k: Vec<i32> = (0..n).map(|i| if i % 2 == 0 { 1 } else { 2 }).collect();
        let m_cols = [
            dense(SqlType::TIMESTAMP_MICRO, &m_ts),
            dense(SqlType::INT, &m_k),
        ];
        let rights = [HorizonRight::Collected(&right)];
        let mut chunk_batch = RowBatch::new(&alloc);
        driver.begin_morsel(0, 0, false, true).unwrap();
        unsafe { driver.begin(&rights, &m_cols, n).unwrap() };
        let (res, yields) =
            drain_driver(&grouping, &mut driver, &rights, &mut [], &mut chunk_batch);
        assert_eq!(res, StepResult::Done);
        assert!(
            yields >= 1,
            "expected cooperative Yield after MAX_CHUNKS_PER_STEP chunks"
        );
        assert_eq!(driver.expanded_rows(), (n * 200) as u64);
        complete_grouping(&grouping, std::slice::from_mut(&mut driver));
        let rows = read_all_rows(&grouping, &alloc);
        assert_eq!(rows.len(), 200);
        for row in rows {
            assert_eq!(row[1], n as i64);
        }
    }

    #[test]
    fn oom_breach_leaks_zero_bytes_all_modes() {
        for mode in [SinkMode::DirectSingle, SinkMode::DirectOffset] {
            for limit in [256usize, 1_024, 4_096, 16_384, 65_536] {
                let tas = TestAllocatorState::new();
                tas.set_mem_rss_limit(limit);
                {
                    let alloc = tas.allocator();
                    let run = (|| -> KernelResult<()> {
                        let key_cols = [KeyColumn {
                            ty: SqlType::INT,
                            build: 0,
                            probe: 1,
                            is_null_equal: true,
                        }];
                        let out_cols = [(2u32, SqlType::DOUBLE)];
                        let r_spec = Arc::try_new_in(
                            RightSpec::new(
                                RightParts {
                                    keys: &key_cols,
                                    columns: 3,
                                    time: (1, SqlType::TIMESTAMP_MICRO),
                                    output: &out_cols,
                                    dense: &[],
                                },
                                &alloc,
                            )?,
                            alloc.clone(),
                        )?;
                        let right = Right::new(Arc::clone(&r_spec), 4, 1, &alloc)?;
                        let mut rd = RightDriver::new(Arc::clone(&r_spec), 0, &alloc)?;
                        let rk = [1i32, 2];
                        let rt = [100i64, 200];
                        let rp = [10.0f64, 20.0];
                        let rcols = [
                            dense(SqlType::INT, &rk),
                            dense(SqlType::TIMESTAMP_MICRO, &rt),
                            dense(SqlType::DOUBLE, &rp),
                        ];
                        unsafe { rd.push(&right, &rcols, 2, Tokens::From(0), &[0; 3]) }?;
                        right.finish(&mut rd)?;
                        while unsafe { right.next_round(&[0, 0, 0]) }? > 0 {
                            right.merge(&mut rd, 0)?;
                        }
                        let offsets: Vec<i64> = (0..16).collect();
                        let h_spec = Arc::try_new_in(
                            HorizonSpec::new(
                                (0, SqlType::TIMESTAMP_MICRO),
                                &offsets,
                                &[HorizonSide::Collected(r_spec, None)],
                                &alloc,
                            )?,
                            alloc.clone(),
                        )?;
                        let calls = [AggregateCall {
                            function: Function::Sum,
                            args: &[(4, SqlType::DOUBLE)],
                            result: SqlType::DOUBLE,
                            params: &[],
                            condition: None,
                            position: 0,
                        }];
                        let keys: &[(u32, SqlType)] = match mode {
                            SinkMode::DirectSingle => &[],
                            SinkMode::DirectOffset => &[(2, SqlType::LONG)],
                        };
                        let g_spec =
                            Arc::try_new_in(GroupSpec::new(keys, &calls, &alloc)?, alloc.clone())?;
                        let grouping = HorizonGrouping::new(
                            Arc::clone(&g_spec),
                            Arc::clone(&h_spec),
                            mode,
                            1,
                            &alloc,
                        )?;
                        let mut driver = HorizonAggDriver::new(
                            Arc::clone(&h_spec),
                            Arc::clone(&g_spec),
                            mode,
                            2,
                            &[],
                            &alloc,
                        )?;
                        let mts = [100i64, 200];
                        let mk = [1i32, 2];
                        let mcols = [
                            dense(SqlType::TIMESTAMP_MICRO, &mts),
                            dense(SqlType::INT, &mk),
                        ];
                        let rights = [HorizonRight::Collected(&right)];
                        let mut cb = RowBatch::new(&alloc);
                        driver.begin_morsel(0, 0, mode == SinkMode::DirectSingle, true)?;
                        unsafe { driver.begin(&rights, &mcols, 2) }?;
                        while unsafe { driver.step(&grouping, &rights, &mut [], 0, &mut cb) }?
                            == StepResult::Yield
                        {}
                        grouping.finish(&mut driver)?;
                        while grouping.next_round()? > 0 {
                            grouping.merge(&mut driver, 0)?;
                        }
                        let mut reader = GroupReader::new(g_spec, None, &alloc)?;
                        for p in 0..grouping.parts()? {
                            reader.begin(p);
                            while unsafe { grouping.read_next(&mut reader, &mut cb) }?
                                == Progress::HasOutput
                            {}
                        }
                        Ok(())
                    })();
                    let _ = run;
                }
                assert_eq!(
                    tas.rss_mem_used(),
                    0,
                    "memory leak on OOM [mode={mode:?}, limit={limit}]"
                );
            }
        }
    }

    #[test]
    fn string_agg_max_bytes_limit_enforced_in_direct_offset() {
        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            let key_cols = [KeyColumn {
                ty: SqlType::INT,
                build: 0,
                probe: 1,
                is_null_equal: true,
            }];
            let out_cols = [(2u32, SqlType::VARCHAR)];
            let r_spec = Arc::try_new_in(
                RightSpec::new(
                    RightParts {
                        keys: &key_cols,
                        columns: 3,
                        time: (1, SqlType::TIMESTAMP_MICRO),
                        output: &out_cols,
                        dense: &[],
                    },
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let right = Right::new(Arc::clone(&r_spec), 2, 1, &alloc).unwrap();
            let mut r_driver = RightDriver::new(Arc::clone(&r_spec), 0, &alloc).unwrap();
            let rk = [1i32, 1];
            let rt = [100i64, 200];
            let texts = ["abcdef", "ghijkl"];
            let vc_aux: Vec<[u64; 2]> = texts
                .iter()
                .map(|s| [((s.len() as u64) << 4) | 2, s.as_ptr() as u64])
                .collect();
            let vc_desc = ColumnDesc {
                layout: crate::kernel::expr::input::layout::VARCHAR_SLICE,
                ty: SqlType::VARCHAR.code(),
                data: 0,
                data_size: 0,
                aux: vc_aux.as_ptr() as u64,
                aux_size: (vc_aux.len() * 16) as u64,
                index: 0,
                identity_start: 0,
                identity_step: 1,
                errors: 0,
                error_count: 0,
                symbols: 0,
                slice_pages: 0,
                slice_pages_count: 0,
            };
            let r_cols = [
                dense(SqlType::INT, &rk),
                dense(SqlType::TIMESTAMP_MICRO, &rt),
                vc_desc,
            ];
            unsafe {
                r_driver
                    .push(&right, &r_cols, 2, Tokens::From(0), &[0; 3])
                    .unwrap();
            }
            right.finish(&mut r_driver).unwrap();
            while unsafe { right.next_round(&[0; 3]) }.unwrap() > 0 {
                right.merge(&mut r_driver, 0).unwrap();
            }
            let h_spec = make_horizon_spec(&[0, 100], r_spec, &alloc);
            // 1. Single-group overflow caught eagerly during step() (two 6-byte values + ',' > 8)
            let calls_single = [AggregateCall {
                function: Function::StringAgg,
                args: &[(4, SqlType::VARCHAR)],
                result: SqlType::VARCHAR,
                params: &[',' as i64, 8, 12],
                condition: None,
                position: 12,
            }];
            let g_spec_single = Arc::try_new_in(
                GroupSpec::new(&[(2, SqlType::LONG)], &calls_single, &alloc).unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let grouping_single = HorizonGrouping::new(
                Arc::clone(&g_spec_single),
                Arc::clone(&h_spec),
                SinkMode::DirectOffset,
                1,
                &alloc,
            )
            .unwrap();
            let mut driver_single = HorizonAggDriver::new(
                Arc::clone(&h_spec),
                Arc::clone(&g_spec_single),
                SinkMode::DirectOffset,
                2,
                &[],
                &alloc,
            )
            .unwrap();
            let m_ts = [100i64, 200];
            let m_k = [1i32, 1];
            let m_cols = [
                dense(SqlType::TIMESTAMP_MICRO, &m_ts),
                dense(SqlType::INT, &m_k),
            ];
            let rights = [HorizonRight::Collected(&right)];
            let mut cb = RowBatch::new(&alloc);
            driver_single.begin_morsel(0, 0, false, true).unwrap();
            unsafe { driver_single.begin(&rights, &m_cols, 2).unwrap() };
            let err_single =
                unsafe { driver_single.step(&grouping_single, &rights, &mut [], 0, &mut cb) }
                    .unwrap_err();
            assert!(
                err_single.message().contains("exceeds max size"),
                "expected eager string_agg max size error, got: {}",
                err_single.message()
            );

            // 2. Cross-group total limit caught by check_texts() in next_round()
            //    (1 master row at t=100 -> offset 0 has 6B, offset 100 has 6B; each <= 10B, sum 12B > 10B)
            let calls_cross = [AggregateCall {
                function: Function::StringAgg,
                args: &[(4, SqlType::VARCHAR)],
                result: SqlType::VARCHAR,
                params: &[',' as i64, 10, 12],
                condition: None,
                position: 12,
            }];
            let g_spec_cross = Arc::try_new_in(
                GroupSpec::new(&[(2, SqlType::LONG)], &calls_cross, &alloc).unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let grouping_cross = HorizonGrouping::new(
                Arc::clone(&g_spec_cross),
                Arc::clone(&h_spec),
                SinkMode::DirectOffset,
                2,
                &alloc,
            )
            .unwrap();
            // Restrict each driver to a single offset via filter so each driver accumulates 6B <= 10B,
            // while merged total across offsets is 12B > 10B (enforced by check_texts in next_round).
            let mut fw0 = Writer::default();
            let off0 = fw0.column(2, SqlType::LONG);
            let zero = fw0.long(0);
            let eq0 = fw0.call("EQ_LONG", SqlType::BOOLEAN, &[off0, zero]);
            fw0.root(eq0);
            let prog0 = Arc::try_new_in(
                Program::parse(&fw0.bytes(), alloc.clone()).unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let mut f0 = State::new(prog0, Tier::detect(), alloc.clone()).unwrap();
            f0.open().unwrap();
            let mut fw1 = Writer::default();
            let off1 = fw1.column(2, SqlType::LONG);
            let hundred = fw1.long(100);
            let eq1 = fw1.call("EQ_LONG", SqlType::BOOLEAN, &[off1, hundred]);
            fw1.root(eq1);
            let prog1 = Arc::try_new_in(
                Program::parse(&fw1.bytes(), alloc.clone()).unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let mut f1 = State::new(prog1, Tier::detect(), alloc.clone()).unwrap();
            f1.open().unwrap();
            let stages_f = [StageSpec::Filter { state_slot: 0 }];
            let mut d0 = HorizonAggDriver::new(
                Arc::clone(&h_spec),
                Arc::clone(&g_spec_cross),
                SinkMode::DirectOffset,
                2,
                &stages_f,
                &alloc,
            )
            .unwrap();
            let mut d1 = HorizonAggDriver::new(
                Arc::clone(&h_spec),
                Arc::clone(&g_spec_cross),
                SinkMode::DirectOffset,
                2,
                &stages_f,
                &alloc,
            )
            .unwrap();
            let m1_ts = [100i64];
            let m1_k = [1i32];
            let m1_cols = [
                dense(SqlType::TIMESTAMP_MICRO, &m1_ts),
                dense(SqlType::INT, &m1_k),
            ];
            let mut cb0 = RowBatch::new(&alloc);
            let mut cb1 = RowBatch::new(&alloc);
            d0.begin_morsel(0, 0, false, false).unwrap();
            unsafe { d0.begin(&rights, &m1_cols, 1).unwrap() };
            assert_eq!(
                drain_driver(&grouping_cross, &mut d0, &rights, &mut [&mut f0], &mut cb0).0,
                StepResult::Done
            );
            d1.begin_morsel(1, 1, false, false).unwrap();
            unsafe { d1.begin(&rights, &m1_cols, 1).unwrap() };
            assert_eq!(
                drain_driver(&grouping_cross, &mut d1, &rights, &mut [&mut f1], &mut cb1).0,
                StepResult::Done
            );
            grouping_cross.finish(&mut d0).unwrap();
            grouping_cross.finish(&mut d1).unwrap();
            let mut merge_err = None;
            loop {
                match grouping_cross.next_round() {
                    Ok(0) => break,
                    Ok(tasks) => {
                        for t in 0..tasks {
                            if let Err(e) = grouping_cross.merge(&mut d0, t) {
                                merge_err = Some(e);
                                break;
                            }
                        }
                        if merge_err.is_some() {
                            break;
                        }
                    }
                    Err(e) => {
                        merge_err = Some(e);
                        break;
                    }
                }
            }
            let err_cross = merge_err.expect("expected cross-driver string_agg max size error");
            assert!(
                err_cross.message().contains("exceeds max size"),
                "expected cross-group string_agg max size error, got: {}",
                err_cross.message()
            );
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn filter_failure_propagates_and_renew_recovers_zero_leaks() {
        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            let key_cols = [KeyColumn {
                ty: SqlType::INT,
                build: 0,
                probe: 1,
                is_null_equal: true,
            }];
            let out_cols = [(2u32, SqlType::CHAR)];
            let r_spec = Arc::try_new_in(
                RightSpec::new(
                    RightParts {
                        keys: &key_cols,
                        columns: 3,
                        time: (1, SqlType::TIMESTAMP_MICRO),
                        output: &out_cols,
                        dense: &[],
                    },
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let right = Right::new(Arc::clone(&r_spec), 2, 1, &alloc).unwrap();
            let mut r_driver = RightDriver::new(Arc::clone(&r_spec), 0, &alloc).unwrap();
            let rk = [1i32, 2];
            let rt = [100i64, 100];
            let rc = [b'x' as u16, b'7' as u16];
            let r_cols = [
                dense(SqlType::INT, &rk),
                dense(SqlType::TIMESTAMP_MICRO, &rt),
                dense(SqlType::CHAR, &rc),
            ];
            unsafe {
                r_driver
                    .push(&right, &r_cols, 2, Tokens::From(0), &[0; 3])
                    .unwrap();
            }
            right.finish(&mut r_driver).unwrap();
            while unsafe { right.next_round(&[0; 3]) }.unwrap() > 0 {
                right.merge(&mut r_driver, 0).unwrap();
            }
            let h_spec = make_horizon_spec(&[0], r_spec, &alloc);

            // Filter: 0 < CAST(col[4] AS LONG) -> fails on key=1 ('x'), succeeds on key=2 ('7')
            let mut fw = Writer::default();
            let c = fw.column(4, SqlType::CHAR);
            let n = fw.call("CAST", SqlType::LONG, &[c]);
            let zero = fw.long(0);
            let gt = fw.call("LT_LONG", SqlType::BOOLEAN, &[zero, n]);
            fw.root(gt);
            let prog = Arc::try_new_in(
                Program::parse(&fw.bytes(), alloc.clone()).unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let mut f_state = State::new(prog, Tier::detect(), alloc.clone()).unwrap();
            f_state.open().unwrap();

            let calls = [AggregateCall {
                function: Function::CountStar,
                args: &[],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            }];
            let g_spec = Arc::try_new_in(
                GroupSpec::new(&[(2, SqlType::LONG)], &calls, &alloc).unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let stages = [StageSpec::Filter { state_slot: 0 }];
            let mut grouping = HorizonGrouping::new(
                Arc::clone(&g_spec),
                Arc::clone(&h_spec),
                SinkMode::DirectOffset,
                1,
                &alloc,
            )
            .unwrap();
            let mut driver = HorizonAggDriver::new(
                Arc::clone(&h_spec),
                Arc::clone(&g_spec),
                SinkMode::DirectOffset,
                2,
                &stages,
                &alloc,
            )
            .unwrap();

            let rights = [HorizonRight::Collected(&right)];
            let mut cb = RowBatch::new(&alloc);

            // Run 1: key=1 -> 'x' fails in filter stage.
            let m1_ts = [100i64];
            let m1_k = [1i32];
            let m1_cols = [
                dense(SqlType::TIMESTAMP_MICRO, &m1_ts),
                dense(SqlType::INT, &m1_k),
            ];
            driver.begin_morsel(0, 0, false, true).unwrap();
            unsafe { driver.begin(&rights, &m1_cols, 1).unwrap() };
            let (res1, _) = drain_driver(
                &grouping,
                &mut driver,
                &rights,
                &mut [&mut f_state],
                &mut cb,
            );
            assert_eq!(res1, StepResult::Failed);
            assert!(driver.failure().is_some());

            // Renew grouping & driver and run again with valid key=2 ('7')!
            let mut excess = Excess::new(0);
            grouping.renew(1, &mut excess);
            driver.renew(&mut grouping, &mut excess);
            let m2_ts = [100i64];
            let m2_k = [2i32];
            let m2_cols = [
                dense(SqlType::TIMESTAMP_MICRO, &m2_ts),
                dense(SqlType::INT, &m2_k),
            ];
            driver.begin_morsel(0, 0, false, true).unwrap();
            unsafe { driver.begin(&rights, &m2_cols, 1).unwrap() };
            let (res2, _) = drain_driver(
                &grouping,
                &mut driver,
                &rights,
                &mut [&mut f_state],
                &mut cb,
            );
            assert_eq!(res2, StepResult::Done);
            complete_grouping(&grouping, std::slice::from_mut(&mut driver));
            assert_eq!(read_all_rows(&grouping, &alloc), vec![vec![0, 1]]);
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn direct_offset_deferred_large_count_distinct_merge_states() {
        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            // Build a right table with 9_000 sparse distinct LONG values (key=1, ts=0..90_000) so
            // two drivers each accumulate 6_000 distinct values (> LARGE = 4_096) per offset,
            // crossing Heap's large merge deferral threshold and exercising DirectStep::MergeStates.
            let total_right = 9_000usize;
            let r_keys = vec![1i32; total_right];
            let r_times: Vec<i64> = (0..total_right as i64).map(|i| i * 10).collect();
            let r_vals: Vec<i64> = (0..total_right as i64).map(|i| (i + 1) << 20).collect();
            let key_cols = [KeyColumn {
                ty: SqlType::INT,
                build: 0,
                probe: 1,
                is_null_equal: true,
            }];
            let out_cols = [(2u32, SqlType::LONG)];
            let r_spec = Arc::try_new_in(
                RightSpec::new(
                    RightParts {
                        keys: &key_cols,
                        columns: 3,
                        time: (1, SqlType::TIMESTAMP_MICRO),
                        output: &out_cols,
                        dense: &[],
                    },
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let right = Right::new(Arc::clone(&r_spec), total_right as u64, 1, &alloc).unwrap();
            let mut r_driver = RightDriver::new(Arc::clone(&r_spec), 0, &alloc).unwrap();
            let r_cols = [
                dense(SqlType::INT, &r_keys),
                dense(SqlType::TIMESTAMP_MICRO, &r_times),
                dense(SqlType::LONG, &r_vals),
            ];
            let lasting = [0u8; 3];
            assert!(unsafe {
                r_driver
                    .push(&right, &r_cols, total_right, Tokens::From(0), &lasting)
                    .unwrap()
            });
            right.finish(&mut r_driver).unwrap();
            loop {
                let tasks = unsafe { right.next_round(&[0, 0, 0]).unwrap() };
                if tasks == 0 {
                    break;
                }
                for task in 0..tasks {
                    right.merge(&mut r_driver, task).unwrap();
                }
            }

            let offsets = [0i64, 10, 20];
            let h_spec = make_horizon_spec(&offsets, r_spec, &alloc);
            let calls = [
                AggregateCall {
                    function: Function::CountDistinct,
                    args: &[(4, SqlType::LONG)],
                    result: SqlType::LONG,
                    params: &[],
                    condition: None,
                    position: 0,
                },
                AggregateCall {
                    function: Function::CountStar,
                    args: &[],
                    result: SqlType::LONG,
                    params: &[],
                    condition: None,
                    position: 0,
                },
            ];
            let g_spec = Arc::try_new_in(
                GroupSpec::new(&[(2, SqlType::LONG)], &calls, &alloc).unwrap(),
                alloc.clone(),
            )
            .unwrap();

            let mut grouping = HorizonGrouping::new(
                Arc::clone(&g_spec),
                Arc::clone(&h_spec),
                SinkMode::DirectOffset,
                2,
                &alloc,
            )
            .unwrap();
            let mut d0 = HorizonAggDriver::new(
                Arc::clone(&h_spec),
                Arc::clone(&g_spec),
                SinkMode::DirectOffset,
                2,
                &[],
                &alloc,
            )
            .unwrap();
            let mut d1 = HorizonAggDriver::new(
                Arc::clone(&h_spec),
                Arc::clone(&g_spec),
                SinkMode::DirectOffset,
                2,
                &[],
                &alloc,
            )
            .unwrap();

            let rights = [HorizonRight::Collected(&right)];
            let mut cb0 = RowBatch::new(&alloc);
            let mut cb1 = RowBatch::new(&alloc);

            let push_range = |driver: &mut HorizonAggDriver,
                              morsel: u32,
                              range: std::ops::Range<usize>,
                              cb: &mut RowBatch| {
                driver
                    .begin_morsel(morsel, morsel as usize, false, false)
                    .unwrap();
                let all_ts: Vec<i64> = range.clone().map(|i| (i as i64) * 10).collect();
                let all_k = vec![1i32; all_ts.len()];
                let mut pos = 0;
                while pos < all_ts.len() {
                    let take = (all_ts.len() - pos).min(BATCH_ROWS);
                    let cols = [
                        dense(SqlType::TIMESTAMP_MICRO, &all_ts[pos..pos + take]),
                        dense(SqlType::INT, &all_k[pos..pos + take]),
                    ];
                    unsafe { driver.begin(&rights, &cols, take).unwrap() };
                    assert_eq!(
                        drain_driver(&grouping, driver, &rights, &mut [], cb).0,
                        StepResult::Done
                    );
                    pos += take;
                }
            };
            push_range(&mut d0, 0, 0..6_000, &mut cb0);
            push_range(&mut d1, 1, 3_000..9_000, &mut cb1);

            grouping.finish(&mut d0).unwrap();
            grouping.finish(&mut d1).unwrap();

            let mut total_merge_tasks = 0usize;
            let mut drivers = [d0, d1];
            loop {
                let tasks = grouping.next_round().unwrap();
                if tasks == 0 {
                    break;
                }
                total_merge_tasks += tasks;
                for t in 0..tasks {
                    grouping.merge(&mut drivers[t % 2], t).unwrap();
                }
            }
            assert!(
                total_merge_tasks > 0,
                "expected deferred MergeStates tasks for large COUNT(DISTINCT), got 0"
            );

            let rows = read_all_rows(&grouping, &alloc);
            assert_eq!(
                rows,
                vec![
                    vec![0, 9_000, 12_000],
                    vec![10, 8_999, 12_000],
                    vec![20, 8_998, 12_000],
                ]
            );

            let mut excess = Excess::new(0);
            grouping.renew(2, &mut excess);
            for d in &mut drivers {
                d.renew(&mut grouping, &mut excess);
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn ffi_hostile_inputs_over_inline_states_and_single_driver_tokens() {
        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            let alloc_ptr = &alloc as *const QdbAllocator;

            assert_eq!(
                qdb_time_desc_size(14),
                std::mem::size_of::<HorizonAggStageDesc>() as i64
            );

            let null_g = std::ptr::null_mut::<Held<HorizonGrouping>>();
            let null_d = std::ptr::null_mut::<Held<HorizonAggHandle>>();
            assert!(
                qdb_time_create_horizon_agg_grouping(
                    std::ptr::null(),
                    std::ptr::null(),
                    0,
                    1,
                    alloc_ptr,
                ) < 0
            );
            assert!(
                qdb_time_create_horizon_agg_driver(
                    std::ptr::null(),
                    std::ptr::null(),
                    0,
                    1,
                    std::ptr::null(),
                    0,
                    alloc_ptr,
                ) < 0
            );
            assert!(qdb_time_renew_horizon_agg_grouping(null_g, 1, 0) < 0);
            assert!(qdb_time_renew_horizon_agg_driver(null_d, null_g, 0) < 0);
            assert!(qdb_time_begin_horizon_agg_morsel(null_d, -1, 0, 0, 0) < 0);
            assert!(
                qdb_time_begin_horizon_agg(null_d, std::ptr::null(), -1, std::ptr::null(), -1, -1,)
                    < 0
            );
            assert!(
                qdb_time_step_horizon_agg(
                    null_g,
                    null_d,
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    -1,
                    0,
                    std::ptr::null_mut(),
                ) < 0
            );
            assert!(qdb_time_finish_horizon_agg(null_g, null_d) < 0);
            assert!(qdb_time_next_horizon_agg_round(null_g) < 0);
            assert!(qdb_time_merge_horizon_agg(null_g, null_d, -1) < 0);
            assert!(qdb_time_horizon_agg_parts(null_g) < 0);
            assert!(
                qdb_time_horizon_agg_reader_next(
                    std::ptr::null_mut(),
                    null_g,
                    std::ptr::null_mut(),
                ) < 0
            );

            let (r_spec, right) =
                build_collected_right(&[1, 1, 1], &[100, 200, 300], &[10.0, 20.0, 30.0], &alloc);
            let r_spec_ref = Arc::clone(&r_spec);
            let h_spec = make_horizon_spec(&[0, 100], r_spec, &alloc);
            let calls = [
                AggregateCall {
                    function: Function::First,
                    args: &[(4, SqlType::DOUBLE)],
                    result: SqlType::DOUBLE,
                    params: &[],
                    condition: None,
                    position: 0,
                },
                AggregateCall {
                    function: Function::Last,
                    args: &[(4, SqlType::DOUBLE)],
                    result: SqlType::DOUBLE,
                    params: &[],
                    condition: None,
                    position: 0,
                },
            ];
            let g_spec = Arc::try_new_in(
                GroupSpec::new(&[(2, SqlType::LONG)], &calls, &alloc).unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let g_spec_no_key =
                Arc::try_new_in(GroupSpec::new(&[], &calls, &alloc).unwrap(), alloc.clone())
                    .unwrap();

            let shared_h = Held::new_for_test(Arc::clone(&h_spec), alloc.clone());
            let shared_g = Held::new_for_test(Arc::clone(&g_spec), alloc.clone());
            let shared_g0 = Held::new_for_test(Arc::clone(&g_spec_no_key), alloc.clone());

            assert!(
                qdb_time_create_horizon_agg_grouping(&shared_g, &shared_h, 2, 1, alloc_ptr) < 0
            );
            assert!(
                qdb_time_create_horizon_agg_grouping(&shared_g, &shared_h, 99, 1, alloc_ptr) < 0
            );
            assert!(
                qdb_time_create_horizon_agg_grouping(&shared_g, &shared_h, 1, -1, alloc_ptr) < 0
            );
            assert!(
                qdb_time_create_horizon_agg_driver(
                    &shared_h,
                    &shared_g,
                    99,
                    2,
                    std::ptr::null(),
                    0,
                    alloc_ptr
                ) < 0
            );
            assert!(
                qdb_time_create_horizon_agg_driver(
                    &shared_h,
                    &shared_g,
                    1,
                    2,
                    std::ptr::null(),
                    -1,
                    alloc_ptr
                ) < 0
            );

            // 10 chained Filter stages (> INLINE_AGG_STATES = 8) exercise QdbAllocator-tracked state_scratch.
            let mut fw = Writer::default();
            let zero = fw.constant(SqlType::DOUBLE, &0.0f64.to_le_bytes());
            let p_col = fw.column(4, SqlType::DOUBLE);
            let gt = fw.call("LT_DOUBLE", SqlType::BOOLEAN, &[zero, p_col]);
            fw.root(gt);
            let true_prog = Arc::try_new_in(
                Program::parse(&fw.bytes(), alloc.clone()).unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let mut state_objs: Vec<State> = (0..10)
                .map(|_| {
                    let mut st =
                        State::new(Arc::clone(&true_prog), Tier::detect(), alloc.clone()).unwrap();
                    st.open().unwrap();
                    st
                })
                .collect();
            let stage_descs: Vec<HorizonAggStageDesc> = (0..10)
                .map(|slot| HorizonAggStageDesc {
                    kind: 0,
                    state_slot: slot,
                    columns: std::ptr::null(),
                    column_count: 0,
                })
                .collect();

            let g_handle =
                qdb_time_create_horizon_agg_grouping(&shared_g, &shared_h, 1, 1, alloc_ptr);
            assert!(g_handle > 0);
            let g_ptr = g_handle as *mut Held<HorizonGrouping>;

            let g0_handle =
                qdb_time_create_horizon_agg_grouping(&shared_g0, &shared_h, 0, 1, alloc_ptr);
            assert!(g0_handle > 0);
            let g0_ptr = g0_handle as *mut Held<HorizonGrouping>;

            let d_handle = qdb_time_create_horizon_agg_driver(
                &shared_h,
                &shared_g,
                1,
                2,
                stage_descs.as_ptr(),
                stage_descs.len() as i32,
                alloc_ptr,
            );
            assert!(d_handle > 0);
            let d_ptr = d_handle as *mut Held<HorizonAggHandle>;

            let mut side = Side::new(&r_spec_ref, None, 3, 1, &alloc).unwrap();
            side.right = right;
            let side_held = Held::new_for_test(side, alloc.clone());
            let side_desc = SideDesc {
                address: (&side_held as *const Held<Side>) as u64,
                is_table: 0,
                check: -1,
            };
            let mut chunk_batch = Held::new_for_test(RowBatch::new(&alloc), alloc.clone());
            let m1_ts = [100i64];
            let m1_k = [1i32];
            let m1_cols = [
                dense(SqlType::TIMESTAMP_MICRO, &m1_ts),
                dense(SqlType::INT, &m1_k),
            ];

            assert!(qdb_time_begin_horizon_agg_morsel(d_ptr, -1, 0, 0, 1) < 0);
            assert_eq!(qdb_time_begin_horizon_agg_morsel(d_ptr, 0, 0, 0, 1), 0);
            assert_eq!(
                qdb_time_begin_horizon_agg(d_ptr, &side_desc, 1, m1_cols.as_ptr(), 2, 1),
                0
            );

            let dup_ptrs = [
                &mut state_objs[0] as *mut State,
                &mut state_objs[0] as *mut State,
            ];
            assert!(
                qdb_time_step_horizon_agg(
                    g_ptr,
                    d_ptr,
                    &side_desc,
                    1,
                    dup_ptrs.as_ptr(),
                    2,
                    0,
                    &mut chunk_batch,
                ) < 0
            );

            let bad_ptrs = [std::ptr::without_provenance_mut::<State>(1)];
            assert!(
                qdb_time_step_horizon_agg(
                    g_ptr,
                    d_ptr,
                    &side_desc,
                    1,
                    bad_ptrs.as_ptr(),
                    1,
                    0,
                    &mut chunk_batch,
                ) < 0
            );

            let valid_ptrs: Vec<*mut State> =
                state_objs.iter_mut().map(|s| s as *mut State).collect();

            // Mode mismatch (DirectSingle grouping + DirectOffset driver) fails cleanly.
            assert!(
                qdb_time_step_horizon_agg(
                    g0_ptr,
                    d_ptr,
                    &side_desc,
                    1,
                    valid_ptrs.as_ptr(),
                    valid_ptrs.len() as i32,
                    0,
                    &mut chunk_batch,
                ) < 0
            );

            // Re-begin and run two single-driver morsels using flat 64-bit monotonic order tokens.
            assert_eq!(qdb_time_begin_horizon_agg_morsel(d_ptr, 0, 0, 0, 1), 0);
            assert_eq!(
                qdb_time_begin_horizon_agg(d_ptr, &side_desc, 1, m1_cols.as_ptr(), 2, 1),
                0
            );
            assert_eq!(
                qdb_time_step_horizon_agg(
                    g_ptr,
                    d_ptr,
                    &side_desc,
                    1,
                    valid_ptrs.as_ptr(),
                    valid_ptrs.len() as i32,
                    0,
                    &mut chunk_batch,
                ),
                StepResult::Done.code()
            );

            let m2_ts = [200i64];
            let m2_k = [1i32];
            let m2_cols = [
                dense(SqlType::TIMESTAMP_MICRO, &m2_ts),
                dense(SqlType::INT, &m2_k),
            ];
            assert_eq!(qdb_time_begin_horizon_agg_morsel(d_ptr, 0, 1, 0, 1), 0);
            assert_eq!(
                qdb_time_begin_horizon_agg(d_ptr, &side_desc, 1, m2_cols.as_ptr(), 2, 1),
                0
            );
            assert_eq!(
                qdb_time_step_horizon_agg(
                    g_ptr,
                    d_ptr,
                    &side_desc,
                    1,
                    valid_ptrs.as_ptr(),
                    valid_ptrs.len() as i32,
                    0,
                    &mut chunk_batch,
                ),
                StepResult::Done.code()
            );

            assert_eq!(qdb_time_finish_horizon_agg(g_ptr, d_ptr), 2);
            assert_eq!(qdb_time_next_horizon_agg_round(g_ptr), 0);
            assert_eq!(qdb_time_horizon_agg_parts(g_ptr), 1);
            let rows = read_all_rows(&unsafe { &*g_ptr }.value, &alloc);
            assert_eq!(
                rows,
                vec![
                    vec![0, 10.0f64.to_bits() as i64, 20.0f64.to_bits() as i64],
                    vec![100, 20.0f64.to_bits() as i64, 30.0f64.to_bits() as i64],
                ]
            );

            assert_eq!(qdb_time_renew_horizon_agg_grouping(g_ptr, 1, 0), 0);
            assert_eq!(qdb_time_renew_horizon_agg_driver(d_ptr, g_ptr, 0), 0);
            qdb_time_destroy_horizon_agg_driver(d_ptr);
            qdb_time_destroy_horizon_agg_grouping(g_ptr);
            qdb_time_destroy_horizon_agg_grouping(g0_ptr);
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn cooperative_yield_on_filter_and_project_max_effort() {
        use crate::kernel::expr::tests::layouts::{utf16, Column};

        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            // Right side: 1 row with a 60-byte 'a' VARCHAR so `MATCH(col[4], ".*b(?!c)")` takes
            // ~1,800 backtracking steps per row without hitting per-cell RegexSteps, exceeding
            // test `MAX_EFFORT = 4,096` across 80 expanded rows in ONE single horizon chunk.
            let r_spec = Arc::try_new_in(
                RightSpec::new(
                    RightParts {
                        keys: &[KeyColumn {
                            ty: SqlType::INT,
                            build: 0,
                            probe: 1,
                            is_null_equal: false,
                        }],
                        columns: 3,
                        time: (1, SqlType::TIMESTAMP_MICRO),
                        output: &[(2, SqlType::VARCHAR)],
                        dense: &[],
                    },
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let right = Right::new(Arc::clone(&r_spec), 1, 1, &alloc).unwrap();
            let mut r_driver = RightDriver::new(Arc::clone(&r_spec), 0, &alloc).unwrap();
            let r_k = [1i32];
            let r_ts = [50i64];
            let r_text = Column::varchar(&[Some(b"a".repeat(60))]);
            let r_cols = [
                dense(SqlType::INT, &r_k),
                dense(SqlType::TIMESTAMP_MICRO, &r_ts),
                r_text.desc(),
            ];
            unsafe {
                r_driver
                    .push(&right, &r_cols, 1, Tokens::From(0), &[0; 3])
                    .unwrap();
            }
            right.finish(&mut r_driver).unwrap();
            while unsafe { right.next_round(&[0; 3]) }.unwrap() > 0 {
                right.merge(&mut r_driver, 0).unwrap();
            }

            let offsets: Vec<i64> = (0..80i64).collect();
            let h_spec = make_horizon_spec(&offsets, r_spec, &alloc);

            let make_match_prog = |negate: bool| {
                let mut w = Writer::default();
                let txt = w.column(4, SqlType::VARCHAR);
                let pat = w.constant(SqlType::STRING, &utf16(".*b(?!c)"));
                let imms = [
                    SqlType::VARCHAR.code() as i64,
                    SqlType::STRING.code() as i64,
                    1,
                ];
                let m = w.instr("MATCH", 0, SqlType::BOOLEAN, &[txt, pat], &imms);
                let root = if negate {
                    w.call("NOT", SqlType::BOOLEAN, &[m])
                } else {
                    m
                };
                w.root(root);
                let prog = Arc::try_new_in(
                    Program::parse(&w.bytes(), alloc.clone()).unwrap(),
                    alloc.clone(),
                )
                .unwrap();
                let mut st = State::new(prog, Tier::detect(), alloc.clone()).unwrap();
                st.open().unwrap();
                st
            };

            let calls = [AggregateCall {
                function: Function::CountStar,
                args: &[],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            }];
            let g_spec =
                Arc::try_new_in(GroupSpec::new(&[], &calls, &alloc).unwrap(), alloc.clone())
                    .unwrap();

            let m_ts = [100i64];
            let m_k = [1i32];
            let m_cols = [
                dense(SqlType::TIMESTAMP_MICRO, &m_ts),
                dense(SqlType::INT, &m_k),
            ];
            let rights = [HorizonRight::Collected(&right)];
            let proj_cols = [!0i32];

            // 1. Filter stage alone must cooperatively yield mid-chunk when `filter_next` hits MAX_EFFORT.
            {
                let mut f_state = make_match_prog(true);
                let stages = [StageSpec::Filter { state_slot: 0 }];
                let grouping = HorizonGrouping::new(
                    Arc::clone(&g_spec),
                    Arc::clone(&h_spec),
                    SinkMode::DirectSingle,
                    1,
                    &alloc,
                )
                .unwrap();
                let mut driver = HorizonAggDriver::new(
                    Arc::clone(&h_spec),
                    Arc::clone(&g_spec),
                    SinkMode::DirectSingle,
                    2,
                    &stages,
                    &alloc,
                )
                .unwrap();
                let mut chunk_batch = RowBatch::new(&alloc);
                driver.begin_morsel(0, 0, false, true).unwrap();
                unsafe { driver.begin(&rights, &m_cols, 1).unwrap() };
                let mut states = [&mut f_state];
                let (res, yields) = drain_driver(
                    &grouping,
                    &mut driver,
                    &rights,
                    &mut states,
                    &mut chunk_batch,
                );
                assert_eq!(res, StepResult::Done);
                assert!(
                    yields >= 1,
                    "filter_next hitting MAX_EFFORT on a single chunk must yield cooperatively"
                );
                complete_grouping(&grouping, std::slice::from_mut(&mut driver));
                assert_eq!(read_all_rows(&grouping, &alloc), vec![vec![80]]);
            }

            // 2. Project stage alone must cooperatively yield mid-chunk when `evaluate_own` hits MAX_EFFORT.
            {
                let mut p_state = make_match_prog(false);
                let stages = [StageSpec::Project { state_slot: Some(0), columns: &proj_cols }];
                let grouping = HorizonGrouping::new(
                    Arc::clone(&g_spec),
                    Arc::clone(&h_spec),
                    SinkMode::DirectSingle,
                    1,
                    &alloc,
                )
                .unwrap();
                let mut driver = HorizonAggDriver::new(
                    Arc::clone(&h_spec),
                    Arc::clone(&g_spec),
                    SinkMode::DirectSingle,
                    2,
                    &stages,
                    &alloc,
                )
                .unwrap();
                let mut chunk_batch = RowBatch::new(&alloc);
                driver.begin_morsel(0, 0, false, true).unwrap();
                unsafe { driver.begin(&rights, &m_cols, 1).unwrap() };
                let mut states = [&mut p_state];
                let (res, yields) = drain_driver(
                    &grouping,
                    &mut driver,
                    &rights,
                    &mut states,
                    &mut chunk_batch,
                );
                assert_eq!(res, StepResult::Done);
                assert!(
                    yields >= 1,
                    "evaluate_own hitting MAX_EFFORT on a single chunk must yield cooperatively"
                );
                complete_grouping(&grouping, std::slice::from_mut(&mut driver));
                assert_eq!(read_all_rows(&grouping, &alloc), vec![vec![80]]);
            }

            // 3. Chained Filter + Project stages yield cleanly across both stages and match exact count.
            {
                let mut f_state = make_match_prog(true);
                let mut p_state = make_match_prog(false);
                let stages = [
                    StageSpec::Filter { state_slot: 0 },
                    StageSpec::Project { state_slot: Some(1), columns: &proj_cols },
                ];
                let grouping = HorizonGrouping::new(
                    Arc::clone(&g_spec),
                    Arc::clone(&h_spec),
                    SinkMode::DirectSingle,
                    1,
                    &alloc,
                )
                .unwrap();
                let mut driver = HorizonAggDriver::new(
                    Arc::clone(&h_spec),
                    Arc::clone(&g_spec),
                    SinkMode::DirectSingle,
                    2,
                    &stages,
                    &alloc,
                )
                .unwrap();
                let mut chunk_batch = RowBatch::new(&alloc);
                driver.begin_morsel(0, 0, false, true).unwrap();
                unsafe { driver.begin(&rights, &m_cols, 1).unwrap() };
                let mut states = [&mut f_state, &mut p_state];
                let (res, yields) = drain_driver(
                    &grouping,
                    &mut driver,
                    &rights,
                    &mut states,
                    &mut chunk_batch,
                );
                assert_eq!(res, StepResult::Done);
                assert!(
                    yields >= 2,
                    "expected yields from both Filter and Project, got {yields}"
                );
                complete_grouping(&grouping, std::slice::from_mut(&mut driver));
                assert_eq!(read_all_rows(&grouping, &alloc), vec![vec![80]]);
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
