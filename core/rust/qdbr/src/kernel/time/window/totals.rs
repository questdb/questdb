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

//! The states of the aggregates of a left batch, and their results.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::{State, States};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::expr::view::View;
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::row_store::RowBatch;
use crate::kernel::time::positions::{Arrays, Positions};
use crate::kernel::time::window::blocks::Blocks;
use crate::kernel::time::window::driver::Rest;
use crate::kernel::time::window::prefix::{eval_count_all, PrefixKind};
use crate::kernel::time::window::prevailing::PrevailingRows;
use crate::kernel::time::window::ranges::Heaps;
use crate::kernel::time::window::sliding::SlidingState;
use crate::kernel::time::window::{no_argument, Planned, WindowSpec};
use std::ops::Range;

/// Maximum rows materialized into the reusable token buffer per update chunk for growing calls
/// that read order tokens.
const TOKEN_CHUNK: usize = 1 << 11;
/// Maximum right-side rows folded per `WindowDriver::next` step for streamed growing calls,
/// keeping JNI latency bounded so Java polls the circuit breaker between steps.
pub(super) const GROWING_WORK_BUDGET: usize = if cfg!(test) { 2_048 } else { 16_384 };
/// Maximum empty master rows folded per step before yielding to poll the circuit breaker.
pub(super) const GROWING_ROW_BUDGET: usize = 256;
/// Maximum retained heap bytes kept across master rows before releasing small chunks.
pub(super) const GROWING_HEAP_KEEP: usize = 64 * 1024;

/// Finished output buffer accumulated incrementally for one streamed aggregate column.
struct GrowingColumn {
    vector: OwnedVector,
    errors: CellErrors,
}

/// Incremental folding progress for streamed growing range-join calls across `WindowDriver::next`
/// calls, so wide windows yield `Progress::NotDone` for circuit-breaker polling.
#[derive(Default)]
struct GrowingCursor {
    /// Index into `spec.calls` of the next growing call to fold.
    call: usize,
    /// Next master row within the current call.
    row: usize,
    /// Monotonic cursor into `prevailing.rows()` for the current call.
    prev_cursor: usize,
    /// Next right-side position within `windows[row]` when paused mid-row on a wide window.
    window_pos: usize,
    /// Whether `single_state` is initialized and mid-window for `(call, row)`.
    is_row_open: bool,
    /// Whether the active column buffer (or all paired growing buffers) is sized for this batch.
    is_call_open: bool,
}

/// What a driver has for one aggregate call.
struct Total {
    heap: Heap,
    /// The dictionary of the first argument, 0 when it is no SYMBOL.
    symbols: u64,
}

/// The states of one driver, a row of them per left row for fixed-size aggregates, plus bounded
/// single-row reusable scratch state for growing aggregates (both range-join and paired paths) so
/// histograms and sets stay bounded to one master row at a time.
pub struct Totals {
    calls: AcVec<Total>,
    states: AcVec<u64>,
    /// The address of the states of each active left row (whole batch, or 1 row when paired growing).
    rows: AcVec<u64>,
    /// First master row represented by `rows[0]` (0 for whole-batch states, `cur_row` when paired growing).
    row_offset: usize,
    /// Shared single-row heap reused across master rows for growing range-join calls.
    growing_heap: Heap,
    /// Reusable buffer holding one state for the active growing range-join call.
    single_state: AcVec<u64>,
    /// Per-call reusable argument vectors (populated only for growing range-join calls).
    args: AcVec<AcVec<Vector>>,
    /// Reusable token scratch for growing range-join calls that read order tokens.
    tokens: AcVec<i64>,
    /// Single-row output vector and error scratch used while streaming calls row by row.
    scratch_out: OwnedVector,
    scratch_errors: CellErrors,
    /// Pre-materialized output columns accumulated incrementally for streamed calls.
    growing_results: AcVec<GrowingColumn>,
    /// Incremental progress cursor for range-join growing calls (and batch init flag for paired growing).
    growing: GrowingCursor,
    /// Incremental sliding-window state for `COUNT(DISTINCT)`, percentiles, and `APPROX_PERCENTILE`.
    sliding: SlidingState,
    /// Whether `growing_results` vectors were swapped into the caller's output `RowBatch` on the
    /// previous batch and should be reclaimed before starting the next batch.
    is_swapped_to_output: bool,
}

impl Renew for Totals {
    fn renew(&mut self, excess: &mut Excess) {
        self.row_offset = 0;
        self.growing = GrowingCursor::default();
        self.is_swapped_to_output = false;
        let allocator = self.calls.allocator().clone();
        for Total { heap, symbols } in self.calls.iter_mut() {
            *symbols = 0;
            heap.renew(excess);
        }
        for GrowingColumn { vector, errors } in self.growing_results.iter_mut() {
            vector.renew_swapped(&allocator, excess);
            if errors.allocator().shares_accounts(&allocator) {
                errors.renew(excess);
            } else {
                *errors = CellErrors::new(allocator.clone());
            }
        }
        let Self {
            states,
            rows,
            growing_heap,
            single_state,
            tokens,
            scratch_out,
            scratch_errors,
            sliding,
            ..
        } = self;
        renew_all(
            &mut [
                states,
                rows,
                growing_heap,
                single_state,
                tokens,
                scratch_out,
                scratch_errors,
                sliding,
            ],
            excess,
        );
    }
}

impl Totals {
    pub fn new(spec: &WindowSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut calls = AcVec::with_capacity_in(spec.calls.len(), allocator.clone())?;
        for _ in spec.calls.iter() {
            let mut heap = Heap::new(allocator.clone());
            heap.limits_groups = true;
            calls.push(Total { heap, symbols: 0 })?;
        }
        let streams_growing = spec.streams_growing();
        let has_growing = spec.has_growing();
        let mut args = AcVec::with_capacity_in(
            if streams_growing { spec.calls.len() } else { 0 },
            allocator.clone(),
        )?;
        if streams_growing {
            for call in spec.calls.iter() {
                if call.aggregate.grows() {
                    args.push(call.vectors(allocator)?)?;
                } else {
                    args.push(AcVec::new_in(allocator.clone()))?;
                }
            }
        }
        let mut growing_results = AcVec::with_capacity_in(
            if has_growing { spec.calls.len() } else { 0 },
            allocator.clone(),
        )?;
        if has_growing {
            for _ in spec.calls.iter() {
                growing_results.push(GrowingColumn {
                    vector: OwnedVector::new(0, allocator.clone()),
                    errors: CellErrors::new(allocator.clone()),
                })?;
            }
        }
        let mut growing_heap = Heap::new(allocator.clone());
        growing_heap.limits_groups = true;
        Ok(Self {
            calls,
            states: AcVec::new_in(allocator.clone()),
            rows: AcVec::new_in(allocator.clone()),
            row_offset: 0,
            growing_heap,
            single_state: AcVec::new_in(allocator.clone()),
            args,
            tokens: AcVec::new_in(allocator.clone()),
            scratch_out: OwnedVector::new(0, allocator.clone()),
            scratch_errors: CellErrors::new(allocator.clone()),
            growing_results,
            growing: GrowingCursor::default(),
            sliding: SlidingState::new(allocator),
            is_swapped_to_output: false,
        })
    }

    /// Makes the states those of `rows` left rows with empty windows, which end the results
    /// of the last batch.
    ///
    /// # Safety
    /// The dictionaries of both sides are there until the results were read.
    pub unsafe fn begin(
        &mut self,
        spec: &WindowSpec,
        right: &Positions,
        blocks: Option<&Blocks>,
        prevailing: Option<&PrevailingRows>,
        rows: usize,
    ) -> KernelResult<()> {
        let has_prefixes = blocks.is_some_and(|blocks| blocks.prefixes().is_some());
        let positions_id = blocks.map_or(0, Blocks::id);
        self.sliding.invalidate_if_positions_changed(positions_id);
        let streams_paired_growing = spec.streams_paired_growing();
        let state_rows = if streams_paired_growing {
            rows.min(1)
        } else {
            rows
        };
        let row_size = if spec.pairs.is_some() {
            spec.size
        } else if has_prefixes {
            spec.block_size()
        } else {
            spec.fixed_size
        };
        self.row_offset = 0;
        self.growing = GrowingCursor::default();
        self.states.clear();
        self.rows.clear();
        if row_size > 0 && state_rows > 0 {
            self.states.resize((state_rows * row_size).div_ceil(8), 0)?;
            let first = self.states.as_ptr() as u64;
            self.rows
                .extend((0..state_rows).map(|row| first + (row * row_size) as u64))?;
        }
        self.growing_heap
            .clear(self.growing_heap.held() <= GROWING_HEAP_KEEP);
        for (total, call) in self.calls.iter_mut().zip(spec.calls.iter()) {
            total.symbols = 0;
            let keep = total.heap.held() <= GROWING_HEAP_KEEP;
            total.heap.clear(keep);
            if state_rows > 0
                && row_size > 0
                && (spec.pairs.is_some()
                    || (!call.aggregate.grows() && !call.is_prefixed(has_prefixes)))
            {
                // SAFETY: each active row has the bytes of all non-streamed, non-prefixed states.
                call.aggregate
                    .init(unsafe { States::new(&self.rows, call.offset as u64) });
            }
        }
        if spec.pairs.is_none() {
            for (at, call) in spec.calls.iter().enumerate() {
                if let Some(&arg) = call.args.first() {
                    let arg = arg as usize;
                    // SAFETY: forwarded to the caller.
                    unsafe { self.set_symbols(at, right.column(arg)?.symbols) }?;
                    if let Some(prevailing) = prevailing {
                        // SAFETY: forwarded to the caller.
                        unsafe { self.set_symbols(at, prevailing.column(arg)?.symbols) }?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Tells a call the dictionary of its first argument, 0 when it is no SYMBOL.
    ///
    /// Ignores 0 and narrower dictionaries so an all-NULL or absent pair batch cannot erase the
    /// dictionary already bound for the current left batch.
    ///
    /// # Safety
    /// As for [`Totals::begin`].
    pub unsafe fn set_symbols(&mut self, call: usize, symbols: u64) -> KernelResult<()> {
        let total = self.calls.get_mut(call).ok_or_else(no_call)?;
        if symbols == 0 {
            return Ok(());
        }
        // SAFETY: forwarded to the caller.
        let next = unsafe { Symbols::at(symbols) }?;
        let replaces = match (total.heap.dictionary, next) {
            (None, Some(_)) => true,
            (Some(own), Some(next)) => next.count() >= own.count(),
            (_, None) => false,
        };
        if replaces {
            total.symbols = symbols;
            total.heap.dictionary = next;
        }
        Ok(())
    }

    /// The address of the states of a left row.
    #[inline(always)]
    pub fn of_row(&self, row: usize) -> u64 {
        row.checked_sub(self.row_offset)
            .and_then(|index| self.rows.get(index).copied())
            .unwrap_or(0)
    }

    /// Invalidates cached sliding-window state when the underlying `Positions` snapshot changes.
    pub fn invalidate_sliding(&mut self, positions_id: u64) {
        self.sliding.invalidate_if_positions_changed(positions_id);
    }

    /// Releases all retained chunks in growing heaps (called on error paths).
    pub fn release_heaps(&mut self) {
        self.growing_heap.clear(false);
        self.sliding.release();
        for total in self.calls.iter_mut() {
            let dictionary = total.heap.dictionary;
            total.heap.clear(false);
            total.heap.dictionary = dictionary;
        }
    }

    /// Releases retained heap chunks that grew beyond [`GROWING_HEAP_KEEP`], while keeping small
    /// chunks so steady-state batches reuse memory without extra allocations.
    pub fn trim_heaps(&mut self) {
        self.growing_heap
            .clear(self.growing_heap.held() <= GROWING_HEAP_KEEP);
        self.sliding.trim();
        for total in self.calls.iter_mut() {
            let dictionary = total.heap.dictionary;
            let keep = total.heap.held() <= GROWING_HEAP_KEEP;
            total.heap.clear(keep);
            total.heap.dictionary = dictionary;
        }
    }

    /// Reclaims output vectors swapped into `output` by the previous batch so steady-state batches
    /// avoid double-buffering between `growing_results` and `output`.
    fn reclaim_vectors(&mut self, spec: &WindowSpec, output: &mut RowBatch) {
        if !self.is_swapped_to_output {
            return;
        }
        self.is_swapped_to_output = false;
        let all_streamed = spec.streams_paired_growing();
        for (at, call) in spec.calls.iter().enumerate() {
            if all_streamed || call.aggregate.grows() {
                if let (Some(dst), Some(src)) = (
                    self.growing_results.get_mut(at),
                    output.buffer_vector_mut(at),
                ) {
                    if dst.vector.allocator().shares_accounts(src.allocator()) {
                        std::mem::swap(&mut dst.vector, src);
                    }
                }
            }
        }
    }

    /// Incrementally folds and finishes growing range-join calls (`spec.streams_growing()`) up to
    /// a bounded right-row work budget per call, yielding [`Rest::Some`] so the caller can poll
    /// the query circuit breaker between chunks.
    #[allow(clippy::too_many_arguments)]
    pub fn advance_growing(
        &mut self,
        spec: &WindowSpec,
        right: &Positions,
        blocks: Option<&Blocks>,
        prevailing: Option<&PrevailingRows>,
        windows: &[Range<usize>],
        rows: usize,
        output: &mut RowBatch,
    ) -> KernelResult<Rest> {
        if !spec.streams_growing() {
            return Ok(Rest::Nothing);
        }
        self.reclaim_vectors(spec, output);
        let positions_id = blocks.map_or(0, Blocks::id);
        let prev_rows = prevailing.map_or(&[][..], PrevailingRows::rows);
        let mut work_rows = 0usize;
        let mut empty_rows = 0usize;

        while self.growing.call < spec.calls.len() {
            let at = self.growing.call;
            let call = &spec.calls[at];
            if !call.aggregate.grows() {
                self.growing.call += 1;
                continue;
            }
            let width = call
                .result
                .vector_width()
                .ok_or_else(|| KernelError::invalid(format!("no value is a {}", call.result)))?;
            let is_variable = call.result.is_variable();
            let col = self.growing_results.get_mut(at).ok_or_else(no_call)?;
            if !self.growing.is_call_open {
                let out_alloc = output.allocator();
                if !col.vector.allocator().shares_accounts(out_alloc) {
                    col.vector = OwnedVector::new(width, out_alloc.clone());
                }
                if !col.errors.allocator().shares_accounts(out_alloc) {
                    col.errors = CellErrors::new(out_alloc.clone());
                }
                col.vector.reuse(width);
                col.errors.clear();
                if rows == 0 {
                    if is_variable {
                        let _ = col.vector.views(0)?;
                    } else {
                        let _ = col.vector.dense_bytes(0)?;
                    }
                    self.growing.call += 1;
                    continue;
                }
                if is_variable {
                    let _ = col.vector.views(rows)?;
                } else {
                    let _ = col.vector.dense_bytes(rows)?;
                }
                if let Some(fast) = &call.growing_fast {
                    self.sliding
                        .open_call(at, fast, positions_id, windows, prevailing, rows)?;
                    self.growing.is_call_open = true;
                } else {
                    let words = call.aggregate.state_size().div_ceil(8).max(1);
                    self.single_state.clear();
                    self.single_state.resize(words, 0)?;
                    self.growing.row = 0;
                    self.growing.prev_cursor = 0;
                    self.growing.window_pos = 0;
                    self.growing.is_row_open = false;
                    self.growing.is_call_open = true;
                }
            }

            let dictionary = self.calls[at].heap.dictionary;
            let call_args = self.args.get_mut(at).ok_or_else(no_argument)?;

            if let Some(fast) = &call.growing_fast {
                self.growing_heap.dictionary = dictionary;
                let rest = self.sliding.advance(
                    call,
                    fast,
                    right,
                    prevailing,
                    windows,
                    rows,
                    &mut col.vector,
                    &mut col.errors,
                    &mut self.single_state,
                    &mut self.growing_heap,
                    call_args,
                    &mut self.tokens,
                    &mut self.scratch_out,
                    &mut self.scratch_errors,
                    &mut work_rows,
                    &mut empty_rows,
                )?;
                if rest == Rest::Some {
                    return Ok(Rest::Some);
                }
                if spec.growing_count() > 1 || positions_id == 0 {
                    self.sliding.trim();
                }
                self.growing.call += 1;
                self.growing.is_call_open = false;
                if (work_rows >= GROWING_WORK_BUDGET || empty_rows >= GROWING_ROW_BUDGET)
                    && has_more_growing(spec, at + 1)
                {
                    return Ok(Rest::Some);
                }
                continue;
            }

            let state_addrs = [self.single_state.as_mut_ptr() as u64];
            // SAFETY: `state_addrs[0]` points to `single_state`, sized to at least `state_size()`.
            let state = unsafe { State::at(state_addrs[0] as *mut u8) };

            while self.growing.row < rows {
                let row = self.growing.row;
                let window = windows.get(row).cloned().unwrap_or(0..0);
                if !self.growing.is_row_open {
                    let keep = self.growing_heap.held() <= GROWING_HEAP_KEEP;
                    self.growing_heap.clear(keep);
                    self.growing_heap.dictionary = dictionary;
                    // SAFETY: `state_addrs[0]` is sized for `call.aggregate`.
                    let states = unsafe { States::new(&state_addrs, 0) };
                    call.aggregate.init(states);

                    while self.growing.prev_cursor < prev_rows.len()
                        && (prev_rows[self.growing.prev_cursor] as usize) < row
                    {
                        self.growing.prev_cursor += 1;
                    }
                    if let Some(prev) = prevailing.filter(|_| {
                        prev_rows.get(self.growing.prev_cursor).copied() == Some(row as u32)
                    }) {
                        self.growing.prev_cursor += 1;
                        if let Err(err) = update_range(
                            call,
                            prev,
                            row..row + 1,
                            state,
                            &mut self.growing_heap,
                            call_args,
                            &mut self.tokens,
                        ) {
                            self.growing_heap.clear(false);
                            return Err(err);
                        }
                        work_rows += 1;
                    }
                    self.growing.window_pos = window.start;
                    self.growing.is_row_open = true;
                }

                if self.growing.window_pos < window.end {
                    let budget = GROWING_WORK_BUDGET.saturating_sub(work_rows).max(1);
                    let chunk_end = (self.growing.window_pos + budget).min(window.end);
                    let chunk_len = chunk_end - self.growing.window_pos;
                    if let Err(err) = update_range(
                        call,
                        right,
                        self.growing.window_pos..chunk_end,
                        state,
                        &mut self.growing_heap,
                        call_args,
                        &mut self.tokens,
                    ) {
                        self.growing_heap.clear(false);
                        return Err(err);
                    }
                    self.growing.window_pos = chunk_end;
                    work_rows += chunk_len;
                    if self.growing.window_pos < window.end {
                        return Ok(Rest::Some);
                    }
                } else {
                    empty_rows += 1;
                }

                // SAFETY: `state_addrs[0]` is a valid initialized state for `call.aggregate`.
                let states = unsafe { States::new(&state_addrs, 0) };
                self.scratch_out.reuse(width);
                self.scratch_errors.clear();
                if let Err(err) = call.located(call.aggregate.finish(
                    states,
                    &mut self.scratch_out,
                    &mut self.growing_heap,
                    &mut self.scratch_errors,
                )) {
                    self.growing_heap.clear(false);
                    return Err(err);
                }
                for &err in self.scratch_errors.records() {
                    // SAFETY: `err`'s payload lives in `scratch_errors` and is copied into `col.errors`.
                    if let Err(push_err) =
                        unsafe { col.errors.push(CellError { row: row as u32, ..err }) }
                    {
                        self.growing_heap.clear(false);
                        return Err(push_err);
                    }
                }
                if let Err(err) = copy_single_result(
                    call.result,
                    width,
                    row,
                    rows,
                    &mut self.scratch_out,
                    &mut col.vector,
                ) {
                    self.growing_heap.clear(false);
                    return Err(err);
                }

                self.growing.row += 1;
                self.growing.is_row_open = false;

                if (work_rows >= GROWING_WORK_BUDGET || empty_rows >= GROWING_ROW_BUDGET)
                    && (self.growing.row < rows || has_more_growing(spec, at + 1))
                {
                    return Ok(Rest::Some);
                }
            }

            // Release chunks only if they grew above the small steady-state floor so subsequent
            // batches reuse the small chunk without mallocs.
            self.growing_heap
                .clear(self.growing_heap.held() <= GROWING_HEAP_KEEP);
            self.growing.call += 1;
            self.growing.is_call_open = false;
        }
        Ok(Rest::Nothing)
    }

    /// Reclaims previous-batch vectors and sizes `growing_results` once per batch for paired
    /// growing joins before `PairBatch::write` reuses `output`.
    pub fn ensure_paired_results(
        &mut self,
        spec: &WindowSpec,
        rows: usize,
        output: &mut RowBatch,
    ) -> KernelResult<()> {
        if self.growing.is_call_open {
            return Ok(());
        }
        self.reclaim_vectors(spec, output);
        let out_alloc = output.allocator();
        for (at, call) in spec.calls.iter().enumerate() {
            let width = call
                .result
                .vector_width()
                .ok_or_else(|| KernelError::invalid(format!("no value is a {}", call.result)))?;
            let col = self.growing_results.get_mut(at).ok_or_else(no_call)?;
            if !col.vector.allocator().shares_accounts(out_alloc) {
                col.vector = OwnedVector::new(width, out_alloc.clone());
            }
            if !col.errors.allocator().shares_accounts(out_alloc) {
                col.errors = CellErrors::new(out_alloc.clone());
            }
            col.vector.reuse(width);
            col.errors.clear();
            if call.result.is_variable() {
                let _ = col.vector.views(rows)?;
            } else {
                let _ = col.vector.dense_bytes(rows)?;
            }
        }
        self.growing.is_call_open = true;
        Ok(())
    }

    /// Resets the single active state slot to prepare for paired master row `row`, preserving
    /// previously bound SYMBOL dictionaries across rows of the same batch.
    pub fn begin_paired_row(&mut self, spec: &WindowSpec, row: usize) {
        self.row_offset = row;
        if self.rows.is_empty() {
            return;
        }
        for (total, call) in self.calls.iter_mut().zip(spec.calls.iter()) {
            let dictionary = total.heap.dictionary;
            let keep = total.heap.held() <= GROWING_HEAP_KEEP;
            total.heap.clear(keep);
            total.heap.dictionary = dictionary;
            // SAFETY: `self.rows` has 1 initialized slot sized to `spec.size`.
            call.aggregate
                .init(unsafe { States::new(&self.rows, call.offset as u64) });
        }
    }

    /// Finishes all aggregate calls for the single active paired master row `row` into
    /// `growing_results` and clears per-row heaps so memory stays bounded to one master row.
    pub fn finish_paired_row(
        &mut self,
        spec: &WindowSpec,
        row: usize,
        total_rows: usize,
    ) -> KernelResult<()> {
        for (at, (total, call)) in self.calls.iter_mut().zip(spec.calls.iter()).enumerate() {
            let width = call
                .result
                .vector_width()
                .ok_or_else(|| KernelError::invalid(format!("no value is a {}", call.result)))?;
            let col = self.growing_results.get_mut(at).ok_or_else(no_call)?;
            // SAFETY: `self.rows` holds the single active state slot for `row`.
            let states = unsafe { States::new(&self.rows, call.offset as u64) };
            self.scratch_out.reuse(width);
            self.scratch_errors.clear();
            if let Err(err) = call.located(call.aggregate.finish(
                states,
                &mut self.scratch_out,
                &mut total.heap,
                &mut self.scratch_errors,
            )) {
                self.release_heaps();
                return Err(err);
            }
            for &err in self.scratch_errors.records() {
                // SAFETY: `err`'s payload lives in `scratch_errors` and is copied into `col.errors`.
                if let Err(push_err) =
                    unsafe { col.errors.push(CellError { row: row as u32, ..err }) }
                {
                    self.release_heaps();
                    return Err(push_err);
                }
            }
            if let Err(err) = copy_single_result(
                call.result,
                width,
                row,
                total_rows,
                &mut self.scratch_out,
                &mut col.vector,
            ) {
                self.release_heaps();
                return Err(err);
            }
            let dictionary = total.heap.dictionary;
            let keep = total.heap.held() <= GROWING_HEAP_KEEP;
            total.heap.clear(keep);
            total.heap.dictionary = dictionary;
        }
        Ok(())
    }

    /// Truncates pre-materialized paired output columns to `rows` when an error stops the batch
    /// before its original length.
    pub fn truncate_paired_results(&mut self, spec: &WindowSpec, rows: usize) -> KernelResult<()> {
        let limit =
            u32::try_from(rows).map_err(|_| KernelError::invalid("row count overflows u32"))?;
        for (at, call) in spec.calls.iter().enumerate() {
            let col = self.growing_results.get_mut(at).ok_or_else(no_call)?;
            if call.result.is_variable() {
                let _ = col.vector.views(rows)?;
            } else {
                let _ = col.vector.dense_bytes(rows)?;
            }
            col.errors.truncate(limit);
        }
        Ok(())
    }

    /// Publishes all pre-materialized columns of a paired growing join into `batch`.
    pub fn finish_streamed(&mut self, spec: &WindowSpec, batch: &mut RowBatch) -> KernelResult<()> {
        let Self { calls, growing_results, is_swapped_to_output, .. } = self;
        for (at, (total, call)) in calls.iter().zip(spec.calls.iter()).enumerate() {
            let symbols = if call.result == SqlType::SYMBOL {
                total.symbols
            } else {
                0
            };
            let col = growing_results.get_mut(at).ok_or_else(no_call)?;
            batch.compute(call.result, symbols, |results, errors| {
                publish_growing_column(col, is_swapped_to_output, results, errors)
            })?;
        }
        // SAFETY: all variable-width outputs were copied into their column arenas.
        unsafe { batch.keep_texts() }
    }

    /// Adds the results of the first `rows` left rows to `batch`, a column per call.
    ///
    /// For range-join growing calls (`spec.streams_growing()`), swaps in the columns already
    /// folded incrementally by [`Totals::advance_growing`] (driving any remaining work if called
    /// directly in isolation).
    #[allow(clippy::too_many_arguments)]
    pub fn finish(
        &mut self,
        spec: &WindowSpec,
        right: &Positions,
        blocks: Option<&Blocks>,
        prevailing: Option<&PrevailingRows>,
        windows: &[Range<usize>],
        rows: usize,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        let streams_growing = spec.streams_growing();
        if streams_growing {
            while self.advance_growing(spec, right, blocks, prevailing, windows, rows, batch)?
                == Rest::Some
            {}
        }
        let prefixes = blocks.and_then(Blocks::prefixes);
        let Self {
            calls,
            rows: row_addrs,
            growing_results,
            is_swapped_to_output,
            ..
        } = self;
        let state_rows = if !row_addrs.is_empty() {
            row_addrs.get(..rows).ok_or_else(no_call)?
        } else {
            &[]
        };
        for (at, (total, call)) in calls.iter_mut().zip(spec.calls.iter()).enumerate() {
            let Total { heap, symbols } = total;
            let symbols = if call.result == SqlType::SYMBOL {
                *symbols
            } else {
                0
            };
            if call.prefix == Some(PrefixKind::CountAll) {
                batch.compute(call.result, 0, |results, _| {
                    eval_count_all(windows, prevailing, rows, results)
                })?;
            } else if let (Some(kind), Some(prefixes)) = (call.prefix, prefixes) {
                batch.compute(call.result, 0, |results, _| {
                    prefixes.eval(kind, windows, prevailing, rows, results)
                })?;
            } else if streams_growing && call.aggregate.grows() {
                let col = growing_results.get_mut(at).ok_or_else(no_call)?;
                batch.compute(call.result, symbols, |results, errors| {
                    publish_growing_column(col, is_swapped_to_output, results, errors)
                })?;
            } else {
                // SAFETY: the states are those of the call, which nobody else uses.
                let states = unsafe { States::new(state_rows, call.offset as u64) };
                batch.compute(call.result, symbols, |results, errors| {
                    call.located(call.aggregate.finish(states, results, heap, errors))
                })?;
            }
        }
        // SAFETY: the texts lie in the heaps and in the right side.
        unsafe { batch.keep_texts() }
    }
}

fn has_more_growing(spec: &WindowSpec, from: usize) -> bool {
    spec.calls[from..].iter().any(|call| call.aggregate.grows())
}

/// Publishes one pre-materialized growing column into `RowBatch`'s `results` and `errors` buffers
/// without ever swapping mismatched allocators into `RowBatch`.
fn publish_growing_column(
    col: &mut GrowingColumn,
    is_swapped_to_output: &mut bool,
    results: &mut OwnedVector,
    errors: &mut CellErrors,
) -> KernelResult<()> {
    if !col.vector.allocator().shares_accounts(results.allocator()) {
        return Err(KernelError::invalid(
            "output batch allocator changed during window batch",
        ));
    }
    *is_swapped_to_output = true;
    std::mem::swap(results, &mut col.vector);
    if col.errors.allocator().shares_accounts(errors.allocator()) {
        std::mem::swap(errors, &mut col.errors);
    } else {
        for &err in col.errors.records() {
            // SAFETY: `err` payload lives inside `col.errors` until cleared below.
            unsafe { errors.push(err) }?;
        }
        col.errors.clear();
    }
    Ok(())
}

/// Copies the single finished value in `scratch_out` into row `row` of `dst_vec` (sized to
/// `total_rows`), copying variable-width payloads into `dst_vec`'s arena before the caller clears
/// the aggregate heap.
pub(super) fn copy_single_result(
    ty: SqlType,
    width: usize,
    row: usize,
    total_rows: usize,
    scratch_out: &mut OwnedVector,
    dst_vec: &mut OwnedVector,
) -> KernelResult<()> {
    if ty.is_variable() {
        let view = scratch_out
            .vector_mut()
            .values::<View>()?
            .first()
            .copied()
            .unwrap_or(View::NULL);
        let (dst_views, dst_arena) = dst_vec.views(total_rows)?;
        let dst_view = dst_views.get_mut(row).ok_or_else(no_call)?;
        // SAFETY: `view` points into `scratch_out`, the active aggregate heap, or the right side,
        // all of which remain live until this copy completes.
        *dst_view = unsafe { view.copy_to(ty, dst_arena) }?;
    } else {
        let src = scratch_out.vector_mut().bytes();
        let Some(src) = src.get(..width) else {
            return Err(KernelError::invalid("an aggregate returned no value"));
        };
        let dst = dst_vec.dense_bytes(total_rows)?;
        let dst_slice = dst
            .get_mut(row * width..(row + 1) * width)
            .ok_or_else(no_call)?;
        dst_slice.copy_from_slice(src);
    }
    Ok(())
}

/// Feeds a contiguous range of `arrays` into one aggregate `state`, borrowing directly when no
/// order tokens are required and chunking into `TOKEN_CHUNK` slices when tokens are read.
pub(super) fn update_range(
    call: &Planned,
    arrays: &impl Arrays,
    range: Range<usize>,
    state: State,
    heap: &mut Heap,
    args: &mut [Vector],
    tokens: &mut AcVec<i64>,
) -> KernelResult<()> {
    for (vector, &column) in args.iter_mut().zip(call.args.iter()) {
        // SAFETY: the dictionary outlives the current left batch.
        vector.set_symbols(unsafe { arrays.column(column as usize)?.dictionary() }?);
    }
    let mut pos = range.start;
    while pos < range.end {
        let chunk = if call.has_tokens {
            (range.end - pos).min(TOKEN_CHUNK)
        } else {
            range.end - pos
        };
        for (vector, &column) in args.iter_mut().zip(call.args.iter()) {
            let values = arrays.column(column as usize)?.values;
            let values = values.wrapping_add(pos * vector.width());
            // SAFETY: `arrays` holds a dense value for every position in `range`.
            unsafe { vector.borrow(values, chunk, false) };
        }
        if call.has_tokens {
            tokens.clear();
            tokens.extend((pos..pos + chunk).map(|p| arrays.token(p)))?;
            let vector = args.get_mut(call.args.len()).ok_or_else(no_argument)?;
            // SAFETY: `tokens` has `chunk` elements and stays live for this call.
            unsafe { vector.borrow(tokens.as_ptr().cast(), chunk, false) };
        }
        call.located(
            call.aggregate
                .update_all(args, Sel::All(chunk), state, heap),
        )?;
        pos += chunk;
    }
    Ok(())
}

impl Heaps for Totals {
    fn heap(&mut self, call: usize) -> KernelResult<&mut Heap> {
        let total = self.calls.get_mut(call).ok_or_else(no_call)?;
        Ok(&mut total.heap)
    }
}

#[cold]
fn no_call() -> KernelError {
    KernelError::invalid("no such aggregate call or row")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::symbols::SymbolsDesc;

    #[test]
    fn set_symbols_ignores_zero_and_keeps_wider_dictionary() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut calls = AcVec::with_capacity_in(1, allocator.clone()).unwrap();
        calls
            .push(Total { heap: Heap::new(allocator.clone()), symbols: 0 })
            .unwrap();
        let mut totals = Totals {
            calls,
            states: AcVec::new_in(allocator.clone()),
            rows: AcVec::new_in(allocator.clone()),
            row_offset: 0,
            growing_heap: Heap::new(allocator.clone()),
            single_state: AcVec::new_in(allocator.clone()),
            args: AcVec::new_in(allocator.clone()),
            tokens: AcVec::new_in(allocator.clone()),
            scratch_out: OwnedVector::new(0, allocator.clone()),
            scratch_errors: CellErrors::new(allocator.clone()),
            growing_results: AcVec::new_in(allocator.clone()),
            growing: GrowingCursor::default(),
            sliding: SlidingState::new(&allocator),
            is_swapped_to_output: false,
        };

        let offsets = [0u64, 8u64, 16u64];
        let values = [0u8; 24];
        let narrow = SymbolsDesc {
            offsets: offsets.as_ptr() as u64,
            values: values.as_ptr() as u64,
            values_size: values.len() as u64,
            id: 1,
            generation: 1,
            count: 1,
            flags: 0,
            lookups: 0,
            lookup_count: 0,
            symbol_map: 0,
        };
        let wide = SymbolsDesc { count: 3, ..narrow };
        let narrow_addr = &raw const narrow as u64;
        let wide_addr = &raw const wide as u64;

        // SAFETY: both descriptors live for the duration of the test.
        unsafe {
            totals.set_symbols(0, 0).unwrap();
            assert_eq!(totals.calls[0].symbols, 0);
            assert!(totals.calls[0].heap.dictionary.is_none());

            totals.set_symbols(0, narrow_addr).unwrap();
            assert_eq!(totals.calls[0].symbols, narrow_addr);
            assert_eq!(totals.calls[0].heap.dictionary.unwrap().count(), 1);

            // Wider dictionary replaces narrower one.
            totals.set_symbols(0, wide_addr).unwrap();
            assert_eq!(totals.calls[0].symbols, wide_addr);
            assert_eq!(totals.calls[0].heap.dictionary.unwrap().count(), 3);

            // Zero or narrower dictionary must not erase the wider one.
            totals.set_symbols(0, 0).unwrap();
            assert_eq!(totals.calls[0].symbols, wide_addr);
            assert_eq!(totals.calls[0].heap.dictionary.unwrap().count(), 3);

            totals.set_symbols(0, narrow_addr).unwrap();
            assert_eq!(totals.calls[0].symbols, wide_addr);
            assert_eq!(totals.calls[0].heap.dictionary.unwrap().count(), 3);
        }

        let mut excess = Excess::new(usize::MAX);
        totals.renew(&mut excess);
        assert_eq!(totals.calls[0].symbols, 0);
        assert!(totals.calls[0].heap.dictionary.is_none());
    }

    #[test]
    fn approx_percentile_totals_reuses_single_state_with_bounded_memory() {
        use crate::kernel::agg::create::Function;
        use crate::kernel::time::positions::Column;
        use crate::kernel::time::reach::Reach;
        use crate::kernel::time::right::{RightParts, RightSpec};
        use crate::kernel::time::window::frames::{FrameParts, Prevailing};
        use crate::kernel::time::window::{Source, WindowCall};
        use std::sync::Arc;

        const MASTER_ROWS: usize = 2_000;
        const RIGHT_ROWS: usize = 6_000;
        const BATCH: usize = 1_000;

        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(384 * 1024);
        let allocator = tas.allocator();

        let right_spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &[],
                    columns: 3,
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    output: &[],
                    dense: &[(1, SqlType::DOUBLE), (2, SqlType::LONG)],
                },
                &allocator,
            )
            .unwrap(),
            allocator.clone(),
        )
        .unwrap();

        let arr_type = SqlType::double_array(1);
        let p_half = [1, 0, 0, 0.5f64.to_bits() as i64];
        let p_90_3 = [3, 0, 0, 0.9f64.to_bits() as i64];
        let p_25_75 = [1, 0, 1, 0.25f64.to_bits() as i64, 0.75f64.to_bits() as i64];
        let p_50_4_arr = [4, 0, 1, 0.5f64.to_bits() as i64];
        let p_50_3 = [3, 0, 0, 0.5f64.to_bits() as i64];
        let p_50_arr = [1, 0, 1, 0.5f64.to_bits() as i64];

        let calls = [
            WindowCall {
                function: Function::ApproxPercentile,
                args: &[0],
                condition: None,
                result: SqlType::DOUBLE,
                params: &p_half,
                position: 10,
            },
            WindowCall {
                function: Function::ApproxPercentile,
                args: &[0],
                condition: None,
                result: SqlType::DOUBLE,
                params: &p_90_3,
                position: 20,
            },
            WindowCall {
                function: Function::ApproxPercentile,
                args: &[0],
                condition: None,
                result: arr_type,
                params: &p_25_75,
                position: 30,
            },
            WindowCall {
                function: Function::ApproxPercentile,
                args: &[0],
                condition: None,
                result: arr_type,
                params: &p_50_4_arr,
                position: 40,
            },
            WindowCall {
                function: Function::ApproxPercentile,
                args: &[1],
                condition: None,
                result: SqlType::DOUBLE,
                params: &p_50_3,
                position: 50,
            },
            WindowCall {
                function: Function::ApproxPercentile,
                args: &[1],
                condition: None,
                result: arr_type,
                params: &p_50_arr,
                position: 60,
            },
            WindowCall {
                function: Function::ApproxPercentile,
                args: &[1],
                condition: None,
                result: arr_type,
                params: &p_50_4_arr,
                position: 70,
            },
            WindowCall {
                function: Function::Sum,
                args: &[0],
                condition: None,
                result: SqlType::DOUBLE,
                params: &[],
                position: 80,
            },
        ];

        let spec = WindowSpec::new(
            Source::Collected(right_spec),
            FrameParts {
                time: (0, SqlType::TIMESTAMP_MICRO),
                before: Reach::Constant(20_000_000),
                after: Reach::Constant(0),
                prevailing: Prevailing::Nowhere,
            },
            None,
            None,
            &calls,
            &allocator,
        )
        .unwrap();

        let right_times: Vec<i64> = (1..=RIGHT_ROWS as i64).map(|x| x * 1_000_000).collect();
        let right_d: Vec<f64> = (1..=RIGHT_ROWS as i64)
            .map(|x| ((x * 7_919) % 1_000) as f64 / ((x % 13) + 1) as f64)
            .collect();
        let right_l: Vec<i64> = (1..=RIGHT_ROWS as i64)
            .map(|x| (x * 104_729) % 100_000)
            .collect();
        let cols = [
            Column { values: right_d.as_ptr().cast(), symbols: 0 },
            Column { values: right_l.as_ptr().cast(), symbols: 0 },
        ];
        let positions = Positions {
            times: &right_times,
            columns: &cols,
            failed: &[],
            most_rows: RIGHT_ROWS,
        };

        let mut totals = Totals::new(&spec, &allocator).unwrap();
        let mut batch = RowBatch::new(&allocator);

        for chunk_start in (0..MASTER_ROWS).step_by(BATCH) {
            let chunk_len = BATCH.min(MASTER_ROWS - chunk_start);
            // Include an empty window on row 0 of the first batch to verify NULL/NaN handling.
            let windows: Vec<Range<usize>> = (0..chunk_len)
                .map(|i| {
                    let row = chunk_start + i;
                    if row == 0 {
                        0..0
                    } else {
                        let end = (3 * (row + 1)).min(RIGHT_ROWS);
                        let start = end.saturating_sub(21);
                        start..end
                    }
                })
                .collect();

            batch.clear();
            // SAFETY: `positions` and its backing slices outlive `begin` and `finish`.
            unsafe {
                totals
                    .begin(&spec, &positions, None, None, chunk_len)
                    .unwrap();
            }
            // Populate the fixed `sum(d)` call states for each row.
            let sum_call = &spec.calls[7];
            for (row, window) in windows.iter().enumerate() {
                if !window.is_empty() {
                    let mut sum_vec = Vector::new(size_of::<f64>());
                    unsafe {
                        sum_vec.borrow(
                            right_d.as_ptr().add(window.start).cast(),
                            window.len(),
                            false,
                        );
                        let state =
                            State::at((totals.of_row(row) + sum_call.offset as u64) as *mut u8);
                        sum_call
                            .aggregate
                            .update_all(
                                &[sum_vec],
                                Sel::All(window.len()),
                                state,
                                totals.heap(7).unwrap(),
                            )
                            .unwrap();
                    }
                }
            }

            totals
                .finish(
                    &spec, &positions, None, None, &windows, chunk_len, &mut batch,
                )
                .unwrap();
            batch.end(chunk_len, None).unwrap();

            assert_eq!(totals.growing_heap.allocated(), 0);
            assert!(totals.growing_heap.held() <= GROWING_HEAP_KEEP);
            assert_eq!(batch.rows(), chunk_len);
            assert_eq!(batch.columns().len(), calls.len());

            // Verify first scalar approx_percentile column and fixed sum column values.
            let a1_desc = batch.columns()[0];
            let sum_desc = batch.columns()[7];
            // SAFETY: descriptors point into `batch`'s dense fixed output buffers.
            let a1_vals =
                unsafe { std::slice::from_raw_parts(a1_desc.data as *const f64, chunk_len) };
            let sum_vals =
                unsafe { std::slice::from_raw_parts(sum_desc.data as *const f64, chunk_len) };
            if chunk_start == 0 {
                assert!(a1_vals[0].is_nan());
                assert!(sum_vals[0].is_nan());
            }
            let check_row = if chunk_start == 0 { 1 } else { 0 };
            assert!(a1_vals[check_row].is_finite());
            let expected_sum: f64 = right_d[windows[check_row].clone()].iter().sum();
            assert!((sum_vals[check_row] - expected_sum).abs() < 1e-9);
        }
    }

    fn fixed_desc<T>(ty: SqlType, slice: &[T]) -> crate::kernel::expr::input::ColumnDesc {
        use crate::kernel::expr::input::{layout, ColumnDesc};
        ColumnDesc {
            ty: ty.code(),
            layout: layout::FIXED,
            data: slice.as_ptr() as u64,
            data_size: std::mem::size_of_val(slice) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        }
    }

    #[test]
    fn wide_growing_window_yields_progress_not_done_for_preemption() {
        use crate::kernel::agg::create::Function;
        use crate::kernel::progress::Progress;
        use crate::kernel::time::reach::Reach;
        use crate::kernel::time::right::{RightParts, RightSpec};
        use crate::kernel::time::side::{Side, SideDriver};
        use crate::kernel::time::window::driver::WindowDriver;
        use crate::kernel::time::window::frames::{FrameParts, Prevailing};
        use crate::kernel::time::window::{Source, WindowCall};
        use crate::kernel::tokens::Tokens;
        use std::sync::Arc;

        const RIGHT_ROWS: usize = 10_000;
        const MASTER_ROWS: usize = 64;

        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(2 * 1024 * 1024);
        let allocator = tas.allocator();

        let right_spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &[],
                    columns: 2,
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    output: &[],
                    dense: &[(1, SqlType::DOUBLE)],
                },
                &allocator,
            )
            .unwrap(),
            allocator.clone(),
        )
        .unwrap();

        let p_half = [3, 0, 0, 0.5f64.to_bits() as i64];
        let calls = [WindowCall {
            function: Function::ApproxPercentile,
            args: &[0],
            condition: None,
            result: SqlType::DOUBLE,
            params: &p_half,
            position: 10,
        }];
        let spec = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&right_spec)),
                FrameParts {
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    before: Reach::Constant(10_000_000_000),
                    after: Reach::Constant(0),
                    prevailing: Prevailing::Nowhere,
                },
                None,
                None,
                &calls,
                &allocator,
            )
            .unwrap(),
            allocator.clone(),
        )
        .unwrap();

        let right_times: Vec<i64> = (1..=RIGHT_ROWS as i64).map(|x| x * 1_000_000).collect();
        let right_vals: Vec<f64> = (1..=RIGHT_ROWS as i64)
            .map(|x| ((x * 37) % 1_000) as f64 + 1.0)
            .collect();
        let right_cols = [
            fixed_desc(SqlType::TIMESTAMP_MICRO, &right_times),
            fixed_desc(SqlType::DOUBLE, &right_vals),
        ];
        let side = Side::new(&right_spec, Some(&spec), RIGHT_ROWS as u64, 1, &allocator).unwrap();
        let mut side_driver = SideDriver::new(&right_spec, Some(&spec), 0, &allocator).unwrap();
        // SAFETY: slices outlive `push` and `finish`.
        unsafe {
            side_driver
                .right
                .push(
                    &side.right,
                    &right_cols,
                    RIGHT_ROWS,
                    Tokens::From(0),
                    &[0u8; 2],
                )
                .unwrap();
        }
        side.right.finish(&mut side_driver.right).unwrap();
        loop {
            // SAFETY: no SYMBOL dictionaries are referenced.
            let tasks = unsafe { side.next_round(&[0u64; 2]) }.unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                side.merge(&mut side_driver, task).unwrap();
            }
        }

        let master_times: Vec<i64> = (0..MASTER_ROWS as i64)
            .map(|i| (RIGHT_ROWS as i64 - MASTER_ROWS as i64 + 1 + i) * 1_000_000)
            .collect();
        let master_cols = [fixed_desc(SqlType::TIMESTAMP_MICRO, &master_times)];
        let mut driver = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let mut output = RowBatch::new(&allocator);
        // SAFETY: `side` and `master_cols` remain live until `output` is dropped.
        unsafe {
            driver.begin(&side, &master_cols, MASTER_ROWS).unwrap();
        }
        let mut not_done_steps = 0usize;
        loop {
            // SAFETY: `side` and `master_cols` remain live.
            match unsafe { driver.next(Some(&side), &mut output) }.unwrap() {
                Progress::NotDone => not_done_steps += 1,
                Progress::HasOutput => break,
                other => panic!("unexpected progress: {other:?}"),
            }
        }
        // Sliding `APPROX_PERCENTILE` touches O(N + M) (~10,000) elements across the 64 overlapping
        // windows rather than O(N * W) (~640,000), yielding cooperatively every GROWING_WORK_BUDGET
        // (2,048 in tests) ops (~5 yields).
        assert!(
            (4..=10).contains(&not_done_steps),
            "expected O(N + M) sliding preemption yields (4..=10) on 10K window, got {not_done_steps}"
        );
        assert_eq!(output.rows(), MASTER_ROWS);

        // Verify the generic non-sliding growing path (`ARRAY_AGG`) still yields >= 20 times on the
        // same 10K x 64 wide overlapping windows.
        let arr_params = [RIGHT_ROWS as i64];
        let generic_calls = [WindowCall {
            function: Function::ArrayAgg,
            args: &[0],
            condition: None,
            result: SqlType::double_array(1),
            params: &arr_params,
            position: 10,
        }];
        let generic_spec = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&right_spec)),
                FrameParts {
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    before: Reach::Constant(10_000_000_000),
                    after: Reach::Constant(0),
                    prevailing: Prevailing::Nowhere,
                },
                None,
                None,
                &generic_calls,
                &allocator,
            )
            .unwrap(),
            allocator.clone(),
        )
        .unwrap();
        tas.set_tracker_limit(16 * 1024 * 1024);
        let mut generic_driver = WindowDriver::new(Arc::clone(&generic_spec), &allocator).unwrap();
        let mut generic_out = RowBatch::new(&allocator);
        // SAFETY: `side` and `master_cols` remain live until `generic_out` is dropped.
        unsafe {
            generic_driver
                .begin(&side, &master_cols, MASTER_ROWS)
                .unwrap();
        }
        let mut generic_not_done = 0usize;
        loop {
            // SAFETY: `side` and `master_cols` remain live.
            match unsafe { generic_driver.next(Some(&side), &mut generic_out) }.unwrap() {
                Progress::NotDone => generic_not_done += 1,
                Progress::HasOutput => break,
                other => panic!("unexpected progress: {other:?}"),
            }
        }
        assert!(
            generic_not_done >= 20,
            "expected incremental preemption yields on generic wide growing windows, got {generic_not_done}"
        );
        assert_eq!(generic_out.rows(), MASTER_ROWS);
    }

    #[test]
    fn paired_growing_window_join_stays_within_bounded_memory() {
        use crate::kernel::agg::create::Function;
        use crate::kernel::progress::Progress;
        use crate::kernel::time::reach::Reach;
        use crate::kernel::time::right::{RightParts, RightSpec};
        use crate::kernel::time::side::{Side, SideDriver};
        use crate::kernel::time::window::driver::WindowDriver;
        use crate::kernel::time::window::frames::{FrameParts, Prevailing};
        use crate::kernel::time::window::pairs::PairParts;
        use crate::kernel::time::window::{Source, WindowCall};
        use crate::kernel::tokens::Tokens;
        use std::sync::Arc;

        const MASTER_ROWS: usize = 2_000;
        const RIGHT_ROWS: usize = 6_000;
        const BATCH: usize = 1_000;

        let tas = TestAllocatorState::new().with_memory_tracker();
        // Limit covers WindowDriver + Totals + Pairs + RowBatch (Side built with separate tracker).
        let side_tas = TestAllocatorState::new();
        let side_alloc = side_tas.allocator();

        let right_spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &[],
                    columns: 3,
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    output: &[],
                    dense: &[(1, SqlType::DOUBLE), (2, SqlType::LONG)],
                },
                &side_alloc,
            )
            .unwrap(),
            side_alloc.clone(),
        )
        .unwrap();

        let right_times: Vec<i64> = (1..=RIGHT_ROWS as i64).map(|x| x * 1_000_000).collect();
        let right_d: Vec<f64> = (1..=RIGHT_ROWS as i64)
            .map(|x| ((x * 7_919) % 1_000) as f64 / ((x % 13) + 1) as f64)
            .collect();
        let right_l: Vec<i64> = (1..=RIGHT_ROWS as i64)
            .map(|x| (x * 104_729) % 100_000)
            .collect();
        let right_cols = [
            fixed_desc(SqlType::TIMESTAMP_MICRO, &right_times),
            fixed_desc(SqlType::DOUBLE, &right_d),
            fixed_desc(SqlType::LONG, &right_l),
        ];

        tas.set_tracker_limit(384 * 1024);
        let allocator = tas.allocator();
        let arr_type = SqlType::double_array(1);
        let p_half = [1, 0, 0, 0.5f64.to_bits() as i64];
        let p_90_3 = [3, 0, 0, 0.9f64.to_bits() as i64];
        let p_50_4_arr = [4, 0, 1, 0.5f64.to_bits() as i64];

        // Paired join with filter + FILTER (WHERE ...) condition + precision-4 approx_percentile.
        let calls = [
            WindowCall {
                function: Function::ApproxPercentile,
                args: &[0],
                condition: Some(2),
                result: SqlType::DOUBLE,
                params: &p_half,
                position: 10,
            },
            WindowCall {
                function: Function::ApproxPercentile,
                args: &[0],
                condition: Some(2),
                result: SqlType::DOUBLE,
                params: &p_90_3,
                position: 20,
            },
            WindowCall {
                function: Function::ApproxPercentile,
                args: &[0],
                condition: Some(2),
                result: arr_type,
                params: &p_50_4_arr,
                position: 30,
            },
            WindowCall {
                function: Function::ApproxPercentile,
                args: &[1],
                condition: None,
                result: arr_type,
                params: &p_50_4_arr,
                position: 40,
            },
            WindowCall {
                function: Function::Sum,
                args: &[0],
                condition: Some(2),
                result: SqlType::DOUBLE,
                params: &[],
                position: 50,
            },
        ];
        let spec = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&right_spec)),
                FrameParts {
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    before: Reach::Constant(20_000_000),
                    after: Reach::Constant(0),
                    prevailing: Prevailing::Nowhere,
                },
                None,
                Some(PairParts {
                    left: &[],
                    has_filter: true,
                    args: &[SqlType::DOUBLE, SqlType::LONG, SqlType::BOOLEAN],
                }),
                &calls,
                &allocator,
            )
            .unwrap(),
            allocator.clone(),
        )
        .unwrap();

        let side = Side::new(&right_spec, None, RIGHT_ROWS as u64, 1, &side_alloc).unwrap();
        let mut side_driver = SideDriver::new(&right_spec, None, 0, &side_alloc).unwrap();
        // SAFETY: slices outlive `side`.
        unsafe {
            side_driver
                .right
                .push(
                    &side.right,
                    &right_cols,
                    RIGHT_ROWS,
                    Tokens::From(0),
                    &[0u8; 3],
                )
                .unwrap();
        }
        side.right.finish(&mut side_driver.right).unwrap();
        loop {
            // SAFETY: no SYMBOL dictionaries are referenced.
            let tasks = unsafe { side.next_round(&[0u64; 3]) }.unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                side.merge(&mut side_driver, task).unwrap();
            }
        }

        let mut driver = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let mut output = RowBatch::new(&allocator);
        let mut filter_buf = Vec::<u8>::new();
        let mut cond_buf = Vec::<u8>::new();

        for chunk_start in (0..MASTER_ROWS).step_by(BATCH) {
            let chunk_len = BATCH.min(MASTER_ROWS - chunk_start);
            let master_times: Vec<i64> = (0..chunk_len)
                .map(|i| {
                    let row = chunk_start + i;
                    if row == 0 {
                        0
                    } else {
                        ((3 * (row + 1)).min(RIGHT_ROWS) as i64) * 1_000_000
                    }
                })
                .collect();
            let master_cols = [fixed_desc(SqlType::TIMESTAMP_MICRO, &master_times)];
            // SAFETY: `side` and `master_cols` live for the batch.
            unsafe {
                driver.begin(&side, &master_cols, chunk_len).unwrap();
            }
            loop {
                // SAFETY: `side` and `master_cols` live for the batch.
                match unsafe { driver.next(Some(&side), &mut output) }.unwrap() {
                    Progress::NotDone => {}
                    Progress::Evaluate => {
                        let pairs = output.rows();
                        let d_col = output.columns()[0];
                        let l_col = output.columns()[1];
                        filter_buf.clear();
                        filter_buf.resize(pairs, 1u8);
                        cond_buf.clear();
                        cond_buf.extend((0..pairs).map(|i| u8::from(i % 2 == 0)));
                        let resolved = [
                            fixed_desc(SqlType::BOOLEAN, &filter_buf),
                            d_col,
                            l_col,
                            fixed_desc(SqlType::BOOLEAN, &cond_buf),
                        ];
                        // SAFETY: resolved columns point into `output` and local buffers.
                        unsafe {
                            driver.resolve(Some(&side), &resolved).unwrap();
                        }
                    }
                    Progress::HasOutput => {
                        assert_eq!(output.rows(), chunk_len);
                        assert_eq!(output.columns().len(), 1 + calls.len());
                        let p50_desc = output.columns()[1];
                        // SAFETY: dense f64 output buffer.
                        let p50_vals = unsafe {
                            std::slice::from_raw_parts(p50_desc.data as *const f64, chunk_len)
                        };
                        if chunk_start == 0 {
                            assert!(p50_vals[0].is_nan());
                            assert!(p50_vals[1].is_finite());
                        } else {
                            assert!(p50_vals[0].is_finite());
                        }
                        break;
                    }
                    other => panic!("unexpected progress: {other:?}"),
                }
            }
        }
    }

    #[test]
    fn paired_growing_error_truncates_prior_call_cell_errors() {
        use crate::kernel::agg::create::Function;
        use crate::kernel::progress::Progress;
        use crate::kernel::time::reach::Reach;
        use crate::kernel::time::right::{RightParts, RightSpec};
        use crate::kernel::time::side::{Side, SideDriver};
        use crate::kernel::time::window::driver::WindowDriver;
        use crate::kernel::time::window::frames::{FrameParts, Prevailing};
        use crate::kernel::time::window::pairs::PairParts;
        use crate::kernel::time::window::{Source, WindowCall};
        use crate::kernel::tokens::Tokens;
        use std::sync::Arc;

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let dec_ty = SqlType::decimal(76, 0);

        let right_spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &[],
                    columns: 3,
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    output: &[],
                    dense: &[(1, SqlType::DOUBLE), (2, dec_ty)],
                },
                &allocator,
            )
            .unwrap(),
            allocator.clone(),
        )
        .unwrap();

        // Right row 0 (ts=1s): valid small decimal (10).
        // Right rows 1 & 2 (ts=2s): two copies of 2^254 whose sum overflows signed 256-bit
        // capacity in DecimalKernel::finish(), returning KernelErrorKind::Query.
        let right_times: [i64; 3] = [1_000_000, 2_000_000, 2_000_000];
        let right_d: [f64; 3] = [10.0, 20.0, 30.0];
        let right_dec: [[u64; 4]; 3] = [
            [0, 0, 0, 10],
            [0x4000_0000_0000_0000, 0, 0, 0],
            [0x4000_0000_0000_0000, 0, 0, 0],
        ];
        let right_cols = [
            fixed_desc(SqlType::TIMESTAMP_MICRO, &right_times),
            fixed_desc(SqlType::DOUBLE, &right_d),
            fixed_desc(dec_ty, &right_dec),
        ];

        // Call 0: approx_percentile with invalid fraction 1.5 (emits CellError on every non-empty
        // group during finish_paired_row).
        // Call 1: sum(DECIMAL256) that succeeds on master row 0 and returns KernelError::Query on
        // master row 1 during finish_paired_row (after Call 0 already pushed CellError { row: 1 }).
        let bad_pct = [1, 10, 0, 1.5f64.to_bits() as i64];
        let calls = [
            WindowCall {
                function: Function::ApproxPercentile,
                args: &[0],
                condition: None,
                result: SqlType::DOUBLE,
                params: &bad_pct,
                position: 10,
            },
            WindowCall {
                function: Function::Sum,
                args: &[1],
                condition: None,
                result: dec_ty,
                params: &[],
                position: 20,
            },
        ];
        let spec = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&right_spec)),
                FrameParts {
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    before: Reach::Constant(0),
                    after: Reach::Constant(0),
                    prevailing: Prevailing::Nowhere,
                },
                None,
                Some(PairParts {
                    left: &[],
                    has_filter: true,
                    args: &[SqlType::DOUBLE, dec_ty],
                }),
                &calls,
                &allocator,
            )
            .unwrap(),
            allocator.clone(),
        )
        .unwrap();

        let side = Side::new(&right_spec, None, 3, 1, &allocator).unwrap();
        let mut side_driver = SideDriver::new(&right_spec, None, 0, &allocator).unwrap();
        // SAFETY: slices outlive `side`.
        unsafe {
            side_driver
                .right
                .push(&side.right, &right_cols, 3, Tokens::From(0), &[0u8; 3])
                .unwrap();
        }
        side.right.finish(&mut side_driver.right).unwrap();
        loop {
            // SAFETY: no SYMBOL dictionaries are referenced.
            let tasks = unsafe { side.next_round(&[0u64; 3]) }.unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                side.merge(&mut side_driver, task).unwrap();
            }
        }

        let mut driver = WindowDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let mut output = RowBatch::new(&allocator);
        let mut filter_buf = Vec::<u8>::new();

        // Case 1: Master row 0 succeeds (with Call 0 CellError at row 0), master row 1 pushes
        // Call 0 CellError at row 1 and then fails Call 1 with KernelError::Query.
        // The truncated 1-row batch must retain ONLY CellError { row: 0 } and drop row 1.
        let master_times: [i64; 2] = [1_000_000, 2_000_000];
        let master_cols = [fixed_desc(SqlType::TIMESTAMP_MICRO, &master_times)];
        // SAFETY: `side` and `master_cols` live for the batch.
        unsafe {
            driver.begin(&side, &master_cols, 2).unwrap();
        }
        loop {
            // SAFETY: `side` and `master_cols` live for the batch.
            match unsafe { driver.next(Some(&side), &mut output) }.unwrap() {
                Progress::NotDone => {}
                Progress::Evaluate => {
                    let pairs = output.rows();
                    let d_col = output.columns()[0];
                    let dec_col = output.columns()[1];
                    filter_buf.clear();
                    filter_buf.resize(pairs, 1u8);
                    let resolved = [fixed_desc(SqlType::BOOLEAN, &filter_buf), d_col, dec_col];
                    // SAFETY: resolved columns point into `output` and `filter_buf`.
                    unsafe {
                        driver.resolve(Some(&side), &resolved).unwrap();
                    }
                }
                Progress::HasOutput => {
                    assert_eq!(output.rows(), 1);
                    let call0 = output.columns()[1];
                    assert_eq!(call0.error_count, 1);
                    // SAFETY: `call0.errors` points to `call0.error_count` CellError records.
                    let errs = unsafe {
                        std::slice::from_raw_parts(
                            call0.errors as *const CellError,
                            call0.error_count as usize,
                        )
                    };
                    assert_eq!(errs[0].row, 0);
                    break;
                }
                other => panic!("unexpected progress: {other:?}"),
            }
        }
        // Next step must deliver the deferred KernelErrorKind::Query from master row 1.
        // SAFETY: `side` and `master_cols` remain live.
        let err = unsafe { driver.next(Some(&side), &mut output) }.unwrap_err();
        assert!(err.is_query(), "expected query error, got {err:?}");
        assert!(
            err.message().contains("Overflow in addition"),
            "unexpected error: {err:?}"
        );

        // Case 2: Master row 0 itself fails Call 1 after Call 0 pushes CellError { row: 0 }.
        // No rows emit (truncate to 0 drops row 0's CellError cleanly) and the query error fires.
        let fail_first_times: [i64; 1] = [2_000_000];
        let fail_first_cols = [fixed_desc(SqlType::TIMESTAMP_MICRO, &fail_first_times)];
        // SAFETY: `side` and `fail_first_cols` live for the batch.
        unsafe {
            driver.begin(&side, &fail_first_cols, 1).unwrap();
        }
        let err0 = loop {
            // SAFETY: `side` and `fail_first_cols` live for the batch.
            match unsafe { driver.next(Some(&side), &mut output) } {
                Ok(Progress::NotDone) => {}
                Ok(Progress::Evaluate) => {
                    let pairs = output.rows();
                    let d_col = output.columns()[0];
                    let dec_col = output.columns()[1];
                    filter_buf.clear();
                    filter_buf.resize(pairs, 1u8);
                    let resolved = [fixed_desc(SqlType::BOOLEAN, &filter_buf), d_col, dec_col];
                    // SAFETY: resolved columns point into `output` and `filter_buf`.
                    unsafe {
                        driver.resolve(Some(&side), &resolved).unwrap();
                    }
                }
                Err(err) => break err,
                Ok(other) => panic!("unexpected progress on row-0 query error: {other:?}"),
            }
        };
        assert!(err0.is_query(), "expected query error, got {err0:?}");
    }

    #[test]
    fn growing_results_use_output_allocator_so_renew_leaves_zero_op_bytes_in_batch() {
        use crate::kernel::agg::create::Function;
        use crate::kernel::lists::{Excess, Renew};
        use crate::kernel::progress::Progress;
        use crate::kernel::time::reach::Reach;
        use crate::kernel::time::right::{RightParts, RightSpec};
        use crate::kernel::time::side::{Side, SideDriver};
        use crate::kernel::time::window::driver::WindowDriver;
        use crate::kernel::time::window::frames::{FrameParts, Prevailing};
        use crate::kernel::time::window::{Source, WindowCall};
        use crate::kernel::tokens::Tokens;
        use std::sync::Arc;

        let op_tas = TestAllocatorState::new();
        let out_tas = TestAllocatorState::new();
        let op_alloc = op_tas.allocator();
        let out_alloc = out_tas.allocator();

        let right_spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &[],
                    columns: 2,
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    output: &[],
                    dense: &[(1, SqlType::LONG)],
                },
                &op_alloc,
            )
            .unwrap(),
            op_alloc.clone(),
        )
        .unwrap();
        let calls = [WindowCall {
            function: Function::CountDistinct,
            args: &[0],
            condition: None,
            result: SqlType::LONG,
            params: &[],
            position: 0,
        }];
        let frames = FrameParts {
            time: (0, SqlType::TIMESTAMP_MICRO),
            before: Reach::Constant(10_000),
            after: Reach::Constant(0),
            prevailing: Prevailing::Nowhere,
        };
        let win_spec = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&right_spec)),
                frames,
                None,
                None,
                &calls,
                &op_alloc,
            )
            .unwrap(),
            op_alloc.clone(),
        )
        .unwrap();

        let side = Side::new(&right_spec, Some(&win_spec), 256, 1, &op_alloc).unwrap();
        let mut sdrv = SideDriver::new(&right_spec, Some(&win_spec), 0, &op_alloc).unwrap();
        let r_ts: Vec<i64> = (0..256).map(|i| i * 1_000).collect();
        let r_vals: Vec<i64> = (0..256).collect();
        let r_cols = [
            fixed_desc(SqlType::TIMESTAMP_MICRO, &r_ts),
            fixed_desc(SqlType::LONG, &r_vals),
        ];
        unsafe {
            assert!(sdrv
                .right
                .push(&side.right, &r_cols, 256, Tokens::From(0), &[0, 0])
                .unwrap());
        }
        side.right.finish(&mut sdrv.right).unwrap();
        while let tasks @ 1.. = unsafe { side.next_round(&[]) }.unwrap() {
            for t in 0..tasks {
                side.merge(&mut sdrv, t).unwrap();
            }
        }

        let mut driver = WindowDriver::new(Arc::clone(&win_spec), &op_alloc).unwrap();
        let baseline = op_tas.rss_mem_used();
        let mut output = RowBatch::new(&out_alloc);
        let l_ts: Vec<i64> = (0..2_048).map(|i| (i % 256) * 1_000).collect();
        let l_cols = [fixed_desc(SqlType::TIMESTAMP_MICRO, &l_ts)];
        unsafe {
            driver.begin(&side, &l_cols, l_ts.len()).unwrap();
        }
        loop {
            match unsafe { driver.next(Some(&side), &mut output) }.unwrap() {
                Progress::NotDone => {}
                Progress::HasOutput => {
                    assert_eq!(output.rows(), l_ts.len());
                    break;
                }
                other => panic!("unexpected progress: {other:?}"),
            }
        }
        // Renew the operator BEFORE renewing `output` (mirrors ExecutionMemory Phase 1 vs Phase 3).
        // No 16 KiB output buffer may remain charged to `op_alloc` inside `output`.
        driver.renew(&mut Excess::new(usize::MAX));
        assert!(
            op_tas.rss_mem_used() <= baseline + 4_096,
            "operator allocator still holds {} bytes (baseline {}) trapped in output RowBatch",
            op_tas.rss_mem_used(),
            baseline
        );
        drop((output, driver, sdrv, side, win_spec, right_spec));
        assert_eq!(op_tas.rss_mem_used(), 0);
        assert_eq!(out_tas.rss_mem_used(), 0);
    }
}
