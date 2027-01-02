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

//! Exact whole-partition percentiles (`percentile_cont`, `percentile_disc`, and multi-percentile
//! array variants) powered by adaptive multi-level 11-bit radix-histogram selection.
//!
//! # Execution Strategy
//!
//! - **Single-thread zero-tax fast path** (`workers <= 1` or all partitions `<= SPAN_THRESHOLD`):
//!   Computes every partition directly in its starting task's [`Function::prepare`] with zero
//!   per-task histogram arrays and zero extra `GoOn` rounds. Small partitions (`< LOCAL_RADIX_MIN`)
//!   gather order-preserving `u64` radix keys and run `select_nth_unstable`; larger partitions use
//!   an in-place 8 KiB stack histogram to avoid copying the column into a `Heap` list.
//! - **Parallel spanning-partition path** (`workers > 1` and partition `len > SPAN_THRESHOLD`):
//!   1. `prepare` (parallel): each task computes an 8 KiB L1-resident `[u32; 2049]` histogram on
//!      the top 11 bits (`shift = 53`, bin 2048 = branchless NULL sink) plus `(valid, min, max)`.
//!   2. `link` (single-threaded): merges per-task histograms in microseconds; resolves empty,
//!      constant (`min == max`), or invalid-`p` partitions in O(1); assigns hit buckets to either
//!      adaptive bit-jump `Refine` (when `count > GATHER_THRESHOLD`) or lock-free `Gather`.
//!   3. `evaluate` / `rest` / `go_on` (parallel): runs any needed zoom passes (`Refine`) and
//!      lock-free per-task bucket extraction (`Gather`), runs `select_nth_unstable` on the small
//!      gathered `u64` slices (`<= GATHER_THRESHOLD` elements per bucket), and broadcasts results
//!      in parallel across all tasks.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::percentile::{interpolate, Percentile, Percentiles};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::array::{self, to_int};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::types::tag;
use crate::kernel::expr::vector::{OwnedVector, Value};
use crate::kernel::expr::view::View;
use crate::kernel::window::failures::Failures;
use crate::kernel::window::memory::{Buffer, Cells, Shared};
use crate::kernel::window::whole::{find_spanning_partitions, SpanPartition};
use crate::kernel::window::{pieces, task_positions, tasks_of, Function, Pass, Rows, TASK};
use alloc_checked::claim::Claim;
use std::hint::select_unpredictable;
use std::marker::PhantomData;
use std::ops::Range;
use std::sync::{Mutex, PoisonError};

/// 11-bit radix: 2048 valid bins (8 KiB as `[u32; 2048]`, fitting in L1D alongside `PIECE`).
const BINS: usize = 1 << 11;
/// Extra bin 2048 absorbs NULL / non-finite values branchlessly.
const HIST_LEN: usize = BINS + 1;
const SHIFT_PASS1: u32 = 53;
const MASK_PASS1: u64 = !((1u64 << SHIFT_PASS1) - 1);

/// Maximum elements in a hit bucket before zooming another 11-bit radix level.
/// Kept small in `cfg!(test)` so unit tests exercise `Refine`, `Gather`, and `shift == 0` ties.
const GATHER_THRESHOLD: u64 = if cfg!(test) { 64 } else { 65_536 };

/// Minimum local partition length to use in-place radix selection instead of direct `u64` select.
const LOCAL_RADIX_MIN: usize = if cfg!(test) { 64 } else { 8_192 };

/// Caps concurrent refine histograms per spanning partition so adversarial multi-percentile calls
/// keep bounded memory.
const MAX_CONCURRENT_REFINE: usize = 8;

/// Histogram counter width: `u32` (8 KiB L1D-resident) for normal partitions up to `u32::MAX`
/// rows, and `u64` for single-thread local partitions exceeding `u32::MAX` rows.
trait HistCount: Copy + Default {
    fn inc(&mut self);
    fn as_u64(self) -> u64;
}

impl HistCount for u32 {
    #[inline(always)]
    fn inc(&mut self) {
        *self += 1;
    }

    #[inline(always)]
    fn as_u64(self) -> u64 {
        self as u64
    }
}

impl HistCount for u64 {
    #[inline(always)]
    fn inc(&mut self) {
        *self += 1;
    }

    #[inline(always)]
    fn as_u64(self) -> u64 {
        self
    }
}

/// Values that map bijectively to order-preserving `u64` radix keys matching QuestDB's exact SQL
/// percentile ordering (`f64::total_cmp` with `-0.0 < +0.0` and `!is_finite()` as NULL; `i64::cmp`
/// with `i64::MIN` as NULL).
pub trait RadixKey: Value + Copy + Send + Sync + 'static {
    /// Expected `SqlType` tag for this key type (`tag::DOUBLE` or `tag::LONG`).
    const EXPECTED_TAG: u8;
    /// Returns `(is_valid, order_preserving_u64_key)`.
    fn to_radix_key(self) -> (bool, u64);
    fn from_radix_key(key: u64) -> Self;
    fn sql_null() -> Self;
    fn to_f64(self) -> f64;
    fn interpolate_val(lo: Self, hi: Self, frac: f64) -> Self;
}

impl RadixKey for f64 {
    const EXPECTED_TAG: u8 = tag::DOUBLE;

    #[inline(always)]
    fn to_radix_key(self) -> (bool, u64) {
        let bits = self.to_bits();
        // Exponent all 1s <=> NaN or +/-Inf, all excluded as NULL in QuestDB.
        let is_valid = (bits & 0x7FF0_0000_0000_0000) != 0x7FF0_0000_0000_0000;
        let mask = ((bits as i64) >> 63) as u64 | 0x8000_0000_0000_0000;
        (is_valid, bits ^ mask)
    }

    #[inline(always)]
    fn from_radix_key(key: u64) -> Self {
        let inv = ((!(key as i64)) >> 63) as u64 | 0x8000_0000_0000_0000;
        f64::from_bits(key ^ inv)
    }

    #[inline(always)]
    fn sql_null() -> Self {
        f64::NAN
    }

    #[inline(always)]
    fn to_f64(self) -> f64 {
        self
    }

    #[inline(always)]
    fn interpolate_val(lo: Self, hi: Self, frac: f64) -> Self {
        interpolate(lo, hi, frac)
    }
}

impl RadixKey for i64 {
    const EXPECTED_TAG: u8 = tag::LONG;

    #[inline(always)]
    fn to_radix_key(self) -> (bool, u64) {
        (self != i64::MIN, (self as u64) ^ 0x8000_0000_0000_0000)
    }

    #[inline(always)]
    fn from_radix_key(key: u64) -> Self {
        (key ^ 0x8000_0000_0000_0000) as i64
    }

    #[inline(always)]
    fn sql_null() -> Self {
        i64::MIN
    }

    #[inline(always)]
    fn to_f64(self) -> f64 {
        self as f64
    }

    #[inline(always)]
    fn interpolate_val(lo: Self, _hi: Self, _frac: f64) -> Self {
        lo
    }
}

/// Per-task 11-bit histogram with zero padding bytes so every initialized slot is sound to read.
#[repr(C)]
#[derive(Copy, Clone)]
struct TaskHist {
    counts: [u32; BINS],
    valid: u64,
    min_key: u64,
    max_key: u64,
}

/// Local partition results produced by one task during `prepare`.
struct LocalFinished {
    before: usize,
    results: OwnedVector,
    errors: CellErrors,
}

// SAFETY: `results` and `errors` point into owned vectors / arenas.
unsafe impl Send for LocalFinished {}
// SAFETY: read-only once published in `link`.
unsafe impl Sync for LocalFinished {}

/// A bucket requiring another 11-bit radix zoom pass.
#[derive(Copy, Clone)]
struct RefineJob {
    span_idx: usize,
    /// Fixed high prefix bits common to all keys in this bucket.
    fixed_prefix: u64,
    /// Mask of fixed high bits (`!((1 << rem_bits) - 1)`).
    fixed_mask: u64,
    /// Bit shift for this pass's radix digit (`0..=42`).
    hist_shift: u32,
    /// Bitmask of this pass's digit (`(1 << width) - 1`, in `1..=0x7FF`).
    digit_mask: u64,
    /// Number of active bins (`1 << width`, in `2..=2048`).
    num_bins: usize,
    /// Global order-statistic rank of the first element in this bucket.
    base_rank: u64,
    /// Slice of `span.targets` falling inside this bucket (`target_lo..target_hi`).
    target_lo: usize,
    target_hi: usize,
    /// Base slot in `refine_hists` (`num_tasks = sp.last_task - sp.first_task + 1` slots).
    hist_slot_base: usize,
}

impl Claim for RefineJob {}

/// A hit bucket with `count <= GATHER_THRESHOLD` ready for lock-free key extraction.
#[derive(Copy, Clone)]
struct GatherJob {
    span_idx: usize,
    prefix: u64,
    mask: u64,
    /// Start offset in `gather_buf`.
    buf_base: usize,
    /// Exact total number of matching keys across all tasks of the spanning partition.
    count: usize,
    /// Start offset in `gather_task_offsets` (length `sp.last_task - sp.first_task + 1`).
    offsets_base: usize,
    /// Global rank of the first element in this bucket.
    base_rank: u64,
    /// Slice of `span.targets` falling inside this bucket.
    target_lo: usize,
    target_hi: usize,
}

impl Claim for GatherJob {}

/// State of one spanning partition while its order statistics are being resolved.
struct SpanWork {
    valid_count: usize,
    targets: AcVec<u64>,
    resolved: AcVec<Option<u64>>,
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum Stage {
    /// All spanning partitions resolved in `link`; `evaluate` writes outputs in parallel.
    Ready,
    /// Parallel zoom histogram pass running in `evaluate` (first pass) or `go_on`.
    Refine,
    /// Parallel lock-free bucket extraction running in `evaluate` or `go_on`.
    Gather,
    /// All results finalized after `Refine`/`Gather`; `go_on` writes outputs in parallel.
    Write,
    /// Output writing complete.
    Done,
}

/// Parallel adaptive radix-histogram exact percentile window function.
pub struct ParallelPercentile<T: RadixKey, const IS_CONTINUOUS: bool> {
    percentiles: Percentiles,
    values: Cells,
    results: Cells,
    width: usize,
    tasks: usize,
    spans: AcVec<SpanPartition>,
    task_spans: AcVec<[Option<u32>; 2]>,
    computed: AcVec<Mutex<Option<LocalFinished>>>,
    finished: AcVec<LocalFinished>,
    /// Compact Pass-1 histogram base slot per spanning partition.
    span_hist_bases: AcVec<usize>,
    /// Pass-1 histograms (compactly sized to `sum(sp.last_task - sp.first_task + 1)` slots).
    task_hists: Option<Shared<TaskHist>>,
    /// Per-spanning-partition order-statistic resolution state.
    span_work: AcVec<SpanWork>,
    /// Pending refine jobs waiting for a refine round.
    pending_refine: AcVec<RefineJob>,
    /// Active refine jobs executing in the current `Stage::Refine` round.
    active_refine: AcVec<RefineJob>,
    /// Per-task histograms for `active_refine`.
    refine_hists: Option<Shared<TaskHist>>,
    /// Queued gather jobs (executed once all refine jobs finish).
    gather_jobs: AcVec<GatherJob>,
    /// Prefix-summed per-task write offsets for every `GatherJob`.
    gather_task_offsets: AcVec<u32>,
    /// Single contiguous gather buffer for all `gather_jobs`.
    gather_buf: Option<Shared<u64>>,
    /// Finalized results for all spanning partitions.
    span_results: Option<LocalFinished>,
    stage: Stage,
    failures: Failures,
    allocator: QdbAllocator,
    _marker: PhantomData<T>,
}

impl<T: RadixKey, const IS_CONTINUOUS: bool> ParallelPercentile<T, IS_CONTINUOUS> {
    /// Creates a new parallel exact percentile window function.
    ///
    /// # Safety
    /// The function runs over `rows` alone. Each row has a readable `T` in `values` and a cell
    /// of width `size_of::<T>()` (scalar) or `size_of::<View>()` (array) in `results`.
    pub unsafe fn new(
        percentiles: Percentiles,
        values: Cells,
        results: Cells,
        rows: &Rows,
        workers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let tasks = tasks_of(rows.len());
        let width = match percentiles.list {
            Some(_) => size_of::<View>(),
            None => size_of::<T>(),
        };
        let mut computed = AcVec::new_in(allocator.clone());
        computed.resize_with(tasks, || Mutex::new(None))?;
        let (spans, task_spans) = find_spanning_partitions(rows, workers, allocator)?;
        let mut span_hist_bases = AcVec::new_in(allocator.clone());
        let mut total_hist_slots = 0usize;
        for sp in spans.iter() {
            span_hist_bases.push(total_hist_slots)?;
            total_hist_slots += sp.last_task - sp.first_task + 1;
        }
        let task_hists = if total_hist_slots == 0 {
            None
        } else {
            Some(Shared::new(total_hist_slots, allocator)?)
        };
        Ok(Self {
            percentiles,
            values,
            results,
            width,
            tasks,
            spans,
            task_spans,
            computed,
            finished: AcVec::new_in(allocator.clone()),
            span_hist_bases,
            task_hists,
            span_work: AcVec::new_in(allocator.clone()),
            pending_refine: AcVec::new_in(allocator.clone()),
            active_refine: AcVec::new_in(allocator.clone()),
            refine_hists: None,
            gather_jobs: AcVec::new_in(allocator.clone()),
            gather_task_offsets: AcVec::new_in(allocator.clone()),
            gather_buf: None,
            span_results: None,
            stage: Stage::Ready,
            failures: Failures::new(allocator),
            allocator: allocator.clone(),
            _marker: PhantomData,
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

    /// Computes deduplicated sorted required order-statistic ranks for `valid_count > 0`.
    fn fill_targets(&self, valid_count: usize, out: &mut AcVec<u64>) -> KernelResult<()> {
        out.clear();
        if valid_count == 0
            || self.percentiles.has_failure()
            || self.percentiles.fractions.is_empty()
        {
            return Ok(());
        }
        for &fraction in self.percentiles.fractions.iter() {
            let (place, rest) = Percentile::<f64, IS_CONTINUOUS>::place(fraction, valid_count);
            out.push(place as u64)?;
            if rest > 0.0 {
                out.push((place + 1) as u64)?;
            }
        }
        out.sort_unstable();
        dedup_sorted(out);
        Ok(())
    }

    /// Evaluates one percentile fraction from resolved `(targets, resolved)`.
    #[inline(always)]
    fn eval_fraction(valid_count: usize, targets: &[u64], resolved: &[Option<u64>], p: f64) -> T {
        let (place, rest) = Percentile::<f64, IS_CONTINUOUS>::place(p, valid_count);
        let lookup = |rank: u64| -> T {
            match targets
                .binary_search(&rank)
                .ok()
                .and_then(|idx| resolved.get(idx).copied().flatten())
            {
                Some(key) => T::from_radix_key(key),
                None => T::sql_null(),
            }
        };
        let lo = lookup(place as u64);
        if rest > 0.0 {
            T::interpolate_val(lo, lookup((place + 1) as u64), rest)
        } else {
            lo
        }
    }

    /// Writes scalar or array result for partition `row_idx` into `out`.
    fn write_partition_result(
        &self,
        row_idx: usize,
        valid_count: usize,
        targets: &[u64],
        resolved: &[Option<u64>],
        out: &mut OwnedVector,
        errors: &mut CellErrors,
    ) -> KernelResult<()> {
        if let Some(ty) = self.percentiles.list {
            let (views, arena) = out.views(row_idx + 1)?;
            let view = if valid_count == 0 || self.percentiles.fails(row_idx, errors)? {
                View::NULL
            } else {
                let shape = [to_int(self.percentiles.fractions.len())];
                array::write(arena, ty, &shape, |dst| {
                    for (slot, &fraction) in dst.iter_mut().zip(self.percentiles.fractions.iter()) {
                        *slot =
                            Self::eval_fraction(valid_count, targets, resolved, fraction).to_f64();
                    }
                    Ok(())
                })?
            };
            views[row_idx] = view;
        } else {
            let vals = out.dense::<T>(row_idx + 1)?;
            vals[row_idx] = if valid_count == 0 || self.percentiles.fails(row_idx, errors)? {
                T::sql_null()
            } else {
                let fraction = self
                    .percentiles
                    .fractions
                    .first()
                    .copied()
                    .unwrap_or(f64::NAN);
                Self::eval_fraction(valid_count, targets, resolved, fraction)
            };
        }
        Ok(())
    }

    /// Computes all local partitions in `range` using direct `u64` select (small) or single-thread
    /// in-place 11-bit radix-histogram selection (large, zero full-column copy).
    fn solve_local_partition(
        &self,
        rows: &Rows,
        range: Range<usize>,
        buf: &mut Buffer,
        scratch_keys: &mut AcVec<u64>,
        targets: &mut AcVec<u64>,
        resolved: &mut AcVec<Option<u64>>,
    ) -> KernelResult<usize> {
        let len = range.len();
        if len < LOCAL_RADIX_MIN {
            scratch_keys.clear();
            for piece in pieces(range) {
                // SAFETY: `new` guarantees readable `T` cells over `rows`.
                let slice = unsafe { self.values.values::<T>(rows.order, piece, buf) }?;
                for &v in slice {
                    let (valid, key) = v.to_radix_key();
                    if valid {
                        scratch_keys.push(key)?;
                    }
                }
            }
            let valid_count = scratch_keys.len();
            self.fill_targets(valid_count, targets)?;
            resolved.clear();
            resolved.resize(targets.len(), None)?;
            if !targets.is_empty() {
                select_u64(scratch_keys, 0, targets);
                for (slot, &rank) in resolved.iter_mut().zip(targets.iter()) {
                    *slot = scratch_keys.get(rank as usize).copied();
                }
            }
            return Ok(valid_count);
        }

        // Single-thread in-place 11-bit radix-histogram selection (no column copy, 8 KiB L1D hist
        // for normal partitions <= u32::MAX rows, u64 counters above u32::MAX rows).
        if len <= u32::MAX as usize {
            self.solve_local_radix::<u32>(rows, range, buf, scratch_keys, targets, resolved)
        } else {
            self.solve_local_radix::<u64>(rows, range, buf, scratch_keys, targets, resolved)
        }
    }

    fn solve_local_radix<C: HistCount>(
        &self,
        rows: &Rows,
        range: Range<usize>,
        buf: &mut Buffer,
        scratch_keys: &mut AcVec<u64>,
        targets: &mut AcVec<u64>,
        resolved: &mut AcVec<Option<u64>>,
    ) -> KernelResult<usize> {
        let len = range.len();
        let mut hist = [C::default(); HIST_LEN];
        let mut min_key = u64::MAX;
        let mut max_key = 0u64;
        for piece in pieces(range.clone()) {
            // SAFETY: `new` guarantees readable `T` cells over `rows`.
            let slice = unsafe { self.values.values::<T>(rows.order, piece, buf) }?;
            accumulate_pass1(slice, &mut hist, &mut min_key, &mut max_key);
        }
        let valid_count = len - hist[BINS].as_u64() as usize;
        self.fill_targets(valid_count, targets)?;
        resolved.clear();
        resolved.resize(targets.len(), None)?;
        if targets.is_empty() {
            return Ok(valid_count);
        }
        if min_key == max_key {
            resolved.fill(Some(min_key));
            return Ok(valid_count);
        }

        #[derive(Copy, Clone)]
        struct LocalRefine {
            fixed_prefix: u64,
            fixed_mask: u64,
            hist_shift: u32,
            digit_mask: u64,
            num_bins: usize,
            base_rank: u64,
            target_lo: usize,
            target_hi: usize,
        }
        impl Claim for LocalRefine {}

        #[derive(Copy, Clone)]
        struct LocalGather {
            prefix: u64,
            mask: u64,
            buf_base: usize,
            count: usize,
            base_rank: u64,
            target_lo: usize,
            target_hi: usize,
        }
        impl Claim for LocalGather {}

        let mut work = AcVec::<LocalRefine>::new_in(self.allocator.clone());
        let mut gathers = AcVec::<LocalGather>::new_in(self.allocator.clone());
        let mut total_gather = 0usize;

        // Scan Pass-1 histogram.
        let mut prefix_sum = 0u64;
        let mut t_idx = 0usize;
        for (b, &cnt_raw) in hist[..BINS].iter().enumerate() {
            let cnt = cnt_raw.as_u64();
            if cnt == 0 {
                continue;
            }
            let next_sum = prefix_sum + cnt;
            if t_idx < targets.len() && targets[t_idx] < next_sum {
                let t_lo = t_idx;
                while t_idx < targets.len() && targets[t_idx] < next_sum {
                    t_idx += 1;
                }
                let bin_prefix = (b as u64) << SHIFT_PASS1;
                if cnt <= GATHER_THRESHOLD {
                    gathers.push(LocalGather {
                        prefix: bin_prefix,
                        mask: MASK_PASS1,
                        buf_base: total_gather,
                        count: cnt as usize,
                        base_rank: prefix_sum,
                        target_lo: t_lo,
                        target_hi: t_idx,
                    })?;
                    total_gather += cnt as usize;
                } else {
                    let (fp, fm, ns, dm, nb) = next_refine_params(
                        bin_prefix,
                        MASK_PASS1,
                        SHIFT_PASS1,
                        cnt == valid_count as u64,
                        min_key,
                        max_key,
                    );
                    work.push(LocalRefine {
                        fixed_prefix: fp,
                        fixed_mask: fm,
                        hist_shift: ns,
                        digit_mask: dm,
                        num_bins: nb,
                        base_rank: prefix_sum,
                        target_lo: t_lo,
                        target_hi: t_idx,
                    })?;
                }
            }
            prefix_sum = next_sum;
            if t_idx == targets.len() {
                break;
            }
        }

        // Process any refine buckets (typically 0 for uniform, 1 for narrow financial ranges).
        let mut idx = 0usize;
        while idx < work.len() {
            let job = work[idx];
            idx += 1;
            hist.fill(C::default());
            let mut b_min = u64::MAX;
            let mut b_max = 0u64;
            for piece in pieces(range.clone()) {
                // SAFETY: `new` guarantees readable `T` cells over `rows`.
                let slice = unsafe { self.values.values::<T>(rows.order, piece, buf) }?;
                accumulate_refine_one(
                    slice,
                    job.fixed_prefix,
                    job.fixed_mask,
                    job.hist_shift,
                    job.digit_mask,
                    &mut hist,
                    &mut b_min,
                    &mut b_max,
                );
            }
            let job_valid = (0..job.num_bins).map(|b| hist[b].as_u64()).sum::<u64>();
            if b_min == b_max {
                for slot in &mut resolved[job.target_lo..job.target_hi] {
                    *slot = Some(b_min);
                }
                continue;
            }
            let mut psum = job.base_rank;
            let mut ti = job.target_lo;
            for (b, &bin_cnt) in hist.iter().enumerate().take(job.num_bins) {
                let cnt = bin_cnt.as_u64();
                if cnt == 0 {
                    continue;
                }
                let next_sum = psum + cnt;
                if ti < job.target_hi && targets[ti] < next_sum {
                    let t_lo = ti;
                    while ti < job.target_hi && targets[ti] < next_sum {
                        ti += 1;
                    }
                    let bin_prefix = job.fixed_prefix | ((b as u64) << job.hist_shift);
                    if job.hist_shift == 0 {
                        for slot in &mut resolved[t_lo..ti] {
                            *slot = Some(bin_prefix);
                        }
                    } else if cnt <= GATHER_THRESHOLD {
                        let bin_mask = !((1u64 << job.hist_shift) - 1);
                        gathers.push(LocalGather {
                            prefix: bin_prefix,
                            mask: bin_mask,
                            buf_base: total_gather,
                            count: cnt as usize,
                            base_rank: psum,
                            target_lo: t_lo,
                            target_hi: ti,
                        })?;
                        total_gather += cnt as usize;
                    } else {
                        let bin_mask = !((1u64 << job.hist_shift) - 1);
                        let (fp, fm, ns, dm, nb) = next_refine_params(
                            bin_prefix,
                            bin_mask,
                            job.hist_shift,
                            cnt == job_valid,
                            b_min,
                            b_max,
                        );
                        work.push(LocalRefine {
                            fixed_prefix: fp,
                            fixed_mask: fm,
                            hist_shift: ns,
                            digit_mask: dm,
                            num_bins: nb,
                            base_rank: psum,
                            target_lo: t_lo,
                            target_hi: ti,
                        })?;
                    }
                }
                psum = next_sum;
                if ti == job.target_hi {
                    break;
                }
            }
        }

        // Single gather pass for all local gather buckets.
        if !gathers.is_empty() {
            scratch_keys.clear();
            scratch_keys.resize(total_gather, 0u64)?;
            let mut cursors = AcVec::with_capacity_in(gathers.len(), self.allocator.clone())?;
            let mut ends = AcVec::with_capacity_in(gathers.len(), self.allocator.clone())?;
            for g in gathers.iter() {
                cursors.push(g.buf_base)?;
                ends.push(g.buf_base + g.count)?;
            }
            if gathers.len() == 1 {
                let (prefix, mask) = (gathers[0].prefix, gathers[0].mask);
                let mut cur = cursors[0];
                let end = ends[0];
                for piece in pieces(range) {
                    // SAFETY: `new` guarantees readable `T` cells over `rows`.
                    let slice = unsafe { self.values.values::<T>(rows.order, piece, buf) }?;
                    for &v in slice {
                        let (valid, key) = v.to_radix_key();
                        if valid && (key & mask) == prefix && cur < end {
                            scratch_keys[cur] = key;
                            cur += 1;
                        }
                    }
                }
            } else if gathers.len() == 2 {
                let (p0, m0) = (gathers[0].prefix, gathers[0].mask);
                let (p1, m1) = (gathers[1].prefix, gathers[1].mask);
                let (mut c0, e0) = (cursors[0], ends[0]);
                let (mut c1, e1) = (cursors[1], ends[1]);
                for piece in pieces(range) {
                    // SAFETY: `new` guarantees readable `T` cells over `rows`.
                    let slice = unsafe { self.values.values::<T>(rows.order, piece, buf) }?;
                    for &v in slice {
                        let (valid, key) = v.to_radix_key();
                        if !valid {
                            continue;
                        }
                        if (key & m0) == p0 {
                            if c0 < e0 {
                                scratch_keys[c0] = key;
                                c0 += 1;
                            }
                        } else if (key & m1) == p1 && c1 < e1 {
                            scratch_keys[c1] = key;
                            c1 += 1;
                        }
                    }
                }
            } else {
                // O(1) Pass-1 LUT (at most BINS = 2048 < u16::MAX entries) plus O(1) single-level
                // LUT or O(log K) binary search over disjoint refined buckets.
                let mut lut = [u16::MAX; BINS];
                let mut pass1_gathers = AcVec::new_in(self.allocator.clone());
                let mut refined_entries = AcVec::new_in(self.allocator.clone());
                for (gi, g) in gathers.iter().enumerate() {
                    if g.mask == MASK_PASS1 {
                        let slot = pass1_gathers.len();
                        pass1_gathers.push(gi)?;
                        lut[((g.prefix >> SHIFT_PASS1) & (BINS as u64 - 1)) as usize] = slot as u16;
                    } else {
                        refined_entries.push(RefinedEntry {
                            prefix: g.prefix,
                            mask: g.mask,
                            slot: gi,
                        })?;
                    }
                }
                let has_pass1 = !pass1_gathers.is_empty();
                let mut refined_lut = [u16::MAX; BINS];
                let refined =
                    RefinedLookup::new(refined_entries, &mut refined_lut, &self.allocator)?;
                for piece in pieces(range) {
                    // SAFETY: `new` guarantees readable `T` cells over `rows`.
                    let slice = unsafe { self.values.values::<T>(rows.order, piece, buf) }?;
                    for &v in slice {
                        let (valid, key) = v.to_radix_key();
                        if !valid {
                            continue;
                        }
                        if has_pass1 {
                            let slot = lut[((key >> SHIFT_PASS1) & (BINS as u64 - 1)) as usize];
                            if slot != u16::MAX {
                                let gi = pass1_gathers[slot as usize];
                                let cur = cursors[gi];
                                if cur < ends[gi] {
                                    scratch_keys[cur] = key;
                                    cursors[gi] = cur + 1;
                                }
                                continue;
                            }
                        }
                        if let Some(gi) = refined.lookup(key) {
                            let cur = cursors[gi];
                            if cur < ends[gi] {
                                scratch_keys[cur] = key;
                                cursors[gi] = cur + 1;
                            }
                        }
                    }
                }
            }

            let mut local_ranks = AcVec::new_in(self.allocator.clone());
            for g in gathers.iter() {
                local_ranks.clear();
                for &r in &targets[g.target_lo..g.target_hi] {
                    local_ranks.push(r - g.base_rank)?;
                }
                let slice = &mut scratch_keys[g.buf_base..g.buf_base + g.count];
                select_u64(slice, 0, &local_ranks);
                for (ti, &lr) in (g.target_lo..g.target_hi).zip(local_ranks.iter()) {
                    resolved[ti] = slice.get(lr as usize).copied();
                }
            }
        }
        Ok(valid_count)
    }

    /// Transitions after Pass-1 `link` or a `Refine` round: launches the next `Refine` batch if
    /// pending, else allocates `gather_buf` for `Stage::Gather`, else finalizes spanning results.
    fn plan_after_histogram(&mut self, from_link: bool) -> KernelResult<usize> {
        if !self.pending_refine.is_empty() {
            self.active_refine.clear();
            let mut per_span_count = AcVec::new_in(self.allocator.clone());
            per_span_count.resize(self.spans.len(), 0usize)?;
            let mut kept_pending = AcVec::new_in(self.allocator.clone());
            let mut total_slots = 0usize;
            for idx in 0..self.pending_refine.len() {
                let mut job = self.pending_refine[idx];
                if per_span_count[job.span_idx] < MAX_CONCURRENT_REFINE {
                    let sp = self.spans[job.span_idx];
                    let num_tasks = sp.last_task - sp.first_task + 1;
                    job.hist_slot_base = total_slots;
                    total_slots += num_tasks;
                    per_span_count[job.span_idx] += 1;
                    self.active_refine.push(job)?;
                } else {
                    kept_pending.push(job)?;
                }
            }
            self.pending_refine = kept_pending;
            // Free the previous refine round's histograms before allocating the next round's.
            self.refine_hists = None;
            self.refine_hists = Some(Shared::new(total_slots, &self.allocator)?);
            self.stage = Stage::Refine;
            return Ok(self.tasks);
        }

        // No more refine jobs; free histogram buffers before allocating gather buffer.
        self.task_hists = None;
        self.refine_hists = None;
        self.active_refine.clear();

        if !self.gather_jobs.is_empty() {
            let mut total_gather = 0usize;
            for job in self.gather_jobs.iter_mut() {
                job.buf_base = total_gather;
                total_gather += job.count;
            }
            self.gather_buf = Some(Shared::new(total_gather, &self.allocator)?);
            self.stage = Stage::Gather;
            return Ok(self.tasks);
        }

        self.finalize_spans()?;
        if from_link {
            self.stage = Stage::Ready;
            Ok(0)
        } else {
            self.stage = Stage::Write;
            Ok(self.tasks)
        }
    }

    /// Computes final scalar / array results for all spanning partitions once all targets resolved.
    fn finalize_spans(&mut self) -> KernelResult<()> {
        let count = self.spans.len();
        let mut results = OwnedVector::new(self.width, self.allocator.clone());
        let mut errors = CellErrors::new(self.allocator.clone());
        if self.percentiles.list.is_some() {
            results.views(count)?;
        } else {
            results.dense::<T>(count)?;
        }
        for (s, sw) in self.span_work.iter().enumerate() {
            self.write_partition_result(
                s,
                sw.valid_count,
                &sw.targets,
                &sw.resolved,
                &mut results,
                &mut errors,
            )?;
        }
        errors.sort();
        self.span_results = Some(LocalFinished { before: 0, results, errors });
        self.span_work.clear();
        self.gather_jobs.clear();
        self.gather_task_offsets.clear();
        self.gather_buf = None;
        self.task_hists = None;
        self.refine_hists = None;
        Ok(())
    }

    /// Executes one task of a parallel `Stage::Refine` round.
    fn run_refine_task(&self, rows: &Rows, task: usize) -> KernelResult<()> {
        let Some(refine_hists) = &self.refine_hists else {
            return Ok(());
        };
        let task_span = self.task_spans[task];
        let positions = task_positions(task, rows.len());
        let mut buf = Buffer::new(self.allocator.clone());
        for maybe_span in task_span {
            let Some(span_u32) = maybe_span else {
                continue;
            };
            let span_idx = span_u32 as usize;
            let sp = self.spans[span_idx];
            let range = positions.start.max(sp.start)..positions.end.min(sp.end);
            let task_offset = task - sp.first_task;

            // Collect active refine jobs belonging to this spanning partition.
            let mut job_indices = [0usize; MAX_CONCURRENT_REFINE];
            let mut job_count = 0usize;
            for (ji, job) in self.active_refine.iter().enumerate() {
                if job.span_idx == span_idx && job_count < MAX_CONCURRENT_REFINE {
                    job_indices[job_count] = ji;
                    job_count += 1;
                }
            }
            if job_count == 0 {
                continue;
            }
            if job_count == 1 {
                let job = self.active_refine[job_indices[0]];
                let mut hist = [0u32; HIST_LEN];
                let mut b_min = u64::MAX;
                let mut b_max = 0u64;
                for piece in pieces(range) {
                    // SAFETY: `new` guarantees readable `T` cells over `rows`.
                    let slice = unsafe { self.values.values::<T>(rows.order, piece, &mut buf) }?;
                    accumulate_refine_one(
                        slice,
                        job.fixed_prefix,
                        job.fixed_mask,
                        job.hist_shift,
                        job.digit_mask,
                        &mut hist,
                        &mut b_min,
                        &mut b_max,
                    );
                }
                let valid: u64 = hist[..job.num_bins].iter().map(|&c| c as u64).sum();
                let mut out_counts = [0u32; BINS];
                out_counts[..job.num_bins].copy_from_slice(&hist[..job.num_bins]);
                // SAFETY: `job.hist_slot_base + task_offset` belongs exclusively to `task`.
                unsafe {
                    refine_hists.put(
                        job.hist_slot_base + task_offset,
                        TaskHist {
                            counts: out_counts,
                            valid,
                            min_key: b_min,
                            max_key: b_max,
                        },
                    );
                }
            } else {
                let mut hists = AcVec::new_in(self.allocator.clone());
                hists.resize(job_count, [0u32; HIST_LEN])?;
                let mut mins = [u64::MAX; MAX_CONCURRENT_REFINE];
                let mut maxs = [0u64; MAX_CONCURRENT_REFINE];
                for piece in pieces(range) {
                    // SAFETY: `new` guarantees readable `T` cells over `rows`.
                    let slice = unsafe { self.values.values::<T>(rows.order, piece, &mut buf) }?;
                    for &v in slice {
                        let (valid, key) = v.to_radix_key();
                        if !valid {
                            continue;
                        }
                        for k in 0..job_count {
                            let job = self.active_refine[job_indices[k]];
                            if (key & job.fixed_mask) == job.fixed_prefix {
                                let bin =
                                    ((key >> job.hist_shift) & job.digit_mask & (BINS as u64 - 1))
                                        as usize;
                                hists[k][bin] += 1;
                                mins[k] = mins[k].min(key);
                                maxs[k] = maxs[k].max(key);
                                break;
                            }
                        }
                    }
                }
                for k in 0..job_count {
                    let job = self.active_refine[job_indices[k]];
                    let valid: u64 = hists[k][..job.num_bins].iter().map(|&c| c as u64).sum();
                    let mut out_counts = [0u32; BINS];
                    out_counts[..job.num_bins].copy_from_slice(&hists[k][..job.num_bins]);
                    // SAFETY: `job.hist_slot_base + task_offset` belongs exclusively to `task`.
                    unsafe {
                        refine_hists.put(
                            job.hist_slot_base + task_offset,
                            TaskHist {
                                counts: out_counts,
                                valid,
                                min_key: mins[k],
                                max_key: maxs[k],
                            },
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// Executes one task of the parallel lock-free `Stage::Gather` round.
    fn run_gather_task(&self, rows: &Rows, task: usize) -> KernelResult<()> {
        let Some(gather_buf) = &self.gather_buf else {
            return Ok(());
        };
        let task_span = self.task_spans[task];
        let positions = task_positions(task, rows.len());
        let mut buf = Buffer::new(self.allocator.clone());
        let mut span_jobs = AcVec::new_in(self.allocator.clone());
        let mut cursors = AcVec::new_in(self.allocator.clone());
        let mut ends = AcVec::new_in(self.allocator.clone());

        for maybe_span in task_span {
            let Some(span_u32) = maybe_span else {
                continue;
            };
            let span_idx = span_u32 as usize;
            let sp = self.spans[span_idx];
            let range = positions.start.max(sp.start)..positions.end.min(sp.end);
            let task_offset = task - sp.first_task;
            let num_tasks = sp.last_task - sp.first_task + 1;

            span_jobs.clear();
            cursors.clear();
            ends.clear();
            for (ji, job) in self.gather_jobs.iter().enumerate() {
                if job.span_idx != span_idx {
                    continue;
                }
                let start_rel = self.gather_task_offsets[job.offsets_base + task_offset] as usize;
                let end_rel = if task_offset + 1 < num_tasks {
                    self.gather_task_offsets[job.offsets_base + task_offset + 1] as usize
                } else {
                    job.count
                };
                if start_rel < end_rel {
                    span_jobs.push(ji)?;
                    cursors.push(job.buf_base + start_rel)?;
                    ends.push(job.buf_base + end_rel)?;
                }
            }
            if span_jobs.is_empty() {
                continue;
            }

            if span_jobs.len() == 1 {
                let job = self.gather_jobs[span_jobs[0]];
                // SAFETY: per-task sub-slices `[cursors[0]..ends[0])` are strictly disjoint.
                let out = unsafe { gather_buf.write(cursors[0]..ends[0]) }?;
                let mut cur = 0usize;
                let (prefix, mask) = (job.prefix, job.mask);
                for piece in pieces(range) {
                    // SAFETY: `new` guarantees readable `T` cells over `rows`.
                    let slice = unsafe { self.values.values::<T>(rows.order, piece, &mut buf) }?;
                    for &v in slice {
                        let (valid, key) = v.to_radix_key();
                        if valid && (key & mask) == prefix {
                            if let Some(slot) = out.get_mut(cur) {
                                *slot = key;
                                cur += 1;
                            }
                        }
                    }
                }
            } else if span_jobs.len() == 2 {
                let j0 = self.gather_jobs[span_jobs[0]];
                let j1 = self.gather_jobs[span_jobs[1]];
                // SAFETY: disjoint per-bucket, per-task ranges.
                let out0 = unsafe { gather_buf.write(cursors[0]..ends[0]) }?;
                let out1 = unsafe { gather_buf.write(cursors[1]..ends[1]) }?;
                let (mut c0, mut c1) = (0usize, 0usize);
                let (p0, m0) = (j0.prefix, j0.mask);
                let (p1, m1) = (j1.prefix, j1.mask);
                for piece in pieces(range) {
                    // SAFETY: `new` guarantees readable `T` cells over `rows`.
                    let slice = unsafe { self.values.values::<T>(rows.order, piece, &mut buf) }?;
                    for &v in slice {
                        let (valid, key) = v.to_radix_key();
                        if !valid {
                            continue;
                        }
                        if (key & m0) == p0 {
                            if let Some(slot) = out0.get_mut(c0) {
                                *slot = key;
                                c0 += 1;
                            }
                        } else if (key & m1) == p1 {
                            if let Some(slot) = out1.get_mut(c1) {
                                *slot = key;
                                c1 += 1;
                            }
                        }
                    }
                }
            } else {
                // O(1) Pass-1 LUT (at most BINS = 2048 < u16::MAX entries) plus O(1) single-level
                // LUT or O(log K) binary search over disjoint refined buckets.
                let mut lut = [u16::MAX; BINS];
                let mut pass1_slots = AcVec::new_in(self.allocator.clone());
                let mut refined_entries = AcVec::new_in(self.allocator.clone());
                for (idx, &ji) in span_jobs.iter().enumerate() {
                    let job = self.gather_jobs[ji];
                    if job.mask == MASK_PASS1 {
                        let lut_idx = pass1_slots.len();
                        pass1_slots.push(idx)?;
                        lut[((job.prefix >> SHIFT_PASS1) & (BINS as u64 - 1)) as usize] =
                            lut_idx as u16;
                    } else {
                        refined_entries.push(RefinedEntry {
                            prefix: job.prefix,
                            mask: job.mask,
                            slot: idx,
                        })?;
                    }
                }
                let has_pass1 = !pass1_slots.is_empty();
                let mut refined_lut = [u16::MAX; BINS];
                let refined =
                    RefinedLookup::new(refined_entries, &mut refined_lut, &self.allocator)?;
                for piece in pieces(range) {
                    // SAFETY: `new` guarantees readable `T` cells over `rows`.
                    let slice = unsafe { self.values.values::<T>(rows.order, piece, &mut buf) }?;
                    for &v in slice {
                        let (valid, key) = v.to_radix_key();
                        if !valid {
                            continue;
                        }
                        if has_pass1 {
                            let lut_idx = lut[((key >> SHIFT_PASS1) & (BINS as u64 - 1)) as usize];
                            if lut_idx != u16::MAX {
                                let idx = pass1_slots[lut_idx as usize];
                                let pos = cursors[idx];
                                if pos < ends[idx] {
                                    // SAFETY: `pos` lies inside this task's disjoint range.
                                    unsafe { gather_buf.put(pos, key) };
                                    cursors[idx] = pos + 1;
                                }
                                continue;
                            }
                        }
                        if let Some(idx) = refined.lookup(key) {
                            let pos = cursors[idx];
                            if pos < ends[idx] {
                                // SAFETY: `pos` lies inside this task's disjoint range.
                                unsafe { gather_buf.put(pos, key) };
                                cursors[idx] = pos + 1;
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn write_typed<O: Value>(
        &self,
        rows: &Rows,
        piece: &Range<usize>,
        buffer: &mut Buffer,
    ) -> KernelResult<()> {
        let fill = |out: &mut [O]| {
            rows.partitions.for_each_run(piece.clone(), |run| {
                let lost = || KernelError::invalid("a partition without a percentile result");
                let (results, errors, idx) = if let Some(span_idx) = self.span_of(run.lo, run.start)
                {
                    let sf = self.span_results.as_ref().ok_or_else(lost)?;
                    (sf.results.values::<O>()?, sf.errors.records(), span_idx)
                } else {
                    let finished = self.finished.get(run.start / TASK).ok_or_else(lost)?;
                    let partition = rows.partitions.count_before(run.start) - finished.before;
                    (
                        finished.results.values::<O>()?,
                        finished.errors.records(),
                        partition,
                    )
                };
                let result = results.get(idx).ok_or_else(lost)?;
                out[run.lo - piece.start..run.hi - piece.start].fill(*result);
                if let Ok(at) = errors.binary_search_by_key(&(idx as u32), |error| error.row) {
                    let failed = (run.lo..run.hi).map(|position| rows.order.row(position));
                    // SAFETY: `errors` keep their data until drop.
                    unsafe { self.failures.push(failed, errors[at]) }?;
                }
                Ok(())
            })
        };
        // SAFETY: `new` guarantees a cell per result, and a position is in one task.
        unsafe {
            self.results
                .write_all(rows.output_order(), piece.clone(), buffer, fill)
        }
    }

    fn write_piece(
        &self,
        rows: &Rows,
        piece: &Range<usize>,
        buffer: &mut Buffer,
    ) -> KernelResult<()> {
        if self.percentiles.list.is_some() {
            self.write_typed::<View>(rows, piece, buffer)
        } else {
            self.write_typed::<T>(rows, piece, buffer)
        }
    }
}

impl<T: RadixKey, const IS_CONTINUOUS: bool> Function for ParallelPercentile<T, IS_CONTINUOUS> {
    fn is_prepared(&self) -> bool {
        true
    }

    fn prepare(&self, rows: &Rows, task: usize) -> KernelResult<()> {
        let positions = task_positions(task, rows.len());
        let before = rows.partitions.count_before(positions.start);
        let mut count = rows.partitions.count_before(positions.end) - before;
        let task_span = self.task_spans.get(task).copied().unwrap_or([None, None]);
        if task_span[1].is_some() {
            count = count.saturating_sub(1);
        }

        let mut buf = Buffer::new(self.allocator.clone());
        let mut results = OwnedVector::new(self.width, self.allocator.clone());
        let mut errors = CellErrors::new(self.allocator.clone());
        if count > 0 {
            if self.percentiles.list.is_some() {
                results.views(count)?;
            } else {
                results.dense::<T>(count)?;
            }
            let mut scratch_keys = AcVec::new_in(self.allocator.clone());
            let mut targets = AcVec::new_in(self.allocator.clone());
            let mut resolved = AcVec::new_in(self.allocator.clone());
            let mut start = rows.partitions.next(positions.start);
            for local_idx in 0..count {
                let end = rows.partitions.next(start + 1).min(rows.len());
                let valid_count = self.solve_local_partition(
                    rows,
                    start..end,
                    &mut buf,
                    &mut scratch_keys,
                    &mut targets,
                    &mut resolved,
                )?;
                self.write_partition_result(
                    local_idx,
                    valid_count,
                    &targets,
                    &resolved,
                    &mut results,
                    &mut errors,
                )?;
                start = end;
            }
            errors.sort();
        }

        if let Some(task_hists) = &self.task_hists {
            for maybe_span in task_span {
                let Some(span_u32) = maybe_span else {
                    continue;
                };
                let span_idx = span_u32 as usize;
                let sp = self.spans[span_idx];
                let range = positions.start.max(sp.start)..positions.end.min(sp.end);
                let total_rows = range.len();
                let mut hist = [0u32; HIST_LEN];
                let mut min_key = u64::MAX;
                let mut max_key = 0u64;
                for piece in pieces(range) {
                    // SAFETY: `new` guarantees readable `T` cells over `rows`.
                    let slice = unsafe { self.values.values::<T>(rows.order, piece, &mut buf) }?;
                    accumulate_pass1(slice, &mut hist, &mut min_key, &mut max_key);
                }
                let valid = (total_rows - hist[BINS] as usize) as u64;
                let mut counts = [0u32; BINS];
                counts.copy_from_slice(&hist[..BINS]);
                let slot = self.span_hist_bases[span_idx] + (task - sp.first_task);
                // SAFETY: `span_hist_bases[span_idx] + (task - sp.first_task)` is unique to `(span_idx, task)`.
                unsafe {
                    task_hists.put(slot, TaskHist { counts, valid, min_key, max_key });
                }
            }
        }

        let mut slot = self.computed[task]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *slot = Some(LocalFinished { before, results, errors });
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
        if self.spans.is_empty() {
            self.stage = Stage::Ready;
            return Ok(());
        }

        let task_hists = self
            .task_hists
            .as_ref()
            .ok_or_else(|| KernelError::invalid("missing Pass-1 histograms"))?;

        let mut merged = [0u64; BINS];
        for s in 0..self.spans.len() {
            let sp = self.spans[s];
            let hist_base = self.span_hist_bases[s];
            let num_tasks = sp.last_task - sp.first_task + 1;
            merged.fill(0);
            let mut valid_count = 0u64;
            let mut min_key = u64::MAX;
            let mut max_key = 0u64;
            for t_off in 0..num_tasks {
                // SAFETY: `prepare` wrote slot `hist_base + t_off` for every task in `first..=last`.
                let th = unsafe { task_hists.get_ref(hist_base + t_off) };
                valid_count += th.valid;
                if th.valid > 0 {
                    min_key = min_key.min(th.min_key);
                    max_key = max_key.max(th.max_key);
                    for (dst, &src) in merged.iter_mut().zip(th.counts.iter()) {
                        *dst += src as u64;
                    }
                }
            }

            let mut targets = AcVec::new_in(self.allocator.clone());
            self.fill_targets(valid_count as usize, &mut targets)?;
            let mut resolved = AcVec::new_in(self.allocator.clone());
            resolved.resize(targets.len(), None)?;
            if !targets.is_empty() {
                if min_key == max_key {
                    resolved.fill(Some(min_key));
                } else {
                    let mut psum = 0u64;
                    let mut ti = 0usize;
                    for (b, &cnt) in merged.iter().enumerate() {
                        if cnt == 0 {
                            continue;
                        }
                        let next_sum = psum + cnt;
                        if ti < targets.len() && targets[ti] < next_sum {
                            let t_lo = ti;
                            while ti < targets.len() && targets[ti] < next_sum {
                                ti += 1;
                            }
                            let bin_prefix = (b as u64) << SHIFT_PASS1;
                            if cnt <= GATHER_THRESHOLD {
                                let offsets_base = self.gather_task_offsets.len();
                                let mut running = 0u32;
                                for t_off in 0..num_tasks {
                                    // SAFETY: written in `prepare`.
                                    let th = unsafe { task_hists.get_ref(hist_base + t_off) };
                                    self.gather_task_offsets.push(running)?;
                                    running += th.counts[b];
                                }
                                self.gather_jobs.push(GatherJob {
                                    span_idx: s,
                                    prefix: bin_prefix,
                                    mask: MASK_PASS1,
                                    buf_base: 0,
                                    count: cnt as usize,
                                    offsets_base,
                                    base_rank: psum,
                                    target_lo: t_lo,
                                    target_hi: ti,
                                })?;
                            } else {
                                let (fp, fm, ns, dm, nb) = next_refine_params(
                                    bin_prefix,
                                    MASK_PASS1,
                                    SHIFT_PASS1,
                                    cnt == valid_count,
                                    min_key,
                                    max_key,
                                );
                                self.pending_refine.push(RefineJob {
                                    span_idx: s,
                                    fixed_prefix: fp,
                                    fixed_mask: fm,
                                    hist_shift: ns,
                                    digit_mask: dm,
                                    num_bins: nb,
                                    base_rank: psum,
                                    target_lo: t_lo,
                                    target_hi: ti,
                                    hist_slot_base: 0,
                                })?;
                            }
                        }
                        psum = next_sum;
                        if ti == targets.len() {
                            break;
                        }
                    }
                }
            }
            self.span_work.push(SpanWork {
                valid_count: valid_count as usize,
                targets,
                resolved,
            })?;
        }

        // Free Pass-1 histograms before allocating refine histograms or gather buffer.
        self.task_hists = None;
        self.plan_after_histogram(true)?;
        Ok(())
    }

    fn evaluate<'a>(&'a self, rows: &'a Rows<'a>, task: usize) -> KernelResult<Option<Pass<'a>>> {
        match self.stage {
            Stage::Ready => {
                let mut buffer = Buffer::new(self.allocator.clone());
                Ok(Some(Box::new(move |piece, _| {
                    self.write_piece(rows, piece, &mut buffer)
                })))
            }
            Stage::Refine => {
                self.run_refine_task(rows, task)?;
                Ok(None)
            }
            Stage::Gather => {
                self.run_gather_task(rows, task)?;
                Ok(None)
            }
            Stage::Write | Stage::Done => Ok(None),
        }
    }

    fn rest(&mut self) -> KernelResult<usize> {
        match self.stage {
            Stage::Ready | Stage::Done => {
                self.stage = Stage::Done;
                Ok(0)
            }
            Stage::Refine => {
                let refine_hists = self
                    .refine_hists
                    .as_ref()
                    .ok_or_else(|| KernelError::invalid("missing refine histograms"))?;
                let mut merged = [0u64; BINS];
                for ji in 0..self.active_refine.len() {
                    let job = self.active_refine[ji];
                    let sp = self.spans[job.span_idx];
                    let num_tasks = sp.last_task - sp.first_task + 1;
                    merged[..job.num_bins].fill(0);
                    let mut job_valid = 0u64;
                    let mut b_min = u64::MAX;
                    let mut b_max = 0u64;
                    for t_off in 0..num_tasks {
                        // SAFETY: `run_refine_task` wrote slot `hist_slot_base + t_off`.
                        let th = unsafe { refine_hists.get_ref(job.hist_slot_base + t_off) };
                        job_valid += th.valid;
                        if th.valid > 0 {
                            b_min = b_min.min(th.min_key);
                            b_max = b_max.max(th.max_key);
                            for (dst, &src) in merged[..job.num_bins]
                                .iter_mut()
                                .zip(th.counts[..job.num_bins].iter())
                            {
                                *dst += src as u64;
                            }
                        }
                    }

                    if b_min == b_max {
                        let sw = &mut self.span_work[job.span_idx];
                        for slot in &mut sw.resolved[job.target_lo..job.target_hi] {
                            *slot = Some(b_min);
                        }
                        continue;
                    }

                    let mut psum = job.base_rank;
                    let mut ti = job.target_lo;
                    for b in 0..job.num_bins {
                        let cnt = merged[b];
                        if cnt == 0 {
                            continue;
                        }
                        let next_sum = psum + cnt;
                        let sw_targets = &self.span_work[job.span_idx].targets;
                        if ti < job.target_hi && sw_targets[ti] < next_sum {
                            let t_lo = ti;
                            while ti < job.target_hi && sw_targets[ti] < next_sum {
                                ti += 1;
                            }
                            let bin_prefix = job.fixed_prefix | ((b as u64) << job.hist_shift);
                            if job.hist_shift == 0 {
                                let sw = &mut self.span_work[job.span_idx];
                                for slot in &mut sw.resolved[t_lo..ti] {
                                    *slot = Some(bin_prefix);
                                }
                            } else if cnt <= GATHER_THRESHOLD {
                                let bin_mask = !((1u64 << job.hist_shift) - 1);
                                let offsets_base = self.gather_task_offsets.len();
                                let mut running = 0u32;
                                for t_off in 0..num_tasks {
                                    // SAFETY: written in `run_refine_task`.
                                    let th =
                                        unsafe { refine_hists.get_ref(job.hist_slot_base + t_off) };
                                    self.gather_task_offsets.push(running)?;
                                    running += th.counts[b];
                                }
                                self.gather_jobs.push(GatherJob {
                                    span_idx: job.span_idx,
                                    prefix: bin_prefix,
                                    mask: bin_mask,
                                    buf_base: 0,
                                    count: cnt as usize,
                                    offsets_base,
                                    base_rank: psum,
                                    target_lo: t_lo,
                                    target_hi: ti,
                                })?;
                            } else {
                                let bin_mask = !((1u64 << job.hist_shift) - 1);
                                let (fp, fm, ns, dm, nb) = next_refine_params(
                                    bin_prefix,
                                    bin_mask,
                                    job.hist_shift,
                                    cnt == job_valid,
                                    b_min,
                                    b_max,
                                );
                                self.pending_refine.push(RefineJob {
                                    span_idx: job.span_idx,
                                    fixed_prefix: fp,
                                    fixed_mask: fm,
                                    hist_shift: ns,
                                    digit_mask: dm,
                                    num_bins: nb,
                                    base_rank: psum,
                                    target_lo: t_lo,
                                    target_hi: ti,
                                    hist_slot_base: 0,
                                })?;
                            }
                        }
                        psum = next_sum;
                        if ti == job.target_hi {
                            break;
                        }
                    }
                }
                self.plan_after_histogram(false)
            }
            Stage::Gather => {
                let gather_buf = self
                    .gather_buf
                    .take()
                    .ok_or_else(|| KernelError::invalid("missing gather buffer"))?;
                let mut local_ranks = AcVec::new_in(self.allocator.clone());
                for ji in 0..self.gather_jobs.len() {
                    let job = self.gather_jobs[ji];
                    local_ranks.clear();
                    let sw = &mut self.span_work[job.span_idx];
                    for &r in &sw.targets[job.target_lo..job.target_hi] {
                        local_ranks.push(r - job.base_rank)?;
                    }
                    // SAFETY: all `job.count` elements in `buf_base..buf_base+count` were written
                    // by `run_gather_task` and no task runs now.
                    let slice =
                        unsafe { gather_buf.write(job.buf_base..job.buf_base + job.count) }?;
                    select_u64(slice, 0, &local_ranks);
                    for (ti, &lr) in (job.target_lo..job.target_hi).zip(local_ranks.iter()) {
                        sw.resolved[ti] = slice.get(lr as usize).copied();
                    }
                }
                drop(gather_buf);
                self.finalize_spans()?;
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
            Stage::Refine => self.run_refine_task(rows, call),
            Stage::Gather => self.run_gather_task(rows, call),
            Stage::Write => {
                let mut buffer = Buffer::new(self.allocator.clone());
                for piece in pieces(task_positions(call, rows.len())) {
                    self.write_piece(rows, &piece, &mut buffer)?;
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

/// Branchless Pass-1 11-bit histogram accumulation (`shift = 53`, bin 2048 = NULL sink).
#[inline(always)]
fn accumulate_pass1<T: RadixKey, C: HistCount>(
    slice: &[T],
    hist: &mut [C; HIST_LEN],
    min_key: &mut u64,
    max_key: &mut u64,
) {
    let mut lo = *min_key;
    let mut hi = *max_key;
    for &v in slice {
        let (valid, key) = v.to_radix_key();
        let bin = select_unpredictable(valid, (key >> SHIFT_PASS1) as usize, BINS);
        hist[bin].inc();
        lo = lo.min(select_unpredictable(valid, key, u64::MAX));
        hi = hi.max(select_unpredictable(valid, key, 0));
    }
    *min_key = lo;
    *max_key = hi;
}

/// Branchless single-bucket refine histogram accumulation.
#[allow(clippy::too_many_arguments)]
#[inline(always)]
fn accumulate_refine_one<T: RadixKey, C: HistCount>(
    slice: &[T],
    fixed_prefix: u64,
    fixed_mask: u64,
    hist_shift: u32,
    digit_mask: u64,
    hist: &mut [C; HIST_LEN],
    min_key: &mut u64,
    max_key: &mut u64,
) {
    let mut lo = *min_key;
    let mut hi = *max_key;
    for &v in slice {
        let (valid, key) = v.to_radix_key();
        let matched = valid & ((key & fixed_mask) == fixed_prefix);
        let bin = select_unpredictable(
            matched,
            ((key >> hist_shift) & digit_mask & (BINS as u64 - 1)) as usize,
            BINS,
        );
        hist[bin].inc();
        lo = lo.min(select_unpredictable(matched, key, u64::MAX));
        hi = hi.max(select_unpredictable(matched, key, 0));
    }
    *min_key = lo;
    *max_key = hi;
}

/// Computes `(fixed_prefix, fixed_mask, next_shift, digit_mask, num_bins)` for refining a bucket
/// whose bits down to `hist_shift` are fixed to `(bin_prefix, bin_mask)`.
///
/// When `is_sole_bin` is true (`bin_count == parent_valid_count`), `(parent_min, parent_max)` are
/// the exact bounds of this bucket, enabling an adaptive bit-jump past all shared leading bits.
#[inline(always)]
fn next_refine_params(
    bin_prefix: u64,
    bin_mask: u64,
    hist_shift: u32,
    is_sole_bin: bool,
    parent_min: u64,
    parent_max: u64,
) -> (u64, u64, u32, u64, usize) {
    let (rem_bits, fixed_prefix, fixed_mask) = if is_sole_bin {
        let common = (parent_min ^ parent_max).leading_zeros();
        let rem = (64 - common).min(hist_shift);
        let mask = !((1u64 << rem) - 1);
        (rem, parent_min & mask, mask)
    } else {
        (hist_shift, bin_prefix, bin_mask)
    };
    let next_shift = rem_bits.saturating_sub(11);
    let width = rem_bits - next_shift;
    let digit_mask = (1u64 << width) - 1;
    let num_bins = 1usize << width;
    (fixed_prefix, fixed_mask, next_shift, digit_mask, num_bins)
}

/// A disjoint refined gather bucket `(prefix, mask)` mapped to its caller slot index.
#[derive(Copy, Clone)]
struct RefinedEntry {
    prefix: u64,
    mask: u64,
    slot: usize,
}

impl Claim for RefinedEntry {}

/// Fast lookup structure for refined gather buckets:
/// - `SingleLevel`: O(1) 2,048-entry `[u16; BINS]` LUT when all refined buckets share one
///   `(parent_prefix, parent_mask, shift)` (e.g., narrow-range `MULTI_PERCENTILE_CONT`);
/// - `MultiLevel`: O(log K) `partition_point` binary search over disjoint prefixes sorted ascending.
enum RefinedLookup<'a> {
    Empty,
    SingleLevel {
        parent_prefix: u64,
        parent_mask: u64,
        shift: u32,
        lut: &'a [u16; BINS],
        slots: AcVec<usize>,
    },
    MultiLevel {
        entries: AcVec<RefinedEntry>,
    },
}

impl<'a> RefinedLookup<'a> {
    fn new(
        mut entries: AcVec<RefinedEntry>,
        lut: &'a mut [u16; BINS],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let Some(&first) = entries.first() else {
            return Ok(Self::Empty);
        };
        let shift = first.mask.trailing_zeros();
        let parent_mask = if shift + 11 >= 64 {
            0
        } else {
            !((1u64 << (shift + 11)) - 1)
        };
        let parent_prefix = first.prefix & parent_mask;
        let is_single_level = entries
            .iter()
            .all(|e| e.mask == first.mask && (e.prefix & parent_mask) == parent_prefix);
        if is_single_level {
            lut.fill(u16::MAX);
            let mut slots = AcVec::with_capacity_in(entries.len(), allocator.clone())?;
            for e in entries.iter() {
                let bin = ((e.prefix >> shift) & (BINS as u64 - 1)) as usize;
                debug_assert_eq!(lut[bin], u16::MAX);
                lut[bin] = slots.len() as u16;
                slots.push(e.slot)?;
            }
            return Ok(Self::SingleLevel { parent_prefix, parent_mask, shift, lut, slots });
        }
        entries.sort_unstable_by_key(|e| e.prefix);
        Ok(Self::MultiLevel { entries })
    }

    #[inline(always)]
    fn lookup(&self, key: u64) -> Option<usize> {
        match self {
            Self::Empty => None,
            Self::SingleLevel { parent_prefix, parent_mask, shift, lut, slots } => {
                if (key & *parent_mask) == *parent_prefix {
                    let idx = lut[((key >> *shift) & (BINS as u64 - 1)) as usize];
                    if idx != u16::MAX {
                        return Some(slots[idx as usize]);
                    }
                }
                None
            }
            Self::MultiLevel { entries } => {
                let pos = entries.partition_point(|e| e.prefix <= key);
                if pos > 0 {
                    let e = entries[pos - 1];
                    if (key & e.mask) == e.prefix {
                        return Some(e.slot);
                    }
                }
                None
            }
        }
    }
}

/// Deduplicates a sorted `AcVec<u64>` in place.
fn dedup_sorted(vec: &mut AcVec<u64>) {
    if vec.len() <= 1 {
        return;
    }
    let mut write = 1usize;
    for read in 1..vec.len() {
        if vec[read] != vec[write - 1] {
            vec[write] = vec[read];
            write += 1;
        }
    }
    vec.truncate(write);
}

/// Divide-and-conquer multi-rank selection on `u64` keys directly (single `cmp` instruction per
/// comparison, ~3x faster than `f64::total_cmp`).
fn select_u64(values: &mut [u64], from: usize, places: &[u64]) {
    let middle = places.len() / 2;
    let Some(&place_u64) = places.get(middle) else {
        return;
    };
    let place = place_u64 as usize;
    if place < from {
        return;
    }
    let index = place - from;
    if index >= values.len() {
        return;
    }
    let (left, _, right) = values.select_nth_unstable(index);
    let before = places.partition_point(|&at| (at as usize) < place);
    let after = places.partition_point(|&at| (at as usize) <= place);
    select_u64(left, from, places.get(..before).unwrap_or_default());
    select_u64(right, place + 1, places.get(after..).unwrap_or_default());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    #[test]
    fn refined_lookup_single_level_and_multi_level_exact() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // Empty lookup returns None for every key.
        let mut lut_empty = [u16::MAX; BINS];
        let empty =
            RefinedLookup::new(AcVec::new_in(alloc.clone()), &mut lut_empty, &alloc).unwrap();
        assert!(matches!(empty, RefinedLookup::Empty));
        assert_eq!(empty.lookup(0), None);
        assert_eq!(empty.lookup(u64::MAX), None);

        // Single-level: many refined buckets sharing one parent prefix & shift (depth 2, shift = 42).
        let shift = 42u32;
        let mask = !((1u64 << shift) - 1);
        let parent_prefix = 0x4000_0000_0000_0000u64;
        let mut single_entries = AcVec::new_in(alloc.clone());
        for (slot, bin) in [0u64, 1, 7, 512, 1023, 2047].into_iter().enumerate() {
            single_entries
                .push(RefinedEntry {
                    prefix: parent_prefix | (bin << shift),
                    mask,
                    slot: slot + 100,
                })
                .unwrap();
        }
        let mut lut_single = [u16::MAX; BINS];
        let single = RefinedLookup::new(single_entries, &mut lut_single, &alloc).unwrap();
        assert!(matches!(single, RefinedLookup::SingleLevel { .. }));
        for (slot, bin) in [0u64, 1, 7, 512, 1023, 2047].into_iter().enumerate() {
            let base = parent_prefix | (bin << shift);
            assert_eq!(single.lookup(base), Some(slot + 100));
            assert_eq!(
                single.lookup(base | ((1u64 << shift) - 1)),
                Some(slot + 100)
            );
        }
        assert_eq!(single.lookup(parent_prefix | (2u64 << shift)), None);
        assert_eq!(single.lookup(0), None);
        assert_eq!(single.lookup(u64::MAX), None);

        // Multi-level: disjoint buckets across different depths and parent prefixes.
        let mut multi_entries = AcVec::new_in(alloc.clone());
        let m42 = !((1u64 << 42) - 1);
        let m31 = !((1u64 << 31) - 1);
        let m20 = !((1u64 << 20) - 1);
        let buckets = [
            (0x0000_0000_0000_0000u64, m42, 10usize), // [0, 2^42 - 1]
            (0x4000_0000_0000_0000u64 | (3u64 << 31), m31, 20), // depth 3
            (0x4000_0000_0000_0000u64 | (5u64 << 42), m42, 30), // depth 2
            (0xFFFF_FFFF_FFF0_0000u64, m20, 40),      // top of u64 space
        ];
        // Insert unsorted to verify sorting + partition_point.
        for &(prefix, mask, slot) in buckets.iter().rev() {
            multi_entries
                .push(RefinedEntry { prefix, mask, slot })
                .unwrap();
        }
        let mut lut_multi = [u16::MAX; BINS];
        let multi = RefinedLookup::new(multi_entries, &mut lut_multi, &alloc).unwrap();
        assert!(matches!(multi, RefinedLookup::MultiLevel { .. }));
        for &(prefix, mask, slot) in &buckets {
            let end = prefix | !mask;
            assert_eq!(multi.lookup(prefix), Some(slot));
            assert_eq!(multi.lookup(end), Some(slot));
            if prefix > 0 {
                assert_eq!(multi.lookup(prefix - 1), None);
            }
            if end < u64::MAX {
                assert_eq!(multi.lookup(end + 1), None);
            }
        }
        drop((empty, single, multi));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
