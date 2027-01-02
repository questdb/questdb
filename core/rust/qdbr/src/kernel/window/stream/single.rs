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

//! Aggregates over bounded ROWS frames that slide over a stream of one partition.
//!
//! The rows that later frames read and those of the batch lie one after another, as if all rows
//! were there. So the frames find their bounds and slide as in a window whose rows are stored,
//! see [`frame`](crate::kernel::window::frame) and [`aggregate`](crate::kernel::window::aggregate),
//! and go on from batch to batch where that goes on from piece to piece.
//!
//! Only bounded ROWS frames of 16 to `2 * PIECE` (4,096) rows of folds that vectorize or undo rows
//! take this path. Cycles (instructions) per row over 1,000,000 rows on one thread of an M4 Pro
//! under load, `Slid`/`Near` against `Single`:
//!
//! | frame              | `sum(DOUBLE)`      | `max(LONG)`        | `count`            | `stddev_samp`      | `sum(DECIMAL64)`   |
//! |--------------------|--------------------|--------------------|--------------------|--------------------|--------------------|
//! | 10 rows            | 7.7 (76), 8.9 (66) | -                  | 6.8 (60), 5.4 (27) | 9.8 (93), 15.6 (91)| 9.2 (67), 19.4 (52)|
//! | 60 rows            | 9.6 (73), 6.0 (34) | 9.0 (51), 5.0 (31) | 8.7 (53), 5.4 (27) | 12.9 (80), 13.3 (61)| 9.9 (67), 19.4 (52)|
//! | 4,000 rows         | 10.1 (73), 6.4 (28)| 9.1 (51), 5.6 (26) | 8.3 (53), 5.6 (28) | 13.2 (80), 18.2 (66)| 9.9 (67), 19.6 (53)|
//! | 20,000/30,000 rows | 10.9 (73), 16.1 (65)| 9.2 (51), 11.2 (46)| 8.5 (53), 6.0 (29) | 13.1 (80), 90.6 (307)| 9.9 (67), 19.6 (54)|
//! | RANGE, 3 rows      | 10.0 (91), 20.5 (157)| 8.3 (71), 21.0 (154)| 9.2 (74), 8.7 (43) | 11.4 (99), 25.6 (182)| 9.2 (87), 23.5 (68)|
//!
//! For `avg`, counts match `sum`; for `min(DOUBLE)`, `ksum`, `var`, `corr` and `covar`, counts
//! match `stddev`: the queue of [`Slid`](super::frames::Slid) wins for RANGE frames (unknown row
//! count and 2-3x cost on short frames), longer frames, and scalar folds.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::window::aggregate::{Follow, Results, WindowFold};
use crate::kernel::window::arguments::Argument;
use crate::kernel::window::failures::Failures;
use crate::kernel::window::frame::{count_rows, Frame, FrameMode, LegacyRangeEdges, NULL_TIME};
use crate::kernel::window::memory::{with_width, Buffer, Cells, Order};
use crate::kernel::window::stream::frames::{InTime, SlidCore, Span};
use crate::kernel::window::stream::{Batch, States, Step};
use crate::kernel::window::{pieces, Run, PIECE};
use std::marker::PhantomData;

/// Trailing timestamp and frame-length state for an unpartitioned RANGE frame running in `Single`.
struct RangeState {
    edges: LegacyRangeEdges,
    times: Tail,
    first_non_null: Option<i64>,
    is_descending: Option<bool>,
    last_from: usize,
    last_to: usize,
    slid_rows: u64,
    slid_frame_sum: u64,
    max_frame: usize,
}

impl RangeState {
    fn new(frame: Frame, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            edges: LegacyRangeEdges::new(frame, Cells::NONE, allocator)?,
            times: Tail::new(size_of::<i64>(), allocator),
            first_non_null: None,
            is_descending: None,
            last_from: 0,
            last_to: 0,
            slid_rows: 0,
            slid_frame_sum: 0,
            max_frame: 0,
        })
    }

    fn clear(&mut self) {
        self.edges.clear();
        self.times.clear();
        self.first_non_null = None;
        self.is_descending = None;
        self.last_from = 0;
        self.last_to = 0;
        self.slid_rows = 0;
        self.slid_frame_sum = 0;
        self.max_frame = 0;
    }

    fn drop_buffers(&mut self) {
        self.edges.clear();
        self.times.drop_buffer();
    }

    /// Detects ascending vs descending timestamp order once two distinct non-NULL timestamps arrive.
    ///
    /// # Safety
    /// `times` holds `rows` readable `i64` timestamps.
    #[inline(always)]
    unsafe fn detect_direction(&mut self, times: Cells, rows: usize) {
        if self.is_descending.is_some() {
            return;
        }
        for row in 0..rows {
            // SAFETY: forwarded to the caller.
            let t = unsafe { times.read::<i64>(row) };
            if t == NULL_TIME {
                continue;
            }
            match self.first_non_null {
                None => self.first_non_null = Some(t),
                Some(first) if t != first => {
                    self.is_descending = Some(t < first);
                    return;
                }
                _ => {}
            }
        }
    }
}

/// Core piece-by-piece stream runner shared by [`Single`] and [`AdaptiveRange`].
struct SingleCore<F, S> {
    frame: Frame,
    scan: S,
    buffer: Buffer,
    /// By argument: the values that frames read, and where the scan finds them.
    arguments: AcVec<Tail>,
    cells: AcVec<Cells>,
    /// The frames of a piece.
    from: AcVec<usize>,
    to: AcVec<usize>,
    /// Present only for bounded RANGE frames driven by [`AdaptiveRange`].
    range: Option<RangeState>,
    /// The rows so far.
    rows: usize,
    tier: Tier,
    fold: PhantomData<F>,
}

impl<F: WindowFold, S: Follow<F>> SingleCore<F, S> {
    fn new(
        frame: Frame,
        scan: S,
        arguments: &AcVec<Argument>,
        range: Option<RangeState>,
        tier: Tier,
    ) -> KernelResult<Self> {
        let allocator = arguments.allocator();
        let mut tails = AcVec::new_in(allocator.clone());
        for argument in arguments.iter() {
            tails.push(Tail::new(argument.width, allocator))?;
        }
        Ok(Self {
            frame,
            scan,
            buffer: Buffer::new(allocator.clone()),
            arguments: tails,
            cells: AcVec::new_in(allocator.clone()),
            from: AcVec::new_in(allocator.clone()),
            to: AcVec::new_in(allocator.clone()),
            range,
            rows: 0,
            tier,
            fold: PhantomData,
        })
    }

    fn clear(&mut self) {
        self.rows = 0;
        self.scan.clear();
        self.arguments.iter_mut().for_each(Tail::clear);
        if let Some(range) = &mut self.range {
            range.clear();
        }
    }

    fn drop_buffers(&mut self) {
        let allocator = self.arguments.allocator().clone();
        self.scan.clear();
        self.arguments.iter_mut().for_each(Tail::drop_buffer);
        self.from = AcVec::new_in(allocator.clone());
        self.to = AcVec::new_in(allocator.clone());
        self.buffer = Buffer::new(allocator);
        if let Some(range) = &mut self.range {
            range.drop_buffers();
        }
    }

    unsafe fn run_with<R: Results<F::Out>>(
        &mut self,
        batch: &Batch,
        results: &R,
    ) -> KernelResult<()> {
        if batch.rows == 0 {
            return Ok(());
        }
        let Self {
            frame,
            scan,
            buffer,
            arguments,
            cells,
            from,
            to,
            range,
            rows,
            tier,
            ..
        } = self;
        let start = *rows;
        let end = start + batch.rows;
        let keep_first = match range {
            Some(range) => scan
                .first()
                .min(range.edges.first_pos())
                .min(range.last_from),
            None => scan.first(),
        };
        if let Some(range) = range.as_mut() {
            let times = batch
                .times
                .ok_or_else(|| KernelError::invalid("a RANGE frame without timestamps"))?;
            // SAFETY: the batch has a timestamp for each row.
            unsafe {
                range.detect_direction(times, batch.rows);
                range.times.add(times, batch.rows, keep_first, start)?;
            }
            range.edges.set_times(range.times.cells());
        }
        cells.clear();
        for (tail, &own) in arguments.iter_mut().zip(batch.arguments) {
            // SAFETY: the batch has a value of the argument for each row.
            unsafe { tail.add(own, batch.rows, keep_first, start) }?;
            cells.push(tail.cells())?;
        }
        *rows = end;
        scan.follow(cells, end)?;
        // SAFETY: the batch has a cell for each result, which nothing else uses.
        unsafe {
            results.write(
                batch.results,
                Order::Same(batch.rows),
                0..batch.rows,
                buffer,
                |out| {
                    dispatch(
                        *tier,
                        SingleBatch {
                            frame: *frame,
                            scan,
                            from,
                            to,
                            range: range.as_mut(),
                            start,
                            end,
                            out,
                            fold: PhantomData::<F>,
                        },
                    )
                },
            )
        }
    }

    fn is_switching_to_slid(&self) -> bool {
        let Some(range) = &self.range else {
            return false;
        };
        (!F::HAS_UNDO && range.max_frame > 2 * PIECE)
            || (range.slid_rows >= 256 && range.slid_frame_sum < range.slid_rows * 16)
    }

    /// Transfers trailing rows `last_from..rows` into `slid`'s queue and releases `SingleCore`'s
    /// tail buffers.
    ///
    /// # Safety
    /// `state_ptr` points to an initialized empty `Sliding` state for `F` over `InTime`.
    unsafe fn handoff_to_slid(
        &mut self,
        slid: &mut SlidCore<F, InTime>,
        state_ptr: *mut u8,
    ) -> KernelResult<()> {
        let Some(range) = &self.range else {
            return Ok(());
        };
        let (first, end, rows) = (range.last_from, range.last_to, self.rows);
        let total = rows - first;
        let times = if total == 0 {
            &[]
        } else {
            let offset = first - range.times.first;
            // SAFETY: `range.times` retained rows from `range.times.first..rows`, and
            // `range.times.first <= first <= rows`.
            unsafe {
                std::slice::from_raw_parts(
                    (range.times.values.as_ptr() as *const i64).add(offset),
                    total,
                )
            }
        };
        self.cells.clear();
        for tail in self.arguments.iter() {
            self.cells.push(tail.cells().from(first))?;
        }
        // SAFETY: `self.cells` points at `total` contiguous argument values per argument, and
        // `first <= end <= rows`.
        unsafe { slid.seed_from_single(state_ptr, rows, first, end, times, &self.cells) }?;
        self.drop_buffers();
        Ok(())
    }
}

/// An aggregate of the only partition, whose state is the function's own.
pub struct Single<F, R, S> {
    core: SingleCore<F, S>,
    results: R,
}

impl<F: WindowFold, R, S: Follow<F>> Single<F, R, S> {
    /// `scan` is that of a stream with bounded ROWS frames `frame` and `arguments`.
    pub fn new(
        frame: Frame,
        scan: S,
        arguments: &AcVec<Argument>,
        results: R,
        tier: Tier,
    ) -> KernelResult<Self> {
        if frame.mode != FrameMode::Rows {
            return Err(KernelError::invalid("a RANGE frame in Single"));
        }
        Ok(Self {
            core: SingleCore::new(frame, scan, arguments, None, tier)?,
            results,
        })
    }
}

impl<F: WindowFold, R: Results<F::Out>, S: Follow<F>> Step for Single<F, R, S> {
    fn state_size(&self) -> usize {
        0
    }

    unsafe fn begin(&self, _state: *mut u8) {}

    unsafe fn run(&mut self, batch: &Batch) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.core.run_with(batch, &self.results) }
    }

    fn failures(&mut self) -> Option<&mut Failures> {
        self.results.failures()
    }

    fn clear(&mut self) {
        self.core.clear();
    }
}

/// Adaptive runner for unpartitioned bounded RANGE frames: starts in vectorized piece-by-piece
/// [`SingleCore`] and hands off seamlessly to queue-based [`SlidCore`] if frames stay short
/// (`< 16` rows) or exceed `2 * PIECE` for folds without undo.
pub struct AdaptiveRange<F, R, P> {
    single: SingleCore<F, P>,
    slid: SlidCore<F, InTime>,
    results: R,
    is_slid: bool,
}

impl<F: WindowFold, R, P: Follow<F>> AdaptiveRange<F, R, P> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        fold: F,
        frame: Frame,
        span: Span,
        scan: P,
        arguments: &AcVec<Argument>,
        widths: &[usize],
        results: R,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if frame.mode != FrameMode::LegacyTimeRange || span.is_open {
            return Err(KernelError::invalid(
                "AdaptiveRange requires a bounded RANGE frame",
            ));
        }
        let range = RangeState::new(frame, allocator)?;
        let single = SingleCore::new(frame, scan, arguments, Some(range), tier)?;
        let slid = SlidCore::new(fold, span, widths, allocator)?;
        Ok(Self { single, slid, results, is_slid: false })
    }
}

impl<F: WindowFold, R: Results<F::Out>, P: Follow<F>> Step for AdaptiveRange<F, R, P> {
    fn state_size(&self) -> usize {
        self.slid.state_size()
    }

    unsafe fn begin(&self, state: *mut u8) {
        // SAFETY: forwarded to the caller.
        unsafe { self.slid.begin(state) }
    }

    unsafe fn run(&mut self, batch: &Batch) -> KernelResult<()> {
        if batch.rows == 0 {
            return Ok(());
        }
        if self.is_slid {
            // SAFETY: forwarded to the caller.
            return unsafe { self.slid.run_with(batch, &self.results) };
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.single.run_with(batch, &self.results) }?;
        if self.single.is_switching_to_slid() {
            let state_addr = match batch.states {
                States::One(addr) => addr,
                States::Each(addrs, offset) | States::EachFar(addrs, offset)
                    if !addrs.is_empty() && addrs.iter().all(|&a| a == addrs[0]) =>
                {
                    addrs[0] as usize + offset
                }
                _ => {
                    return Err(KernelError::invalid(
                        "an adaptive RANGE frame with multiple partitions",
                    ));
                }
            };
            // SAFETY: `state_addr` holds an initialized empty `Sliding` state from `begin`.
            unsafe {
                self.single
                    .handoff_to_slid(&mut self.slid, state_addr as *mut u8)
            }?;
            self.is_slid = true;
        }
        Ok(())
    }

    fn failures(&mut self) -> Option<&mut Failures> {
        self.results.failures()
    }

    fn clear(&mut self) {
        self.is_slid = false;
        self.single.clear();
        self.slid.clear();
    }

    fn has_heap_state(&self) -> bool {
        true
    }
}

/// Out-of-line SIMD task for RANGE edge evaluation inside [`SingleBatch`] so every fold shares
/// one compiled copy per SIMD tier.
struct FillSingleRange<'a> {
    range: &'a mut RangeState,
    end: usize,
    piece: &'a std::ops::Range<usize>,
    run: Run,
    from: &'a mut [usize],
    to: &'a mut [usize],
}

impl SimdTask for FillSingleRange<'_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self { range, end, piece, run, from, to } = self;
        let is_desc = range.is_descending.unwrap_or(false);
        // SAFETY: `SingleCore::run_with` populated `range.times` up to `end`.
        unsafe {
            range.edges.load(Order::Same(end), piece)?;
            range
                .edges
                .fill(simd, Order::Same(end), Some(is_desc), run, from, to)?;
        }
        let last = piece.len() - 1;
        range.last_from = from[last];
        range.last_to = to[last];
        let span_hi = (to[0] - from[0]).max(to[last] - from[last]);
        if span_hi > range.max_frame {
            range.max_frame = span_hi;
        }
        if range.slid_rows < 1024 {
            for (&f, &t) in from.iter().zip(to.iter()) {
                if f > 0 {
                    range.slid_rows += 1;
                    range.slid_frame_sum += (t - f) as u64;
                }
            }
        }
        Ok(())
    }
}

/// A batch, compiled for the CPU's SIMD tier.
struct SingleBatch<'a, F: WindowFold, P> {
    frame: Frame,
    scan: &'a mut P,
    from: &'a mut AcVec<usize>,
    to: &'a mut AcVec<usize>,
    range: Option<&'a mut RangeState>,
    start: usize,
    end: usize,
    out: &'a mut [F::Out],
    fold: PhantomData<F>,
}

impl<F: WindowFold, P: Follow<F>> SimdTask for SingleBatch<'_, F, P> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self {
            frame, scan, from, to, mut range, start, end, out, ..
        } = self;
        for piece in pieces(start..end) {
            let run = Run { start: 0, end, lo: piece.start, hi: piece.end };
            from.resize(piece.len(), 0)?;
            to.resize(piece.len(), 0)?;
            match range.as_deref_mut() {
                Some(range) => {
                    simd.call(FillSingleRange { range, end, piece: &piece, run, from, to })?;
                }
                None => count_rows(frame, run, from, to),
            }
            let out = &mut out[piece.start - start..piece.end - start];
            scan.run(simd, &piece, run, (from, to), out)?;
        }
        Ok(())
    }
}

/// The last values of a column of the stream, one after another.
pub(crate) struct Tail {
    /// The bytes of a value.
    width: usize,
    values: AcVec<u64>,
    /// The position of the first value.
    first: usize,
}

impl Tail {
    pub(crate) fn new(width: usize, allocator: &QdbAllocator) -> Self {
        Self {
            width,
            values: AcVec::new_in(allocator.clone()),
            first: 0,
        }
    }

    pub(crate) fn clear(&mut self) {
        self.first = 0;
    }

    pub(crate) fn drop_buffer(&mut self) {
        let allocator = self.values.allocator().clone();
        self.values = AcVec::new_in(allocator);
        self.first = 0;
    }

    /// The cells of the values, by position.
    pub(crate) fn cells(&self) -> Cells {
        let before = (self.first * self.width) as u64;
        Cells::column(
            (self.values.as_ptr() as u64).wrapping_sub(before),
            self.width,
        )
    }

    /// Adds the values of the first `rows` rows of `cells` at the position `end`, that after the
    /// last one. Nobody reads those before `first` any more.
    ///
    /// # Safety
    /// The rows have a readable value.
    #[inline(never)]
    pub(crate) unsafe fn add(
        &mut self,
        cells: Cells,
        rows: usize,
        first: usize,
        end: usize,
    ) -> KernelResult<()> {
        let words = |rows: usize| (rows * self.width).div_ceil(8);
        if words(end + rows - self.first) > self.values.len() {
            let kept = (first - self.first) * self.width..(end - self.first) * self.width;
            // with room for as many rows more, each moves once at most
            let room = words(2 * (end - first + rows)).next_power_of_two();
            let from = self.values.as_ptr() as *const u8;
            if room > self.values.len() {
                let mut grown = AcVec::new_in(self.values.allocator().clone());
                grown.resize(room, 0)?;
                let to = grown.as_mut_ptr() as *mut u8;
                // SAFETY: the values have these bytes, and the larger ones room for them.
                unsafe { to.copy_from_nonoverlapping(from.add(kept.start), kept.len()) };
                self.values = grown;
            } else {
                let to = self.values.as_mut_ptr() as *mut u8;
                // SAFETY: as above, where both may overlap.
                unsafe { to.copy_from(to.add(kept.start), kept.len()) };
            }
            self.first = first;
        }
        let to = self.cells().from(end);
        with_width!(self.width, T => {
            for row in 0..rows {
                // SAFETY: the rows have a value (caller), and there is room for it.
                unsafe { to.write(row, cells.read::<T>(row)) };
            }
        });
        Ok(())
    }
}
