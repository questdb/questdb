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

//! The rows of a frame, by position.
//!
//! The bounds of ROWS are sums and comparisons, for as many rows at once as a vector has room.
//! For those of RANGE an [`Edge`] moves on over the timestamps, 8 rows at a time through a
//! tiered SIMD dispatcher with `start` addition fused directly into the vector store and no
//! bitwise-NOT inversions for descending timestamps:
//!
//! 0. all 8 current timestamps equal (`nows[0] == nows[7]`): single gallop/scan + 1 splat store;
//! 1. no row leaves across all 8 lanes: 1 splat store;
//! 2. exact 1-to-1 advancement (works from `next == 0` too): 2 vector compares + fused store;
//! 3. +/-1 jitter advancement: 2 extra vector compares + fused store;
//! 4. lane-0 gallop followed by tie-skipping SIMD block counting (4/8 identical timestamps in 1
//!    vector compare).
//!
//! `NULL_TIME` (`i64::MIN`) peers stay strictly isolated from non-NULL numeric ranges under both
//! `NULLS FIRST` and `NULLS LAST`, and every bound check is overflow/underflow-safe across the
//! full `i64` range (`i64::MIN + 1`..=`i64::MAX`).

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use crate::kernel::window::memory::{Cells, Order, Stretch};
use crate::kernel::window::{Rows, Run, PIECE};
use std::ops::Range;
use std::simd::cmp::SimdPartialOrd;
use std::simd::num::SimdInt;
use std::simd::{Mask, Simd};

/// The bound of a frame that starts at the first row of the partition, or ends at the last.
pub const UNBOUNDED_PRECEDING: i64 = i64::MIN;
pub const UNBOUNDED_FOLLOWING: i64 = i64::MAX;

/// QuestDB's sentinel for SQL NULL in `TIMESTAMP`, `DATE`, and `LONG` columns.
pub(super) const NULL_TIME: i64 = i64::MIN;

/// The frame of a window function: `lo` and `hi` say how far its first and last row are
/// from the current one, before it when negative. `lo` is the smaller one: the planner knows the
/// results over frames without rows. ROWS counts rows, RANGE the units of the
/// designated timestamp, which orders the window. A RANGE frame ends at the current row or
/// before it.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Frame {
    pub is_range: bool,
    pub lo: i64,
    pub hi: i64,
    /// Whether a frame of the whole partition leaves the current row out. Any other frame
    /// says so by a `hi` of -1.
    pub is_excluding_current: bool,
}

impl Frame {
    pub const WHOLE: Self = Self {
        is_range: false,
        lo: UNBOUNDED_PRECEDING,
        hi: UNBOUNDED_FOLLOWING,
        is_excluding_current: false,
    };
    /// From the first row of the partition to the current one.
    pub const RUNNING: Self = Self {
        is_range: false,
        lo: UNBOUNDED_PRECEDING,
        hi: 0,
        is_excluding_current: false,
    };

    pub fn new(is_range: bool, lo: i64, hi: i64, is_excluding_current: bool) -> KernelResult<Self> {
        let frame = Self { is_range, lo, hi, is_excluding_current };
        let is_whole = lo == UNBOUNDED_PRECEDING && hi == UNBOUNDED_FOLLOWING;
        if lo > 0
            || hi < lo
            || hi == UNBOUNDED_PRECEDING
            || lo == UNBOUNDED_FOLLOWING
            || is_range && hi > 0
            || is_excluding_current && !is_whole
        {
            return Err(KernelError::invalid(format!("no such frame: {frame:?}")));
        }
        // without a distance to count, both modes end at the current row
        let counts_time = is_range && (lo != UNBOUNDED_PRECEDING || hi != 0);
        Ok(Self { is_range: counts_time, ..frame })
    }

    pub fn is_whole(&self) -> bool {
        self.lo == UNBOUNDED_PRECEDING && self.hi == UNBOUNDED_FOLLOWING
    }

    /// Whether every row has a frame of its own row alone, which RANGE never says: it has the
    /// rows before with the same timestamp, too.
    pub fn is_current_row(&self) -> bool {
        !self.is_range && self.lo == 0 && self.hi == 0
    }

    /// Whether the frame is that of [`Frame::RUNNING`].
    pub fn is_running(&self) -> bool {
        self.lo == UNBOUNDED_PRECEDING && self.hi == 0
    }
}

/// The most timestamps that an edge copies at once when `order` is not contiguous.
const SPAN: usize = 4 * PIECE;
/// The rows that an edge moves on together.
const LANES: usize = 8;
/// The timestamps that the SIMD tie-skipping block loop counts at most per 8-row chunk.
const CLOSE: usize = 64;

type Times = Simd<i64, LANES>;
type TimeMask = Mask<i64, LANES>;

/// Shared loaded argument stretches across multiple functions evaluating the same piece.
pub struct ArgCache {
    entries: AcVec<(Cells, usize, Stretch)>,
}

impl ArgCache {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self { entries: AcVec::new_in(allocator.clone()) }
    }

    /// Ensures `(cells, width)` is loaded in the cache for `positions` and returns the index of
    /// its entry. Only call for non-contiguous orders (`Order::Narrow` / `Order::Wide`).
    ///
    /// # Safety
    /// Every row of `order` at `positions` has a readable value of `width` bytes in `cells`.
    #[inline(always)]
    pub unsafe fn ensure(
        &mut self,
        cells: Cells,
        width: usize,
        order: Order,
        positions: Range<usize>,
    ) -> KernelResult<usize> {
        let index = match self
            .entries
            .iter()
            .position(|(c, w, _)| *c == cells && *w == width)
        {
            Some(index) => index,
            None => {
                let allocator = self.entries.allocator().clone();
                self.entries
                    .push((cells, width, Stretch::new(cells, &allocator)?))?;
                self.entries.len() - 1
            }
        };
        let stretch = &mut self.entries[index].2;
        if !stretch.has(&positions) {
            // SAFETY: forwarded to the caller.
            crate::kernel::window::memory::with_width!(width, T => unsafe {
                stretch.load::<T>(order, positions)
            })?;
        }
        Ok(index)
    }

    /// Returns the loaded stretch at `index` previously returned by [`ArgCache::ensure`].
    #[inline(always)]
    pub fn get(&self, index: usize) -> &Stretch {
        &self.entries[index].2
    }
}

/// The frames that the functions over an order have, for one piece after another of a task.
pub struct Frames<'a> {
    rows: &'a Rows<'a>,
    tier: Tier,
    /// The bounds of each frame that differs from the others.
    bounds: AcVec<Bounds>,
    /// Loaded argument stretches shared across functions on the same piece.
    args: ArgCache,
}

/// Frame bounds slice pair `(from, to)`.
pub type FrameBounds<'a> = (&'a [usize], &'a [usize]);

impl<'a> Frames<'a> {
    pub fn new(rows: &'a Rows<'a>, tier: Tier, allocator: &QdbAllocator) -> Self {
        Self {
            rows,
            tier,
            bounds: AcVec::new_in(allocator.clone()),
            args: ArgCache::new(allocator),
        }
    }

    /// The first position of the frame of each position of `piece`, and the one after its last.
    /// Both only grow within a partition, and are equal when no row is in the frame. The calls
    /// for a frame take all pieces of a task one after another.
    ///
    /// # Safety
    /// Every row has a readable timestamp, for a frame that counts time.
    pub unsafe fn of(
        &mut self,
        frame: Frame,
        piece: &Range<usize>,
    ) -> KernelResult<(&[usize], &[usize])> {
        // SAFETY: forwarded to the caller.
        let (bounds, _) = unsafe { self.of_with_args(Some(frame), piece) }?;
        Ok(bounds)
    }

    /// Computes or reuses frame bounds when `frame` is `Some`, and returns both the bounds and
    /// the shared per-piece argument cache.
    ///
    /// # Safety
    /// Every row has a readable timestamp when `frame` is `Some` and counts time.
    pub unsafe fn of_with_args(
        &mut self,
        frame: Option<Frame>,
        piece: &Range<usize>,
    ) -> KernelResult<(FrameBounds<'_>, &mut ArgCache)> {
        let Some(frame) = frame else {
            return Ok(((&[][..], &[][..]), &mut self.args));
        };
        let known = self.bounds.iter().position(|bounds| {
            let other = bounds.frame;
            (other.is_range, other.lo, other.hi) == (frame.is_range, frame.lo, frame.hi)
        });
        let index = match known {
            Some(index) => index,
            None => {
                let allocator = self.bounds.allocator().clone();
                self.bounds
                    .push(Bounds::new(frame, self.rows, &allocator)?)?;
                self.bounds.len() - 1
            }
        };
        let bounds = &mut self.bounds[index];
        if bounds.piece != *piece {
            bounds.piece = piece.clone();
            // SAFETY: forwarded to the caller.
            dispatch(self.tier, Fill { bounds, rows: self.rows })?;
        }
        Ok(((&bounds.from, &bounds.to), &mut self.args))
    }
}

/// The bounds of a frame for the positions of `piece`.
struct Bounds {
    frame: Frame,
    piece: Range<usize>,
    from: AcVec<usize>,
    to: AcVec<usize>,
    range: Option<RangeEdges>,
}

impl Bounds {
    fn new(frame: Frame, rows: &Rows, allocator: &QdbAllocator) -> KernelResult<Self> {
        let range = match (frame.is_range, rows.times) {
            (false, _) => None,
            (true, None) => {
                return Err(KernelError::invalid("a RANGE frame without timestamps"));
            }
            (true, Some(times)) => Some(RangeEdges::new(frame, times, allocator)?),
        };
        Ok(Self {
            frame,
            piece: 0..0,
            from: AcVec::new_in(allocator.clone()),
            to: AcVec::new_in(allocator.clone()),
            range,
        })
    }
}

/// The work of [`Frames::of`], compiled for the CPU's SIMD tier.
struct Fill<'a> {
    bounds: &'a mut Bounds,
    rows: &'a Rows<'a>,
}

impl SimdTask for Fill<'_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, simd: S) -> KernelResult<()> {
        let Bounds { frame, piece, from, to, range } = self.bounds;
        from.resize(piece.len(), 0)?;
        to.resize(piece.len(), 0)?;
        if let Some(range) = range {
            // SAFETY: [`Frames::of`] asks for the timestamps.
            unsafe { range.load(self.rows.order, piece) }?;
        }
        for run in self.rows.partitions.runs(piece.clone()) {
            let at = run.lo - piece.start..run.hi - piece.start;
            let (from, to) = (&mut from[at.clone()], &mut to[at]);
            match range {
                // SAFETY: as above.
                Some(range) => unsafe {
                    range.fill(
                        simd,
                        self.rows.order,
                        self.rows.is_time_descending,
                        run,
                        from,
                        to,
                    )
                }?,
                None => count_rows(*frame, run, from, to),
            }
        }
        Ok(())
    }
}

/// Writes the bounds of a ROWS frame.
#[inline(always)]
pub(super) fn count_rows(frame: Frame, run: Run, from: &mut [usize], to: &mut [usize]) {
    let (start, end) = (run.start as i64, run.end as i64);
    // no farther than the partition is long: additions that do not overflow, which vectors do
    let rows = end - start;
    let lo = frame.lo.max(-rows);
    let after = frame.hi.saturating_add(1).clamp(-rows, rows);
    for ((position, from), to) in (run.lo as i64..run.hi as i64).zip(from).zip(to) {
        *from = (position + lo).max(start) as usize;
        *to = (position + after).max(start).min(end) as usize;
    }
}

/// The bounds of a RANGE frame.
pub(super) struct RangeEdges {
    /// Where the rows start that are near enough, unless all are.
    first: Option<Edge>,
    /// Where those start that are too near, unless none is.
    after: Option<Edge>,
    /// The timestamps of the piece, and of the rows from the first bound on if they are few.
    near: Stretch,
}

/// The first row of a partition that is no farther than `distance` from the current one, which
/// moves on with it.
struct Edge {
    distance: i64,
    /// Its position for the row before, which none of a task has at first.
    next: Option<usize>,
    /// The timestamps from there on, when the current row is far.
    times: Stretch,
}

impl RangeEdges {
    pub(super) fn new(frame: Frame, times: Cells, allocator: &QdbAllocator) -> KernelResult<Self> {
        let edge = |distance| -> KernelResult<Edge> {
            Ok(Edge {
                distance,
                next: None,
                times: Stretch::new(times, allocator)?,
            })
        };
        Ok(Self {
            first: match frame.lo {
                UNBOUNDED_PRECEDING => None,
                lo => Some(edge(-lo)?),
            },
            after: match frame.hi {
                0 => None,
                hi => Some(edge(-(hi + 1))?),
            },
            near: Stretch::new(times, allocator)?,
        })
    }

    /// Updates the backing timestamp cells while preserving edge cursor positions across stream
    /// batches.
    pub(super) fn set_times(&mut self, times: Cells) {
        self.near.set_cells(times);
        if let Some(edge) = &mut self.first {
            edge.times.set_cells(times);
        }
        if let Some(edge) = &mut self.after {
            edge.times.set_cells(times);
        }
    }

    /// Resets edge cursors and cached stretches for a new partition or stream.
    pub(super) fn clear(&mut self) {
        self.near.positions = 0..0;
        if let Some(edge) = &mut self.first {
            edge.next = None;
            edge.times.positions = 0..0;
        }
        if let Some(edge) = &mut self.after {
            edge.next = None;
            edge.times.positions = 0..0;
        }
    }

    /// Earliest position that future RANGE edge advances may still inspect.
    pub(super) fn first_pos(&self) -> usize {
        self.first.as_ref().and_then(|edge| edge.next).unwrap_or(0)
    }

    /// Loads the timestamps of `piece`.
    ///
    /// # Safety
    /// As for [`Frames::of`].
    #[inline(always)]
    pub(super) unsafe fn load(&mut self, order: Order, piece: &Range<usize>) -> KernelResult<()> {
        let edges = [&self.first, &self.after];
        let starts = edges
            .into_iter()
            .flatten()
            .map(|edge| edge.next.unwrap_or(piece.start));
        let is_contiguous = matches!(order, Order::Same(_));
        let is_near = |start: &usize| is_contiguous || piece.end - start <= SPAN;
        let start = starts.filter(is_near).min().unwrap_or(piece.start);
        // SAFETY: forwarded to the caller.
        unsafe { self.near.load::<i64>(order, start..piece.end) }
    }

    /// Writes the bounds of the positions of `run`.
    ///
    /// # Safety
    /// As for [`Frames::of`].
    #[inline(always)]
    pub(super) unsafe fn fill<S: IsaSimd>(
        &mut self,
        simd: S,
        order: Order,
        is_time_descending: Option<bool>,
        run: Run,
        from: &mut [usize],
        to: &mut [usize],
    ) -> KernelResult<()> {
        match &mut self.first {
            None => from.fill(run.start),
            // SAFETY: forwarded to the caller, here and below.
            Some(edge) => {
                unsafe { edge.move_on(simd, order, is_time_descending, run, &self.near, from) }?
            }
        }
        match &mut self.after {
            None => to
                .iter_mut()
                .zip(run.lo + 1..)
                .for_each(|(to, next)| *to = next),
            Some(edge) => {
                unsafe { edge.move_on(simd, order, is_time_descending, run, &self.near, to) }?
            }
        }
        Ok(())
    }
}

impl Edge {
    /// Writes the position of the edge for each row of `run`, whose timestamps are among those of
    /// `near`.
    ///
    /// # Safety
    /// As for [`Frames::of`].
    #[inline(always)]
    unsafe fn move_on<S: IsaSimd>(
        &mut self,
        simd: S,
        order: Order,
        is_time_descending: Option<bool>,
        run: Run,
        near: &Stretch,
        out: &mut [usize],
    ) -> KernelResult<()> {
        let nows = &near.values::<i64>()[run.lo - near.positions.start..][..out.len()];
        // SAFETY: forwarded to the caller.
        let time = |position| unsafe { self.times.cells().read::<i64>(order.row(position)) };
        let is_falling = match is_time_descending {
            Some(desc) => desc,
            None => infer_falling(run, nows, time),
        };
        let mut next = match self.next {
            _ if run.lo == run.start => run.start,
            Some(next) => next,
            None => {
                let first_now = nows[0];
                let d = self.distance;
                if is_falling {
                    search(run.start..run.lo, |pos| {
                        has_left::<true>(time(pos), first_now, d)
                    })
                } else {
                    search(run.start..run.lo, |pos| {
                        has_left::<false>(time(pos), first_now, d)
                    })
                }
            }
        };
        let is_contiguous = matches!(order, Order::Same(_));
        let mut done = 0;
        while done < out.len() {
            let times = if near.has(&(next..run.hi)) {
                near
            } else {
                let end = if is_contiguous {
                    run.hi
                } else {
                    run.hi.min(next + SPAN)
                };
                // SAFETY: forwarded to the caller.
                unsafe { self.times.load::<i64>(order, next..end) }?;
                &self.times
            };
            let start = times.positions.start;
            let times = &times.values::<i64>()[..run.hi.min(times.positions.end) - start];
            let (mut index, distance) = (next - start, self.distance);
            let (nows, out) = (&nows[done..], &mut out[done..]);
            done += match is_falling {
                true => leave::<S, true>(simd, times, nows, distance, start, &mut index, out),
                false => leave::<S, false>(simd, times, nows, distance, start, &mut index, out),
            };
            next = start + index;
        }
        self.next = Some(next);
        Ok(())
    }
}

/// Infers descending order from non-NULL endpoints when no explicit [`Rows::is_time_descending`]
/// was provided (direct unit tests).
#[cold]
fn infer_falling(run: Run, nows: &[i64], time: impl Fn(usize) -> i64) -> bool {
    let Some(&last_non_null) = nows.iter().rev().find(|&&t| t != NULL_TIME) else {
        return false;
    };
    let first_t = time(run.start);
    if first_t != NULL_TIME {
        return first_t > last_non_null;
    }
    // Leading NULLs (NULLS FIRST): find the first non-NULL timestamp in the partition.
    let first_non_null_pos = search(run.start..run.hi, |pos| time(pos) == NULL_TIME);
    if first_non_null_pos < run.hi {
        time(first_non_null_pos) > last_non_null
    } else {
        false
    }
}

/// Exact overflow-free and `NULL_TIME`-isolated RANGE edge test: whether `time` has fallen behind
/// `now` by strictly more than `distance` (so `time` is outside the edge for `now`).
#[inline(always)]
fn has_left<const IS_FALLING: bool>(time: i64, now: i64, distance: i64) -> bool {
    if time == NULL_TIME {
        return now != NULL_TIME;
    }
    if now == NULL_TIME {
        return true;
    }
    if IS_FALLING {
        now.checked_add(distance).is_some_and(|limit| time > limit)
    } else {
        now.checked_sub(distance).is_some_and(|limit| time < limit)
    }
}

#[inline(always)]
fn limit_one<const IS_FALLING: bool>(now: i64, distance: i64) -> i64 {
    if IS_FALLING {
        now + distance
    } else {
        now - distance
    }
}

#[inline(always)]
fn before_one<const IS_FALLING: bool>(time: i64, limit: i64) -> bool {
    if IS_FALLING {
        time > limit
    } else {
        time < limit
    }
}

#[inline(always)]
fn before_vec<const IS_FALLING: bool>(times: Times, limits: Times) -> TimeMask {
    if IS_FALLING {
        times.simd_gt(limits)
    } else {
        times.simd_lt(limits)
    }
}

/// Exponential gallop + binary search for the first index in `from..times.len()` where
/// `!before_one(times[i], limit)`.
#[inline(always)]
fn gallop_fast<const IS_FALLING: bool>(times: &[i64], from: usize, limit: i64) -> usize {
    let len = times.len();
    let mut lo = from;
    let mut step = 1usize;
    while lo + step < len && before_one::<IS_FALLING>(times[lo + step], limit) {
        lo += step;
        step <<= 1;
    }
    let mut hi = (lo + step).min(len);
    while lo < hi {
        let mid = lo + ((hi - lo) >> 1);
        if before_one::<IS_FALLING>(times[mid], limit) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

/// Checked scalar advancement handling `NULL_TIME` and boundary underflow/overflow on every row.
#[cold]
fn leave_checked<const IS_FALLING: bool>(
    times: &[i64],
    nows: &[i64],
    distance: i64,
    start: usize,
    next: &mut usize,
    out: &mut [usize],
) -> usize {
    let mut done = 0;
    for (&now, slot) in nows.iter().zip(out) {
        while let Some(&t) = times.get(*next) {
            if has_left::<IS_FALLING>(t, now, distance) {
                *next += 1;
            } else {
                break;
            }
        }
        if *next == times.len() {
            return done;
        }
        *slot = start + *next;
        done += 1;
    }
    done
}

/// Moves `next` on to the first of `times` that is no farther than `distance` from each of
/// `nows`, and writes its position, `start` for the first of all, to `out`. Stops at the end of
/// `times`, and returns for how many of `nows` it found one.
#[inline(always)]
fn leave<S: IsaSimd, const IS_FALLING: bool>(
    simd: S,
    times: &[i64],
    nows: &[i64],
    distance: i64,
    start: usize,
    next: &mut usize,
    out: &mut [usize],
) -> usize {
    if nows.is_empty() || *next >= times.len() {
        return 0;
    }

    // Fast O(1) guard: 99.9999% of pieces have no NULL_TIME and no underflow/overflow at endpoints.
    let first_now = nows[0];
    let last_now = nows[nows.len() - 1];
    let endpoints_non_null = first_now != NULL_TIME
        && last_now != NULL_TIME
        && times[*next] != NULL_TIME
        && times[times.len() - 1] != NULL_TIME;
    let in_bounds = |v: i64| {
        if IS_FALLING {
            v.checked_add(distance).is_some()
        } else {
            v.checked_sub(distance).is_some()
        }
    };
    if endpoints_non_null && in_bounds(first_now) && in_bounds(last_now) {
        return leave_fast::<S, IS_FALLING>(simd, times, nows, distance, start, next, out);
    }

    // Cold path: handle leading NULLs, leading underflow/overflow, middle fast segment, and
    // trailing NULLs without ever wrapping or folding NULL_TIME into numeric ranges.
    leave_with_boundaries::<S, IS_FALLING>(simd, times, nows, distance, start, next, out)
}

#[cold]
#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn leave_with_boundaries<S: IsaSimd, const IS_FALLING: bool>(
    simd: S,
    times: &[i64],
    nows: &[i64],
    distance: i64,
    start: usize,
    next: &mut usize,
    out: &mut [usize],
) -> usize {
    let mut done = 0;

    // 1. Leading NULL_TIME prefix in `nows` (NULLS FIRST).
    if nows[0] == NULL_TIME {
        let end_nulls = nows
            .iter()
            .position(|&v| v != NULL_TIME)
            .unwrap_or(nows.len());
        let step = leave_checked::<IS_FALLING>(
            times,
            &nows[..end_nulls],
            distance,
            start,
            next,
            &mut out[..end_nulls],
        );
        done += step;
        if step < end_nulls || done == nows.len() {
            return done;
        }
    }

    // 2. Skip any leading NULL_TIME entries in `times` now that `nows[done] != NULL_TIME`.
    while *next < times.len() && times[*next] == NULL_TIME {
        *next += 1;
    }
    if *next == times.len() {
        return done;
    }

    // 3. Identify non-NULL middle segment of `nows` (before any trailing NULLS LAST suffix).
    let rem_nows = &nows[done..];
    let non_null_len = if rem_nows[rem_nows.len() - 1] == NULL_TIME {
        rem_nows
            .iter()
            .position(|&v| v == NULL_TIME)
            .unwrap_or(rem_nows.len())
    } else {
        rem_nows.len()
    };

    if non_null_len > 0 {
        let mid_nows = &rem_nows[..non_null_len];
        let mid_out = &mut out[done..done + non_null_len];
        // Exclude any trailing NULL_TIME entries from `times` while processing non-NULL `nows`.
        let valid_times_end = if times[times.len() - 1] == NULL_TIME {
            times
                .iter()
                .rposition(|&t| t != NULL_TIME)
                .map_or(0, |i| i + 1)
        } else {
            times.len()
        };
        let valid_times = &times[..valid_times_end];
        if *next >= valid_times.len() {
            return done;
        }
        let in_bounds = |v: i64| {
            if IS_FALLING {
                v.checked_add(distance).is_some()
            } else {
                v.checked_sub(distance).is_some()
            }
        };
        // Skip leading underflow/overflow rows where no non-NULL row can leave.
        let lead_oob = mid_nows
            .iter()
            .position(|&v| in_bounds(v))
            .unwrap_or(mid_nows.len());
        mid_out[..lead_oob].fill(start + *next);
        done += lead_oob;
        if lead_oob < mid_nows.len() {
            let fast_nows = &mid_nows[lead_oob..];
            let fast_out = &mut mid_out[lead_oob..];
            let step = if in_bounds(fast_nows[0]) && in_bounds(fast_nows[fast_nows.len() - 1]) {
                leave_fast::<S, IS_FALLING>(
                    simd,
                    valid_times,
                    fast_nows,
                    distance,
                    start,
                    next,
                    fast_out,
                )
            } else {
                leave_checked::<IS_FALLING>(valid_times, fast_nows, distance, start, next, fast_out)
            };
            done += step;
            if step < fast_nows.len() {
                return done;
            }
        }
    }

    // 4. Trailing NULL_TIME suffix in `nows` (NULLS LAST).
    if done < nows.len() {
        done += leave_checked::<IS_FALLING>(
            times,
            &nows[done..],
            distance,
            start,
            next,
            &mut out[done..],
        );
    }
    done
}

/// Zero-overhead hot loop over verified non-NULL, in-bounds timestamps.
#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn leave_fast<S: IsaSimd, const IS_FALLING: bool>(
    simd: S,
    times: &[i64],
    nows: &[i64],
    distance: i64,
    start: usize,
    next: &mut usize,
    out: &mut [usize],
) -> usize {
    let mut done = 0;
    while done < nows.len() {
        let (rem_nows, rem_out) = (&nows[done..], &mut out[done..]);
        if let (Some(chunk_nows), Some(chunk_out)) = (
            rem_nows.first_chunk::<LANES>(),
            rem_out.first_chunk_mut::<LANES>(),
        ) {
            if leave_lanes_fast::<S, IS_FALLING>(
                simd, times, chunk_nows, distance, start, next, chunk_out,
            ) {
                done += LANES;
                continue;
            }
        }
        // Scalar tail (at most LANES rows per chunk, or when a Stretch boundary is hit).
        let take = LANES.min(rem_nows.len());
        let mut cur = *next;
        for (&now, slot) in rem_nows[..take].iter().zip(&mut rem_out[..take]) {
            let lim = limit_one::<IS_FALLING>(now, distance);
            if cur + 8 < times.len() && before_one::<IS_FALLING>(times[cur + 8], lim) {
                cur = gallop_fast::<IS_FALLING>(times, cur + 8, lim);
            } else {
                while cur < times.len() && before_one::<IS_FALLING>(times[cur], lim) {
                    cur += 1;
                }
            }
            if cur == times.len() {
                *next = cur;
                return done;
            }
            *slot = start + cur;
            done += 1;
        }
        *next = cur;
    }
    done
}

/// Computes `out[0..8]` with `start` fused directly into the vector store and advances `*next`.
/// Returns `true` when all 8 lanes completed, or `false` when the 8-row block hits the end of
/// `times` or needs a huge per-lane jump (`>= CLOSE`); on `false`, `*next` still retains any
/// lane-0 gallop progress so the scalar tail does not re-gallop lane 0.
#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn leave_lanes_fast<S: IsaSimd, const IS_FALLING: bool>(
    simd: S,
    times: &[i64],
    nows: &[i64; LANES],
    distance: i64,
    start: usize,
    next: &mut usize,
    out: &mut [usize; LANES],
) -> bool {
    const NUMBERS: Times = Times::from_array([0, 1, 2, 3, 4, 5, 6, 7]);
    let cur_next = *next;
    let Some(&t_next) = times.get(cur_next) else {
        return false;
    };
    let limit_last = limit_one::<IS_FALLING>(nows[LANES - 1], distance);

    // Path A (D == 0): no row leaves across all 8 lanes -> 1 splat store (~0.5 inst/row).
    if !before_one::<IS_FALLING>(t_next, limit_last) {
        out.fill(start + cur_next);
        return true;
    }

    // Path 0 (all 8 current timestamps equal): single gallop/scan + 1 splat store!
    if nows[0] == nows[LANES - 1] {
        let mut cur = cur_next + 1;
        if cur + 8 < times.len() && before_one::<IS_FALLING>(times[cur + 8], limit_last) {
            cur = gallop_fast::<IS_FALLING>(times, cur + 8, limit_last);
        } else {
            while cur < times.len() && before_one::<IS_FALLING>(times[cur], limit_last) {
                cur += 1;
            }
        }
        *next = cur;
        if cur < times.len() {
            out.fill(start + cur);
            return true;
        }
        return false;
    }

    if !S::HAS_I64_ORDER {
        return false;
    }

    let limits = if IS_FALLING {
        Times::from_array(*nows) + Times::splat(distance)
    } else {
        Times::from_array(*nows) - Times::splat(distance)
    };

    // Path B (D == LANES, regular 1-to-1 stride): works from `next == 0` too, 2 vector compares.
    if let Some(window) = times
        .get(cur_next..)
        .and_then(|s| s.first_chunk::<{ LANES + 1 }>())
    {
        let one = before_vec::<IS_FALLING>(Times::from_slice(&window[0..LANES]), limits);
        let two = before_vec::<IS_FALLING>(Times::from_slice(&window[1..LANES + 1]), limits);
        if (one & !two).all() {
            *out = (Times::splat((start + cur_next + 1) as i64) + NUMBERS)
                .cast()
                .to_array();
            *next = cur_next + LANES;
            return true;
        }
        // Path B2 (+/-1 jitter): only checked when exact 1-to-1 missed.
        if cur_next > 0 {
            if let Some(wide) = times
                .get(cur_next - 1..)
                .and_then(|s| s.first_chunk::<{ LANES + 3 }>())
            {
                let zero = before_vec::<IS_FALLING>(Times::from_slice(&wide[0..LANES]), limits);
                let three =
                    before_vec::<IS_FALLING>(Times::from_slice(&wide[3..LANES + 3]), limits);
                if (zero & !three).all() {
                    let base = Times::splat((start + cur_next) as i64) + NUMBERS;
                    let res = simd.add_mask(simd.add_mask(base, one), two);
                    *out = res.cast().to_array();
                    *next = (res[LANES - 1] as usize) - start;
                    return true;
                }
            }
        }
    }

    // Path C: advance `cur` to lane 0's edge first (galloping across large gaps), then count
    // remaining leaving timestamps with 8x/4x tie-skipping SIMD blocks.
    let limit_first = limits[0];
    let mut cur = cur_next;
    if before_one::<IS_FALLING>(t_next, limit_first) {
        if cur + 8 < times.len() && before_one::<IS_FALLING>(times[cur + 8], limit_first) {
            cur = gallop_fast::<IS_FALLING>(times, cur + 8, limit_first);
        } else {
            cur += 1;
            while cur < times.len() && before_one::<IS_FALLING>(times[cur], limit_first) {
                cur += 1;
            }
        }
        *next = cur;
        if cur >= times.len() {
            return false;
        }
        // Re-check Path A after advancing to lane 0 (handles gap jumps into a tie burst!).
        if !before_one::<IS_FALLING>(times[cur], limit_last) {
            out.fill(start + cur);
            return true;
        }
    }

    let end = (cur + CLOSE).min(times.len());
    // Ensure the last leaving timestamp lies strictly inside `cur..end` (never hits `times.len()`).
    if before_one::<IS_FALLING>(times[end - 1], limit_last) {
        return false;
    }

    let mut count = Times::splat((start + cur) as i64);
    while cur < end {
        let t = times[cur];
        if !before_one::<IS_FALLING>(t, limit_last) {
            break;
        }
        if cur + 8 <= end && times[cur + 7] == t {
            let m = before_vec::<IS_FALLING>(Times::splat(t), limits).to_simd();
            count += m & Times::splat(8);
            cur += 8;
        } else if cur + 4 <= end && times[cur + 3] == t {
            let m = before_vec::<IS_FALLING>(Times::splat(t), limits).to_simd();
            count += m & Times::splat(4);
            cur += 4;
        } else {
            count = simd.add_mask(count, before_vec::<IS_FALLING>(Times::splat(t), limits));
            cur += 1;
        }
    }
    *out = count.cast().to_array();
    *next = (count[LANES - 1] as usize) - start;
    true
}

/// Exact overflow-free and `NULL_TIME`-isolated RANGE edge test for streaming windows: whether an
/// earlier row's timestamp `time` has fallen strictly more than `distance` behind `now`.
///
/// Matches [`has_left`] identically for both ascending and descending monotonic timestamp streams,
/// isolating `NULL_TIME` (`i64::MIN`) peers from non-NULL numeric ranges under both `NULLS FIRST`
/// and `NULLS LAST`.
#[inline(always)]
pub(super) fn has_time_left(time: i64, now: i64, distance: u64) -> bool {
    if time == NULL_TIME {
        return now != NULL_TIME;
    }
    if now == NULL_TIME {
        return true;
    }
    time.abs_diff(now) > distance
}

/// Exact overflow-free and `NULL_TIME`-isolated RANGE upper-bound test for streaming windows:
/// whether an earlier row's timestamp `time` is at least `nearest` away from `now` (matching
/// [`has_left`] with `distance = nearest - 1`, or always true for `nearest == 0` / `CURRENT ROW`).
#[inline(always)]
pub(super) fn has_time_entered(time: i64, now: i64, nearest: u64) -> bool {
    nearest == 0 || has_time_left(time, now, nearest - 1)
}

/// The first of `positions` for which `is_before` no longer holds, or their end.
fn search(positions: Range<usize>, is_before: impl Fn(usize) -> bool) -> usize {
    let (mut lo, mut hi) = (positions.start, positions.end);
    while lo < hi {
        let middle = lo + (hi - lo) / 2;
        if is_before(middle) {
            lo = middle + 1;
        } else {
            hi = middle;
        }
    }
    lo
}
