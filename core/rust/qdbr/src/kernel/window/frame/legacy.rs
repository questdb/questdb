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

//! QuestDB legacy designated-timestamp `RANGE` framing (`FrameMode::LegacyTimeRange`).
//!
//! Legacy `RANGE` counts units of the designated timestamp backward from the current row and
//! ends at the current physical row (or before it). `NULL_TIME` (`i64::MIN`) peers stay strictly
//! isolated from non-NULL numeric ranges under both `NULLS FIRST` and `NULLS LAST`, and
//! `10 PRECEDING .. 5 PRECEDING` yields an empty frame for `NULL_TIME` rows.

use super::{BoundKind, Frame, CLOSE, LANES, NULL_TIME, SPAN};
use crate::allocator::QdbAllocator;
use crate::kernel::error::KernelResult;
use crate::kernel::simd::Simd as IsaSimd;
use crate::kernel::window::memory::{Cells, Order, Stretch};
use crate::kernel::window::Run;
use std::ops::Range;
use std::simd::cmp::SimdPartialOrd;
use std::simd::num::SimdInt;
use std::simd::{Mask, Simd};

type Times = Simd<i64, LANES>;
type TimeMask = Mask<i64, LANES>;

/// The bounds of a legacy designated-timestamp `RANGE` frame.
pub(crate) struct LegacyRangeEdges {
    /// Where the rows start that are near enough, unless all are.
    first: Option<Edge>,
    /// Where those start that are too near, unless none is.
    after: Option<Edge>,
    /// The timestamps of the piece, and of the rows from the first bound on if they are few.
    near: Stretch,
}

/// The first row of a partition that is no farther than `distance` from the current one.
struct Edge {
    distance: u64,
    /// Its position for the row before, which none of a task has at first.
    next: Option<usize>,
    /// The timestamps from there on, when the current row is far.
    times: Stretch,
}

impl LegacyRangeEdges {
    pub(crate) fn new(frame: Frame, times: Cells, allocator: &QdbAllocator) -> KernelResult<Self> {
        let first = match frame.lo.kind {
            BoundKind::UnboundedPreceding => None,
            BoundKind::CurrentRow => Some(Edge {
                distance: 0,
                next: None,
                times: Stretch::new(times, allocator)?,
            }),
            BoundKind::Preceding => Some(Edge {
                distance: frame.lo.offset.as_u64(),
                next: None,
                times: Stretch::new(times, allocator)?,
            }),
            BoundKind::Following | BoundKind::UnboundedFollowing => None,
        };
        let after = match frame.hi.kind {
            BoundKind::CurrentRow | BoundKind::UnboundedFollowing => None,
            BoundKind::Preceding => Some(Edge {
                distance: frame.hi.offset.as_u64().saturating_sub(1),
                next: None,
                times: Stretch::new(times, allocator)?,
            }),
            BoundKind::UnboundedPreceding | BoundKind::Following => None,
        };
        Ok(Self {
            first,
            after,
            near: Stretch::new(times, allocator)?,
        })
    }

    /// Updates the backing timestamp cells while preserving edge cursor positions across stream
    /// batches.
    pub(crate) fn set_times(&mut self, times: Cells) {
        self.near.set_cells(times);
        if let Some(edge) = &mut self.first {
            edge.times.set_cells(times);
        }
        if let Some(edge) = &mut self.after {
            edge.times.set_cells(times);
        }
    }

    /// Resets edge cursors and cached stretches for a new partition or stream.
    pub(crate) fn clear(&mut self) {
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

    /// Earliest position that future legacy `RANGE` edge advances may still inspect.
    pub(crate) fn first_pos(&self) -> usize {
        self.first.as_ref().and_then(|edge| edge.next).unwrap_or(0)
    }

    /// Loads the timestamps of `piece`.
    ///
    /// # Safety
    /// Every row has a readable `i64` timestamp.
    #[inline(always)]
    pub(crate) unsafe fn load(&mut self, order: Order, piece: &Range<usize>) -> KernelResult<()> {
        let is_contiguous = matches!(order, Order::Same(_));
        let mut start = piece.start;
        if let Some(edge) = &self.first {
            if let Some(next) = edge.next {
                if is_contiguous || piece.end.saturating_sub(next) <= SPAN {
                    start = start.min(next);
                }
            }
        }
        if let Some(edge) = &self.after {
            if let Some(next) = edge.next {
                if is_contiguous || piece.end.saturating_sub(next) <= SPAN {
                    start = start.min(next);
                }
            }
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.near.load::<i64>(order, start..piece.end) }
    }

    /// Writes the bounds of the positions of `run`.
    ///
    /// # Safety
    /// Every row has a readable `i64` timestamp.
    #[inline(always)]
    pub(crate) unsafe fn fill<S: IsaSimd>(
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
            None => {
                for (i, slot) in to.iter_mut().enumerate() {
                    *slot = run.lo + i + 1;
                }
            }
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
    /// Every row has a readable `i64` timestamp.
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
        let cells = self.times.cells();
        let is_falling = match is_time_descending {
            Some(desc) => desc,
            // SAFETY: forwarded to the caller.
            None => unsafe { infer_falling(cells, order, run, nows) },
        };
        let mut next = match self.next {
            _ if run.lo == run.start => run.start,
            Some(next) => next,
            None => {
                let first_now = nows[0];
                let d = self.distance;
                if is_falling {
                    // SAFETY: forwarded to the caller.
                    unsafe { search_edge::<true>(cells, order, run.start..run.lo, first_now, d) }
                } else {
                    // SAFETY: forwarded to the caller.
                    unsafe { search_edge::<false>(cells, order, run.start..run.lo, first_now, d) }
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

/// Binary searches `positions` for the first position where `has_left` is false.
///
/// # Safety
/// Every position in `positions` has a readable `i64` in `cells`.
#[cold]
unsafe fn search_edge<const IS_FALLING: bool>(
    cells: Cells,
    order: Order,
    positions: Range<usize>,
    first_now: i64,
    distance: u64,
) -> usize {
    let (mut lo, mut hi) = (positions.start, positions.end);
    while lo < hi {
        let mid = lo + ((hi - lo) >> 1);
        // SAFETY: forwarded to the caller.
        let t = unsafe { cells.read::<i64>(order.row(mid)) };
        if has_left::<IS_FALLING>(t, first_now, distance) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

/// Infers descending order from non-NULL endpoints when no explicit [`Rows::is_time_descending`]
/// was provided (direct unit tests).
///
/// # Safety
/// Every position in `run.start..run.hi` has a readable `i64` in `cells`.
#[cold]
unsafe fn infer_falling(cells: Cells, order: Order, run: Run, nows: &[i64]) -> bool {
    let mut last_non_null = None;
    for &t in nows.iter().rev() {
        if t != NULL_TIME {
            last_non_null = Some(t);
            break;
        }
    }
    let Some(last_non_null) = last_non_null else {
        return false;
    };
    // SAFETY: forwarded to the caller.
    let first_t = unsafe { cells.read::<i64>(order.row(run.start)) };
    if first_t != NULL_TIME {
        return first_t > last_non_null;
    }
    // Leading NULLs (NULLS FIRST): find the first non-NULL timestamp in the partition.
    let (mut lo, mut hi) = (run.start, run.hi);
    while lo < hi {
        let mid = lo + ((hi - lo) >> 1);
        // SAFETY: forwarded to the caller.
        if unsafe { cells.read::<i64>(order.row(mid)) } == NULL_TIME {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    if lo < run.hi {
        // SAFETY: forwarded to the caller.
        unsafe { cells.read::<i64>(order.row(lo)) > last_non_null }
    } else {
        false
    }
}

/// Returns whether `now ± distance` stays within `[i64::MIN + 1, i64::MAX]`.
#[inline(always)]
fn in_bounds<const IS_FALLING: bool>(now: i64, distance: u64) -> bool {
    if IS_FALLING {
        distance <= now.abs_diff(i64::MAX)
    } else {
        distance <= now.abs_diff(i64::MIN + 1)
    }
}

/// Exact overflow-free and `NULL_TIME`-isolated legacy RANGE edge test: whether `time` has fallen
/// behind `now` by strictly more than `distance` (so `time` is outside the edge for `now`).
#[inline(always)]
fn has_left<const IS_FALLING: bool>(time: i64, now: i64, distance: u64) -> bool {
    if time == NULL_TIME {
        return now != NULL_TIME;
    }
    if now == NULL_TIME {
        return true;
    }
    if !in_bounds::<IS_FALLING>(now, distance) {
        return false;
    }
    let lim = limit_one::<IS_FALLING>(now, distance);
    before_one::<IS_FALLING>(time, lim)
}

#[inline(always)]
fn limit_one<const IS_FALLING: bool>(now: i64, distance: u64) -> i64 {
    if IS_FALLING {
        now.wrapping_add(distance as i64)
    } else {
        now.wrapping_sub(distance as i64)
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
    distance: u64,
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
    distance: u64,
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
    if endpoints_non_null
        && in_bounds::<IS_FALLING>(first_now, distance)
        && in_bounds::<IS_FALLING>(last_now, distance)
    {
        return leave_fast::<S, IS_FALLING>(simd, times, nows, distance, start, next, out);
    }

    leave_with_boundaries::<S, IS_FALLING>(simd, times, nows, distance, start, next, out)
}

#[cold]
#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn leave_with_boundaries<S: IsaSimd, const IS_FALLING: bool>(
    simd: S,
    times: &[i64],
    nows: &[i64],
    distance: u64,
    start: usize,
    next: &mut usize,
    out: &mut [usize],
) -> usize {
    let mut done = 0;

    // 1. Leading NULL_TIME prefix in `nows` (NULLS FIRST).
    if nows[0] == NULL_TIME {
        let mut end_nulls = 0;
        while end_nulls < nows.len() && nows[end_nulls] == NULL_TIME {
            end_nulls += 1;
        }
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
        let mut k = 0;
        while k < rem_nows.len() && rem_nows[k] != NULL_TIME {
            k += 1;
        }
        k
    } else {
        rem_nows.len()
    };

    if non_null_len > 0 {
        let mid_nows = &rem_nows[..non_null_len];
        let mid_out = &mut out[done..done + non_null_len];
        let mut valid_times_end = times.len();
        while valid_times_end > 0 && times[valid_times_end - 1] == NULL_TIME {
            valid_times_end -= 1;
        }
        let valid_times = &times[..valid_times_end];
        if *next >= valid_times.len() {
            return done;
        }
        let mut lead_oob = 0;
        while lead_oob < mid_nows.len() && !in_bounds::<IS_FALLING>(mid_nows[lead_oob], distance) {
            lead_oob += 1;
        }
        mid_out[..lead_oob].fill(start + *next);
        done += lead_oob;
        if lead_oob < mid_nows.len() {
            let fast_nows = &mid_nows[lead_oob..];
            let fast_out = &mut mid_out[lead_oob..];
            let step = if in_bounds::<IS_FALLING>(fast_nows[0], distance)
                && in_bounds::<IS_FALLING>(fast_nows[fast_nows.len() - 1], distance)
            {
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
    distance: u64,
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
#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn leave_lanes_fast<S: IsaSimd, const IS_FALLING: bool>(
    simd: S,
    times: &[i64],
    nows: &[i64; LANES],
    distance: u64,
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

    // Path A (D == 0): no row leaves across all 8 lanes.
    if !before_one::<IS_FALLING>(t_next, limit_last) {
        out.fill(start + cur_next);
        return true;
    }

    // Path 0 (all 8 current timestamps equal): single gallop/scan + 1 splat store.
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
        Times::from_array(*nows) + Times::splat(distance as i64)
    } else {
        Times::from_array(*nows) - Times::splat(distance as i64)
    };

    // Path B (D == LANES, regular 1-to-1 stride).
    if cur_next + LANES < times.len() {
        let window = &times[cur_next..cur_next + LANES + 1];
        let one = before_vec::<IS_FALLING>(Times::from_slice(&window[0..LANES]), limits);
        let two = before_vec::<IS_FALLING>(Times::from_slice(&window[1..LANES + 1]), limits);
        if (one & !two).all() {
            *out = (Times::splat((start + cur_next + 1) as i64) + NUMBERS)
                .cast()
                .to_array();
            *next = cur_next + LANES;
            return true;
        }
        // Path B2 (+/-1 jitter).
        if cur_next > 0 && cur_next - 1 + LANES + 3 <= times.len() {
            let wide = &times[cur_next - 1..cur_next - 1 + LANES + 3];
            let zero = before_vec::<IS_FALLING>(Times::from_slice(&wide[0..LANES]), limits);
            let three = before_vec::<IS_FALLING>(Times::from_slice(&wide[3..LANES + 3]), limits);
            if (zero & !three).all() {
                let base = Times::splat((start + cur_next) as i64) + NUMBERS;
                let res = simd.add_mask(simd.add_mask(base, one), two);
                *out = res.cast().to_array();
                *next = (res[LANES - 1] as usize) - start;
                return true;
            }
        }
    }

    // Path C: advance `cur` to lane 0's edge first, then count remaining leaving timestamps
    // with 8x/4x tie-skipping SIMD blocks.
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
        if !before_one::<IS_FALLING>(times[cur], limit_last) {
            out.fill(start + cur);
            return true;
        }
    }

    let end = (cur + CLOSE).min(times.len());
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

/// Exact overflow-free and `NULL_TIME`-isolated legacy RANGE edge test for streaming windows:
/// whether an earlier row's timestamp `time` has fallen strictly more than `distance` behind `now`.
#[inline(always)]
pub(crate) fn has_time_left(time: i64, now: i64, distance: u64) -> bool {
    if time == NULL_TIME {
        return now != NULL_TIME;
    }
    if now == NULL_TIME {
        return true;
    }
    time.abs_diff(now) > distance
}

/// Exact overflow-free and `NULL_TIME`-isolated legacy RANGE upper-bound test for streaming
/// windows: whether an earlier row's timestamp `time` is at least `nearest` away from `now`.
#[inline(always)]
pub(crate) fn has_time_entered(time: i64, now: i64, nearest: u64) -> bool {
    nearest == 0 || has_time_left(time, now, nearest - 1)
}
