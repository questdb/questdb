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

//! The window of each row of a left batch, as a range of positions of the right side.
//!
//! The times of a batch give the bounds of its windows ([`Frames::read_bounds`]). Two searches
//! per left row count the rows of its key up to either bound: each starts where the last one in
//! that key ended, and the one for the end no earlier than at the start of the window. The counts
//! then tell the windows, in a loop for each way to find the row that prevails.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::lists::{renew_all, room_for, Excess, Renew};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::time::clocks::{Clocks, NULL_TIME};
use crate::kernel::time::lookup::{first_error, RowTimes};
use crate::kernel::time::reach::{Reach, ReachValues, RowReach};
use crate::kernel::time::search::{count_all, count_through, is_ascending};
use std::ops::Range;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::SimdInt;
use std::simd::{i64x8, mask64x8, Select};

/// The keys whose last windows a driver remembers, a power of two.
const PLACES: usize = 1 << 10;

/// Where the row is that prevails when a window begins, the latest one before it.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Prevailing {
    /// The windows do not have it.
    Nowhere,
    /// Among the rows of the right side.
    InSide,
    /// In the left side, see [`PrevailingRows`](super::prevailing::PrevailingRows).
    InLeft,
}

/// What makes a [`FrameSpec`].
#[derive(Copy, Clone, Debug)]
pub struct FrameParts {
    /// The column of the times of the left side, and its type.
    pub time: (u32, SqlType),
    /// How far a window reaches from the time of its row. A window without one of its bounds
    /// is empty.
    pub before: Reach,
    pub after: Reach,
    /// The row that a window has, too, unless it has one at its first time.
    pub prevailing: Prevailing,
}

/// The windows of a join as its plan knows them.
pub struct FrameSpec {
    parts: FrameParts,
    clocks: Clocks,
    /// Whether only a filter tells which row prevails.
    has_candidates: bool,
}

impl FrameSpec {
    pub fn new(parts: FrameParts, right_time: SqlType, has_filter: bool) -> KernelResult<Self> {
        Ok(Self {
            parts,
            clocks: Clocks::new(parts.time.1, right_time)?,
            has_candidates: parts.prevailing != Prevailing::Nowhere && has_filter,
        })
    }

    pub fn prevailing(&self) -> Prevailing {
        self.parts.prevailing
    }

    pub fn has_candidates(&self) -> bool {
        self.has_candidates
    }

    /// Whether constant bounds make every window guaranteed empty (`last < first` or NULL reach).
    pub(crate) fn is_always_empty(&self) -> bool {
        matches!(
            (self.parts.before, self.parts.after),
            (Reach::Constant(before), Reach::Constant(after))
                if before == NULL_TIME
                    || after == NULL_TIME
                    || (before as i128 + after as i128) < 0
        )
    }
}

/// The rows that may prevail when a window begins, for a filter to choose from.
#[derive(Copy, Clone, Debug)]
pub struct Candidates {
    /// The position of the first of them, which are the rows of the key before the window.
    pub first: usize,
    /// The position behind the rows of the window at its first time: one of them that passes
    /// leaves no room for another.
    pub ties_end: usize,
}

/// The state of one driver that finds windows.
pub struct Frames {
    times: RowTimes,
    before: RowReach,
    after: RowReach,
    from: Edge,
    to: Edge,
    /// The time that a row at the start of its window has.
    starts: AcVec<i64>,
    places: AcVec<Place>,
    windows: AcVec<Range<usize>>,
    candidates: AcVec<Candidates>,
    /// Whether each window has the row that prevails, when that is in the left side.
    opens: AcVec<bool>,
    tier: Tier,
}

/// One end of the windows of a batch: the last time before it, and the rows of the key up to
/// there.
struct Edge {
    through: AcVec<i64>,
    counts: AcVec<u64>,
}

/// The rows before the last window in a key and up to its end, where the next searches in the key
/// start. Any place is right.
#[derive(Copy, Clone, Default)]
struct Place {
    /// The position of the first row of the key.
    first: usize,
    from: usize,
    to: usize,
}

impl Renew for Edge {
    fn renew(&mut self, excess: &mut Excess) {
        renew_all(&mut [&mut self.through, &mut self.counts], excess);
    }
}

impl Edge {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            through: AcVec::new_in(allocator.clone()),
            counts: AcVec::new_in(allocator.clone()),
        }
    }
}

impl Renew for Frames {
    fn renew(&mut self, excess: &mut Excess) {
        let Self { times, before, after, from, to, starts, .. } = self;
        renew_all(&mut [times, before, after, from, to, starts], excess);
        let Self { places, windows, candidates, opens, .. } = self;
        renew_all(&mut [places, windows, candidates, opens], excess);
    }
}

impl Frames {
    pub fn new(spec: &FrameSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        let FrameParts { time, before, after, .. } = spec.parts;
        Ok(Self {
            times: RowTimes::new(time, allocator)?,
            before: RowReach::new(before, allocator)?,
            after: RowReach::new(after, allocator)?,
            from: Edge::new(allocator),
            to: Edge::new(allocator),
            starts: AcVec::new_in(allocator.clone()),
            places: AcVec::new_in(allocator.clone()),
            windows: AcVec::new_in(allocator.clone()),
            candidates: AcVec::new_in(allocator.clone()),
            opens: AcVec::new_in(allocator.clone()),
            tier: Tier::detect(),
        })
    }

    /// The positions of the windows of the batch, with the row that prevails unless there are
    /// [`Frames::candidates`].
    pub fn windows(&self) -> &[Range<usize>] {
        &self.windows
    }

    /// The candidates of each window, empty when the windows have the rows that prevail.
    pub fn candidates(&self) -> &[Candidates] {
        &self.candidates
    }

    /// Whether the window of each row has the row that prevails in the left side.
    pub fn opens(&self) -> &[bool] {
        &self.opens
    }

    /// Finds the times that the windows of a left batch of at most
    /// [`BATCH_ROWS`](crate::kernel::BATCH_ROWS) rows begin and end at, and returns the error of
    /// the first row whose time or reach failed.
    ///
    /// # Safety
    /// As for [`ColumnReader::read`](crate::kernel::row_store::ColumnReader::read).
    pub unsafe fn read_bounds(
        &mut self,
        spec: &FrameSpec,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<Option<CellError>> {
        // SAFETY: forwarded to the caller, here and below.
        let mut failure = unsafe { self.times.read(columns, rows) }?;
        for reach in [&mut self.before, &mut self.after] {
            failure = first_error(failure, unsafe { reach.read(columns, rows) }?.as_slice());
        }
        self.bound(spec)?;
        Ok(failure)
    }

    /// The last time before the window of each of the first `rows` rows, and the last one in it. A
    /// window without rows ends where it begins, or before.
    pub fn bounds(&self, rows: usize) -> (&[i64], &[i64]) {
        let [from, to] = [&self.from, &self.to].map(|edge| &*edge.through);
        (
            from.get(..rows).unwrap_or(from),
            to.get(..rows).unwrap_or(to),
        )
    }

    /// Writes the times that the windows of the batch begin and end at.
    fn bound(&mut self, spec: &FrameSpec) -> KernelResult<()> {
        let times = self.times.values()?;
        for bounds in [
            &mut self.from.through,
            &mut self.to.through,
            &mut self.starts,
        ] {
            bounds.resize(times.len(), 0)?;
        }
        let bounds = (
            &mut *self.from.through,
            &mut *self.to.through,
            &mut *self.starts,
        );
        if let (Some(before), Some(after)) = (self.before.constant(), self.after.constant()) {
            if spec.clocks.is_same() {
                bound_same_clock_const(self.tier, times, before, after, bounds);
            } else {
                dispatch(
                    self.tier,
                    BoundFramesDynamic {
                        clocks: spec.clocks,
                        times,
                        before: ReachValues::Constant(before),
                        after: ReachValues::Constant(after),
                        bounds,
                    },
                );
            }
        } else {
            let (before, after) = (self.before.values()?, self.after.values()?);
            dispatch(
                self.tier,
                BoundFramesDynamic { clocks: spec.clocks, times, before, after, bounds },
            );
        }
        Ok(())
    }

    /// Marks every window of the first `rows` rows as open (eligible for a prevailing row in the
    /// left side) whenever its bounds are non-NULL, without scanning any right rows.
    pub fn set_all_open(&mut self, rows: usize) -> KernelResult<()> {
        self.windows.clear();
        self.candidates.clear();
        self.opens.clear();
        let from = self.from.through.get(..rows).unwrap_or(&self.from.through);
        self.opens
            .extend(from.iter().map(|&before| before != NULL_TIME))?;
        Ok(())
    }

    /// Sets every window of the first `rows` rows to empty (`0..0`).
    pub fn set_empty(&mut self, rows: usize) -> KernelResult<()> {
        self.windows.clear();
        self.windows.resize_with(rows, || 0..0)?;
        Ok(())
    }

    /// Finds the windows of the first `rows` rows of the batch whose bounds the driver read last.
    /// `times` are those of the right side by position. `keys` has the positions of the rows of the
    /// key of each left row, or is `None` when all rows have the same.
    pub fn find(
        &mut self,
        spec: &FrameSpec,
        times: &[i64],
        keys: Option<&[Range<usize>]>,
        rows: usize,
    ) -> KernelResult<()> {
        match keys {
            Some(keys) => {
                let keys = keys.iter().take(rows).cloned();
                let places = PLACES.min((2 * rows).next_power_of_two());
                self.count(places, times, keys.clone(), rows)?;
                self.place(spec, times, keys)
            }
            None => {
                if !self.count_ascending(times, rows)? {
                    self.count(1, times, std::iter::repeat_n(0..times.len(), rows), rows)?;
                }
                self.place(spec, times, std::iter::repeat_n(0..times.len(), rows))
            }
        }
    }

    /// Counts the rows up to both ends of each window. The driver remembers at least `places` keys.
    fn count(
        &mut self,
        places: usize,
        times: &[i64],
        keys: impl Iterator<Item = Range<usize>>,
        rows: usize,
    ) -> KernelResult<()> {
        if self.places.len() < places {
            self.places.resize_with(places, Place::default)?;
        }
        let Self { from, to, places, .. } = self;
        let from_counts = room_for(rows, &mut from.counts)?;
        let to_counts = room_for(rows, &mut to.counts)?;
        dispatch(
            self.tier,
            CountFrames {
                places,
                times,
                keys,
                from_through: &from.through,
                to_through: &to.through,
                from_counts,
                to_counts,
            },
        );
        Ok(())
    }

    /// Counts for all windows at once when they rise in time and no key tells the rows apart, and
    /// returns whether they do.
    fn count_ascending(&mut self, times: &[i64], rows: usize) -> KernelResult<bool> {
        if self.places.is_empty() {
            self.places.resize_with(1, Place::default)?;
        }
        let (tier, place) = (self.tier, &mut self.places[0]);
        let near = [&mut place.from, &mut place.to];
        for (edge, near) in [&mut self.from, &mut self.to].into_iter().zip(near) {
            let through = edge.through.get(..rows).unwrap_or_default();
            if !is_ascending(tier, through) {
                return Ok(false);
            }
            let counts = room_for(rows, &mut edge.counts)?;
            *near = count_all(tier, times, through, *near, counts);
        }
        Ok(true)
    }

    /// Writes the positions of the windows, once both ends are counted, and what tells of the rows
    /// that prevail.
    fn place(
        &mut self,
        spec: &FrameSpec,
        times: &[i64],
        keys: impl ExactSizeIterator<Item = Range<usize>>,
    ) -> KernelResult<()> {
        let Self { from, to, starts, windows, candidates, opens, .. } = self;
        windows.clear();
        candidates.clear();
        opens.clear();
        let count = keys
            .len()
            .min(from.counts.len())
            .min(to.counts.len())
            .min(from.through.len())
            .min(starts.len());
        windows.resize_with(count, || 0..0)?;
        if spec.has_candidates {
            candidates.resize_with(count, || Candidates { first: 0, ties_end: 0 })?;
        }
        if spec.parts.prevailing == Prevailing::InLeft {
            opens.resize(count, false)?;
        }
        dispatch(
            self.tier,
            PlaceFrames {
                prevailing: spec.parts.prevailing,
                has_candidates: spec.has_candidates,
                times,
                keys,
                from_counts: &from.counts[..count],
                to_counts: &to.counts[..count],
                from_through: &from.through[..count],
                starts: &starts[..count],
                windows: &mut windows[..count],
                candidates: &mut candidates[..],
                opens: &mut opens[..],
            },
        );
        Ok(())
    }
}

struct BoundFramesDynamic<'a> {
    clocks: Clocks,
    times: &'a [i64],
    before: ReachValues<'a>,
    after: ReachValues<'a>,
    bounds: (&'a mut [i64], &'a mut [i64], &'a mut [i64]),
}

impl SimdTask for BoundFramesDynamic<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        bound_each(
            self.clocks,
            self.times,
            self.before,
            self.after,
            self.bounds,
        );
    }
}

#[inline(always)]
fn all_in_range_i64(times: &[i64], lo: i64, hi: i64) -> bool {
    let lo_v = i64x8::splat(lo);
    let hi_v = i64x8::splat(hi);
    let mut bad = mask64x8::splat(false);
    let (chunks, tail) = times.as_chunks::<8>();
    for c in chunks {
        let v = i64x8::from_array(*c);
        bad |= v.simd_lt(lo_v) | v.simd_gt(hi_v);
    }
    if bad.any() {
        return false;
    }
    for &t in tail {
        if t < lo || t > hi {
            return false;
        }
    }
    true
}

/// Computes `clamp(t - delta, i64::MIN, i64::MAX)` in `i64x8` for `delta in [-i64::MAX..=i64::MAX + 1]`.
#[inline(always)]
fn shift_sat_i64x8(t: i64x8, delta_sub: i128) -> i64x8 {
    if delta_sub == 0 {
        t
    } else if delta_sub == i64::MAX as i128 + 1 {
        t.saturating_sub(i64x8::splat(i64::MAX))
            .saturating_sub(i64x8::splat(1))
    } else if delta_sub > 0 {
        t.saturating_sub(i64x8::splat(delta_sub as i64))
    } else {
        t.saturating_add(i64x8::splat((-delta_sub) as i64))
    }
}

/// Computes `clamp(t - delta, i64::MIN, i64::MAX)` for a scalar timestamp.
#[inline(always)]
fn shift_sat_i64(t: i64, delta_sub: i128) -> i64 {
    if delta_sub == 0 {
        t
    } else if delta_sub == i64::MAX as i128 + 1 {
        t.saturating_sub(i64::MAX).saturating_sub(1)
    } else if delta_sub > 0 {
        t.saturating_sub(delta_sub as i64)
    } else {
        t.saturating_add((-delta_sub) as i64)
    }
}

/// Computes same-clock constant window bounds in `i64x8` SIMD without `i128` arithmetic.
pub(crate) fn bound_same_clock_const(
    tier: Tier,
    times: &[i64],
    before: i64,
    after: i64,
    (from, to, starts): (&mut [i64], &mut [i64], &mut [i64]),
) {
    let len = times.len().min(from.len()).min(to.len()).min(starts.len());
    if before == NULL_TIME || after == NULL_TIME || (before as i128 + after as i128) < 0 {
        from[..len].fill(NULL_TIME);
        to[..len].fill(NULL_TIME);
        starts[..len].fill(NULL_TIME);
        return;
    }
    dispatch(
        tier,
        BoundFramesSameClock { times, before, after, from, to, starts },
    );
}

struct BoundFramesSameClock<'a> {
    times: &'a [i64],
    before: i64,
    after: i64,
    from: &'a mut [i64],
    to: &'a mut [i64],
    starts: &'a mut [i64],
}

impl SimdTask for BoundFramesSameClock<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { times, before, after, from, to, starts } = self;
        let len = times.len().min(from.len()).min(to.len()).min(starts.len());
        let (t_chunks, t_tail) = times[..len].as_chunks::<8>();
        let (f_chunks, f_tail) = from[..len].as_chunks_mut::<8>();
        let (to_chunks, to_tail) = to[..len].as_chunks_mut::<8>();
        let (s_chunks, s_tail) = starts[..len].as_chunks_mut::<8>();

        // Straight-line wrapping i64x8 fast path when every timestamp in the batch is non-NULL
        // and t - (before + 1), t - before, and t + after (keeping t + after > NULL_TIME) cannot
        // overflow or underflow i64. Covers positive, zero, and negative offsets with 3 ops / 8 rows.
        if before < i64::MAX {
            let b128 = before as i128;
            let a128 = after as i128;
            let lo128 = (NULL_TIME as i128 + 1)
                .max(i64::MIN as i128 + b128 + 1)
                .max(i64::MIN as i128 + b128)
                .max(NULL_TIME as i128 + 1 - a128);
            let hi128 = (i64::MAX as i128)
                .min(i64::MAX as i128 + b128 + 1)
                .min(i64::MAX as i128 + b128)
                .min(i64::MAX as i128 - a128);
            if lo128 <= hi128
                && lo128 >= i64::MIN as i128
                && hi128 <= i64::MAX as i128
                && all_in_range_i64(&times[..len], lo128 as i64, hi128 as i64)
            {
                let before_v = i64x8::splat(before);
                let before_plus_1_v = i64x8::splat(before + 1);
                let after_v = i64x8::splat(after);
                for (((tc, fc), toc), sc) in
                    t_chunks.iter().zip(f_chunks).zip(to_chunks).zip(s_chunks)
                {
                    let t = i64x8::from_array(*tc);
                    *fc = (t - before_plus_1_v).to_array();
                    *toc = (t + after_v).to_array();
                    *sc = (t - before_v).to_array();
                }
                for (((&t, f), to_slot), s) in t_tail.iter().zip(f_tail).zip(to_tail).zip(s_tail) {
                    *f = t.wrapping_sub(before + 1);
                    *to_slot = t.wrapping_add(after);
                    *s = t.wrapping_sub(before);
                }
                return;
            }
        }

        let null_v = i64x8::splat(NULL_TIME);

        if (0..i64::MAX).contains(&before) && after >= 0 {
            let before_v = i64x8::splat(before);
            let before_plus_1_v = i64x8::splat(before + 1);
            let after_v = i64x8::splat(after);
            for (((tc, fc), toc), sc) in t_chunks.iter().zip(f_chunks).zip(to_chunks).zip(s_chunks)
            {
                let t = i64x8::from_array(*tc);
                let is_null = t.simd_eq(null_v);
                *fc = t.saturating_sub(before_plus_1_v).to_array();
                *toc = is_null.select(null_v, t.saturating_add(after_v)).to_array();
                *sc = t.saturating_sub(before_v).to_array();
            }
            for (((&t, f), to_slot), s) in t_tail.iter().zip(f_tail).zip(to_tail).zip(s_tail) {
                if t == NULL_TIME {
                    (*f, *to_slot, *s) = (NULL_TIME, NULL_TIME, NULL_TIME);
                } else {
                    *f = t.saturating_sub(before + 1);
                    *to_slot = t.saturating_add(after);
                    *s = t.saturating_sub(before);
                }
            }
            return;
        }

        let d_start = before as i128;
        let d_from = before as i128 + 1;
        let d_to = -(after as i128);
        for (((tc, fc), toc), sc) in t_chunks.iter().zip(f_chunks).zip(to_chunks).zip(s_chunks) {
            let t = i64x8::from_array(*tc);
            let sv = shift_sat_i64x8(t, d_start);
            let fv = shift_sat_i64x8(t, d_from);
            let tv = shift_sat_i64x8(t, d_to);
            let is_empty = t.simd_eq(null_v) | tv.simd_eq(null_v);
            *fc = is_empty.select(null_v, fv).to_array();
            *toc = is_empty.select(null_v, tv).to_array();
            *sc = is_empty.select(null_v, sv).to_array();
        }
        for (((&t, f), to_slot), s) in t_tail.iter().zip(f_tail).zip(to_tail).zip(s_tail) {
            if t == NULL_TIME {
                (*f, *to_slot, *s) = (NULL_TIME, NULL_TIME, NULL_TIME);
                continue;
            }
            let tv = shift_sat_i64(t, d_to);
            if tv == NULL_TIME {
                (*f, *to_slot, *s) = (NULL_TIME, NULL_TIME, NULL_TIME);
            } else {
                *f = shift_sat_i64(t, d_from);
                *to_slot = tv;
                *s = shift_sat_i64(t, d_start);
            }
        }
    }
}

struct CountFrames<'a, K> {
    places: &'a mut [Place],
    times: &'a [i64],
    keys: K,
    from_through: &'a [i64],
    to_through: &'a [i64],
    from_counts: &'a mut [u64],
    to_counts: &'a mut [u64],
}

impl<K: Iterator<Item = Range<usize>>> SimdTask for CountFrames<'_, K> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let bounds = self.from_through.iter().zip(self.to_through.iter());
        let counts = self.from_counts.iter_mut().zip(self.to_counts.iter_mut());
        for ((key, (&before, &last)), (from, to)) in self.keys.zip(bounds).zip(counts) {
            let place = place_of(self.places, key.start);
            let own = self.times.get(key).unwrap_or_default();
            place.from = count_through(own, before, place.from);
            place.to = count_through(own, last, place.to.max(place.from));
            (*from, *to) = (place.from as u64, place.to as u64);
        }
    }
}

struct PlaceFrames<'a, K> {
    prevailing: Prevailing,
    has_candidates: bool,
    times: &'a [i64],
    keys: K,
    from_counts: &'a [u64],
    to_counts: &'a [u64],
    from_through: &'a [i64],
    starts: &'a [i64],
    windows: &'a mut [Range<usize>],
    candidates: &'a mut [Candidates],
    opens: &'a mut [bool],
}

impl<K: Iterator<Item = Range<usize>>> SimdTask for PlaceFrames<'_, K> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self {
            prevailing,
            has_candidates,
            times,
            keys,
            from_counts,
            to_counts,
            from_through,
            starts,
            windows,
            candidates,
            opens,
        } = self;
        match prevailing {
            Prevailing::Nowhere => {
                for (at, key) in keys.take(windows.len()).enumerate() {
                    let from = from_counts[at] as usize;
                    let to = to_counts[at].max(from_counts[at]) as usize;
                    windows[at] = key.start + from..key.start + to;
                }
            }
            Prevailing::InSide if !has_candidates => {
                for (at, key) in keys.take(windows.len()).enumerate() {
                    let from = from_counts[at] as usize;
                    let to = to_counts[at].max(from_counts[at]) as usize;
                    let before = from_through[at];
                    let start = starts[at];
                    let has_first = before != NULL_TIME
                        && from > 0
                        && times.get(key.start + from - 1) != Some(&NULL_TIME)
                        && is_window_open(times, &key, from, start);
                    windows[at] = key.start + from - has_first as usize..key.start + to;
                }
            }
            prevailing => {
                for (at, key) in keys.take(windows.len()).enumerate() {
                    let from = from_counts[at] as usize;
                    let to = to_counts[at].max(from_counts[at]) as usize;
                    let before = from_through[at];
                    let start = starts[at];
                    let first = key.start;
                    windows[at] = first + from..first + to;
                    let opens_it = if has_candidates {
                        let own = times.get(key).unwrap_or_default();
                        let ties = if before == NULL_TIME {
                            from
                        } else {
                            count_through(own, start, from).clamp(from, to)
                        };
                        let cand_first = if before == NULL_TIME {
                            first + from
                        } else {
                            first + count_through(own, NULL_TIME, 0).min(from)
                        };
                        candidates[at] = Candidates { first: cand_first, ties_end: first + ties };
                        true
                    } else {
                        is_window_open(times, &key, from, start)
                    };
                    if prevailing == Prevailing::InLeft {
                        opens[at] = opens_it && before != NULL_TIME;
                    }
                }
            }
        }
    }
}

/// Whether no row of the window has its first time.
#[inline(always)]
fn is_window_open(times: &[i64], key: &Range<usize>, from: usize, start: i64) -> bool {
    let first = key.start + from;
    first == key.end || times.get(first).is_some_and(|&time| time > start)
}

/// The place that the last searches in the key whose rows begin at the position `first` ended at,
/// or its front.
#[inline(always)]
fn place_of(places: &mut [Place], first: usize) -> &mut Place {
    let slot = (first as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> (64 - PLACES.trailing_zeros());
    let last = places.len() - 1;
    let place = &mut places[slot as usize & last];
    if place.first != first {
        *place = Place { first, ..Place::default() };
    }
    place
}

/// Writes the last time before the window of each of `times`, the last one in it, and the last
/// one that is not after its start. `lengths` tells how far the window of a row reaches.
#[inline(always)]
fn bound_each(
    clocks: Clocks,
    times: &[i64],
    before_reach: ReachValues<'_>,
    after_reach: ReachValues<'_>,
    (from, to, starts): (&mut [i64], &mut [i64], &mut [i64]),
) {
    let min_right = clocks.right_min_fine();
    let bounds = from.iter_mut().zip(to).zip(starts);
    for ((row, &time), ((from, to), start)) in times.iter().enumerate().zip(bounds) {
        let before = before_reach.get(row);
        let after = after_reach.get(row);
        if time == NULL_TIME || before == NULL_TIME || after == NULL_TIME {
            // no row is before NULL, so such a window is empty and nothing prevails
            (*from, *to, *start) = (NULL_TIME, NULL_TIME, NULL_TIME);
            continue;
        }
        let first = clocks.scale_left(time as i128 - before as i128);
        let last = clocks.scale_left(time as i128 + after as i128);
        if last < first || last < min_right {
            (*from, *to, *start) = (NULL_TIME, NULL_TIME, NULL_TIME);
        } else {
            *from = clocks.before(Some(first));
            *to = clocks.through(Some(last));
            *start = clocks.through(Some(first));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::simd::Isa;
    use crate::kernel::test_seed;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    #[test]
    fn bound_same_clock_const_matches_scalar_across_tiers() {
        let clocks = Clocks::new(SqlType::TIMESTAMP_MICRO, SqlType::TIMESTAMP_MICRO).unwrap();
        let mut rng = StdRng::seed_from_u64(test_seed());
        let special = [
            NULL_TIME,
            i64::MIN + 1,
            i64::MIN + 2,
            i64::MIN + 100,
            -1_000_000,
            -1,
            0,
            1,
            1_000_000,
            i64::MAX - 100,
            i64::MAX - 2,
            i64::MAX - 1,
            i64::MAX,
        ];
        let mut base_times = special.to_vec();
        for _ in 0..80 {
            base_times.push(rng.random());
        }
        let pairs = [
            (0, 0),
            (10, 20),
            (0, i64::MAX),
            (i64::MAX - 1, 0),
            (i64::MAX - 1, i64::MAX),
            (i64::MAX, 0),
            (i64::MAX, i64::MAX),
            (-5, 10),
            (10, -5),
            (-10, 10),
            (10, -10),
            (-10, 5),
            (5, -10),
            (-1, -1),
            (i64::MIN + 1, i64::MAX),
            (i64::MAX, i64::MIN + 1),
            (NULL_TIME, 0),
            (0, NULL_TIME),
            (NULL_TIME, NULL_TIME),
        ];

        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };
            for &(before, after) in &pairs {
                for len in [0usize, 1, 2, 7, 8, 9, 15, 16, 17, 63, 64, 65, 73] {
                    let times = &base_times[..len];
                    let (mut exp_from, mut exp_to, mut exp_start) =
                        (vec![0i64; len], vec![0i64; len], vec![0i64; len]);
                    bound_each(
                        clocks,
                        times,
                        ReachValues::Constant(before),
                        ReachValues::Constant(after),
                        (&mut exp_from, &mut exp_to, &mut exp_start),
                    );

                    let (mut got_from, mut got_to, mut got_start) =
                        (vec![42i64; len], vec![42i64; len], vec![42i64; len]);
                    bound_same_clock_const(
                        tier,
                        times,
                        before,
                        after,
                        (&mut got_from, &mut got_to, &mut got_start),
                    );
                    assert_eq!(
                        got_from,
                        exp_from,
                        "from mismatch isa={} before={before} after={after} len={len}",
                        isa.name()
                    );
                    assert_eq!(
                        got_to,
                        exp_to,
                        "to mismatch isa={} before={before} after={after} len={len}",
                        isa.name()
                    );
                    assert_eq!(
                        got_start,
                        exp_start,
                        "starts mismatch isa={} before={before} after={after} len={len}",
                        isa.name()
                    );
                }
            }
            // Verify trailing output slots past `times.len()` remain untouched on early-return paths.
            for &(before, after) in &[(NULL_TIME, 0), (0, NULL_TIME), (-10, 5)] {
                let times = &base_times[..3];
                let mut f = [77i64; 6];
                let mut t = [88i64; 6];
                let mut s = [99i64; 6];
                bound_same_clock_const(tier, times, before, after, (&mut f, &mut t, &mut s));
                assert_eq!(&f[..3], &[NULL_TIME; 3]);
                assert_eq!(&t[..3], &[NULL_TIME; 3]);
                assert_eq!(&s[..3], &[NULL_TIME; 3]);
                assert_eq!(&f[3..], &[77; 3]);
                assert_eq!(&t[3..], &[88; 3]);
                assert_eq!(&s[3..], &[99; 3]);
            }
        }
    }

    #[test]
    fn bound_same_clock_const_wrapping_fast_path_and_boundaries() {
        let clocks = Clocks::new(SqlType::TIMESTAMP_MICRO, SqlType::TIMESTAMP_MICRO).unwrap();
        let pairs = [
            (0i64, 0i64),
            (100, 200),
            (-50, 200),
            (200, -50),
            (-50, 50),
            (50, -50),
        ];
        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };
            // 1. Strictly in-range non-NULL batches exercising the wrapping i64x8 fast path.
            for &(before, after) in &pairs {
                for len in [0usize, 1, 7, 8, 9, 15, 16, 17, 65] {
                    for base in [-5_000_000_000i64, 0, 1_700_000_000_000_000] {
                        let times: Vec<i64> = (0..len).map(|i| base + i as i64 * 13).collect();
                        let (mut exp_f, mut exp_t, mut exp_s) =
                            (vec![0; len], vec![0; len], vec![0; len]);
                        bound_each(
                            clocks,
                            &times,
                            ReachValues::Constant(before),
                            ReachValues::Constant(after),
                            (&mut exp_f, &mut exp_t, &mut exp_s),
                        );
                        let (mut got_f, mut got_t, mut got_s) =
                            (vec![0; len], vec![0; len], vec![0; len]);
                        bound_same_clock_const(
                            tier,
                            &times,
                            before,
                            after,
                            (&mut got_f, &mut got_t, &mut got_s),
                        );
                        assert_eq!(
                            got_f,
                            exp_f,
                            "fast from isa={} before={before} after={after}",
                            isa.name()
                        );
                        assert_eq!(
                            got_t,
                            exp_t,
                            "fast to isa={} before={before} after={after}",
                            isa.name()
                        );
                        assert_eq!(
                            got_s,
                            exp_s,
                            "fast starts isa={} before={before} after={after}",
                            isa.name()
                        );
                    }
                }
            }
            // 2. Single boundary element in SIMD chunk 0, chunk 1, or scalar tail (including
            //    negative `after` clamping `to` to `NULL_TIME` -> entire window becomes NULL).
            let len = 19usize;
            let base_times: Vec<i64> = (0..len).map(|i| 10_000 + i as i64).collect();
            for &(before, after) in &[(100i64, 200i64), (200i64, -50i64), (-50i64, 200i64)] {
                let b128 = before as i128;
                let a128 = after as i128;
                let lo = ((NULL_TIME as i128 + 1)
                    .max(i64::MIN as i128 + b128 + 1)
                    .max(i64::MIN as i128 + b128)
                    .max(NULL_TIME as i128 + 1 - a128)) as i64;
                let hi = ((i64::MAX as i128)
                    .min(i64::MAX as i128 + b128 + 1)
                    .min(i64::MAX as i128 + b128)
                    .min(i64::MAX as i128 - a128)) as i64;
                let mut probes = vec![NULL_TIME, lo, hi];
                if lo > NULL_TIME {
                    probes.push(lo - 1);
                }
                if hi < i64::MAX {
                    probes.push(hi + 1);
                }
                for &pos in &[0usize, 7, 8, 15, 16, 18] {
                    for &probe in &probes {
                        let mut times = base_times.clone();
                        times[pos] = probe;
                        let (mut exp_f, mut exp_t, mut exp_s) =
                            (vec![0; len], vec![0; len], vec![0; len]);
                        bound_each(
                            clocks,
                            &times,
                            ReachValues::Constant(before),
                            ReachValues::Constant(after),
                            (&mut exp_f, &mut exp_t, &mut exp_s),
                        );
                        let (mut got_f, mut got_t, mut got_s) =
                            (vec![0; len], vec![0; len], vec![0; len]);
                        bound_same_clock_const(
                            tier,
                            &times,
                            before,
                            after,
                            (&mut got_f, &mut got_t, &mut got_s),
                        );
                        assert_eq!(
                            got_f,
                            exp_f,
                            "boundary from isa={} pos={pos} probe={probe}",
                            isa.name()
                        );
                        assert_eq!(
                            got_t,
                            exp_t,
                            "boundary to isa={} pos={pos} probe={probe}",
                            isa.name()
                        );
                        assert_eq!(
                            got_s,
                            exp_s,
                            "boundary starts isa={} pos={pos} probe={probe}",
                            isa.name()
                        );
                    }
                }
            }
        }
    }
}
