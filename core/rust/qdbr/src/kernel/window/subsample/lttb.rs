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

//! `lttb`, *largest triangle three buckets*: of each bucket of points it keeps the one
//! that makes the largest triangle with the point kept before it and the mean of the
//! bucket after it.
//!
//! The buckets have as many points each, whatever the time between them. Where a bucket
//! would have more than eight points, the triangles only see the lowest and the highest
//! point of bins, four points for each one that stays: *MinMaxLTTB* (Van Der Donckt et
//! al., 2023). The bins are a SIMD scan, so the triangles, of which each needs the one
//! before it, cost nothing beside them. A bucket is too small for vectors: a loop that writes
//! its areas to an array first takes 3.1 to 7.3 nanoseconds per point, for 8 to 2 points in a
//! bucket, against 2.9 to 6.5.
//!
//! With a gap the points fall into segments that are further apart than it. Every segment
//! keeps its ends, and the segments share the other points by their sizes, so more points
//! than the target may stay.
//!
//! The tasks of a large partition share all but the triangles. First each counts its points and
//! looks at their timestamps, so that the numbers of all points are known. Then each finds the
//! extremes of its bins, or copies the points that the triangles see. The triangles go from
//! point to point, and see a few for each one that stays.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::window::memory::{Buffer, Cells, Shared};
use crate::kernel::window::subsample::{
    extremes, falls, is_falling, is_split, Limit, Measure, Points, Series,
};
use crate::kernel::window::{task_positions, tasks_of, Function, Pass, Rows, Run, MOST_FOLLOWED};
use alloc_checked::claim::Claim;
use std::marker::PhantomData;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

/// The points of bins for each point that stays.
const BINNED: usize = 4;

/// The least times that bins have to thin the points out.
const THINNED: usize = 2;

/// The most threads that go through the triangles of segments next to each other.
const MOST_WALKS: usize = 64;

/// Scales values so that no area of finite ones overflows: they get below `2^924`, times
/// lie below `2^64`. A power of two rounds nothing but values that such areas dwarf.
const SCALE: f64 = f64::from_bits((1023 - 100) << 52);

pub struct Lttb<V> {
    series: Series,
    /// The points of a partition that stay, two or more.
    target: usize,
    /// The time between two segments, 0 for none.
    gap: u64,
    limit: Limit,
    flags: Cells,
    /// By task: the parts of the partitions that go on beyond it, that of its first row and that
    /// of its last one. None when no partition does.
    parts: AcVec<Mutex<[Part; 2]>>,
    /// The partitions that have parts.
    lines: AcVec<Line>,
    /// The triangles of their segments, once the points that these see are there.
    walks: Option<AcVec<Mutex<Walk>>>,
    /// The first walk that no call of the round has.
    next: AtomicUsize,
    tier: Tier,
    allocator: QdbAllocator,
    _values: PhantomData<V>,
}

/// The points of a partition that lie in a task.
struct Part {
    is_there: bool,
    len: usize,
    /// The timestamps of the first and the last one.
    first: i64,
    last: i64,
    is_falling: bool,
    /// The points behind a gap, by their number here. No more than one more than may stay: with as
    /// many segments only their ends do.
    starts: AcVec<usize>,
    /// The number of its partition in [`Lttb::lines`], and that of its first point there.
    line: usize,
    number: usize,
    /// The timestamps of the points around it.
    before: Option<i64>,
    after: Option<i64>,
}

/// The points of a partition.
struct Line {
    rows: Range<usize>,
    len: usize,
    is_falling: bool,
    /// Where the segments start, no more than one more than points may stay.
    starts: AcVec<usize>,
    stay: Stay,
    segments: AcVec<Segment>,
    /// The points that triangles see, or [`Seen::NONE`], by segment.
    seen: Option<Shared<Seen>>,
    /// The extremes of the bins that tasks share.
    shared: Mutex<AcVec<BinPart>>,
}

/// Which points of a partition stay.
#[derive(Copy, Clone, PartialEq, Eq)]
enum Stay {
    All,
    /// The first and the last one of each segment.
    Ends,
    /// Those that each segment picks.
    Picked,
}

/// Neighbouring points without a gap.
#[derive(Copy, Clone)]
struct Segment {
    start: usize,
    end: usize,
    /// How many of them stay.
    target: usize,
    /// Where the points that its triangles see begin, and how many there are once they are found.
    slot: usize,
    seen: usize,
}

impl Claim for Segment {}

/// How a segment picks its points.
enum Way {
    All,
    Ends,
    /// By triangles that see each point.
    Each,
    /// By triangles that see the ends, and the extremes of bins of the points between.
    Binned(Bins),
}

impl Segment {
    fn way(&self) -> Way {
        let Self { start, end, target, .. } = *self;
        let (inner, inner_target) = ((end - start).saturating_sub(2), target.saturating_sub(2));
        if end - start <= target {
            Way::All
        } else if inner_target == 0 {
            Way::Ends
        } else if inner > THINNED * BINNED * inner_target {
            let count = inner_target * BINNED / 2;
            Way::Binned(Bins { first: start + 1, len: inner, count })
        } else {
            Way::Each
        }
    }

    /// The room for the points that its triangles see.
    fn slots(&self) -> usize {
        match self.way() {
            Way::All | Way::Ends => 0,
            Way::Each => self.end - self.start,
            Way::Binned(Bins { count, .. }) => 2 * count + 2,
        }
    }
}

/// Bins of `len` points, that with the number `first` and the next ones.
#[derive(Copy, Clone)]
struct Bins {
    first: usize,
    len: usize,
    count: usize,
}

impl Bins {
    fn start(&self, bin: usize) -> usize {
        self.first + (bin as u128 * self.len as u128 / self.count as u128) as usize
    }

    /// The bin of `point`: the last one that starts before the next point.
    fn of(&self, point: usize) -> usize {
        let next = (point - self.first + 1) as u128;
        ((next * self.count as u128 - 1) / self.len as u128) as usize
    }
}

/// A point that triangles see.
#[derive(Copy, Clone, Debug)]
struct Seen {
    /// The position of its row.
    position: usize,
    time: i64,
    value: f64,
}

impl Seen {
    const NONE: Self = Self { position: usize::MAX, time: 0, value: 0.0 };
}

impl Claim for Seen {}

/// The extremes of the points of a bin that lie in one task.
#[derive(Copy, Clone)]
struct BinPart {
    slot: usize,
    least: Seen,
    most: Seen,
}

impl BinPart {
    /// What the triangles see of the bin: its extremes in the order of their points.
    fn seen(&self) -> [Seen; 2] {
        let Self { least, most, .. } = *self;
        match least.position.cmp(&most.position) {
            std::cmp::Ordering::Less => [least, most],
            std::cmp::Ordering::Equal => [least, Seen::NONE],
            std::cmp::Ordering::Greater => [most, least],
        }
    }
}

/// How far the triangles of a segment are.
struct Walk {
    line: usize,
    segment: usize,
    /// The next bucket, and the point that the one before it kept, by its number among those seen.
    bucket: usize,
    last: usize,
    is_done: bool,
}

impl Part {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            is_there: false,
            len: 0,
            first: 0,
            last: 0,
            is_falling: false,
            starts: AcVec::new_in(allocator.clone()),
            line: 0,
            number: 0,
            before: None,
            after: None,
        }
    }
}

impl Line {
    fn new(rows: Range<usize>, allocator: &QdbAllocator) -> Self {
        Self {
            rows,
            len: 0,
            is_falling: false,
            starts: AcVec::new_in(allocator.clone()),
            stay: Stay::All,
            segments: AcVec::new_in(allocator.clone()),
            seen: None,
            shared: Mutex::new(AcVec::new_in(allocator.clone())),
        }
    }

    /// Decides which points stay, `target` of them but for the ends of segments, once all are
    /// counted. Returns how many points the triangles may see.
    fn plan(&mut self, target: usize) -> KernelResult<usize> {
        let Self { len, starts, stay, segments, .. } = self;
        segments.clear();
        *stay = match (*len, starts.len()) {
            (len, _) if len <= target => Stay::All,
            // each segment keeps one point at least
            (_, count) if count > target => Stay::Ends,
            _ => Stay::Picked,
        };
        if *stay != Stay::Picked {
            return Ok(0);
        }
        let ends = starts.iter().skip(1).copied().chain([*len]);
        for (&start, end) in starts.iter().zip(ends) {
            segments.push(Segment { start, end, target: 0, slot: 0, seen: 0 })?;
        }
        let ends = |segment: &Segment| (segment.end - segment.start).min(2);
        let all_ends = segments.iter().map(ends).sum::<usize>();
        // no segment gets less than its ends, and the shares round down
        let shared = target.saturating_sub(all_ends) as u128;
        let mut slot = 0;
        for segment in segments.iter_mut() {
            let points = segment.end - segment.start;
            let share = (points as u128 * shared / *len as u128) as usize;
            segment.target = (ends(segment) + share).min(points);
            segment.slot = slot;
            slot += segment.slots();
        }
        Ok(slot)
    }

    /// Looks at `points`, whose values are `values`, and the first of which has the number `first`
    /// here. `keep` gets the position of a point that stays, `see` the place of one that triangles
    /// see, and `share` the extremes of a bin that has other points.
    #[inline(always)]
    fn look<S: Simd>(
        &self,
        simd: S,
        (points, values, first): (&Points, &[f64], usize),
        mut keep: impl FnMut(usize),
        mut see: impl FnMut(usize, Seen),
        mut share: impl FnMut(BinPart) -> KernelResult<()>,
    ) -> KernelResult<()> {
        let (times, last) = (points.times(), first + points.len);
        let seen = #[inline(always)]
        |number: usize| Seen {
            position: points.position(number - first),
            time: times[number - first],
            value: values[number - first],
        };
        let from = self
            .segments
            .partition_point(|segment| segment.end <= first);
        for segment in self.segments[from..].iter() {
            let Segment { start, end, slot, .. } = *segment;
            let own = start.max(first)..end.min(last);
            if own.is_empty() {
                break;
            }
            match segment.way() {
                Way::All => {
                    for number in own {
                        keep(points.position(number - first));
                    }
                }
                Way::Ends => {
                    for number in [start, end - 1] {
                        if own.contains(&number) {
                            keep(points.position(number - first));
                        }
                    }
                }
                Way::Each => {
                    for number in own {
                        see(slot + number - start, seen(number));
                    }
                }
                Way::Binned(bins) => {
                    if own.start == start {
                        see(slot, seen(start));
                    }
                    if own.end == end {
                        see(slot + 2 * bins.count + 1, seen(end - 1));
                    }
                    let mut next = own.start.max(bins.first);
                    let own_end = own.end.min(bins.first + bins.len);
                    while next < own_end {
                        let bin = bins.of(next);
                        let (bin_start, bin_end) = (bins.start(bin), bins.start(bin + 1));
                        let end = bin_end.min(own_end);
                        let (least, most) = extremes(simd, &values[next - first..end - first]);
                        let part = BinPart {
                            slot: slot + 1 + 2 * bin,
                            least: seen(next + least),
                            most: seen(next + most),
                        };
                        if (next, end) == (bin_start, bin_end) {
                            let [a, b] = part.seen();
                            see(part.slot, a);
                            see(part.slot + 1, b);
                        } else {
                            share(part)?;
                        }
                        next = end;
                    }
                }
            }
        }
        Ok(())
    }

    /// Brings the points that the triangles of each segment see together, those of `seen`, which
    /// has all of them now. Only a bin whose points are all the same height leaves a slot empty.
    fn gather(&mut self, seen: &mut [Seen]) {
        for segment in self.segments.iter_mut() {
            if !matches!(segment.way(), Way::Binned(_)) {
                segment.seen = segment.slots();
                continue;
            }
            let own = &mut seen[segment.slot..segment.slot + segment.slots()];
            let mut len = 0;
            for at in 0..own.len() {
                own[len] = own[at];
                len += (own[at].position != Seen::NONE.position) as usize;
            }
            segment.seen = len;
        }
    }

    /// Writes the extremes of the bins that several tasks share to `seen`.
    fn join(&mut self, seen: &mut [Seen]) {
        let parts = self.shared.get_mut();
        let parts = parts.unwrap_or_else(PoisonError::into_inner);
        // the parts of a bin follow one another
        parts.sort_unstable_by_key(|part| (part.slot, part.least.position));
        let mut parts = parts.iter().copied().peekable();
        while let Some(mut bin) = parts.next() {
            while let Some(later) = parts.next_if(|part| part.slot == bin.slot) {
                if later.least.value < bin.least.value {
                    bin.least = later.least;
                }
                if later.most.value > bin.most.value {
                    bin.most = later.most;
                }
            }
            seen[bin.slot..bin.slot + 2].copy_from_slice(&bin.seen());
        }
    }
}

impl<V: Measure> Lttb<V> {
    /// # Safety
    /// The function runs over `rows` alone, which have a readable timestamp and `V` in the cells
    /// of `series`, and room for a byte in `flags`.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn new(
        series: Series,
        target: usize,
        gap: u64,
        limit: Limit,
        flags: Cells,
        rows: &Rows,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut parts = AcVec::new_in(allocator.clone());
        if rows.partitions.is_split() {
            let new = || Mutex::new([Part::new(allocator), Part::new(allocator)]);
            parts.resize_with(tasks_of(rows.len()), new)?;
        }
        Ok(Self {
            series,
            target,
            gap,
            limit,
            flags,
            parts,
            lines: AcVec::new_in(allocator.clone()),
            walks: None,
            next: AtomicUsize::new(0),
            tier,
            allocator: allocator.clone(),
            _values: PhantomData,
        })
    }

    /// Adds the points with the timestamps `times` that are behind a gap to `starts`, as long as
    /// those are no more than one more than may stay.
    #[inline(always)]
    fn find_starts(&self, times: &[i64], starts: &mut AcVec<usize>) -> KernelResult<()> {
        if self.gap == 0 {
            return Ok(());
        }
        for (at, pair) in times.windows(2).enumerate() {
            if is_apart(self.gap, pair[0], pair[1]) {
                if starts.len() > self.target {
                    break;
                }
                starts.push(at + 1)?;
            }
        }
        Ok(())
    }

    /// # Safety
    /// `position` is that of a row, whose flag nothing else reads or writes but to set it.
    #[inline(always)]
    unsafe fn keep(&self, rows: &Rows, position: usize) {
        // SAFETY: forwarded to the caller.
        unsafe { self.flags.write(rows.output_order().row(position), 1u8) };
    }

    /// Counts the points of the partitions that go on beyond the task `task`.
    #[inline(always)]
    fn prepare_in(&self, rows: &Rows, task: usize) -> KernelResult<()> {
        let mut points = Points::new(&self.allocator);
        let mut parts = locked(&self.parts[task]);
        rows.partitions
            .for_each_run(task_positions(task, rows.len()), |run| {
                if !is_split(&run) {
                    return Ok(());
                }
                // SAFETY: `new` asked for the room and the values. No other call of the step
                // writes these flags.
                unsafe {
                    self.flags.fill(rows.output_order(), run.lo..run.hi, 0u8);
                    points.load::<V>(self.series, rows.order, run.lo..run.hi)?;
                }
                let part = &mut parts[(run.start == run.lo) as usize];
                let times = points.times();
                part.is_there = true;
                if let (Some(&first), Some(&last)) = (times.first(), times.last()) {
                    (part.len, part.first, part.last) = (times.len(), first, last);
                    part.is_falling = is_falling(times);
                    self.find_starts(times, &mut part.starts)?;
                }
                Ok(())
            })
    }

    /// Numbers the points of the partitions of several tasks, and decides which stay.
    fn plan(&mut self, rows: &Rows) -> KernelResult<()> {
        let mut parts = std::mem::replace(&mut self.parts, AcVec::new_in(self.allocator.clone()));
        let mut last = None;
        for (task, parts) in parts.iter_mut().enumerate() {
            let positions = task_positions(task, rows.len());
            let parts = parts.get_mut().unwrap_or_else(PoisonError::into_inner);
            for (part, is_new) in parts.iter_mut().zip([false, true]) {
                if !part.is_there {
                    continue;
                }
                if is_new {
                    let start = rows.partitions.last_in(positions.clone());
                    let start = start.unwrap_or(positions.start);
                    let end = rows.partitions.next(start + 1).min(rows.len());
                    self.lines.push(Line::new(start..end, &self.allocator))?;
                    last = None;
                }
                part.line = self.lines.len() - 1;
                let line = &mut self.lines[part.line];
                (part.number, part.before) = (line.len, last);
                if part.len == 0 {
                    continue;
                }
                line.is_falling |= part.is_falling || last.is_some_and(|last| part.first < last);
                let is_start = last.is_none_or(|last| is_apart(self.gap, last, part.first));
                let first = is_start.then_some(line.len);
                let starts = part.starts.iter().map(|start| line.len + start);
                for start in first.into_iter().chain(starts) {
                    if line.starts.len() <= self.target {
                        line.starts.push(start)?;
                    }
                }
                line.len += part.len;
                last = Some(part.last);
            }
        }
        let mut next: Option<(usize, i64)> = None;
        for parts in parts.iter_mut().rev() {
            let parts = parts.get_mut().unwrap_or_else(PoisonError::into_inner);
            for part in parts.iter_mut().rev().filter(|part| part.is_there) {
                let same_line = next.filter(|&(line, _)| line == part.line);
                part.after = same_line.map(|(_, time)| time);
                if part.len > 0 {
                    next = Some((part.line, part.first));
                }
            }
        }
        self.parts = parts;
        for line in self.lines.iter_mut() {
            let Range { start, end } = line.rows;
            self.limit.check(&Run { start, end, lo: start, hi: end })?;
            if line.is_falling {
                return Err(falls("lttb", self.limit.position));
            }
            let slots = line.plan(self.target)?;
            line.seen = Some(Shared::new(slots, &self.allocator)?);
        }
        Ok(())
    }

    #[inline(always)]
    fn evaluate_in<S: Simd>(&self, simd: S, rows: &Rows, task: usize) -> KernelResult<()> {
        let mut own = Own::new(&self.allocator);
        rows.partitions.for_each_run(
            task_positions(task, rows.len()),
            #[inline(always)]
            |run| {
                // SAFETY: `new` asked for the values.
                unsafe {
                    own.points
                        .load::<V>(self.series, rows.order, run.lo..run.hi)
                }?;
                if is_split(&run) {
                    let parts = locked(&self.parts[task]);
                    let part = &parts[(run.start == run.lo) as usize];
                    self.look_at_part(simd, rows, part, &mut own)
                } else {
                    self.limit.check(&run)?;
                    self.pick(simd, rows, &run, &mut own)
                }
            },
        )
    }

    /// Keeps the points of a partition that lies in one task.
    #[inline(always)]
    fn pick<S: Simd>(&self, simd: S, rows: &Rows, run: &Run, own: &mut Own) -> KernelResult<()> {
        // SAFETY: `new` asked for the room, and nothing else uses the flags of the partition, here
        // and below.
        unsafe { self.flags.fill(rows.output_order(), run.lo..run.hi, 0u8) };
        let Own { points, doubles, line, seen } = own;
        let (times, line) = (points.times(), line);
        if is_falling(times) {
            return Err(falls("lttb", self.limit.position));
        }
        line.len = points.len;
        line.starts.clear();
        line.starts.push(0)?;
        self.find_starts(times, &mut line.starts)?;
        let slots = line.plan(self.target)?;
        if line.stay != Stay::Picked {
            self.keep_ends(rows, points, line.stay, None, None);
            return Ok(());
        }
        seen.clear();
        seen.resize(slots, Seen::NONE)?;
        let values = V::doubles(points.values(), doubles)?;
        line.look(
            simd,
            (points, values, 0),
            #[inline(always)]
            |position| unsafe { self.keep(rows, position) },
            #[inline(always)]
            |slot, point| seen[slot] = point,
            #[inline(always)]
            |_| Ok(()),
        )?;
        line.gather(seen);
        for segment in line.segments.iter().filter(|segment| segment.seen > 0) {
            let seen = &seen[segment.slot..segment.slot + segment.seen];
            let mut walk = Walk {
                line: 0,
                segment: 0,
                bucket: 0,
                last: 0,
                is_done: false,
            };
            let mut most = usize::MAX;
            walk.go_on(seen, segment.target, &mut most, |position| unsafe {
                self.keep(rows, position)
            });
        }
        Ok(())
    }

    /// Keeps the loaded points `points` of a partition where all stay, or the ends of the segments.
    /// `before` and `after` are the timestamps of the points around them.
    fn keep_ends(
        &self,
        rows: &Rows,
        points: &Points,
        stay: Stay,
        before: Option<i64>,
        after: Option<i64>,
    ) {
        let times = points.times();
        let is_end = |a: Option<i64>, b: Option<i64>| match (a, b) {
            (Some(before), Some(time)) => is_apart(self.gap, before, time),
            _ => true,
        };
        for (at, &time) in times.iter().enumerate() {
            let last = at.checked_sub(1).map_or(before, |at| Some(times[at]));
            let next = times.get(at + 1).copied().or(after);
            if stay == Stay::All || is_end(last, Some(time)) || is_end(Some(time), next) {
                // SAFETY: a point is in one task, whose flags `new` asked for.
                unsafe { self.keep(rows, points.position(at)) };
            }
        }
    }

    /// Finds what the loaded points of `part` tell of the partition of several tasks.
    #[inline(always)]
    fn look_at_part<S: Simd>(
        &self,
        simd: S,
        rows: &Rows,
        part: &Part,
        own: &mut Own,
    ) -> KernelResult<()> {
        let Own { points, doubles, .. } = own;
        let line = &self.lines[part.line];
        let (Stay::Picked, Some(seen)) = (line.stay, &line.seen) else {
            self.keep_ends(rows, points, line.stay, part.before, part.after);
            return Ok(());
        };
        let values = V::doubles(points.values(), doubles)?;
        line.look(
            simd,
            (points, values, part.number),
            // SAFETY: as in `keep_ends`.
            #[inline(always)]
            |position| unsafe { self.keep(rows, position) },
            // SAFETY: a point, and a bin with no other points, has a place of its own.
            #[inline(always)]
            |slot, point| unsafe { seen.put(slot, point) },
            #[inline(always)]
            |bin| Ok(locked(&line.shared).push(bin)?),
        )
    }

    /// Gathers the points that the triangles see, once all tasks looked at theirs.
    fn begin_walks(&mut self) -> KernelResult<AcVec<Mutex<Walk>>> {
        let mut walks = AcVec::new_in(self.allocator.clone());
        for (at, line) in self.lines.iter_mut().enumerate() {
            let Some(seen) = line.seen.take() else {
                continue;
            };
            // SAFETY: nothing else uses the points, and each has its place, but for those of the
            // bins that several tasks share, which come first.
            let all = unsafe { seen.write(0..seen.len()) }?;
            line.join(all);
            line.gather(all);
            line.seen = Some(seen);
            for (segment, own) in line.segments.iter().enumerate() {
                if own.seen > 0 {
                    let walk = Walk {
                        line: at,
                        segment,
                        bucket: 0,
                        last: 0,
                        is_done: false,
                    };
                    walks.push(Mutex::new(walk))?;
                }
            }
        }
        Ok(walks)
    }
}

/// What a task needs for its partitions.
struct Own {
    points: Points,
    doubles: Buffer,
    /// For a partition that no other task has rows of.
    line: Line,
    seen: AcVec<Seen>,
}

impl Own {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            points: Points::new(allocator),
            doubles: Buffer::new(allocator.clone()),
            line: Line::new(0..0, allocator),
            seen: AcVec::new_in(allocator.clone()),
        }
    }
}

impl Walk {
    /// Goes on with the triangles, of which `target` of the points `seen` stay: `keep` gets their
    /// positions. The ends are two of them, and there are as many points or more. Looks at no more
    /// points than about `most`, which it takes off.
    #[inline(always)]
    fn go_on(
        &mut self,
        seen: &[Seen],
        target: usize,
        most: &mut usize,
        mut keep: impl FnMut(usize),
    ) {
        let len = seen.len();
        let point = |place: usize| (seen[place].time, seen[place].value);
        let size = (len - 2) as f64 / (target - 2) as f64;
        let bound = |bucket: usize| (bucket as f64 * size) as usize + 1;
        if self.bucket == 0 {
            // more than once if the first call has no rows left
            keep(seen[0].position);
        }
        while self.bucket < target - 2 {
            if *most == 0 {
                return;
            }
            let bucket = self.bucket;
            let own = bound(bucket)..bound(bucket + 1).min(len - 1);
            let next_end = bound(bucket + 2);
            let is_last = next_end > len - 1 || bucket + 3 == target;
            let next = own.end..if is_last { len } else { next_end };
            *most = most.saturating_sub(own.len() + next.len());
            let from = point(self.last);
            // relative to the point before: a double does not have the digits of a timestamp
            let after = |time: i64| time.wrapping_sub(from.0) as u64 as f64;
            let (mut time, mut value) = (0.0, 0.0);
            for place in next.clone() {
                let other = point(place);
                time += after(other.0);
                value += other.1;
            }
            time /= next.len() as f64;
            value /= next.len() as f64;
            let mut largest = Largest::new(own.start);
            for place in own.clone() {
                let other = point(place);
                let area = after(other.0) * (value - from.1) - time * (other.1 - from.1);
                largest.offer(place, area.abs());
            }
            if !largest.is_finite {
                // a sum or a product overflowed, though no value of a point is infinite
                if !value.is_finite() {
                    value = next
                        .clone()
                        .map(|place| point(place).1 * SCALE)
                        .sum::<f64>();
                    value /= next.len() as f64;
                } else {
                    value *= SCALE;
                }
                largest = Largest::new(own.start);
                for place in own {
                    let other = point(place);
                    let rise = other.1 * SCALE - from.1 * SCALE;
                    let area = after(other.0) * (value - from.1 * SCALE) - time * rise;
                    largest.offer(place, area.abs());
                }
            }
            self.last = largest.place;
            keep(seen[self.last].position);
            self.bucket += 1;
        }
        keep(seen[len - 1].position);
        self.is_done = true;
    }
}

/// Whether a point is in another segment than the one before it, with a gap of `gap`, or 0 for
/// none. The time between two timestamps that ascend may take all 64 bits.
#[inline(always)]
fn is_apart(gap: u64, before: i64, time: i64) -> bool {
    gap > 0 && time.wrapping_sub(before) as u64 > gap
}

/// The first of the largest triangles.
struct Largest {
    place: usize,
    area: f64,
    is_finite: bool,
}

impl Largest {
    fn new(place: usize) -> Self {
        Self { place, area: -1.0, is_finite: true }
    }

    #[inline(always)]
    fn offer(&mut self, place: usize, area: f64) {
        self.is_finite &= area.is_finite();
        if area > self.area {
            (self.place, self.area) = (place, area);
        }
    }
}

fn locked<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

struct Step<'a, V> {
    function: &'a Lttb<V>,
    rows: &'a Rows<'a>,
    task: usize,
    is_prepared: bool,
}

impl<V: Measure> SimdTask for Step<'_, V> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self { function, rows, task, is_prepared } = self;
        match is_prepared {
            false => function.prepare_in(rows, task),
            true => function.evaluate_in(simd, rows, task),
        }
    }
}

impl<V: Measure> Function for Lttb<V> {
    fn is_prepared(&self) -> bool {
        !self.parts.is_empty()
    }

    fn prepare(&self, rows: &Rows, task: usize) -> KernelResult<()> {
        dispatch(
            self.tier,
            Step { function: self, rows, task, is_prepared: false },
        )
    }

    fn link(&mut self, rows: &Rows) -> KernelResult<()> {
        self.plan(rows)
    }

    fn evaluate<'a>(&'a self, rows: &'a Rows<'a>, task: usize) -> KernelResult<Option<Pass<'a>>> {
        dispatch(
            self.tier,
            Step { function: self, rows, task, is_prepared: true },
        )?;
        Ok(None)
    }

    fn rest(&mut self) -> KernelResult<usize> {
        let walks = match self.walks.take() {
            None => self.begin_walks()?,
            Some(walks) => walks,
        };
        let open = walks.iter().filter(|walk| !locked(walk).is_done);
        let calls = open.take(MOST_WALKS).count();
        self.walks = Some(walks);
        self.next = AtomicUsize::new(0);
        Ok(calls)
    }

    fn go_on(&self, rows: &Rows, _call: usize) -> KernelResult<()> {
        let walks = self.walks.as_ref().map_or(&[][..], |walks| walks);
        let mut most = MOST_FOLLOWED;
        while most > 0 {
            let Some(walk) = walks.get(self.next.fetch_add(1, Ordering::Relaxed)) else {
                break;
            };
            let mut walk = locked(walk);
            let line = &self.lines[walk.line];
            let Segment { slot, seen, target, .. } = line.segments[walk.segment];
            if let (false, Some(all)) = (walk.is_done, &line.seen) {
                // SAFETY: all points are there, and nothing writes them any more.
                let all = unsafe { all.read() };
                walk.go_on(&all[slot..slot + seen], target, &mut most, |position| {
                    // SAFETY: the segment is this call's.
                    unsafe { self.keep(rows, position) }
                });
            }
        }
        Ok(())
    }
}
