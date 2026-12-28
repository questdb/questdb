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

//! `m4` and `minmax`, which keep the extreme points of spans of time.
//!
//! The time from the first to the last point of a partition is cut into spans of one
//! length, *buckets*. Of each bucket `m4` keeps the first, the lowest, the highest and the
//! last point, and `minmax` the lowest and the highest one, the first of equal points. A
//! partition with no more points than the function may keep stays as it is.
//!
//! The task that a bucket starts in finds its points. Before that each task sums up the
//! partitions that go on beyond it, with their extremes where the buckets are longer than a
//! task: a bucket of many tasks takes those of all but the first and the last of them, and a
//! partition keeps all threads busy however few buckets it has. A task within a bucket reads its
//! points only once.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::window::memory::{Cells, Shared};
use crate::kernel::window::subsample::{
    extremes, falls, is_falling, is_split, skip_while, Even, Limit, Mark, Measure, Points, Series,
};
use crate::kernel::window::{pieces, task_positions, tasks_of, Function, Pass, Rows, Run, TASK};
use std::ops::Range;

/// The points of a bucket or of a part of one.
#[derive(Copy, Clone)]
struct Extremes<V> {
    /// The positions of the first and the last point.
    first: usize,
    last: usize,
    least: (V, usize),
    most: (V, usize),
}

impl<V: Measure> Extremes<V> {
    /// Those of the loaded points `range`, which has some.
    #[inline(always)]
    fn of<S: Simd>(simd: S, points: &Points, range: Range<usize>) -> Self {
        let values = &points.values::<V>()[range.clone()];
        let (least, most) = extremes(simd, values);
        Self {
            first: points.position(range.start),
            last: points.position(range.end - 1),
            least: (values[least], points.position(range.start + least)),
            most: (values[most], points.position(range.start + most)),
        }
    }

    /// Adds the points `later`, which follow.
    #[inline(always)]
    fn append(&mut self, later: Self) {
        self.last = later.last;
        if later.least.0 < self.least.0 {
            self.least = later.least;
        }
        if later.most.0 > self.most.0 {
            self.most = later.most;
        }
    }
}

/// The timestamps of the points of a partition or of a part of one.
#[derive(Copy, Clone, Default)]
struct Sum {
    points: usize,
    /// Those of the first and the last point, any where there is none.
    first: i64,
    last: i64,
    /// Whether a timestamp is lower than the one before it.
    is_falling: bool,
}

impl Sum {
    #[inline(always)]
    fn of(times: &[i64]) -> Self {
        let (Some(&first), Some(&last)) = (times.first(), times.last()) else {
            return Self::default();
        };
        Self {
            points: times.len(),
            first,
            last,
            is_falling: is_falling(times),
        }
    }

    fn append(&mut self, later: Self) {
        if later.points == 0 {
            return;
        }
        if self.points == 0 {
            *self = later;
            return;
        }
        self.is_falling |= later.is_falling | (later.first < self.last);
        self.points += later.points;
        self.last = later.last;
    }
}

/// The sums of the partitions that go on beyond a task.
#[derive(Copy, Clone)]
struct Parts<V> {
    /// Of the partition of the task's first row, if it starts before the task.
    head: Sum,
    /// The extremes of these points, where a bucket is likely to have all of them.
    extremes: Option<Extremes<V>>,
    /// Of the partition of the task's last row, if it starts in the task and ends after it.
    tail: Sum,
}

/// What a task needs to know of the partitions that go on beyond it.
#[derive(Copy, Clone)]
struct Split {
    /// All points of the partition that starts in the task and ends after it.
    all: Sum,
    /// The timestamp of the last point before the task in the partition of its first row.
    before: Option<i64>,
}

/// The function `m4`, or `minmax`.
pub struct Buckets<V, const IS_M4: bool> {
    series: Series,
    /// The most points of a partition that stay.
    target: usize,
    limit: Limit,
    flags: Cells,
    parts: Shared<Parts<V>>,
    /// By task.
    splits: AcVec<Split>,
    tier: Tier,
    allocator: QdbAllocator,
}

/// The step that a task runs.
#[derive(Copy, Clone)]
enum Work {
    Prepare(usize),
    Evaluate(usize),
}

struct Step<'a, V, const IS_M4: bool> {
    function: &'a Buckets<V, IS_M4>,
    rows: &'a Rows<'a>,
    work: Work,
}

impl<V: Measure, const IS_M4: bool> Buckets<V, IS_M4> {
    const POINTS: usize = if IS_M4 { 4 } else { 2 };

    /// # Safety
    /// The function runs over `rows` alone. Each of them has a readable timestamp and `V`
    /// in the cells of `series`, and room for a byte in `flags`.
    pub unsafe fn new(
        series: Series,
        target: usize,
        limit: Limit,
        flags: Cells,
        rows: &Rows,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let parts = if rows.partitions.is_split() {
            tasks_of(rows.len())
        } else {
            0
        };
        Ok(Self {
            series,
            target,
            limit,
            flags,
            parts: Shared::new(parts, allocator)?,
            splits: AcVec::new_in(allocator.clone()),
            tier,
            allocator: allocator.clone(),
        })
    }

    /// The buckets of a partition with more points than stay.
    fn buckets(&self) -> usize {
        (self.target / Self::POINTS).max(1)
    }

    #[inline(always)]
    fn prepare_in<S: Simd>(&self, simd: S, rows: &Rows, task: usize) -> KernelResult<()> {
        let positions = task_positions(task, rows.len());
        let mut points = Points::new(&self.allocator);
        let mut parts = Parts {
            head: Sum::default(),
            extremes: None,
            tail: Sum::default(),
        };
        rows.partitions.for_each_run(
            positions,
            #[inline(always)]
            |run| {
                if !is_split(&run) {
                    return Ok(());
                }
                // SAFETY: `new` asked for the room and the values. No other call of the step
                // writes these flags.
                unsafe {
                    self.flags.fill(rows.output_order(), run.lo..run.hi, 0u8);
                    points.load::<V>(self.series, rows.order, run.lo..run.hi)?;
                }
                let sum = Sum::of(points.times());
                if run.start == run.lo {
                    parts.tail = sum;
                    return Ok(());
                }
                parts.head = sum;
                // SAFETY: as above.
                if sum.points > 0 && unsafe { self.may_share_bucket(rows, &run, sum) } {
                    parts.extremes = Some(Extremes::of(simd, &points, 0..points.len));
                }
                Ok(())
            },
        )?;
        // SAFETY: the task has the cell for itself.
        unsafe { self.parts.write(task..task + 1) }?[0] = parts;
        Ok(())
    }

    /// Whether one bucket may have all the points `own`, those of a part of the partition of `run`:
    /// none is longer than its share of the time from the first row to the last one.
    ///
    /// # Safety
    /// The rows of the partition have a readable timestamp.
    unsafe fn may_share_bucket(&self, rows: &Rows, run: &Run, own: Sum) -> bool {
        // SAFETY: forwarded to the caller.
        let time = |position| unsafe { self.series.times.read::<i64>(rows.order.row(position)) };
        let length = time(run.end - 1).wrapping_sub(time(run.start)) as u64;
        own.last.wrapping_sub(own.first) as u64
            <= (length / self.buckets() as u64).saturating_add(1)
    }

    /// Whether a task has only points of a bucket that starts in a task before it, which keeps them.
    fn is_within_bucket(&self, rows: &Rows, task: usize) -> bool {
        let positions = task_positions(task, rows.len());
        let Some(&Split { before: Some(before), .. }) = self.splits.get(task) else {
            return false;
        };
        if rows.partitions.next(positions.start + 1) < positions.end {
            return false;
        }
        let start = rows.partitions.last_before(positions.start + 1);
        let all = self.splits[start / TASK].all;
        // SAFETY: the step that wrote the parts ended.
        let head = unsafe { self.parts.read() }[task].head;
        let spans = Spans::new(all.first, all.last, self.buckets(), before);
        head.points == 0 || all.points > self.target && !all.is_falling && spans.has(head.last)
    }

    #[inline(always)]
    fn evaluate_in<S: Simd>(&self, simd: S, rows: &Rows, task: usize) -> KernelResult<()> {
        if self.is_within_bucket(rows, task) {
            return Ok(());
        }
        let positions = task_positions(task, rows.len());
        let mut points = Points::new(&self.allocator);
        // SAFETY: `new` asked for the values.
        unsafe { points.load::<V>(self.series, rows.order, positions.clone()) }?;
        let mut from = 0;
        rows.partitions.for_each_run(
            positions,
            #[inline(always)]
            |run| {
                self.limit.check(&run)?;
                let to = points.point_at(run.hi, from);
                let own = from..to;
                from = to;
                let (all, before) = if is_split(&run) {
                    let before = self.splits[task].before.filter(|_| run.start < run.lo);
                    (self.splits[run.start / TASK].all, before)
                } else {
                    // SAFETY: `new` asked for the room, and nothing else uses the rows of a
                    // partition within the task.
                    unsafe { self.flags.fill(rows.output_order(), run.lo..run.hi, 0u8) };
                    (Sum::of(&points.times()[own.clone()]), None)
                };
                if all.is_falling {
                    return Err(falls(
                        if IS_M4 { "m4" } else { "minmax" },
                        self.limit.position,
                    ));
                }
                if all.points <= self.target {
                    own.for_each(|point| self.keep(rows, points.position(point)));
                    return Ok(());
                }
                self.pick(simd, rows, &run, &points, own, all, before)
            },
        )
    }

    /// Keeps the points of the buckets that start with one of the points `own`, those of
    /// `run`. `all` has the points of its partition, and `before` the timestamp of the last
    /// one before them.
    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    fn pick<S: Simd>(
        &self,
        simd: S,
        rows: &Rows,
        run: &Run,
        points: &Points,
        own: Range<usize>,
        all: Sum,
        before: Option<i64>,
    ) -> KernelResult<()> {
        let times = &points.times()[..own.end];
        let mut at = own.start;
        let Some(&first) = times.get(at) else {
            return Ok(());
        };
        let before_own = before.unwrap_or(first);
        let mut spans = Spans::new(all.first, all.last, self.buckets(), before_own);
        if before.is_some() {
            at = skip_while(times, at, |&time| spans.has(time));
        }
        while let Some(&time) = times.get(at) {
            spans.find(time);
            let end = skip_while(times, at, |&time| spans.has(time));
            let mut bucket = Extremes::<V>::of(simd, points, at..end);
            if end == own.end && run.hi < run.end {
                self.go_on(simd, rows, run, &spans, &mut bucket)?;
            }
            self.keep_bucket(rows, &bucket);
            at = end;
        }
        Ok(())
    }

    /// Adds the points of the bucket `spans` that lie in the tasks after `run`.
    #[inline(always)]
    fn go_on<S: Simd>(
        &self,
        simd: S,
        rows: &Rows,
        run: &Run,
        spans: &Spans,
        bucket: &mut Extremes<V>,
    ) -> KernelResult<()> {
        // SAFETY: the step that wrote the parts ended.
        let parts = unsafe { self.parts.read() };
        let (first, last) = (run.hi / TASK, (run.end - 1) / TASK);
        let heads = parts.iter().enumerate().take(last + 1).skip(first);
        for (task, Parts { head, extremes, .. }) in heads {
            if head.points == 0 {
                continue;
            }
            if !spans.has(head.first) {
                break;
            }
            let has_all = spans.has(head.last);
            match extremes {
                Some(extremes) if has_all => bucket.append(*extremes),
                _ => self.add_points(simd, rows, task_positions(task, run.end), spans, bucket)?,
            }
            if !has_all {
                break;
            }
        }
        Ok(())
    }

    /// Adds the points of the bucket `spans` at the first of `positions`.
    #[inline(always)]
    fn add_points<S: Simd>(
        &self,
        simd: S,
        rows: &Rows,
        positions: Range<usize>,
        spans: &Spans,
        bucket: &mut Extremes<V>,
    ) -> KernelResult<()> {
        let mut points = Points::new(&self.allocator);
        for piece in pieces(positions) {
            // SAFETY: `new` asked for the values.
            unsafe { points.load::<V>(self.series, rows.order, piece) }?;
            let end = skip_while(points.times(), 0, |&time| spans.has(time));
            if end > 0 {
                bucket.append(Extremes::of(simd, &points, 0..end));
            }
            if end < points.len {
                break;
            }
        }
        Ok(())
    }

    #[inline(always)]
    fn keep_bucket(&self, rows: &Rows, bucket: &Extremes<V>) {
        let (least, most) = (bucket.least.1, bucket.most.1);
        if !IS_M4 {
            self.keep(rows, least);
            self.keep(rows, most);
            return;
        }
        let mut kept = [bucket.first, least.min(most), least.max(most), bucket.last];
        if self.target < Self::POINTS {
            // the first points of the only bucket
            let mut len = 1;
            for index in 1..kept.len() {
                if kept[index] != kept[len - 1] {
                    kept[len] = kept[index];
                    len += 1;
                }
            }
            kept[..len.min(self.target)]
                .iter()
                .for_each(|&position| self.keep(rows, position));
            return;
        }
        kept.iter().for_each(|&position| self.keep(rows, position));
    }

    #[inline(always)]
    fn keep(&self, rows: &Rows, position: usize) {
        // SAFETY: `new` asked for the room. A point is in one bucket, and in one task.
        unsafe { self.flags.write(rows.output_order().row(position), 1u8) };
    }
}

/// The buckets of a partition, one at a time in their order.
struct Spans {
    /// The first timestamp of the partition.
    first: i64,
    buckets: u64,
    /// The end of the current bucket, after the first timestamp: that of bucket `b` is
    /// number `b + 1`.
    end: Mark,
}

impl Spans {
    /// The time from `first` to `last` in `buckets` spans, at the one that has `time`.
    fn new(first: i64, last: i64, buckets: usize, time: i64) -> Self {
        // the time between two timestamps may take all 64 bits
        let length = last.wrapping_sub(first) as u64;
        let buckets = if length == 0 { 1 } else { buckets as u64 };
        let ends = Even { length: length.max(1), shift: 0, steps: buckets };
        let after = (time.wrapping_sub(first) as u64).saturating_add(1);
        Self { first, buckets, end: ends.from(after) }
    }

    /// Goes on to the bucket of `time`, which is not before the current one.
    #[inline(always)]
    fn find(&mut self, time: i64) {
        while !self.has(time) {
            self.end.step();
        }
    }

    /// Whether `time`, which is not before the bucket, is in it.
    #[inline(always)]
    fn has(&self, time: i64) -> bool {
        // the last bucket has the timestamp at its end
        self.end.index >= self.buckets || (time.wrapping_sub(self.first) as u64) < self.end.value
    }
}

impl<V: Measure, const IS_M4: bool> SimdTask for Step<'_, V, IS_M4> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self { function, rows, work } = self;
        match work {
            Work::Prepare(task) => function.prepare_in(simd, rows, task),
            Work::Evaluate(task) => function.evaluate_in(simd, rows, task),
        }
    }
}

impl<V: Measure, const IS_M4: bool> Function for Buckets<V, IS_M4> {
    fn is_prepared(&self) -> bool {
        !self.parts.is_empty()
    }

    fn prepare(&self, rows: &Rows, task: usize) -> KernelResult<()> {
        dispatch(
            self.tier,
            Step { function: self, rows, work: Work::Prepare(task) },
        )
    }

    fn link(&mut self, rows: &Rows) -> KernelResult<()> {
        // SAFETY: the step that wrote the parts ended.
        let parts = unsafe { self.parts.read() };
        // the task that the partition of the next task's first row starts in
        let mut start = 0;
        for (task, part) in parts.iter().enumerate() {
            let mut before = None;
            let positions = task_positions(task, rows.len());
            if !rows.partitions.is_marked(positions.start) {
                let all = &mut self.splits[start].all;
                before = (all.points > 0).then_some(all.last);
                all.append(part.head);
            }
            if rows.partitions.last_in(positions).is_some() {
                start = task;
            }
            self.splits.push(Split { all: part.tail, before })?;
        }
        Ok(())
    }

    fn evaluate<'a>(&'a self, rows: &'a Rows<'a>, task: usize) -> KernelResult<Option<Pass<'a>>> {
        dispatch(
            self.tier,
            Step { function: self, rows, work: Work::Evaluate(task) },
        )?;
        Ok(None)
    }
}
