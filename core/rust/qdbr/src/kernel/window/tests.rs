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

//! The window kernels against models of a few lines each, over random partitions and
//! orders. [`TASK`] and [`PIECE`] are small in tests, so that a partition of a few hundred
//! rows spans several tasks and starts and ends at any place of one.

use crate::allocator::{QdbAllocator, TestAllocatorState};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::vector::Value;
use crate::kernel::row_store::FailedCells;
use crate::kernel::simd::Tier;
use crate::kernel::test_seed;
use crate::kernel::window::frame::{
    BoundKind, Exclusion, Frame, FrameMode, UNBOUNDED_FOLLOWING, UNBOUNDED_PRECEDING,
};
use crate::kernel::window::marks::{bits_of, Marks};
use crate::kernel::window::memory::{Cells, Order};
use crate::kernel::window::{evaluate, tasks_of, Function, Rows};
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{RngExt, SeedableRng};
use std::sync::atomic::{AtomicUsize, Ordering};

mod aggregates;
mod calls;
mod create;
mod layout;
mod least;
mod percentile;
mod pillar2_and_s8;
mod places;
mod single;
mod sql_frames;
pub(super) mod subsample;
mod wave5b;

/// Where the values of a test lie.
#[derive(Copy, Clone, Debug, PartialEq)]
enum Kind {
    /// In columns, in the order of the window.
    Same,
    /// In columns, in another order.
    Narrow,
    /// In rows, in another order.
    Wide,
}

const KINDS: [Kind; 3] = [Kind::Same, Kind::Narrow, Kind::Wide];

/// The columns a test may have, and the bytes of the widest value.
const FIELDS: usize = 5;
const WIDEST: usize = 32;

/// The rows of a test.
struct Layout {
    kind: Kind,
    allocator: QdbAllocator,
    len: usize,
    /// The first position of each partition.
    starts: Vec<usize>,
    /// The row at each position.
    rows: Vec<u32>,
    addresses: Vec<u64>,
    memory: Vec<u64>,
}

impl Layout {
    /// Partitions of `lengths` rows.
    fn new(kind: Kind, lengths: &[usize], rng: &mut StdRng, allocator: QdbAllocator) -> Self {
        let len = lengths.iter().sum();
        let mut starts = vec![];
        let mut start = 0;
        for length in lengths {
            starts.push(start);
            start += length;
        }
        let mut rows: Vec<u32> = (0..len as u32).collect();
        if kind != Kind::Same {
            for i in (1..len).rev() {
                rows.swap(i, rng.random_range(0..=i));
            }
        }
        let memory = vec![0xA5A5_A5A5_A5A5_A5A5; len * FIELDS * WIDEST / 8];
        let base = memory.as_ptr() as u64;
        let addresses = rows
            .iter()
            .map(|&row| base + row as u64 * (FIELDS * WIDEST) as u64)
            .collect();
        Self {
            kind,
            allocator,
            len,
            starts,
            rows,
            addresses,
            memory,
        }
    }

    fn order(&self) -> Order<'_> {
        match self.kind {
            Kind::Same => Order::Same(self.len),
            Kind::Narrow => Order::Narrow(&self.rows),
            Kind::Wide => Order::Wide(&self.addresses),
        }
    }

    /// The cells of column `field`, of values of type `T`.
    fn cells<T: Value>(&self, field: usize) -> Cells {
        if self.kind == Kind::Wide {
            return Cells::field(field * WIDEST);
        }
        let column = self.memory.as_ptr() as usize + field * self.len * WIDEST;
        Cells::column(column as u64, size_of::<T>())
    }

    /// Stores a value for each position in column `field`.
    fn store<T: Value>(&mut self, field: usize, values: &[T]) -> Cells {
        assert_eq!(values.len(), self.len);
        let cells = self.cells::<T>(field);
        for (position, &value) in values.iter().enumerate() {
            // SAFETY: the cell lies in the memory of the layout.
            unsafe { cells.write(self.order().row(position), value) };
        }
        cells
    }

    /// The values of column `field` by position.
    fn load<T: Value>(&self, field: usize) -> Vec<T> {
        let cells = self.cells::<T>(field);
        (0..self.len)
            // SAFETY: as for `store`.
            .map(|position| unsafe { cells.read(self.order().row(position)) })
            .collect()
    }

    /// The marks of `positions`, which ascend.
    fn marks(&self, positions: &[usize]) -> Marks {
        marks(self.len, positions, &self.allocator)
    }

    /// The start and the end of the partition of `position`.
    fn partition(&self, position: usize) -> (usize, usize) {
        let next = self.starts.partition_point(|&start| start <= position);
        let end = self.starts.get(next).copied().unwrap_or(self.len);
        (self.starts[next - 1], end)
    }
}

/// The marks of `positions`, which ascend, among `len`.
fn marks(len: usize, positions: &[usize], allocator: &QdbAllocator) -> Marks {
    let mut marks = Marks::new(len, allocator).unwrap();
    for task in 0..tasks_of(len) {
        let is_marked = |at| positions.binary_search(&at).is_ok();
        // SAFETY: one thread writes the marks.
        unsafe { marks.mark(task, |positions| bits_of(positions.map(is_marked))) }.unwrap();
    }
    marks.link();
    marks
}

/// Lengths of partitions with `len` rows in all, from single rows to one partition.
fn lengths(rng: &mut StdRng, len: usize) -> Vec<usize> {
    let longest = [1, 3, 20, 300, len][rng.random_range(0..5)];
    let mut lengths = vec![];
    let mut left = len;
    while left > 0 {
        let next = rng.random_range(1..=longest.clamp(1, left));
        lengths.push(next);
        left -= next;
    }
    lengths
}

/// Timestamps by position, ordered within each partition, as far apart as they can be, either
/// with ties and gaps or without. Ties may have more rows than a frame loads at once.
fn times(layout: &Layout, rng: &mut StdRng) -> Vec<i64> {
    let is_descending: bool = rng.random();
    let gap = [1, 10, 1000, i64::MAX / 100][rng.random_range(0..4)];
    let is_regular = rng.random_range(0..3) == 0;
    let change = [0.5, 0.003][rng.random_range(0..2)];
    let mut times = vec![0; layout.len];
    for &start in &layout.starts {
        let end = layout.partition(start).1;
        let mut now = rng.random_range(-gap..=gap);
        for time in &mut times[start..end] {
            if is_regular {
                now = now.saturating_add(gap);
            } else if rng.random_bool(change) {
                now = i64::saturating_add(now, rng.random_range(0..=gap));
            }
            *time = now;
        }
        if is_descending {
            times[start..end].reverse();
        }
    }
    times
}

/// Any frame.
fn frame(rng: &mut StdRng) -> Frame {
    let is_range: bool = rng.random();
    let far = [1, 5, 100, 1000, i64::MAX][rng.random_range(0..5)];
    let bound = |rng: &mut StdRng| -rng.random_range(0..=far);
    let lo = match rng.random_range(0..3) {
        0 => UNBOUNDED_PRECEDING,
        _ => bound(rng),
    };
    let hi = match rng.random_range(0..4) {
        0 => 0,
        1 if !is_range => -bound(rng),
        2 if !is_range => UNBOUNDED_FOLLOWING,
        _ => bound(rng).max(lo),
    };
    let is_whole = lo == UNBOUNDED_PRECEDING && hi == UNBOUNDED_FOLLOWING;
    Frame::from_legacy(is_range, lo, hi, is_whole && rng.random()).unwrap()
}

/// The positions of the rows in the frame of `position`.
fn frame_rows(layout: &Layout, times: &[i64], frame: Frame, position: usize) -> Vec<usize> {
    let (start, end) = layout.partition(position);
    let holds = |other: usize| {
        let rows = other as i128 - position as i128;
        if frame.exclusion == Exclusion::CurrentRow && rows == 0 {
            return false;
        }
        match frame.mode {
            FrameMode::Rows => {
                let lo_ok = match frame.lo.kind {
                    BoundKind::UnboundedPreceding => true,
                    BoundKind::Preceding => rows >= -(frame.lo.offset.as_u64() as i128),
                    BoundKind::CurrentRow => rows >= 0,
                    BoundKind::Following => rows >= frame.lo.offset.as_u64() as i128,
                    BoundKind::UnboundedFollowing => false,
                };
                let hi_ok = match frame.hi.kind {
                    BoundKind::UnboundedPreceding => false,
                    BoundKind::Preceding => rows <= -(frame.hi.offset.as_u64() as i128),
                    BoundKind::CurrentRow => rows <= 0,
                    BoundKind::Following => rows <= frame.hi.offset.as_u64() as i128,
                    BoundKind::UnboundedFollowing => true,
                };
                lo_ok && hi_ok
            }
            FrameMode::LegacyTimeRange => {
                let time = times[position].abs_diff(times[other]);
                let lo_ok = match frame.lo.kind {
                    BoundKind::UnboundedPreceding => true,
                    BoundKind::Preceding => time <= frame.lo.offset.as_u64(),
                    BoundKind::CurrentRow => time == 0,
                    _ => false,
                };
                let hi_ok = match frame.hi.kind {
                    BoundKind::CurrentRow => true,
                    BoundKind::Preceding => time >= frame.hi.offset.as_u64(),
                    _ => false,
                };
                rows <= 0 && lo_ok && hi_ok
            }
            _ => unreachable!("frame_rows handles Rows and LegacyTimeRange"),
        }
    };
    (start..end).filter(|&other| holds(other)).collect()
}

/// Runs the steps of `function`, each over the tasks in any order and on several threads.
fn run(function: &mut dyn Function, rows: &Rows, rng: &mut StdRng) {
    let mut tasks: Vec<usize> = (0..tasks_of(rows.len())).collect();
    let mut step = |step: &(dyn Fn(usize) + Sync)| {
        tasks.shuffle(rng);
        let next = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..3.min(tasks.len()) {
                scope.spawn(|| {
                    while let Some(&task) = tasks.get(next.fetch_add(1, Ordering::Relaxed)) {
                        step(task);
                    }
                });
            }
        });
    };
    if function.is_prepared() {
        let function = &*function;
        step(&|task| function.prepare(rows, task).unwrap());
    }
    function.link(rows).unwrap();
    step(&|task| evaluate_task(function, rows, task).unwrap());
    loop {
        let calls = function.rest().unwrap();
        if calls == 0 {
            break;
        }
        (0..calls).for_each(|call| function.go_on(rows, call).unwrap());
    }
}

/// Writes the results of `function` for the rows of `task`.
fn evaluate_task(function: &dyn Function, rows: &Rows, task: usize) -> KernelResult<()> {
    let allocator = TestAllocatorState::new().allocator();
    evaluate(
        [function].into_iter(),
        rows,
        task,
        Tier::detect(),
        &allocator,
    )
}
