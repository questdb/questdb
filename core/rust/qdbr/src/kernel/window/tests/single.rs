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

//! What a row costs in frames over a stream of one partition.

use super::*;
use crate::allocator::AcVec;
use crate::kernel::agg::fold::Fold;
use crate::kernel::window::aggregate::{Aggregate, Plain, PlainFront, WindowFold};
use crate::kernel::window::arguments::Argument;
use crate::kernel::window::create::{OverStream, Target};
use crate::kernel::window::stream::{Batch, States};
use crate::kernel::window::{Rows, PIECE};

static ADDED: [AtomicUsize; 3] = [const { AtomicUsize::new(0) }; 3];
static MERGED: [AtomicUsize; 3] = [const { AtomicUsize::new(0) }; 3];

/// The largest value, which counts what it does.
#[derive(Copy, Clone)]
struct Largest<const SLIDES_BY_PIECE: bool, const SLOT: usize, const MERGES: bool = true>;

impl<const SLIDES_BY_PIECE: bool, const SLOT: usize, const MERGES: bool> Fold
    for Largest<SLIDES_BY_PIECE, SLOT, MERGES>
{
    type State = i64;
    type Row = i64;
    type Out = i64;

    fn empty(self) -> i64 {
        i64::MIN
    }

    fn add(self, state: i64, row: i64) -> i64 {
        ADDED[SLOT].fetch_add(1, Ordering::Relaxed);
        state.max(row)
    }

    fn merge(self, into: i64, from: i64) -> i64 {
        MERGED[SLOT].fetch_add(1, Ordering::Relaxed);
        into.max(from)
    }

    fn finish(self, state: i64) -> i64 {
        state
    }
}

impl<const SLIDES_BY_PIECE: bool, const SLOT: usize, const MERGES: bool> WindowFold
    for Largest<SLIDES_BY_PIECE, SLOT, MERGES>
{
    type Front = PlainFront<Self::State>;

    const SLIDES_BY_PIECE: bool = SLIDES_BY_PIECE;

    fn merges(self, _into: i64, _from: i64) -> bool {
        MERGES
    }
}

/// Runs a stream of falling values with `times` through [`OverStream`], checks that `first` tells
/// the first row of the frame of each (if it has rows), verifies whether `Single` was chosen, and
/// returns the additions and merges per row.
fn cost<const SLIDES_BY_PIECE: bool, const SLOT: usize>(
    frame: Frame,
    times: &[i64],
    first: impl Fn(usize) -> Option<usize>,
) -> [f64; 2] {
    let state = TestAllocatorState::new();
    let allocator = state.allocator();
    let target = OverStream {
        is_partitioned: false,
        has_order: true,
        tier: Tier::detect(),
        allocator: &allocator,
    };
    // SAFETY: the batches below supply readable i64 values and timestamps.
    let mut step =
        unsafe { target.aggregate(Largest::<SLIDES_BY_PIECE, SLOT>, frame, &[8], Plain) }.unwrap();
    let is_single = SLIDES_BY_PIECE
        && frame.mode == crate::kernel::window::frame::FrameMode::Rows
        && !frame.lo.is_unbounded_preceding()
        && (16..=2 * PIECE as u64).contains(&frame.lo.offset.as_u64());
    assert_eq!(step.state_size() == 0, is_single, "{frame:?}");
    let mut partition_state = vec![0u64; step.state_size().div_ceil(8)];
    let states = if step.state_size() == 0 {
        States::One(0)
    } else {
        // SAFETY: `partition_state` has room for `step.state_size()` bytes.
        unsafe { step.begin(partition_state.as_mut_ptr().cast()) };
        States::One(partition_state.as_mut_ptr() as usize)
    };
    let before = [&ADDED[SLOT], &MERGED[SLOT]].map(|count| count.load(Ordering::Relaxed));
    let values: Vec<i64> = (0..times.len() as i64).map(|value| -value).collect();
    let mut results = vec![0i64; times.len()];
    for start in (0..times.len()).step_by(100) {
        let rows = start..times.len().min(start + 100);
        let batch = Batch {
            rows: rows.len(),
            states,
            is_first_peer: &[],
            times: Some(Cells::column(times[rows.clone()].as_ptr() as u64, 8)),
            arguments: &[Cells::column(values[rows.clone()].as_ptr() as u64, 8)],
            results: Cells::column(results[rows].as_mut_ptr() as u64, 8),
            failed: None,
        };
        // SAFETY: each row has a value, a time and room for its result.
        unsafe { step.run(&batch) }.unwrap();
    }
    for (row, &result) in results.iter().enumerate() {
        let expected = first(row).map_or(i64::MIN, |first| values[first]);
        assert_eq!(result, expected, "{frame:?} at {row}");
    }
    let counts = [&ADDED[SLOT], &MERGED[SLOT]].map(|count| count.load(Ordering::Relaxed));
    let per_row = [0, 1].map(|at| (counts[at] - before[at]) as f64 / times.len() as f64);
    drop(step);
    drop(allocator);
    assert_eq!(state.rss_mem_used(), 0);
    per_row
}

fn check_all_frames<const SLIDES_BY_PIECE: bool, const SLOT: usize>() {
    const ROWS: usize = 400 * PIECE;
    let regular: Vec<i64> = (0..ROWS as i64).collect();
    // more rows join at once than a frame loads
    const TIES: usize = 5 * PIECE + 7;
    let in_steps: Vec<i64> = (0..ROWS).map(|row| (row / TIES) as i64).collect();
    let mut costs = vec![];
    for reach in [
        15,
        16,
        PIECE / 2,
        2 * PIECE,
        2 * PIECE + 1,
        3 * PIECE + 5,
        10 * PIECE,
        100 * PIECE,
        300 * PIECE,
    ] {
        let lo = -(reach as i64);
        let first = |row: usize| row.saturating_sub(reach);
        for is_range in [false, true] {
            let frame = Frame::from_legacy(is_range, lo, 0, false).unwrap();
            costs.push((
                frame,
                cost::<SLIDES_BY_PIECE, SLOT>(frame, &regular, |row| Some(first(row))),
            ));
            let frame = Frame::from_legacy(is_range, lo, -7, false).unwrap();
            let before = |row| (row >= 7).then(|| first(row));
            costs.push((
                frame,
                cost::<SLIDES_BY_PIECE, SLOT>(frame, &regular, before),
            ));
        }
        let steps = reach / TIES + 1;
        let first = |row: usize| (row / TIES).saturating_sub(steps) * TIES;
        let frame = Frame::from_legacy(true, -(steps as i64), 0, false).unwrap();
        costs.push((
            frame,
            cost::<SLIDES_BY_PIECE, SLOT>(frame, &in_steps, |row| Some(first(row))),
        ));
        let frame = Frame::from_legacy(true, -(steps as i64), -1, false).unwrap();
        let before = |row| (row >= TIES).then(|| first(row));
        costs.push((
            frame,
            cost::<SLIDES_BY_PIECE, SLOT>(frame, &in_steps, before),
        ));
    }
    let open = Frame::from_legacy(true, UNBOUNDED_PRECEDING, -1, false).unwrap();
    let before = |row| (row >= TIES).then_some(0);
    costs.push((open, cost::<SLIDES_BY_PIECE, SLOT>(open, &in_steps, before)));
    for (frame, [added, merged]) in costs {
        assert!(
            added < 4.0,
            "{added} additions per row of {frame:?} (slides_by_piece={SLIDES_BY_PIECE})"
        );
        assert!(
            merged < 1.5,
            "{merged} merges per row of {frame:?} (slides_by_piece={SLIDES_BY_PIECE})"
        );
    }
}

#[test]
fn a_row_costs_the_same_in_a_frame_of_any_length() {
    check_all_frames::<true, 0>();
    check_all_frames::<false, 0>();
}

/// An open RANGE frame where more than 8,192 rows (production SPAN) join at once works in both a
/// stream and a stored window without recomputing the prefix or reading past dropped rows.
#[test]
fn an_open_range_frame_with_many_rows_joining_at_once() {
    const PREFIX: usize = 100;
    const JUMP: usize = 9_000;
    const ROWS: usize = PREFIX + JUMP + 1;
    let mut times = Vec::with_capacity(ROWS);
    // rows 0..PREFIX are 100 units apart, rows PREFIX..PREFIX+JUMP share one time, last row jumps
    for i in 0..PREFIX {
        times.push((i as i64) * 100);
    }
    let plateau = (PREFIX as i64) * 100;
    for _ in 0..JUMP {
        times.push(plateau);
    }
    times.push(plateau + 10_000);
    let open = Frame::from_legacy(true, UNBOUNDED_PRECEDING, -100, false).unwrap();
    let first = |row: usize| -> Option<usize> {
        if row == 0 {
            None
        } else {
            Some(0)
        }
    };
    let [added, merged] = cost::<true, 1>(open, &times, first);
    assert!(added < 4.0, "{added}");
    assert!(merged < 1.5, "{merged}");

    // Also verify the stored path (`Slide::undo` with `is_far`) does not recompute the prefix.
    // Using `MERGES = false` prevents the segment tree from bypassing `source.add`, so the last
    // task's jump adds `PREFIX..PREFIX+JUMP` instead of re-adding `0..PREFIX`.
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let values: Vec<i64> = (0..ROWS as i64).map(|v| -v).collect();
    let mut results = vec![0i64; ROWS];
    let partitions = marks(ROWS, &[0], &allocator);
    let rows = Rows {
        order: Order::Same(ROWS),
        partitions: &partitions,
        peers: None,
        times: Some(Cells::column(times.as_ptr() as u64, 8)),
        is_time_descending: None,
        range: None,
        failed: None,
        is_output_staged: false,
    };
    let mut arguments = AcVec::new_in(allocator.clone());
    arguments
        .push(Argument {
            cells: Cells::column(values.as_ptr() as u64, 8),
            width: 8,
        })
        .unwrap();
    let out = Cells::column(results.as_mut_ptr() as u64, 8);
    // SAFETY: `values`, `times`, and `results` have `ROWS` elements.
    let mut aggregate = unsafe {
        Aggregate::new(
            Largest::<true, 2, false>,
            open,
            arguments,
            out,
            Plain,
            &rows,
            Tier::detect(),
        )
    }
    .unwrap();
    let mut rng = StdRng::seed_from_u64(test_seed());
    run(&mut aggregate, &rows, &mut rng);
    for (row, &result) in results.iter().enumerate() {
        let expected = first(row).map_or(i64::MIN, |first| values[first]);
        assert_eq!(result, expected, "stored open range at {row}");
    }
    // Re-evaluate only the last task (which starts at `0..PREFIX` and then jumps by `JUMP > SPAN`)
    // and assert the prefix `0..PREFIX` is added once rather than recomputed on the jump.
    let before = ADDED[2].load(Ordering::Relaxed);
    evaluate_task(&aggregate, &rows, tasks_of(ROWS) - 1).unwrap();
    let last_task_added = ADDED[2].load(Ordering::Relaxed) - before;
    assert_eq!(
        last_task_added,
        PREFIX + JUMP,
        "Slide::undo recomputed the prefix on an open-frame jump"
    );
    drop((aggregate, partitions, allocator));
    assert_eq!(tas.rss_mem_used(), 0);
}
