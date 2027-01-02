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

//! Marks, frames and the memory that tasks read and write.

use super::*;
use crate::kernel::agg::tests::tiers;
use crate::kernel::window::frame::Frames;
use crate::kernel::window::marks::NONE;
use crate::kernel::window::memory::Buffer;
use crate::kernel::window::{pieces, task_positions, TASK};

#[test]
fn marks_tell_what_a_scan_finds() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let state = TestAllocatorState::new();
    for len in [0, 1, 63, 64, 65, TASK - 1, TASK, TASK + 1, 5 * TASK + 17] {
        for one_in in [1, 2, 50, 3 * TASK, usize::MAX] {
            let is_marked: Vec<bool> = (0..len)
                .map(|_| one_in != usize::MAX && rng.random_range(0..one_in) == 0)
                .collect();
            let marked: Vec<usize> = (0..len).filter(|&at| is_marked[at]).collect();
            let layout = Layout::new(Kind::Same, &[len], &mut rng, state.allocator());
            let marks = layout.marks(&marked);
            assert_eq!(marks.len(), len);
            for at in 0..=len {
                let before = marked.partition_point(|&mark| mark < at);
                assert_eq!(marks.count_before(at), before);
                assert_eq!(marks.next(at), marked.get(before).copied().unwrap_or(NONE));
                let last = before.checked_sub(1).map_or(NONE, |last| marked[last]);
                assert_eq!(marks.last_before(at), last);
                assert_eq!(
                    marks.position_of(at),
                    marked.get(at).copied().unwrap_or(NONE)
                );
            }
            for (at, &is_marked) in is_marked.iter().enumerate() {
                assert_eq!(marks.is_marked(at), is_marked);
                assert_eq!(marks.word(at / 64) >> (at % 64) & 1 != 0, is_marked);
            }
        }
    }
}

#[test]
fn runs_are_the_partitions_of_a_task() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let state = TestAllocatorState::new();
    for _ in 0..50 {
        let len = rng.random_range(1..4 * TASK);
        let lengths = lengths(&mut rng, len);
        let layout = Layout::new(Kind::Same, &lengths, &mut rng, state.allocator());
        let marks = layout.marks(&layout.starts);
        for task in 0..tasks_of(len) {
            let positions = task_positions(task, len);
            let mut next = positions.start;
            marks
                .for_each_run(positions.clone(), |run| {
                    assert_eq!((run.start, run.end), layout.partition(next));
                    assert_eq!(run.lo, next);
                    assert_eq!(run.hi, run.end.min(positions.end));
                    next = run.hi;
                    Ok(())
                })
                .unwrap();
            assert_eq!(next, positions.end);
        }
    }
}

#[test]
fn frames_hold_the_rows_that_a_scan_finds() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let state = TestAllocatorState::new();
    for round in 0..300 {
        let len = rng.random_range(1..3 * TASK);
        let lengths = lengths(&mut rng, len);
        let mut layout = Layout::new(KINDS[round % 3], &lengths, &mut rng, state.allocator());
        let times = times(&layout, &mut rng);
        let frame = frame(&mut rng);
        if frame.exclusion != crate::kernel::window::frame::Exclusion::NoOthers {
            continue;
        }
        let cells = layout.store(0, &times);
        let partitions = layout.marks(&layout.starts);
        let rows = Rows {
            order: layout.order(),
            partitions: &partitions,
            peers: None,
            times: Some(cells),
            is_time_descending: None,
            range: None,
            failed: None,
            is_output_staged: false,
        };
        for task in 0..tasks_of(len) {
            for tier in tiers() {
                let mut frames = Frames::new(&rows, tier, &layout.allocator);
                for piece in pieces(task_positions(task, len)) {
                    // SAFETY: every row has a timestamp.
                    let (from, to) = unsafe { frames.of(frame, &piece) }.unwrap();
                    assert_eq!((from.len(), to.len()), (piece.len(), piece.len()));
                    for ((position, &from), &to) in piece.clone().zip(from).zip(to) {
                        let expected = frame_rows(&layout, &times, frame, position);
                        assert_eq!((from..to).collect::<Vec<_>>(), expected, "{frame:?}");
                        let (start, end) = layout.partition(position);
                        assert!(from <= to && from >= start && to <= end);
                    }
                }
            }
        }
    }
}

#[test]
fn frames_that_do_not_exist_fail() {
    use crate::kernel::window::frame::{Bound, BoundKind, BoundOffset, Exclusion, FrameMode};
    let (first, last) = (UNBOUNDED_PRECEDING, UNBOUNDED_FOLLOWING);
    // Invalid bounds rejected under both legacy and SQL:2011 constructors.
    assert!(Frame::from_legacy(true, first, 1, false).is_err());
    assert!(Frame::new(
        FrameMode::Rows,
        Bound::UNBOUNDED_FOLLOWING,
        Bound::UNBOUNDED_FOLLOWING,
        Exclusion::NoOthers,
    )
    .is_err());
    assert!(Frame::new(
        FrameMode::Rows,
        Bound::UNBOUNDED_PRECEDING,
        Bound::UNBOUNDED_PRECEDING,
        Exclusion::NoOthers,
    )
    .is_err());
    assert!(Frame::new(
        FrameMode::Rows,
        Bound {
            kind: BoundKind::CurrentRow,
            offset: BoundOffset::u64(1),
        },
        Bound::CURRENT_ROW,
        Exclusion::NoOthers,
    )
    .is_err());
    // Valid SQL:2011 frames: positive ROWS bounds, inverted empty frames, and excluded RUNNING.
    assert!(Frame::from_legacy(false, 1, 2, false).is_ok());
    assert!(Frame::from_legacy(false, -1, -2, false)
        .unwrap()
        .is_statically_empty());
    assert!(Frame::from_legacy(true, -2, -3, false)
        .unwrap()
        .is_statically_empty());
    assert_eq!(
        Frame::from_legacy(false, first, 0, true).unwrap(),
        Frame::from_legacy(false, first, -1, false).unwrap()
    );
    assert_eq!(
        Frame::from_legacy(false, first, last, false).unwrap(),
        Frame::WHOLE
    );
    assert_eq!(
        Frame::from_legacy(true, first, 0, false).unwrap(),
        Frame::RUNNING
    );
    let state = TestAllocatorState::new();
    let layout = Layout {
        kind: Kind::Same,
        allocator: state.allocator(),
        len: 0,
        starts: vec![],
        rows: vec![],
        addresses: vec![],
        memory: vec![],
    };
    let partitions = layout.marks(&[]);
    let rows = Rows {
        order: layout.order(),
        partitions: &partitions,
        peers: None,
        times: None,
        is_time_descending: None,
        range: None,
        failed: None,
        is_output_staged: false,
    };
    let mut frames = Frames::new(&rows, Tier::detect(), &layout.allocator);
    // SAFETY: there is no row.
    assert!(
        unsafe { frames.of(Frame::from_legacy(true, -5, 0, false).unwrap(), &(0..0)) }.is_err()
    );
}

#[test]
fn values_go_to_the_rows_they_come_from() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let state = TestAllocatorState::new();
    for kind in KINDS {
        let len = 200;
        let mut layout = Layout::new(kind, &[len], &mut rng, state.allocator());
        let values: Vec<i64> = (0..len).map(|_| rng.random()).collect();
        let from = layout.store(0, &values);
        let to = layout.cells::<i64>(1);
        let mut buffer = Buffer::new(state.allocator());
        let mut read = Buffer::new(state.allocator());
        for positions in [0..0, 0..70, 70..71, 71..len] {
            // SAFETY: both columns lie in the memory of the layout.
            unsafe {
                to.write_all(
                    layout.order(),
                    positions.clone(),
                    &mut buffer,
                    |out: &mut [i64]| {
                        out.copy_from_slice(from.values(
                            layout.order(),
                            positions.clone(),
                            &mut read,
                        )?);
                        Ok(())
                    },
                )
            }
            .unwrap();
        }
        assert_eq!(layout.load::<i64>(1), values);
    }
}
