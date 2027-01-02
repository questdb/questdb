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

//! ASOF and LT JOIN that read both sides at once.

use super::asof::{AsofCase, Size};
use super::*;
use crate::kernel::key_columns::KeyPart;
use crate::kernel::progress::Progress;
use crate::kernel::time::asof::{AsofParts, Nearest};
use crate::kernel::time::reach::Reach;
use crate::kernel::time::streamed::{StreamParts, StreamedAsof};
use crate::kernel::BATCH_ROWS;
use std::collections::VecDeque;

/// A join of sides in time order whose output has all columns of the right one.
fn new_case(keys: &[SqlType], units: (SqlType, SqlType), size: Size, rng: &mut StdRng) -> AsofCase {
    let mut case = AsofCase::new(keys, units, size, rng);
    sort_by_time(&mut case.left.rows, keys.len());
    sort_by_time(&mut case.right.relation.rows, keys.len());
    case.right.output = some_columns(case.right.relation.types.len(), 0, rng);
    case
}

/// The rows of the join, and whether it failed.
fn run(
    case: &AsofCase,
    most: usize,
    rng: &mut StdRng,
    tas: &TestAllocatorState,
) -> KernelResult<(Vec<Row>, bool)> {
    let right = &case.right.relation;
    let time = case.time();
    let parts = AsofParts {
        nearest: case.nearest,
        time: (time as u32, case.left.types[time]),
        before: Reach::Constant(0),
        tolerance: case.tolerance,
        check: case.has_check.then_some(time as u32 + 1),
    };
    let own = case.right.keys.iter();
    let keys: Vec<_> = own
        .map(|key| KeyPart { ty: key.ty, is_null_equal: key.is_null_equal })
        .collect();
    let left_keys: Vec<_> = case.right.keys.iter().map(|key| key.probe).collect();
    let right_keys: Vec<_> = case.right.keys.iter().map(|key| key.build).collect();
    let stream = StreamParts {
        keys: &keys,
        left_keys: &left_keys,
        right_keys: &right_keys,
        output: &typed_columns(&right.types, &case.right.output),
        right_time: (time as u32, right.types[time]),
    };
    let mut join = StreamedAsof::new(parts, stream, &tas.allocator())?;
    let mut right_batches = cut(right.rows.len(), most, rng).into_iter();
    let (mut rows, mut outputs) = (vec![], Outputs::new(&tas.allocator()));
    let mut kept = vec![];
    // the batches, of which a cut one leaves its other rows to the next one
    let mut left_batches: VecDeque<_> = cut(case.left.rows.len(), most, rng).into();
    while let Some(range) = left_batches.pop_front() {
        let batch = case.left.batch(&case.left.rows[range.clone()], rng);
        // SAFETY: the batch outlives the calls and the reading of its output, here and below.
        unsafe { join.begin(&batch.descs, range.len()) }?;
        let mut end = range.end;
        while unsafe { join.next(outputs.batch()) }? == Progress::NeedsInput {
            if join.matched() > 0 && rng.random_range(0..4) == 0 {
                end = range.start + join.matched();
                left_batches.push_front(end..range.end);
                unsafe { join.cut(outputs.batch()) }?;
                break;
            }
            let Some(range) = right_batches.next() else {
                join.finish();
                continue;
            };
            let batch = right.batch(&right.rows[range.clone()], rng);
            unsafe { join.push(&batch.descs, range.len(), &vec![0; batch.descs.len()]) }?;
            batch.end();
        }
        let has_failed = outputs.batch().failure().is_some();
        let joined = outputs.take();
        assert_eq!(joined.len() < end - range.start, has_failed);
        rows.extend(joined);
        if has_failed {
            return Ok((rows, true));
        }
        end_left(batch, &mut outputs, &mut kept, rng);
    }
    Ok((rows, false))
}

/// How many left rows have a match before the join fails.
fn rows_before_failure(case: &AsofCase) -> usize {
    let time = case.time();
    let (left, right) = (&case.left.rows, &case.right.relation);
    let own = left.iter().position(|row| case.fails_at(row));
    let key_or_time = 0..=time as u32;
    let failed = right
        .rows
        .iter()
        .position(|row| is_failed_row(row, key_or_time.clone()));
    let own = own.unwrap_or(left.len());
    let Some(failed) = failed else {
        return own;
    };
    // the time of a row whose key failed is known, else that of the row before it bounds it
    let known = match is_failed(&right.rows[failed][time]) {
        false => time_of(&right.rows[failed][time]),
        true if failed > 0 => time_of(&right.rows[failed - 1][time]),
        true => return 0,
    };
    let units = (case.left.types[time], right.types[time]);
    let known = fine_exact(units.1, units.0, known);
    let is_free = |row: &&Row| {
        let bound = fine_exact(units.0, units.1, time_of(&row[time]));
        match (bound, known) {
            (None, _) => true,
            (Some(_), None) => false,
            (Some(bound), Some(known)) => {
                bound < known || bound == known && case.nearest == Nearest::Before
            }
        }
    };
    left[..own].iter().take_while(is_free).count()
}

fn check(case: &mut AsofCase, rng: &mut StdRng) {
    let time = case.time() as u32;
    let most = [7, 300, BATCH_ROWS][rng.random_range(0..3)];
    let what = format!(
        "{:?} of {:?}, {} and {} rows, tolerance {:?}, batches of {most}",
        case.nearest,
        case.right.relation.types,
        case.left.rows.len(),
        case.right.relation.rows.len(),
        case.tolerance
    );
    println!("{what}");
    let tas = TestAllocatorState::new();
    let (actual, is_failed) = run(case, most, rng, &tas).unwrap();
    assert_eq!(tas.rss_mem_used(), 0, "{what}: memory left behind");
    let rows = rows_before_failure(case);
    assert_eq!(is_failed, rows < case.left.rows.len(), "{what}: failure");
    assert_eq!(actual.len(), rows, "{what}");
    // the oracle reads the times of all rows, and a match lies before a row that failed
    let end = case
        .right
        .relation
        .rows
        .iter()
        .position(|row| is_failed_row(row, 0..=time));
    case.right.relation.rows.truncate(end.unwrap_or(usize::MAX));
    for (actual, expected) in actual.iter().zip(&case.expected()) {
        assert_eq!(actual, expected, "{what}");
    }
}

#[test]
fn every_key_type_joins() {
    let rng = &mut rng();
    for ty in KEY_TYPES {
        for keys in [2, 200] {
            let size = Size { left: 700, right: 600, keys };
            check(&mut new_case(&[ty], SAME_UNIT, size, rng), rng);
        }
    }
    let (symbol, text, int) = (SqlType::SYMBOL, SqlType::VARCHAR, SqlType::INT);
    for keys in [&[symbol, symbol][..], &[text, int], &[int, SqlType::SHORT]] {
        let size = Size { left: 700, right: 900, keys: 5 };
        check(&mut new_case(keys, SAME_UNIT, size, rng), rng);
    }
}

#[test]
fn keys_of_two_precisions_join() {
    let rng = &mut rng();
    for keys in KEYS_OF_MICROS {
        for nanos in [0, 1] {
            let size = Size { left: 700, right: 900, keys: 2 };
            let mut case = new_case(keys, SAME_UNIT, size, rng);
            let sides = [&mut case.left, &mut case.right.relation];
            mix_key_precisions(sides, nanos, 6, rng);
            check(&mut case, rng);
        }
    }
}

#[test]
fn sides_of_any_size_and_precision_join() {
    let rng = &mut rng();
    let units = [(MICRO, MICRO), (MICRO, NANO), (NANO, MICRO), (NANO, NANO)];
    for (left, right) in [
        (0, 0),
        (5, 0),
        (0, 5),
        (1, 1),
        (900, 7),
        (7, 9_000),
        (3_000, 3_000),
    ] {
        for units in units {
            for keys in [&[][..], &[SqlType::SYMBOL]] {
                let size = Size { left, right, keys: 6 };
                check(&mut new_case(keys, units, size, rng), rng);
            }
        }
    }
}

#[test]
fn rows_of_one_time_join_with_the_last_one() {
    let rng = &mut rng();
    for keys in [&[][..], &[SqlType::INT]] {
        for right in [3, 60, 5_000] {
            let size = Size { left: 50, right, keys: 2 };
            let mut case = new_case(keys, SAME_UNIT, size, rng);
            for row in case.right.relation.rows.iter_mut() {
                row[keys.len()] = long(5 + rng.random_range(0..2));
            }
            for (at, row) in case.left.rows.iter_mut().enumerate() {
                row[keys.len()] = long(3 + at as i64 / 10);
            }
            sort_by_time(&mut case.right.relation.rows, keys.len());
            check(&mut case, rng);
        }
    }
}

#[test]
fn the_smallest_and_largest_times_join() {
    let rng = &mut rng();
    let edges = [i64::MIN + 1, i64::MIN + 2, -1, 0, 1, i64::MAX - 1, i64::MAX];
    for units in [(MICRO, MICRO), (MICRO, NANO), (NANO, MICRO)] {
        for tolerance in [None, Some(0), Some(1), Some(i64::MAX)] {
            for nearest in [Nearest::NotAfter, Nearest::Before] {
                let size = Size { left: 60, right: 30, keys: 2 };
                let mut case = new_case(&[SqlType::INT], units, size, rng);
                (case.tolerance, case.nearest) = (tolerance, nearest);
                for rows in [&mut case.right.relation.rows, &mut case.left.rows] {
                    for row in rows.iter_mut() {
                        row[1] = long(edges[rng.random_range(0..edges.len())]);
                    }
                }
                // a left row without a time has no match
                case.left.rows[7][1] = long(i64::MIN);
                sort_by_time(&mut case.right.relation.rows, 1);
                sort_by_time(&mut case.left.rows, 1);
                check(&mut case, rng);
            }
        }
    }
}

#[test]
fn keys_beyond_the_tolerance_take_no_memory() {
    let rng = &mut rng();
    let size = Size { left: 100_000, right: 100_000, keys: 1 };
    let mut case = new_case(&[SqlType::LONG], SAME_UNIT, size, rng);
    for (at, row) in case.right.relation.rows.iter_mut().enumerate() {
        (row[0], row[1]) = (long(at as i64), long(at as i64));
    }
    for (at, row) in case.left.rows.iter_mut().enumerate() {
        // many are as old as the TOLERANCE allows
        let age = if rng.random() {
            100
        } else {
            rng.random_range(0..150)
        };
        (row[0], row[1]) = (long(at as i64 - age), long(at as i64));
    }
    // room for some 10,000 rows, which the sweep keeps until it drops those that it passed
    for (tolerance, has_room) in [(Some(100), true), (None, false)] {
        case.tolerance = tolerance;
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(2 << 20);
        let result = run(&case, BATCH_ROWS, rng, &tas).map(|_| ());
        assert_eq!(result.is_ok(), has_room, "{result:?}");
    }
    // the loops of the oracle go over all pairs
    case.tolerance = Some(100);
    case.left.rows.truncate(3_000);
    case.right.relation.rows.truncate(3_000);
    check(&mut case, rng);
}

#[test]
fn later_batches_take_no_memory() {
    let rng = &mut rng();
    for tolerance in [None, Some(100)] {
        check_later_batches(&format!("tolerance {tolerance:?}"), |batches, tas| {
            let rows = batches * 100;
            let size = Size { left: rows, right: rows, keys: 40 };
            let mut case = new_case(&[SqlType::VARCHAR], SAME_UNIT, size, rng);
            case.tolerance = tolerance;
            case.right.output = vec![2, 3];
            for side in [&mut case.left.rows, &mut case.right.relation.rows] {
                for (at, row) in side.iter_mut().enumerate() {
                    row[1] = long(at as i64);
                }
            }
            let (joined, is_failed) = run(&case, 100, rng, tas).unwrap();
            assert!(!is_failed && joined.len() == rows);
        });
    }
}

#[test]
fn a_cell_that_fails_ends_only_a_join_that_reads_it() {
    let rng = &mut rng();
    for keys in [
        &[][..],
        &[SqlType::INT],
        &[SqlType::VARCHAR, SqlType::SYMBOL],
    ] {
        for _ in 0..20 {
            let size = Size { left: 300, right: 300, keys: 5 };
            // the errors of other columns go to the rows that take them
            let mut case = new_case(keys, SAME_UNIT, size, rng);
            let columns = case.right.relation.types.len();
            for _ in 0..30 {
                let row = rng.random_range(0..size.right);
                let column = rng.random_range(keys.len() + 1..columns - 1);
                case.right.relation.rows[row][column] = failed(row as i32);
            }
            check(&mut case, rng);
            let column = rng.random_range(0..keys.len() + 3);
            if rng.random() {
                let row = rng.random_range(0..size.left);
                case.left.rows[row][column] = failed(row as i32);
            } else {
                let row = rng.random_range(0..size.right);
                case.right.relation.rows[row][column.min(keys.len())] = failed(row as i32);
            }
            check(&mut case, rng);
        }
    }
}

#[test]
fn a_right_row_without_a_time_is_reported() {
    let rng = &mut rng();
    let size = Size { left: 1, right: 30, keys: 5 };
    let mut case = new_case(&[], SAME_UNIT, size, rng);
    case.right.relation.rows[0][0] = long(i64::MIN);
    let right = &case.right.relation;
    let parts = AsofParts {
        nearest: Nearest::NotAfter,
        time: (0, MICRO),
        before: Reach::Constant(0),
        tolerance: None,
        check: None,
    };
    let stream = StreamParts {
        keys: &[],
        left_keys: &[],
        right_keys: &[],
        output: &[(0, MICRO)],
        right_time: (0, MICRO),
    };
    let tas = TestAllocatorState::new();
    let mut join = StreamedAsof::new(parts, stream, &tas.allocator()).unwrap();
    assert!(!join.has_null_time());
    let batch = right.batch(&right.rows, rng);
    // SAFETY: the batch is there for the call.
    unsafe { join.push(&batch.descs, 30, &vec![0; batch.descs.len()]) }.unwrap();
    assert!(join.has_null_time());
}

#[test]
fn a_breach_of_the_memory_limit_leaves_nothing_behind() {
    let seed = crate::kernel::test_seed();
    let size = Size { left: 300, right: 1_200, keys: 6 };
    let keys = [SqlType::SYMBOL, SqlType::VARCHAR];
    let case = new_case(&keys, SAME_UNIT, size, &mut StdRng::seed_from_u64(seed));
    breach_everywhere(|tas| {
        // every run does the same
        run(&case, 200, &mut StdRng::seed_from_u64(seed + 1), tas).map(|_| ())
    });
}

#[test]
fn mixed_precision_extremes_and_right_pre_1677_do_not_corrupt() {
    use crate::kernel::time::dense;
    let rng = &mut StdRng::seed_from_u64(7);
    let pre_1677_us: i64 = -10_000_000_000_000_000;
    let year_2603_us: i64 = 19_975_555_200_000_000;

    // 1) Left MICRO x Right NANO with i64::MAX and year 2603.
    for nearest in [Nearest::NotAfter, Nearest::Before] {
        for tolerance in [None, Some(0), Some(1_000_000_000), Some(i64::MAX)] {
            let left_times = [i64::MIN, pre_1677_us, 0, year_2603_us, i64::MAX];
            let right_times = [i64::MIN + 1, 0, i64::MAX];
            let mut case = new_case(
                &[],
                (MICRO, NANO),
                Size {
                    left: left_times.len(),
                    right: right_times.len(),
                    keys: 1,
                },
                rng,
            );
            (case.nearest, case.tolerance, case.has_check) = (nearest, tolerance, false);
            for (row, &ts) in case.left.rows.iter_mut().zip(&left_times) {
                row[0] = long(ts);
            }
            for (row, &ts) in case.right.relation.rows.iter_mut().zip(&right_times) {
                row[0] = long(ts);
            }
            check(&mut case, rng);
        }
    }

    // 2) Left NANO x Right MICRO with pre-1677 right timestamp: must NOT become NULL_TIME.
    let tas = TestAllocatorState::new();
    let parts = AsofParts {
        nearest: Nearest::NotAfter,
        time: (0, NANO),
        before: Reach::Constant(0),
        tolerance: None,
        check: None,
    };
    let stream = StreamParts {
        keys: &[],
        left_keys: &[],
        right_keys: &[],
        output: &[(0, MICRO)],
        right_time: (0, MICRO),
    };
    let mut join = StreamedAsof::new(parts, stream, &tas.allocator()).unwrap();
    let right_ts = [pre_1677_us, 10];
    let right_desc = [dense(MICRO, &right_ts)];
    // SAFETY: right_desc points to live right_ts.
    unsafe { join.push(&right_desc, right_ts.len(), &[0]) }.unwrap();
    assert!(
        !join.has_null_time(),
        "pre-1677 MICRO right timestamp must not be flagged as NULL_TIME"
    );
    let left_ts = [i64::MIN + 1, 10_000];
    let left_desc = [dense(NANO, &left_ts)];
    let mut outputs = Outputs::new(&tas.allocator());
    // SAFETY: left_desc points to live left_ts.
    unsafe { join.begin(&left_desc, left_ts.len()) }.unwrap();
    join.finish();
    // SAFETY: join has right and left data.
    assert_eq!(
        unsafe { join.next(outputs.batch()) }.unwrap(),
        Progress::HasOutput
    );
    let rows = outputs.take();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][1], long(pre_1677_us));
    assert_eq!(rows[1][1], long(10));
    drop((outputs, join));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn rejects_nonzero_before_or_negative_tolerance_and_tracks_sticky_null_time() {
    use crate::kernel::time::dense;
    use crate::kernel::time::reach::Unit;

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let stream = || StreamParts {
        keys: &[],
        left_keys: &[],
        right_keys: &[],
        output: &[(0, MICRO)],
        right_time: (0, MICRO),
    };

    // Non-zero before reaches must be rejected.
    for before in [
        Reach::Constant(1),
        Reach::Constant(-1),
        Reach::Constant(i64::MIN),
        Reach::Column(0, Unit { length: 1, per: 1 }),
    ] {
        let parts = AsofParts {
            nearest: Nearest::NotAfter,
            time: (0, MICRO),
            before,
            tolerance: None,
            check: None,
        };
        assert!(StreamedAsof::new(parts, stream(), allocator).is_err());
    }

    // Negative tolerance must be rejected.
    for tolerance in [Some(-1), Some(i64::MIN)] {
        let parts = AsofParts {
            nearest: Nearest::NotAfter,
            time: (0, MICRO),
            before: Reach::Constant(0),
            tolerance,
            check: None,
        };
        assert!(StreamedAsof::new(parts, stream(), allocator).is_err());
    }

    // Sticky has_null_time: non-first NULL in batch 2 persists after forgetting rows.
    let parts = AsofParts {
        nearest: Nearest::NotAfter,
        time: (0, MICRO),
        before: Reach::Constant(0),
        tolerance: None,
        check: None,
    };
    let mut join = StreamedAsof::new(parts, stream(), allocator).unwrap();
    let r1 = [10i64, 20];
    let r2 = [30i64, i64::MIN, 40];
    let l1 = [50i64];
    // SAFETY: slices are live across calls.
    unsafe {
        join.push(&[dense(MICRO, &r1)], r1.len(), &[0]).unwrap();
        assert!(!join.has_null_time());
        join.push(&[dense(MICRO, &r2)], r2.len(), &[0]).unwrap();
        assert!(join.has_null_time());
        // Advance past and forget right rows: has_null_time must stay sticky true.
        let mut outputs = Outputs::new(allocator);
        join.begin(&[dense(MICRO, &l1)], l1.len()).unwrap();
        join.finish();
        assert_eq!(join.next(outputs.batch()).unwrap(), Progress::HasOutput);
        let _ = outputs.take();
        assert!(join.has_null_time());
    }
    drop(join);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn skips_redundant_key_lookups_and_revalidates_after_compaction() {
    use crate::kernel::time::dense;

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // 1) Right catch-up batches before any left row is ready must not invoke `numbering.find`.
    let keys = [KeyPart { ty: SqlType::INT, is_null_equal: true }];
    let parts = AsofParts {
        nearest: Nearest::NotAfter,
        time: (1, MICRO),
        before: Reach::Constant(0),
        tolerance: None,
        check: None,
    };
    let stream = StreamParts {
        keys: &keys,
        left_keys: &[0],
        right_keys: &[0],
        output: &[(2, SqlType::LONG)],
        right_time: (1, MICRO),
    };
    let mut join = StreamedAsof::new(parts, stream, allocator).unwrap();
    let mut outputs = Outputs::new(allocator);

    let l_keys = [10i32, 20, 30];
    let l_times = [100i64, 200, 300];
    let l_descs = [dense(SqlType::INT, &l_keys), dense(MICRO, &l_times)];
    // SAFETY: slices outlive the join calls.
    unsafe { join.begin(&l_descs, l_keys.len()) }.unwrap();

    // Push 3 right batches all before time 100 (ready == 0 on every next).
    for step in 0..3i64 {
        let rk = [10i32];
        let rt = [10 + step * 10];
        let rv = [1000 + step];
        let rd = [
            dense(SqlType::INT, &rk),
            dense(MICRO, &rt),
            dense(SqlType::LONG, &rv),
        ];
        // SAFETY: slices live for the push call.
        unsafe { join.push(&rd, 1, &[0, 0, 0]) }.unwrap();
        assert_eq!(
            unsafe { join.next(outputs.batch()) }.unwrap(),
            Progress::NeedsInput
        );
    }
    assert_eq!(
        join.find_calls(),
        0,
        "ready == 0 catch-up batches must not call numbering.find"
    );

    // Push a right batch past t=100 (row 0 ready, rows 1-2 still waiting); key 20 not seen yet.
    let rk = [10i32, 10];
    let rt = [100i64, 150];
    let rv = [1100i64, 1150];
    let rd = [
        dense(SqlType::INT, &rk),
        dense(MICRO, &rt),
        dense(SqlType::LONG, &rv),
    ];
    // SAFETY: slices live for push and next.
    unsafe {
        join.push(&rd, 2, &[0, 0, 0]).unwrap();
        assert_eq!(join.next(outputs.batch()).unwrap(), Progress::NeedsInput);
    }
    assert_eq!(
        join.find_calls(),
        1,
        "first ready batch must invoke numbering.find once"
    );

    // Push a right batch with key 20 (newly seen) and time past t=200 (row 1 ready with NO_NUMBER).
    let rk = [20i32, 10];
    let rt = [180i64, 250];
    let rv = [2180i64, 1250];
    let rd = [
        dense(SqlType::INT, &rk),
        dense(MICRO, &rt),
        dense(SqlType::LONG, &rv),
    ];
    // SAFETY: slices live for push and next.
    unsafe {
        join.push(&rd, 2, &[0, 0, 0]).unwrap();
        assert_eq!(join.next(outputs.batch()).unwrap(), Progress::NeedsInput);
    }
    assert_eq!(
        join.find_calls(),
        2,
        "newly seen key for a NO_NUMBER left row must re-run numbering.find"
    );

    // Push a right batch with NO new keys (only key 10 again) past t=300: row 2 has NO_NUMBER
    // but numbering.len() == seen_keys, so no redundant find!
    let rk = [10i32];
    let rt = [350i64];
    let rv = [1350i64];
    let rd = [
        dense(SqlType::INT, &rk),
        dense(MICRO, &rt),
        dense(SqlType::LONG, &rv),
    ];
    // SAFETY: slices live for push and next.
    unsafe {
        join.push(&rd, 1, &[0, 0, 0]).unwrap();
        assert_eq!(join.next(outputs.batch()).unwrap(), Progress::HasOutput);
    }
    assert_eq!(
        join.find_calls(),
        2,
        "no new keys in numbering must skip redundant numbering.find"
    );
    let rows = outputs.take();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0][2], long(1100));
    assert_eq!(rows[1][2], long(2180));
    assert_eq!(rows[2][2], null_of(SqlType::LONG));
    drop((outputs, join));

    // 2) TOLERANCE key compaction (`forget_keys` returning true) invalidates `are_numbers_valid`
    //    and re-runs `find` so remaining left rows match their renumbered keys accurately.
    let tol_parts = AsofParts {
        nearest: Nearest::NotAfter,
        time: (1, MICRO),
        before: Reach::Constant(0),
        tolerance: Some(10),
        check: None,
    };
    let tol_stream = StreamParts {
        keys: &keys,
        left_keys: &[0],
        right_keys: &[0],
        output: &[(2, SqlType::LONG)],
        right_time: (1, MICRO),
    };
    let mut tol_join = StreamedAsof::new(tol_parts, tol_stream, allocator).unwrap();
    let mut outputs = Outputs::new(allocator);
    // Left batch: row 0 at t=100 (key 999), row 1 at t=200 (key 999).
    let lk = [999i32, 999];
    let lt = [100i64, 200];
    let ld = [dense(SqlType::INT, &lk), dense(MICRO, &lt)];
    // SAFETY: slices live across join calls.
    unsafe { tol_join.begin(&ld, 2) }.unwrap();
    // Push 20 expired keys (1..=20 at t=1..=20) plus key 999 at t=95 and t=150 so key table compacts
    // when advancing to t=200 (tolerance = 10 -> cutoff = 190 drops all 21 earlier keys).
    let rk1: Vec<i32> = (1..=20).chain([999, 999]).collect();
    let rt1: Vec<i64> = (1..=20).chain([95, 150]).collect();
    let rv1: Vec<i64> = (1..=20).chain([9500, 15000]).collect();
    let rd1 = [
        dense(SqlType::INT, &rk1),
        dense(MICRO, &rt1),
        dense(SqlType::LONG, &rv1),
    ];
    // SAFETY: slices live for push and next.
    unsafe {
        tol_join.push(&rd1, rk1.len(), &[0, 0, 0]).unwrap();
        // Row 0 (t=100) becomes ready (t=150 > 100), row 1 (t=200) waits and triggers forget_keys!
        assert_eq!(
            tol_join.next(outputs.batch()).unwrap(),
            Progress::NeedsInput
        );
    }
    let calls_before_compaction = tol_join.find_calls();
    assert_eq!(calls_before_compaction, 1);

    // Push key 999 at t=195 (within tolerance of t=200) and finish.
    let rk2 = [999i32];
    let rt2 = [195i64];
    let rv2 = [19500i64];
    let rd2 = [
        dense(SqlType::INT, &rk2),
        dense(MICRO, &rt2),
        dense(SqlType::LONG, &rv2),
    ];
    // SAFETY: slices live across push and next.
    unsafe {
        tol_join.push(&rd2, 1, &[0, 0, 0]).unwrap();
        tol_join.finish();
        assert_eq!(tol_join.next(outputs.batch()).unwrap(), Progress::HasOutput);
    }
    assert!(
        tol_join.find_calls() > calls_before_compaction,
        "key compaction must invalidate cached key numbers and re-run find"
    );
    let rows = outputs.take();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][2], long(9500));
    assert_eq!(rows[1][2], long(19500));
    drop((outputs, tol_join));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn streamed_asof_find_calls_edge_cases_nulls_lt_composite_text_cut_and_errors() {
    use crate::kernel::expr::errors::CellError;
    use crate::kernel::time::dense;

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // 1) NULL keys: `is_null_equal = false` (must not match, must not spuriously re-find)
    //    vs `is_null_equal = true` (must match once right NULL arrives, skip redundant find after).
    for is_null_equal in [false, true] {
        let keys = [KeyPart { ty: SqlType::INT, is_null_equal }];
        let parts = AsofParts {
            nearest: Nearest::NotAfter,
            time: (1, MICRO),
            before: Reach::Constant(0),
            tolerance: None,
            check: None,
        };
        let stream = StreamParts {
            keys: &keys,
            left_keys: &[0],
            right_keys: &[0],
            output: &[(2, SqlType::LONG)],
            right_time: (1, MICRO),
        };
        let mut join = StreamedAsof::new(parts, stream, allocator).unwrap();
        let mut outputs = Outputs::new(allocator);
        let lk = [i32::MIN, i32::MIN, 7];
        let lt = [100i64, 200, 300];
        let ld = [dense(SqlType::INT, &lk), dense(MICRO, &lt)];
        unsafe { join.begin(&ld, lk.len()) }.unwrap();

        // Batch 1: key 7 at t=110 (past row 0 t=100; row 0 is NULL key -> NO_NUMBER)
        let (rk1, rt1, rv1) = ([7i32], [110i64], [700i64]);
        let rd1 = [
            dense(SqlType::INT, &rk1),
            dense(MICRO, &rt1),
            dense(SqlType::LONG, &rv1),
        ];
        unsafe {
            join.push(&rd1, 1, &[0, 0, 0]).unwrap();
            assert_eq!(join.next(outputs.batch()).unwrap(), Progress::NeedsInput);
        }
        assert_eq!(join.find_calls(), 1);

        // Batch 2: NULL key at t=150, then key 7 at t=210 (row 1 ready at t=200)
        let (rk2, rt2, rv2) = ([i32::MIN, 7], [150i64, 210], [999i64, 710]);
        let rd2 = [
            dense(SqlType::INT, &rk2),
            dense(MICRO, &rt2),
            dense(SqlType::LONG, &rv2),
        ];
        unsafe {
            join.push(&rd2, 2, &[0, 0, 0]).unwrap();
            assert_eq!(join.next(outputs.batch()).unwrap(), Progress::NeedsInput);
        }
        // When `is_null_equal = false`, NULL is not interned in `numbering`, so `seen_keys` did
        // not grow and `find` is NOT re-run; when `is_null_equal = true`, NULL was added so `find`
        // runs once more.
        let calls_after_b2 = join.find_calls();
        assert_eq!(calls_after_b2, if is_null_equal { 2 } else { 1 });

        // Batch 3: key 7 again at t=350 (no new keys in numbering -> no extra `find`).
        let (rk3, rt3, rv3) = ([7i32], [350i64], [750i64]);
        let rd3 = [
            dense(SqlType::INT, &rk3),
            dense(MICRO, &rt3),
            dense(SqlType::LONG, &rv3),
        ];
        unsafe {
            join.push(&rd3, 1, &[0, 0, 0]).unwrap();
            assert_eq!(join.next(outputs.batch()).unwrap(), Progress::HasOutput);
        }
        assert_eq!(join.find_calls(), calls_after_b2);
        let rows = outputs.take();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0][2], null_of(SqlType::LONG));
        assert_eq!(
            rows[1][2],
            if is_null_equal {
                long(999)
            } else {
                null_of(SqlType::LONG)
            }
        );
        assert_eq!(rows[2][2], long(710));
        drop((outputs, join));
    }

    // 2) `Nearest::Before` (LT), multi-column composite key `(INT, LONG)`, plus `cut()` mid-batch.
    {
        let keys = [
            KeyPart { ty: SqlType::INT, is_null_equal: false },
            KeyPart { ty: SqlType::LONG, is_null_equal: false },
        ];
        let parts = AsofParts {
            nearest: Nearest::Before,
            time: (2, MICRO),
            before: Reach::Constant(0),
            tolerance: None,
            check: None,
        };
        let stream = StreamParts {
            keys: &keys,
            left_keys: &[0, 1],
            right_keys: &[0, 1],
            output: &[(3, SqlType::LONG)],
            right_time: (2, MICRO),
        };
        let mut join = StreamedAsof::new(parts, stream, allocator).unwrap();
        let mut outputs = Outputs::new(allocator);
        let (lk0, lk1, lt) = ([1i32, 1, 2], [10i64, 10, 20], [100i64, 200, 300]);
        let ld = [
            dense(SqlType::INT, &lk0),
            dense(SqlType::LONG, &lk1),
            dense(MICRO, &lt),
        ];
        unsafe { join.begin(&ld, 3) }.unwrap();
        // Right rows at t=100 (equal to left[0] -> strict LT must NOT match it!) and t=150 (past
        // left[0], before left[1]).
        let (rk0, rk1, rt, rv) = (
            [1i32, 1, 1],
            [10i64, 10, 10],
            [50i64, 100, 150],
            [500i64, 1000, 1500],
        );
        let rd = [
            dense(SqlType::INT, &rk0),
            dense(SqlType::LONG, &rk1),
            dense(MICRO, &rt),
            dense(SqlType::LONG, &rv),
        ];
        unsafe {
            join.push(&rd, 3, &[0, 0, 0, 0]).unwrap();
            assert_eq!(join.next(outputs.batch()).unwrap(), Progress::NeedsInput);
        }
        assert_eq!(join.matched(), 1);
        assert_eq!(join.find_calls(), 1);
        // Cut after row 0 is matched.
        unsafe { join.cut(outputs.batch()) }.unwrap();
        let first_rows = outputs.take();
        assert_eq!(first_rows.len(), 1);
        assert_eq!(first_rows[0][3], long(500));
        outputs.end();

        // Start a new batch with remaining rows [1, 2]; push key (2, 20) at t=250 then finish.
        let (lk0_b, lk1_b, lt_b) = ([1i32, 2], [10i64, 20], [200i64, 300]);
        let ld_b = [
            dense(SqlType::INT, &lk0_b),
            dense(SqlType::LONG, &lk1_b),
            dense(MICRO, &lt_b),
        ];
        let (rk0_2, rk1_2, rt_2, rv_2) = ([2i32], [20i64], [250i64], [2500i64]);
        let rd_2 = [
            dense(SqlType::INT, &rk0_2),
            dense(SqlType::LONG, &rk1_2),
            dense(MICRO, &rt_2),
            dense(SqlType::LONG, &rv_2),
        ];
        unsafe {
            join.begin(&ld_b, 2).unwrap();
            join.push(&rd_2, 1, &[0, 0, 0, 0]).unwrap();
            join.finish();
            assert_eq!(join.next(outputs.batch()).unwrap(), Progress::HasOutput);
        }
        assert_eq!(join.find_calls(), 2);
        let rest_rows = outputs.take();
        assert_eq!(rest_rows.len(), 2);
        assert_eq!(rest_rows[0][3], long(1500));
        assert_eq!(rest_rows[1][3], long(2500));
        drop((outputs, join));
    }

    // 3) `SYMBOL` + `VARCHAR` (`SideSymbols::Interned` + variable-width key) verifying `find_calls`.
    {
        let rng = &mut StdRng::seed_from_u64(0x57ea_1111);
        let right_types = vec![SqlType::SYMBOL, SqlType::VARCHAR, MICRO, SqlType::LONG];
        let left_types = vec![SqlType::SYMBOL, SqlType::VARCHAR, MICRO];
        let right_rows = vec![
            vec![
                value(SqlType::SYMBOL, 1, false),
                value(SqlType::VARCHAR, 1, false),
                long(100),
                long(1000),
            ],
            vec![
                value(SqlType::SYMBOL, 2, false),
                value(SqlType::VARCHAR, 2, false),
                long(200),
                long(2000),
            ],
            vec![
                value(SqlType::SYMBOL, 1, false),
                value(SqlType::VARCHAR, 1, false),
                long(300),
                long(3000),
            ],
        ];
        let left_rows = vec![
            vec![
                value(SqlType::SYMBOL, 1, false),
                value(SqlType::VARCHAR, 1, false),
                long(150),
            ],
            vec![
                value(SqlType::SYMBOL, 2, false),
                value(SqlType::VARCHAR, 2, false),
                long(250),
            ],
            vec![
                value(SqlType::SYMBOL, 1, false),
                value(SqlType::VARCHAR, 1, false),
                long(350),
            ],
        ];
        let right_rel = Relation::new(right_types, right_rows, 1, rng);
        let left_rel = Relation::new(left_types, left_rows, 2, rng);
        let keys = [
            KeyPart { ty: SqlType::SYMBOL, is_null_equal: false },
            KeyPart { ty: SqlType::VARCHAR, is_null_equal: false },
        ];
        let parts = AsofParts {
            nearest: Nearest::NotAfter,
            time: (2, MICRO),
            before: Reach::Constant(0),
            tolerance: None,
            check: None,
        };
        let stream = StreamParts {
            keys: &keys,
            left_keys: &[0, 1],
            right_keys: &[0, 1],
            output: &[(3, SqlType::LONG)],
            right_time: (2, MICRO),
        };
        let mut join = StreamedAsof::new(parts, stream, allocator).unwrap();
        let mut outputs = Outputs::new(allocator);
        let lbatch = left_rel.batch(&left_rel.rows, rng);
        unsafe { join.begin(&lbatch.descs, left_rel.rows.len()) }.unwrap();
        // Push row 0 (t=100), then row 1 (t=200 -> row 0 ready), then row 2 (t=300 -> row 1 ready).
        for step in 0..3 {
            let rbatch = right_rel.batch(&right_rel.rows[step..step + 1], rng);
            unsafe { join.push(&rbatch.descs, 1, &[0, 0, 0, 0]) }.unwrap();
            rbatch.end();
            if step == 2 {
                join.finish();
                assert_eq!(
                    unsafe { join.next(outputs.batch()) }.unwrap(),
                    Progress::HasOutput
                );
            } else {
                assert_eq!(
                    unsafe { join.next(outputs.batch()) }.unwrap(),
                    Progress::NeedsInput
                );
            }
        }
        // Only 1 find at step 1 (both key 1 and key 2 seen before step 1's next!), 0 redundant
        // finds at step 0 (ready == 0) and step 2 (no new keys).
        assert_eq!(join.find_calls(), 1);
        let rows = outputs.take();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0][3], long(1000));
        assert_eq!(rows[1][3], long(2000));
        assert_eq!(rows[2][3], long(3000));
        outputs.end();
        lbatch.end();
        drop((outputs, join));
    }

    // 4) `CellError` in left key column and in right key column both surface cleanly with 0 leaks.
    for right_fails in [false, true] {
        let keys = [KeyPart { ty: SqlType::INT, is_null_equal: false }];
        let parts = AsofParts {
            nearest: Nearest::NotAfter,
            time: (1, MICRO),
            before: Reach::Constant(0),
            tolerance: None,
            check: None,
        };
        let stream = StreamParts {
            keys: &keys,
            left_keys: &[0],
            right_keys: &[0],
            output: &[(2, SqlType::LONG)],
            right_time: (1, MICRO),
        };
        let mut join = StreamedAsof::new(parts, stream, allocator).unwrap();
        let mut outputs = Outputs::new(allocator);
        let err = CellError { row: 1, position: 7, ..CellError::default() };
        let (lk, lt) = ([1i32, 2], [100i64, 200]);
        let mut lkey_desc = dense(SqlType::INT, &lk);
        if !right_fails {
            lkey_desc.errors = &raw const err as u64;
            lkey_desc.error_count = 1;
        }
        let ld = [lkey_desc, dense(MICRO, &lt)];
        let (rk, rt, rv) = ([1i32, 2], [90i64, 150], [900i64, 1500]);
        let mut rkey_desc = dense(SqlType::INT, &rk);
        if right_fails {
            rkey_desc.errors = &raw const err as u64;
            rkey_desc.error_count = 1;
        }
        let rd = [rkey_desc, dense(MICRO, &rt), dense(SqlType::LONG, &rv)];
        unsafe {
            join.begin(&ld, 2).unwrap();
            join.push(&rd, 2, &[0, 0, 0]).unwrap();
            join.finish();
            assert_eq!(join.next(outputs.batch()).unwrap(), Progress::HasOutput);
        }
        let failure = outputs.batch().failure().expect("expected key CellError");
        assert_eq!(failure.position, 7);
        let rows = outputs.take();
        // Row 0 (t=100, key=1) succeeds before the error at row 1 (t=200 / right t=150).
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][2], long(900));
        drop((outputs, join));
    }

    assert_eq!(tas.rss_mem_used(), 0);
}
