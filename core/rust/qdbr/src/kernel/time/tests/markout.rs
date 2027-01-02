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

//! MARKOUT JOIN against all pairs of a left row and an offset, sorted.

use super::*;
use crate::kernel::progress::Progress;
use crate::kernel::time::clocks::NULL_TIME;
use crate::kernel::time::markout::{Markout, MarkoutDriver, MarkoutParts};
use crate::kernel::BATCH_ROWS;

/// The columns of the left side are a VARCHAR, the time and the number of the row, those of
/// the right one a SYMBOL, the offset and a VARCHAR.
struct MarkoutCase {
    left: Relation,
    right: Relation,
}

const LEFT: [SqlType; 3] = [SqlType::VARCHAR, MICRO, SqlType::LONG];
const RIGHT: [SqlType; 3] = [SqlType::SYMBOL, SqlType::LONG, SqlType::VARCHAR];
/// The columns that the join returns.
const LEFT_OUTPUT: [(u32, SqlType); 2] = [(2, SqlType::LONG), (0, SqlType::VARCHAR)];
const RIGHT_OUTPUT: [(u32, SqlType); 2] = [(2, SqlType::VARCHAR), (0, SqlType::SYMBOL)];

impl MarkoutCase {
    fn new(rows: usize, offsets: &[i64], rng: &mut StdRng) -> Self {
        let gap = [0, 1, 40][rng.random_range(0..3)];
        let mut left = vec![];
        for (at, time) in times(rows, gap, Shape::Ascending, rng)
            .into_iter()
            .enumerate()
        {
            let text = value(SqlType::VARCHAR, rng.random_range(0..40), false);
            left.push(vec![text, long(time), long(at as i64)]);
        }
        let mut right = vec![];
        for &offset in offsets {
            let symbol = value(SqlType::SYMBOL, rng.random_range(0..9), false);
            let text = value(SqlType::VARCHAR, rng.random_range(0..40), false);
            right.push(vec![symbol, long(offset), text]);
        }
        Self {
            left: Relation::new(LEFT.to_vec(), left, 1, rng),
            right: Relation::new(RIGHT.to_vec(), right, 2, rng),
        }
    }

    /// The pairs of the first `rows` left rows.
    fn expected(&self, rows: usize) -> Vec<Row> {
        let mut pairs = vec![];
        for (at, left) in self.left.rows[..rows].iter().enumerate() {
            let left_time = time_of(&left[1]);
            for (offset, right) in self.right.rows.iter().enumerate() {
                let right_offset = time_of(&right[1]);
                let time = if left_time == NULL_TIME || right_offset == NULL_TIME {
                    NULL_TIME
                } else {
                    left_time.saturating_add(right_offset).max(NULL_TIME + 1)
                };
                let own = LEFT_OUTPUT.map(|(column, _)| left[column as usize].clone());
                let other = RIGHT_OUTPUT.map(|(column, _)| right[column as usize].clone());
                pairs.push(((time, at, offset), [own, other].concat()));
            }
        }
        pairs.sort_by_key(|(order, _)| *order);
        pairs.into_iter().map(|(_, row)| row).collect()
    }

    /// The rows of the join, whether it failed behind them, and the most rows of a task.
    fn run(
        &self,
        way: Way,
        rng: &mut StdRng,
        tas: &TestAllocatorState,
    ) -> KernelResult<(Vec<Row>, bool, usize)> {
        let allocator = &tas.allocator();
        let parts = MarkoutParts {
            left: &LEFT_OUTPUT,
            right: &RIGHT_OUTPUT,
            time: (1, LEFT[1]),
            offset: (1, RIGHT[1]),
        };
        let mut join = Markout::new(parts, allocator)?;
        for range in cut(self.right.rows.len(), 300, rng) {
            let batch = self.right.batch(&self.right.rows[range.clone()], rng);
            // SAFETY: the batch is there for the call, here and below.
            unsafe { join.push_offsets(&batch.descs, range.len(), &[0; 3]) }?;
            batch.end();
        }
        if join.failure().is_none() {
            assert_eq!(join.offsets(), self.right.rows.len());
        } else {
            assert!(join.offsets() < self.right.rows.len());
        }
        let mut drivers = vec![];
        for _ in 0..way.drivers {
            drivers.push((MarkoutDriver::new(allocator), Outputs::new(allocator)));
        }
        let (mut rows, mut most_rows) = (vec![], 0);
        let mut batches = cut(self.left.rows.len(), BATCH_ROWS, rng).into_iter();
        let mut is_ended = false;
        let wanted = [1, 1_000, usize::MAX][rng.random_range(0..3)];
        loop {
            let first = rows.len();
            let tasks = join.begin_stage(wanted)?;
            let returned: Vec<_> = (0..tasks).map(|_| Mutex::new(vec![])).collect();
            let inputs = drivers.iter_mut().collect();
            for_each_driver(inputs, way.has_threads, |number, (driver, outputs)| {
                for task in (number..tasks).step_by(way.drivers) {
                    driver.begin(&join, task)?;
                    // SAFETY: the dictionaries last, and the join has the texts.
                    while unsafe { driver.next(&join, outputs.batch()) }? == Progress::HasOutput {
                        returned[task].lock().unwrap().extend(outputs.take());
                    }
                }
                Ok(())
            })?;
            for own in returned {
                let own = own.into_inner().unwrap();
                most_rows = most_rows.max(own.len());
                rows.extend(own);
            }
            if tasks > 0 {
                assert!(is_ended || rows.len() - first >= wanted);
                continue;
            }
            if is_ended {
                return Ok((rows, join.failure().is_some(), most_rows));
            }
            let Some(range) = batches.next() else {
                join.finish();
                is_ended = true;
                continue;
            };
            let batch = self.left.batch(&self.left.rows[range.clone()], rng);
            is_ended = !unsafe { join.push(&batch.descs, range.len(), &[0; 3]) }?;
            batch.end();
        }
    }

    /// Checks the join, of which the first `rows` left rows do not fail.
    fn check(&self, rows: usize, rng: &mut StdRng) {
        let way = Way::any(rng);
        let (all, offsets) = (self.left.rows.len(), self.right.rows.len());
        let what = format!("{rows} of {all} rows, {offsets} offsets, {way:?}");
        println!("{what}");
        let tas = TestAllocatorState::new();
        let (actual, is_failed, _) = self.run(way, rng, &tas).unwrap();
        assert_eq!(tas.rss_mem_used(), 0, "{what}: memory left behind");
        let expected = self.expected(rows);
        assert_eq!(actual.len(), expected.len(), "{what}");
        for (at, (actual, expected)) in actual.iter().zip(&expected).enumerate() {
            assert_eq!(actual, expected, "{what}: row {at}");
        }
        assert_eq!(is_failed, rows < all, "{what}");
    }
}

#[test]
fn pairs_come_in_the_order_of_their_times() {
    let rng = &mut rng();
    for rows in [0, 1, 50, 5_000] {
        for (offsets, range) in [(0, 1), (1, 1), (1, 500), (3, 20), (40, 1), (40, 3_000)] {
            let offsets: Vec<i64> = (0..offsets)
                .map(|_| rng.random_range(-range..=range))
                .collect();
            MarkoutCase::new(rows, &offsets, rng).check(rows, rng);
        }
    }
    // more offsets than the pairs of a task
    let offsets: Vec<i64> = (0..700).map(|_| rng.random_range(-90..90)).collect();
    MarkoutCase::new(60, &offsets, rng).check(60, rng);
}

#[test]
fn tasks_have_about_the_same_size() {
    let rng = &mut rng();
    // the pairs of each offset come behind all of those of the one before
    let offsets: Vec<i64> = (0..40).map(|at| at * 1_000_000).collect();
    let case = MarkoutCase::new(500, &offsets, rng);
    let tas = TestAllocatorState::new();
    let way = Way { drivers: 2, has_threads: false, expected_rows: 0 };
    let (rows, _, most_rows) = case.run(way, rng, &tas).unwrap();
    assert_eq!(rows, case.expected(500));
    // a task has 16 pairs per offset
    assert!(
        most_rows < 2 * 16 * 40,
        "a task has {most_rows} of {} rows",
        rows.len()
    );
}

#[test]
fn a_time_past_the_range_stays_at_its_end() {
    let rng = &mut rng();
    let offsets = [i64::MIN, i64::MIN + 1, -7, 0, 7, i64::MAX - 1, i64::MAX];
    let mut case = MarkoutCase::new(900, &offsets, rng);
    for (at, row) in case.left.rows.iter_mut().enumerate() {
        row[1] = long(match at / 300 {
            0 => i64::MIN + 5 + at as i64,
            1 => at as i64 - 450,
            _ => i64::MAX - 900 + at as i64,
        });
    }
    case.check(900, rng);
}

#[test]
fn a_cell_that_fails_ends_only_a_join_that_reads_it() {
    let rng = &mut rng();
    for _ in 0..10 {
        let mut case = MarkoutCase::new(700, &[5, -5, 100], rng);
        for _ in 0..20 {
            let row = rng.random_range(0..700);
            case.left.rows[row][2 * rng.random_range(0..2)] = failed(row as i32);
        }
        case.right.rows[1][2] = failed(1);
        case.check(700, rng);
        let row = rng.random_range(0..700);
        case.left.rows[row][1] = failed(row as i32);
        case.check(row, rng);
        case.right.rows[2][1] = failed(2);
        case.check(0, rng);
    }
}

#[test]
fn a_breach_of_the_memory_limit_leaves_nothing_behind() {
    let seed = crate::kernel::test_seed();
    let case = MarkoutCase::new(900, &[5, -5, 100], &mut StdRng::seed_from_u64(seed));
    breach_everywhere(|tas| {
        let way = Way { drivers: 2, has_threads: false, expected_rows: 0 };
        // every run does the same
        case.run(way, &mut StdRng::seed_from_u64(seed + 1), tas)
            .map(|_| ())
    });
}

#[test]
fn null_offsets_null_left_times_and_failed_offset_batch() {
    let rng = &mut StdRng::seed_from_u64(19);
    // 1) NULL offsets and NULL left timestamps must never stall or corrupt timestamps.
    let offsets = [NULL_TIME, -5, 0, 10, NULL_TIME];
    let mut case = MarkoutCase::new(6, &offsets, rng);
    for (row, ts) in case
        .left
        .rows
        .iter_mut()
        .zip([NULL_TIME, 10, 20, 30, i64::MAX - 3, i64::MAX])
    {
        row[1] = long(ts);
    }
    case.check(6, rng);

    // 2) Failing offset batch must not append failed offsets or accept subsequent offset batches.
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let parts = MarkoutParts {
        left: &LEFT_OUTPUT,
        right: &RIGHT_OUTPUT,
        time: (1, MICRO),
        offset: (1, SqlType::LONG),
    };
    let mut join = Markout::new(parts, allocator).unwrap();
    let mut bad_case = MarkoutCase::new(2, &[5, 10], rng);
    bad_case.right.rows[0][1] = failed(42);
    let bad_batch = bad_case.right.batch(&bad_case.right.rows, rng);
    // SAFETY: bad_batch is live for the call.
    assert!(unsafe { join.push_offsets(&bad_batch.descs, 2, &[0, 0, 0]) }.unwrap());
    assert_eq!(join.failure().map(|e| e.position), Some(42));
    assert_eq!(join.offsets(), 0);
    // Subsequent valid offset batch after failure is ignored and original failure stays intact.
    let good_case = MarkoutCase::new(2, &[1, 2], rng);
    let good_batch = good_case.right.batch(&good_case.right.rows, rng);
    // SAFETY: good_batch is live for the call.
    assert!(unsafe { join.push_offsets(&good_batch.descs, 2, &[0, 0, 0]) }.unwrap());
    assert_eq!(join.failure().map(|e| e.position), Some(42));
    assert_eq!(join.offsets(), 0);
    bad_batch.end();
    good_batch.end();
    drop(join);
    assert_eq!(tas.rss_mem_used(), 0);

    // 3) Multi-batch mixed NULL_TIME + finite offsets must preserve strict global NULLS FIRST
    //    `(pair_time, left_row, offset)` ordering across stages, and single `i64::MAX` offset
    //    must not be confused with an all-NULL offset list.
    for offsets in [
        &[NULL_TIME, 0][..],
        &[0, NULL_TIME, -10][..],
        &[i64::MAX][..],
    ] {
        let mut mixed_case = MarkoutCase::new(40, offsets, rng);
        for (i, row) in mixed_case.left.rows.iter_mut().enumerate() {
            let ts = if i < 4 { NULL_TIME } else { (i as i64) * 10 };
            row[1] = long(ts);
        }
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let parts = MarkoutParts {
            left: &LEFT_OUTPUT,
            right: &RIGHT_OUTPUT,
            time: (1, MICRO),
            offset: (1, SqlType::LONG),
        };
        let mut join = Markout::new(parts, allocator).unwrap();
        let rb = mixed_case.right.batch(&mixed_case.right.rows, rng);
        assert!(
            !unsafe { join.push_offsets(&rb.descs, mixed_case.right.rows.len(), &[0; 3]) }.unwrap()
        );
        rb.end();
        let mut driver = MarkoutDriver::new(allocator);
        let mut outputs = Outputs::new(allocator);
        let mut actual = Vec::new();
        // Push small batches of 5 rows with `begin_stage(1)` after each batch to force multiple
        // stages before `finish()`.
        for chunk in mixed_case.left.rows.chunks(5) {
            let lb = mixed_case.left.batch(chunk, rng);
            assert!(unsafe { join.push(&lb.descs, chunk.len(), &[0; 3]) }.unwrap());
            lb.end();
            let tasks = join.begin_stage(1).unwrap();
            for t in 0..tasks {
                driver.begin(&join, t).unwrap();
                while unsafe { driver.next(&join, outputs.batch()) }.unwrap() == Progress::HasOutput
                {
                    actual.extend(outputs.take());
                }
            }
        }
        join.finish();
        let tasks = join.begin_stage(1).unwrap();
        for t in 0..tasks {
            driver.begin(&join, t).unwrap();
            while unsafe { driver.next(&join, outputs.batch()) }.unwrap() == Progress::HasOutput {
                actual.extend(outputs.take());
            }
        }
        outputs.end();
        assert_eq!(actual, mixed_case.expected(mixed_case.left.rows.len()));
        drop((outputs, driver, join));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // 4) Streaming thousands of left rows when all offsets are NULL_TIME must advance every lane
    //    and reclaim left rows via `forget()`, keeping peak RSS tightly bounded.
    let tas = TestAllocatorState::new();
    // 512 KiB cap: 4_000 rows * ~100B texts would exceed 512 KiB if `forget()` were blocked.
    tas.set_mem_rss_limit(512 << 10);
    let allocator = &tas.allocator();
    let parts = MarkoutParts {
        left: &LEFT_OUTPUT,
        right: &RIGHT_OUTPUT,
        time: (1, MICRO),
        offset: (1, SqlType::LONG),
    };
    let mut join = Markout::new(parts, allocator).unwrap();
    let stream_offsets = [NULL_TIME, NULL_TIME];
    let right_case = MarkoutCase::new(1, &stream_offsets, rng);
    let right_batch = right_case.right.batch(&right_case.right.rows, rng);
    assert!(
        !unsafe { join.push_offsets(&right_batch.descs, stream_offsets.len(), &[0, 0, 0]) }
            .unwrap()
    );
    right_batch.end();

    let mut driver = MarkoutDriver::new(allocator);
    let mut out_batch = crate::kernel::row_store::RowBatch::new(allocator);
    let mut total_emitted = 0usize;
    let total_left = 4_000usize;
    let chunk = 128usize;
    for base in (0..total_left).step_by(chunk) {
        let len = chunk.min(total_left - base);
        let mut left_rows = Vec::with_capacity(len);
        for i in 0..len {
            let id = (base + i) as i64;
            let text = value(SqlType::VARCHAR, (id % 50) as u64 + 64, false);
            left_rows.push(vec![text, long(id * 100), long(id)]);
        }
        let rel = Relation::new(LEFT.to_vec(), left_rows, 1, rng);
        let lb = rel.batch(&rel.rows, rng);
        assert!(unsafe { join.push(&lb.descs, len, &[0, 0, 0]) }.unwrap());
        lb.end();
        let tasks = join.begin_stage(1).unwrap();
        for t in 0..tasks {
            driver.begin(&join, t).unwrap();
            while unsafe { driver.next(&join, &mut out_batch) }.unwrap() == Progress::HasOutput {
                total_emitted += out_batch.rows();
            }
        }
    }
    join.finish();
    let tasks = join.begin_stage(1).unwrap();
    for t in 0..tasks {
        driver.begin(&join, t).unwrap();
        while unsafe { driver.next(&join, &mut out_batch) }.unwrap() == Progress::HasOutput {
            total_emitted += out_batch.rows();
        }
    }
    assert_eq!(total_emitted, total_left * stream_offsets.len());
    drop((out_batch, driver, join));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn markout_renew_reuse_and_batch_rows_validation() {
    use crate::kernel::boundary::FAILED;
    use crate::kernel::held::{Held, TypedColumn};
    use crate::kernel::lists::{Excess, Renew};
    use crate::kernel::time::ffi::sweeps::{
        qdb_time_create_markout, qdb_time_destroy_markout, qdb_time_push_markout,
        qdb_time_push_markout_offsets, qdb_time_renew_markout, SweepDesc,
    };
    use std::ptr::null;

    let rng = &mut StdRng::seed_from_u64(909);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // 1) Renew Markout and MarkoutDriver across two distinct executions with 0 leaks.
    let parts = MarkoutParts {
        left: &LEFT_OUTPUT,
        right: &RIGHT_OUTPUT,
        time: (1, LEFT[1]),
        offset: (1, RIGHT[1]),
    };
    let mut join = Markout::new(parts, allocator).unwrap();
    let mut driver = MarkoutDriver::new(allocator);
    let mut outputs = Outputs::new(allocator);

    for (rows, offsets) in [(120usize, &[-10i64, 0, 15][..]), (80usize, &[5i64, 25][..])] {
        let case = MarkoutCase::new(rows, offsets, rng);
        let rb = case.right.batch(&case.right.rows, rng);
        assert!(!unsafe { join.push_offsets(&rb.descs, case.right.rows.len(), &[0; 3]) }.unwrap());
        rb.end();
        let lb = case.left.batch(&case.left.rows, rng);
        assert!(unsafe { join.push(&lb.descs, case.left.rows.len(), &[0; 3]) }.unwrap());
        lb.end();
        join.finish();

        let mut actual = vec![];
        loop {
            let tasks = join.begin_stage(1).unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                driver.begin(&join, task).unwrap();
                while unsafe { driver.next(&join, outputs.batch()) }.unwrap() == Progress::HasOutput
                {
                    actual.extend(outputs.take());
                }
            }
        }
        assert_eq!(actual, case.expected(rows));
        outputs.end();
        let mut excess = Excess::new(0);
        join.renew(&mut excess);
        driver.renew(&mut excess);
    }

    let mut excess = Excess::new(usize::MAX);
    join.renew(&mut excess);
    driver.renew(&mut excess);
    drop((outputs, driver, join));

    // 2) FFI push_markout_offsets and push_markout reject rows > BATCH_ROWS.
    let alloc_ptr = allocator as *const QdbAllocator;
    let out = [TypedColumn { column: 0, ty: SqlType::LONG.code() }];
    let desc = SweepDesc {
        keys: null(),
        key_count: 0,
        left: out.as_ptr(),
        left_count: 1,
        right: out.as_ptr(),
        right_count: 1,
        left_time: TypedColumn { column: 1, ty: MICRO.code() },
        right_time: TypedColumn { column: 0, ty: SqlType::LONG.code() },
    };
    let handle = qdb_time_create_markout(&desc, alloc_ptr);
    assert_ne!(handle, FAILED);
    let ptr = handle as *mut Held<Markout>;
    let dummy_vals = [0i64; 1];
    let dummy_cols = [
        crate::kernel::time::dense(SqlType::LONG, &dummy_vals),
        crate::kernel::time::dense(MICRO, &dummy_vals),
    ];
    let lasting = [0u8; 2];
    assert_eq!(
        qdb_time_push_markout_offsets(
            ptr,
            dummy_cols.as_ptr(),
            2,
            lasting.as_ptr(),
            (BATCH_ROWS + 1) as i32
        ),
        FAILED
    );
    assert_eq!(
        qdb_time_push_markout(
            ptr,
            dummy_cols.as_ptr(),
            2,
            lasting.as_ptr(),
            (BATCH_ROWS + 1) as i32
        ),
        FAILED
    );
    assert_ne!(qdb_time_renew_markout(ptr, 0), FAILED);
    qdb_time_destroy_markout(ptr);
    assert_eq!(tas.rss_mem_used(), 0);
}
