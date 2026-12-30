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

//! The entry points as Java calls them.

use super::*;
use crate::allocator::TestAllocatorState;
use crate::kernel::boundary::failure_message;
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::tests::fixed;
use crate::kernel::fixtures::calls::*;
use crate::kernel::group::ffi::*;
use crate::kernel::group::{GroupDriver, Grouping};
use crate::kernel::held::{qdb_batch_create, qdb_batch_destroy, Held, TypedColumn};
use crate::kernel::row_store::RowBatch;
use crate::kernel::sample_by::ffi::*;
use rand::SeedableRng;
use std::mem::MaybeUninit;
use std::ptr::{null, null_mut};
use std::slice;

const HAS_OUTPUT: i64 = 1;
const ROUND_NOT_DONE: i64 = -1;
const MERGE_NOT_DONE: i64 = 2;

fn next_round_to_completion(grouping: *const Held<Grouping>) -> i64 {
    loop {
        let step = qdb_group_next_round_step(grouping);
        if step != ROUND_NOT_DONE {
            return step;
        }
    }
}

fn merge_task_to_completion(
    grouping: *const Held<Grouping>,
    driver: *mut Held<GroupDriver>,
    task: i64,
    worker_id: i32,
) -> i64 {
    loop {
        let step = qdb_group_merge_worker(grouping, driver, task, worker_id);
        if step != MERGE_NOT_DONE {
            return step;
        }
    }
}
static COLUMNS: [TypedColumn; 3] = [
    TypedColumn { column: 0, ty: SqlType::INT.code() },
    TypedColumn { column: 1, ty: SqlType::LONG.code() },
    TypedColumn { column: 2, ty: SqlType::VARCHAR.code() },
];

/// The calls of [`case`].
fn calls() -> [CallDesc; 3] {
    let call = CallDesc {
        function: Function::Sum as i32,
        result: SqlType::LONG.code(),
        args: &raw const COLUMNS[1],
        arg_count: 1,
        params: null(),
        param_count: 0,
        condition: 3,
        position: 0,
    };
    let count = CallDesc {
        function: Function::CountStar as i32,
        args: null(),
        arg_count: 0,
        condition: -1,
        ..call
    };
    let texts = CallDesc {
        function: Function::StringAgg as i32,
        result: SqlType::VARCHAR.code(),
        args: &raw const COLUMNS[2],
        params: COMMA.as_ptr(),
        param_count: 2,
        condition: -1,
        ..call
    };
    [call, count, texts]
}

fn description(calls: &[CallDesc]) -> SpecDesc {
    SpecDesc {
        keys: COLUMNS.as_ptr(),
        key_count: 1,
        ordered_count: 1,
        calls: calls.as_ptr(),
        call_count: calls.len() as i64,
        is_backward: 0,
    }
}

/// Rows whose INT key is in order.
fn case(rng: &mut StdRng) -> Case {
    let keys = (0..1_000).map(|row| value(SqlType::INT, row / 100, false));
    let mut keys: Vec<Row> = keys.map(|key| vec![key]).collect();
    keys.sort();
    let calls = [
        (Aggregated::Sum, true),
        (Aggregated::Rows, false),
        (Aggregated::Joined, false),
    ];
    Case::new(&[SqlType::INT], keys, &calls, rng)
}

/// The batch of all rows of a case.
struct Input {
    batch: Batch,
    rows: usize,
}

impl Input {
    fn of(case: &Case, rng: &mut StdRng) -> Self {
        let rows = &case.relation.rows;
        Self {
            batch: case.relation.batch(rows, rng),
            rows: rows.len(),
        }
    }

    fn describe<T>(&self, run: impl FnOnce(&InputDesc) -> T) -> T {
        run(&self.of_tokens(null(), 5))
    }

    fn of_tokens(&self, tokens: *const u64, first_token: i64) -> InputDesc {
        InputDesc {
            columns: self.batch.descs.as_ptr(),
            column_count: 4,
            rows: self.rows as i64,
            tokens,
            first_token,
            lasting: null(),
        }
    }
}

#[test]
fn a_group_by_runs_through_the_entry_points() {
    let mut rng = StdRng::seed_from_u64(1);
    let mut case = case(&mut rng);
    let expected = case.expected();
    let tokens: Vec<u64> = (0..1_000).map(|row| row * 3).collect();
    let input = Input::of(&case, &mut rng);
    group(&input, &input.of_tokens(null(), 5), &expected);
    group(&input, &input.of_tokens(tokens.as_ptr(), 0), &expected);
    input.batch.end();
    // the last row first
    case.relation.rows.reverse();
    let input = Input::of(&case, &mut rng);
    let backward: Vec<Row> = expected.into_iter().rev().collect();
    group(&input, &input.of_tokens(null(), !5), &backward);
    input.batch.end();
}

/// Groups the rows of `input`, which `desc` describes.
fn group(input: &Input, desc: &InputDesc, expected: &[Row]) {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let allocator: *const QdbAllocator = &allocator;
    let calls = calls();
    let spec = address(qdb_group_create_spec(&description(&calls), allocator));
    let grouping = address(qdb_group_create(spec, allocator, 1, 10, 0));
    let driver = address(qdb_group_create_driver(spec, allocator));
    assert_eq!(desc.rows, input.rows as i64);
    let pushed = qdb_group_push(grouping, driver, desc);
    assert_eq!(pushed, NEEDS_INPUT, "{}", failure_message());
    assert_eq!(qdb_group_failure(driver), 0);
    assert_eq!(qdb_group_finish(grouping, driver), expected.len() as i64);
    // the table of a single driver is the result
    assert_eq!(next_round_to_completion(grouping), 0);
    qdb_group_destroy_driver(driver);
    assert_eq!(qdb_group_parts(grouping), 1);
    let texts = expected.iter().filter_map(|row| row[3].as_ref());
    let text_bytes = texts.map(Vec::len).sum::<usize>();
    assert_eq!(qdb_group_text_bytes(grouping, 2), text_bytes as i64);
    assert_eq!(qdb_group_text_bytes(grouping, 1), 0);
    assert_eq!(qdb_group_text_bytes(grouping, 3), FAILED_CALL);
    let reader = address(qdb_group_create_reader(spec, null(), 0, allocator));
    assert_eq!(qdb_group_reader_begin(reader, 0), 0);
    let batch: *mut Held<RowBatch> = address(qdb_batch_create(allocator));
    let next = qdb_group_reader_next(reader, grouping, batch);
    assert_eq!(next, NEEDS_INPUT);
    assert_eq!(rows_of(batch), expected);
    qdb_batch_destroy(batch);
    qdb_group_destroy_reader(reader);
    qdb_group_destroy(grouping);
    qdb_group_destroy_spec(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// The sum of all rows, by morsels.
#[test]
fn a_group_by_without_a_key_runs_by_morsels() {
    let mut rng = StdRng::seed_from_u64(4);
    let mut case = case(&mut rng);
    let input = Input::of(&case, &mut rng);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let allocator: *const QdbAllocator = &allocator;
    let calls = calls();
    let description = SpecDesc { key_count: 0, ..description(&calls[..2]) };
    let spec = address(qdb_group_create_spec(&description, allocator));
    let grouping = address(qdb_group_create(spec, allocator, 1, 0, 0));
    let driver = address(qdb_group_create_driver(spec, allocator));
    for morsel in [1, 0] {
        assert_eq!(qdb_group_begin(driver, morsel), 0);
        let pushed = input.describe(|input| qdb_group_push(grouping, driver, input));
        assert_eq!(pushed, NEEDS_INPUT, "{}", failure_message());
    }
    assert_eq!(qdb_group_begin(driver, -1), FAILED_CALL);
    assert_eq!(qdb_group_finish(grouping, driver), 1);
    assert_eq!(next_round_to_completion(grouping), 0);
    let reader = address(qdb_group_create_reader(spec, null(), 0, allocator));
    assert_eq!(qdb_group_reader_begin(reader, 0), 0);
    let batch: *mut Held<RowBatch> = address(qdb_batch_create(allocator));
    let next = qdb_group_reader_next(reader, grouping, batch);
    assert_eq!(next, NEEDS_INPUT);
    case.keys = 0;
    case.calls.truncate(2);
    case.relation.rows.iter_mut().for_each(|row| {
        row.remove(0);
    });
    let twice = [&case.relation.rows[..], &case.relation.rows].concat();
    case.relation.rows = twice;
    assert_eq!(rows_of(batch), case.expected());
    qdb_batch_destroy(batch);
    qdb_group_destroy_reader(reader);
    qdb_group_destroy_driver(driver);
    qdb_group_destroy(grouping);
    qdb_group_destroy_spec(spec);
    assert_eq!(tas.rss_mem_used(), 0);
    input.batch.end();
}

#[test]
fn a_stream_runs_through_the_entry_points() {
    let mut rng = StdRng::seed_from_u64(2);
    let case = case(&mut rng);
    stream(&case, true, &mut rng);
    stream(&case, false, &mut rng);
}

/// Groups the rows of `case` by a key that the driver computes, or that is in the input.
fn stream(case: &Case, is_computed: bool, rng: &mut StdRng) {
    let input = Input::of(case, rng);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let allocator: *const QdbAllocator = &allocator;
    let calls = calls();
    let spec = qdb_stream_group_create_spec(&description(&calls), allocator);
    let spec = address(spec);
    let grouping = address(qdb_stream_group_create(spec, allocator));
    let mut key = same_key(SqlType::INT, &tas);
    let driver = address(qdb_stream_group_create_driver(spec, allocator));
    if is_computed {
        assert_eq!(qdb_stream_group_compute_key(driver, &mut key), 0);
    }
    assert_eq!(qdb_stream_group_begin(driver, 0), 0);
    let batch: *mut Held<RowBatch> = address(qdb_batch_create(allocator));
    let mut rows = vec![];
    loop {
        let pushed =
            input.describe(|input| qdb_stream_group_push(driver, grouping, input, batch, 0));
        assert_ne!(pushed, FAILED_CALL, "{}", failure_message());
        rows.extend(rows_of(batch));
        if pushed != HAS_OUTPUT {
            break;
        }
    }
    let mut drain = || {
        while qdb_stream_group_next(driver, grouping, batch) == HAS_OUTPUT {
            rows.extend(rows_of(batch));
        }
        rows.extend(rows_of(batch));
    };
    assert_eq!(qdb_stream_group_end(driver, 1), 0);
    drain();
    assert_eq!(qdb_stream_group_seal(driver, grouping, 1), 0);
    drain();
    qdb_batch_destroy(batch);
    qdb_stream_group_destroy_driver(driver);
    qdb_stream_group_destroy(grouping);
    qdb_stream_group_destroy_spec(spec);
    drop(key);
    assert_eq!(tas.rss_mem_used(), 0);
    input.batch.end();
    assert_eq!(rows, case.expected());
}

#[test]
fn a_stream_finds_the_buckets_of_a_grid() {
    const MICRO: SqlType = SqlType::TIMESTAMP_MICRO;
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let allocator: *const QdbAllocator = &allocator;
    let keys = [TypedColumn { column: 0, ty: MICRO.code() }];
    let calls = calls();
    let description = SpecDesc { keys: keys.as_ptr(), ..description(&calls[1..2]) };
    let spec = address(qdb_stream_group_create_spec(&description, allocator));
    let grouping = address(qdb_stream_group_create(spec, allocator));
    let driver = address(qdb_stream_group_create_driver(spec, allocator));
    let batch: *mut Held<RowBatch> = address(qdb_batch_create(allocator));
    // the grid of the first timestamp of each execution, in one call or in two
    for (nulls, first) in [(0, 5), (600, 70)] {
        let instants: Vec<i64> = std::iter::repeat_n(i64::MIN, nulls)
            .chain((0..1_000).map(|row| first + row))
            .collect();
        let grid = GridDesc {
            zone: null(),
            zone_size: 0,
            ahead: 0,
            origin: first,
            first,
            end: first,
            stride: 400,
            unit: b'U' as i32,
            is_nano: 0,
        };
        let sampler = address(qdb_sample_by_create(MICRO.code(), 0, 0, allocator));
        assert_eq!(qdb_stream_group_sample_key(driver, sampler), 0);
        assert_eq!(qdb_stream_group_begin(driver, 0), 0);
        let (mut rows, mut is_laid) = (vec![], false);
        for part in [&instants[..500], &instants[500..]] {
            let columns = [fixed(MICRO, part)];
            let input = InputDesc {
                columns: columns.as_ptr(),
                column_count: 1,
                rows: part.len() as i64,
                tokens: null(),
                first_token: 0,
                lasting: null(),
            };
            let mut found = 0;
            let is_found =
                qdb_sample_by_first_instant(sampler, &columns[0], input.rows, &mut found) == 1;
            assert_eq!(is_found, part.last() != Some(&i64::MIN));
            if is_found && !is_laid {
                assert_eq!(found, first);
                assert_eq!(qdb_sample_by_lay_grid(sampler, &grid), 0);
                is_laid = true;
            }
            while qdb_stream_group_push(driver, grouping, &input, batch, 0) == HAS_OUTPUT {
                rows.extend(rows_of(batch));
            }
            rows.extend(rows_of(batch));
        }
        assert_eq!(qdb_stream_group_end(driver, 0), 0);
        while qdb_stream_group_next(driver, grouping, batch) == HAS_OUTPUT {
            rows.extend(rows_of(batch));
        }
        rows.extend(rows_of(batch));
        let mut expected = vec![];
        if nulls > 0 {
            expected.push(vec![null_of(MICRO), long(nulls as i64)]);
        }
        for (bucket, count) in [(0, 400), (400, 400), (800, 200)] {
            expected.push(vec![long(first + bucket), long(count)]);
        }
        assert_eq!(rows, expected);
        qdb_sample_by_destroy(sampler);
        assert_eq!(qdb_stream_group_renew_driver(driver, 0), 0);
        assert_eq!(qdb_stream_group_renew(grouping, 0), 0);
    }
    qdb_batch_destroy(batch);
    qdb_stream_group_destroy_driver(driver);
    qdb_stream_group_destroy(grouping);
    qdb_stream_group_destroy_spec(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn a_distinct_runs_through_the_entry_points() {
    let mut rng = StdRng::seed_from_u64(3);
    let mut case = case(&mut rng);
    case.relation.rows[950][0] = failed(4);
    let mut input = Input::of(&case, &mut rng);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let allocator: *const QdbAllocator = &allocator;
    let columns = input.batch.descs.as_ptr();
    // the rows that a DISTINCT of `limit` keys selects of the first `rows` rows, and the
    // position of its error
    let check = |limit, pushes: &[(i64, &[u32], Option<i32>)]| {
        let distinct = address(qdb_distinct_create(COLUMNS.as_ptr(), 1, limit, allocator));
        for &(rows, expected, position) in pushes {
            let mut selected = vec![MaybeUninit::new(u32::MAX); rows as usize];
            let selected = selected.as_mut_ptr();
            let count = qdb_distinct_push(distinct, columns, 4, rows, selected);
            // SAFETY: the test wrote all rows before the call.
            let selected = unsafe { slice::from_raw_parts(selected.cast::<u32>(), count as usize) };
            assert_eq!(selected, expected, "{rows} rows of {limit}");
            // SAFETY: the address of an error that the DISTINCT holds, or null.
            let error = unsafe { (qdb_distinct_failure(distinct) as *const CellError).as_ref() };
            assert_eq!(error.map(|error| error.position), position);
        }
        qdb_distinct_destroy(distinct);
        assert_eq!(tas.rss_mem_used(), 0);
    };
    let others = [200, 300, 400, 500, 600, 700, 800, 900];
    check(20, &[(150, &[0, 100], None), (1_000, &others, Some(4))]);
    // the result is complete before the row that failed
    check(
        3,
        &[
            (150, &[0, 100], None),
            (1_000, &others[..1], None),
            (1_000, &[], None),
        ],
    );
    input.rows = 0;
}

#[test]
fn arguments_that_make_no_sense_are_errors() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let allocator: *const QdbAllocator = &allocator;
    let failure = |result: i64| {
        assert_eq!(result, FAILED_CALL);
        failure_message()
    };
    let calls = calls();
    let good = description(&calls);
    assert_eq!(
        failure(qdb_group_create_spec(null(), allocator)),
        "native GROUP BY: parent pointer is null"
    );
    let of = |call: CallDesc| [call];
    let [unknown, no_args, no_params] = [
        of(CallDesc { function: 9_999, ..calls[0] }),
        of(CallDesc { args: null(), ..calls[0] }),
        of(CallDesc { param_count: -1, ..calls[0] }),
    ];
    for (desc, message) in [
        (
            SpecDesc { keys: null(), ..good },
            "native GROUP BY: key pointer is null",
        ),
        (
            SpecDesc { call_count: -1, ..good },
            "native GROUP BY: aggregate count must not be negative [value=-1]",
        ),
        (
            description(&unknown),
            "native GROUP BY: no aggregate function 9999",
        ),
        (
            description(&no_args),
            "native GROUP BY: argument pointer is null",
        ),
        (
            description(&no_params),
            "native GROUP BY: parameter count must not be negative [value=-1]",
        ),
    ] {
        assert_eq!(failure(qdb_group_create_spec(&desc, allocator)), message);
        assert_eq!(
            failure(qdb_stream_group_create_spec(&desc, allocator)),
            message
        );
    }
    let desc = SpecDesc { ordered_count: 2, ..good };
    assert_eq!(
        failure(qdb_stream_group_create_spec(&desc, allocator)),
        "native GROUP BY: 2 ordered keys of 1"
    );
    assert_eq!(
        failure(qdb_group_next_round_step(null())),
        "native GROUP BY: grouping pointer is null"
    );
    assert_eq!(
        failure(qdb_group_part_bytes(null())),
        "native GROUP BY: grouping pointer is null"
    );
    assert_eq!(
        failure(qdb_group_free_part(null(), 0)),
        "native GROUP BY: grouping pointer is null"
    );
    assert_eq!(
        failure(qdb_distinct_create(COLUMNS.as_ptr(), 1, -1, allocator)),
        "native GROUP BY: limit must not be negative [value=-1]"
    );
    // `qdb_stream_group_leave` rejects negative / zero `next` and leaving after a neighbour met `next`.
    {
        let spec = address(qdb_stream_group_create_spec(&good, allocator));
        let grouping = address(qdb_stream_group_create(spec, allocator));
        let d0 = address(qdb_stream_group_create_driver(spec, allocator));
        let d1 = address(qdb_stream_group_create_driver(spec, allocator));
        let batch: *mut Held<RowBatch> = address(qdb_batch_create(allocator));
        let mut rng = StdRng::seed_from_u64(7);
        let case = case(&mut rng);
        let input = Input::of(&case, &mut rng);

        assert_eq!(qdb_stream_group_begin(d0, 0), 0);
        assert_eq!(
            failure(qdb_stream_group_leave(d0, grouping, -1)),
            "native GROUP BY: morsel must not be negative [value=-1]"
        );
        assert_eq!(
            failure(qdb_stream_group_leave(d0, grouping, 0)),
            "native GROUP BY: a driver of a GROUP BY leaves no morsel"
        );

        // Have `d1` finish morsel 1 (open at boundary 1), then `d0` leaves at 1.
        assert_eq!(qdb_stream_group_begin(d1, 1), 0);
        while input.describe(|desc| qdb_stream_group_push(d1, grouping, desc, batch, 0))
            == HAS_OUTPUT
        {}
        assert_eq!(qdb_stream_group_end(d1, 0), 0);
        while qdb_stream_group_next(d1, grouping, batch) == HAS_OUTPUT {}
        assert_eq!(
            failure(qdb_stream_group_leave(d0, grouping, 1)),
            "native GROUP BY: a driver of a GROUP BY leaves after its neighbour"
        );

        qdb_batch_destroy(batch);
        qdb_stream_group_destroy_driver(d0);
        qdb_stream_group_destroy_driver(d1);
        qdb_stream_group_destroy(grouping);
        qdb_stream_group_destroy_spec(spec);
        input.batch.end();
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn part_bytes_and_free_part_run_through_the_entry_points() {
    let mut rng = StdRng::seed_from_u64(4);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let allocator: *const QdbAllocator = &allocator;

    // 1) Single-table result: part_bytes == 0, free_part(0) leaves rows readable, bad part fails.
    {
        let case = case(&mut rng);
        let expected = case.expected();
        let input = Input::of(&case, &mut rng);
        let calls = calls();
        let spec = address(qdb_group_create_spec(&description(&calls), allocator));
        let grouping = address(qdb_group_create(spec, allocator, 1, 10, 0));
        let driver = address(qdb_group_create_driver(spec, allocator));
        // Before finish / next_round finishes, part_bytes and free_part fail.
        assert_eq!(qdb_group_part_bytes(grouping), FAILED_CALL);
        assert_eq!(qdb_group_free_part(grouping, 0), FAILED_CALL);
        input.describe(|desc| {
            assert_eq!(qdb_group_push(grouping, driver, desc), NEEDS_INPUT);
        });
        assert_eq!(qdb_group_finish(grouping, driver), expected.len() as i64);
        assert_eq!(qdb_group_part_bytes(grouping), FAILED_CALL);
        assert_eq!(qdb_group_free_part(grouping, 0), FAILED_CALL);
        assert_eq!(next_round_to_completion(grouping), 0);
        qdb_group_destroy_driver(driver);

        assert_eq!(qdb_group_parts(grouping), 1);
        assert_eq!(qdb_group_part_bytes(grouping), 0);
        assert_eq!(qdb_group_free_part(grouping, -1), FAILED_CALL);
        assert_eq!(qdb_group_free_part(grouping, 1), FAILED_CALL);
        // Single-table part stays readable after free_part(0).
        assert_eq!(qdb_group_free_part(grouping, 0), 0);
        assert_eq!(qdb_group_part_bytes(grouping), 0);
        let reader = address(qdb_group_create_reader(spec, null(), 0, allocator));
        let batch: *mut Held<RowBatch> = address(qdb_batch_create(allocator));
        assert_eq!(qdb_group_reader_begin(reader, 0), 0);
        assert_eq!(qdb_group_reader_next(reader, grouping, batch), NEEDS_INPUT);
        // SAFETY: batch is live until destroyed below.
        assert_eq!(unsafe { &*batch }.value.rows(), expected.len());

        qdb_batch_destroy(batch);
        qdb_group_destroy_reader(reader);
        qdb_group_destroy(grouping);
        qdb_group_destroy_spec(spec);
        input.batch.end();
    }

    // 2) Partitioned result: fails mid-merge, reports part_bytes > 0, frees down to 0 via FFI.
    {
        let key_col = TypedColumn { column: 0, ty: SqlType::LONG.code() };
        let count_call = CallDesc {
            function: Function::CountStar as i32,
            result: SqlType::LONG.code(),
            args: null(),
            arg_count: 0,
            params: null(),
            param_count: 0,
            condition: -1,
            position: 0,
        };
        let spec_desc = SpecDesc {
            keys: &raw const key_col,
            key_count: 1,
            ordered_count: 0,
            calls: &raw const count_call,
            call_count: 1,
            is_backward: 0,
        };
        let spec = address(qdb_group_create_spec(&spec_desc, allocator));
        let grouping = address(qdb_group_create(spec, allocator, 2, 1 << 20, 0));
        let drivers = [
            address(qdb_group_create_driver(spec, allocator)),
            address(qdb_group_create_driver(spec, allocator)),
        ];
        for (idx, &driver) in drivers.iter().enumerate() {
            let base = (idx as i64) * 20_000;
            let rows: Vec<_> = (base..base + 20_000).map(|k| vec![long(k)]).collect();
            let relation = Relation::new(vec![SqlType::LONG], rows, 1, &mut rng);
            let batch = relation.batch(&relation.rows, &mut rng);
            let desc = InputDesc {
                columns: batch.descs.as_ptr(),
                column_count: 1,
                rows: relation.rows.len() as i64,
                tokens: null(),
                first_token: 0,
                lasting: null(),
            };
            assert_eq!(qdb_group_push(grouping, driver, &desc), NEEDS_INPUT);
            assert_eq!(qdb_group_finish(grouping, driver), 20_000);
            batch.end();
        }
        // Run merge rounds and assert part_bytes/free_part fail while rounds remain.
        let mut saw_round = false;
        loop {
            let tasks = next_round_to_completion(grouping);
            assert!(tasks >= 0, "{}", failure_message());
            if tasks == 0 {
                break;
            }
            saw_round = true;
            assert_eq!(qdb_group_part_bytes(grouping), FAILED_CALL);
            assert_eq!(qdb_group_free_part(grouping, 0), FAILED_CALL);
            for task in 0..tasks {
                let worker = (task as usize) % drivers.len();
                assert_eq!(
                    merge_task_to_completion(grouping, drivers[worker], task, worker as i32),
                    0,
                    "{}",
                    failure_message()
                );
            }
        }
        assert!(saw_round);
        for driver in drivers {
            qdb_group_destroy_driver(driver);
        }

        let parts = qdb_group_parts(grouping);
        assert!(parts > 1);
        let initial_bytes = qdb_group_part_bytes(grouping);
        assert!(initial_bytes > 0);
        assert_eq!(qdb_group_free_part(grouping, -1), FAILED_CALL);
        assert_eq!(qdb_group_free_part(grouping, parts), FAILED_CALL);

        let kept = parts / 2;
        for part in 0..parts {
            if part != kept {
                assert_eq!(qdb_group_free_part(grouping, part), 0);
            }
        }
        let after_partial = qdb_group_part_bytes(grouping);
        assert!(after_partial > 0 && after_partial < initial_bytes);

        // Unfreed part remains readable while freed part yields 0 rows.
        let reader = address(qdb_group_create_reader(spec, null(), 0, allocator));
        let batch: *mut Held<RowBatch> = address(qdb_batch_create(allocator));
        assert_eq!(qdb_group_reader_begin(reader, kept), 0);
        assert!(qdb_group_reader_next(reader, grouping, batch) >= 0);
        // SAFETY: batch is live until destroyed below.
        assert!(unsafe { &*batch }.value.rows() > 0);
        assert_eq!(qdb_group_reader_begin(reader, 0), 0);
        assert_eq!(qdb_group_reader_next(reader, grouping, batch), NEEDS_INPUT);
        // SAFETY: batch is live until destroyed below.
        assert_eq!(unsafe { &*batch }.value.rows(), 0);

        // Free remaining kept part and double-free idempotently.
        assert_eq!(qdb_group_free_part(grouping, kept), 0);
        assert_eq!(qdb_group_part_bytes(grouping), 0);
        assert_eq!(qdb_group_free_part(grouping, kept), 0);
        assert_eq!(qdb_group_part_bytes(grouping), 0);

        qdb_batch_destroy(batch);
        qdb_group_destroy_reader(reader);
        qdb_group_destroy(grouping);
        qdb_group_destroy_spec(spec);
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn count_only_runs_through_the_entry_points() {
    let mut rng = StdRng::seed_from_u64(42);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let allocator: *const QdbAllocator = &allocator;

    // Validation errors: null spec, spec with aggregates, spec without keys.
    assert_eq!(
        qdb_group_create_count_only(null(), allocator, 2, 0, 0),
        FAILED_CALL
    );
    assert_eq!(qdb_group_count(null()), FAILED_CALL);
    {
        let calls = calls();
        let desc_with_calls = description(&calls);
        let spec_with_calls = address(qdb_group_create_spec(&desc_with_calls, allocator));
        assert_eq!(
            qdb_group_create_count_only(spec_with_calls, allocator, 2, 0, 0),
            FAILED_CALL
        );
        qdb_group_destroy_spec(spec_with_calls);

        let desc_no_keys = SpecDesc {
            keys: null(),
            key_count: 0,
            ordered_count: 0,
            calls: null(),
            call_count: 0,
            is_backward: 0,
        };
        let spec_no_keys = address(qdb_group_create_spec(&desc_no_keys, allocator));
        assert_eq!(
            qdb_group_create_count_only(spec_no_keys, allocator, 2, 0, 0),
            FAILED_CALL
        );
        qdb_group_destroy_spec(spec_no_keys);
    }

    // Valid count-only grouping: empty (bits == 0), then renew -> partitioned (bits > 0).
    let keys = [TypedColumn { column: 0, ty: SqlType::LONG.code() }];
    let desc = SpecDesc {
        keys: keys.as_ptr(),
        key_count: 1,
        ordered_count: 0,
        calls: null(),
        call_count: 0,
        is_backward: 0,
    };
    let spec = address(qdb_group_create_spec(&desc, allocator));
    let grouping = address(qdb_group_create_count_only(spec, allocator, 2, 1 << 20, 0));
    let drivers = [
        address(qdb_group_create_driver(spec, allocator)),
        address(qdb_group_create_driver(spec, allocator)),
    ];

    // Before finish/next_round, count fails.
    assert_eq!(qdb_group_count(grouping), FAILED_CALL);

    // Run 1: empty (0 rows) -> count == 0.
    for &driver in &drivers {
        assert_eq!(qdb_group_finish(grouping, driver), 0);
    }
    assert_eq!(next_round_to_completion(grouping), 0);
    assert_eq!(qdb_group_count(grouping), 0);
    assert_eq!(qdb_group_parts(grouping), 0);
    assert_eq!(qdb_group_part_bytes(grouping), 0);

    // Renew -> Run 2: 2 drivers x 20,000 keys with 5,000 overlap -> 35,000 distinct keys (partitioned).
    assert_eq!(qdb_group_renew(grouping, 2, 0), 0);
    for &driver in &drivers {
        assert_eq!(qdb_group_renew_driver(driver, grouping, 0), 0);
    }
    for (idx, &driver) in drivers.iter().enumerate() {
        let base = (idx as i64) * 15_000;
        let rows: Vec<_> = (base..base + 20_000).map(|k| vec![long(k)]).collect();
        let relation = Relation::new(vec![SqlType::LONG], rows, 1, &mut rng);
        let batch = relation.batch(&relation.rows, &mut rng);
        let input = InputDesc {
            columns: batch.descs.as_ptr(),
            column_count: 1,
            rows: relation.rows.len() as i64,
            tokens: null(),
            first_token: 0,
            lasting: null(),
        };
        assert_eq!(qdb_group_push(grouping, driver, &input), NEEDS_INPUT);
        assert_eq!(qdb_group_finish(grouping, driver), 20_000);
        batch.end();
    }
    let mut saw_round = false;
    loop {
        let tasks = next_round_to_completion(grouping);
        assert!(tasks >= 0, "{}", failure_message());
        if tasks == 0 {
            break;
        }
        saw_round = true;
        assert_eq!(qdb_group_count(grouping), FAILED_CALL);
        for task in 0..tasks {
            let worker = (task as usize) % drivers.len();
            assert_eq!(
                merge_task_to_completion(grouping, drivers[worker], task, worker as i32),
                0,
                "{}",
                failure_message()
            );
        }
    }
    assert!(saw_round);
    assert_eq!(qdb_group_count(grouping), 35_000);
    assert_eq!(qdb_group_parts(grouping), 0);
    assert_eq!(qdb_group_part_bytes(grouping), 0);

    for driver in drivers {
        qdb_group_destroy_driver(driver);
    }
    qdb_group_destroy(grouping);
    qdb_group_destroy_spec(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn group_reader_keep_texts_entry_point() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let allocator: *const QdbAllocator = &allocator;

    assert_eq!(qdb_group_reader_keep_texts(null_mut(), 1), FAILED_CALL);
    let keys = [TypedColumn { column: 0, ty: SqlType::VARCHAR.code() }];
    let desc = SpecDesc {
        keys: keys.as_ptr(),
        key_count: 1,
        ordered_count: 0,
        calls: null(),
        call_count: 0,
        is_backward: 0,
    };
    let spec = address(qdb_group_create_spec(&desc, allocator));
    let reader = address(qdb_group_create_reader(spec, null(), 0, allocator));
    assert_eq!(qdb_group_reader_keep_texts(reader, 1), 0);
    assert_eq!(qdb_group_reader_keep_texts(reader, 0), 0);
    qdb_group_destroy_reader(reader);
    qdb_group_destroy_spec(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}
