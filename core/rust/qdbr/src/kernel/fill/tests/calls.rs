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

//! The entry points as Java calls them.

use super::*;
use crate::allocator::TestAllocatorState;
use crate::kernel::boundary::failure_message;
use crate::kernel::fill::ffi::*;
use crate::kernel::fixtures::calls::*;
use crate::kernel::held::{qdb_batch_create, qdb_batch_destroy, Held};
use crate::kernel::row_store::RowBatch;
use crate::kernel::sample_by::ffi::GridDesc;
use crate::kernel::BATCH_ROWS;
use rand::SeedableRng;
use std::ptr::{null, null_mut};

const HAS_OUTPUT: i64 = 1;
const EVALUATE: i64 = 3;
const FAILED: i64 = 4;

/// Rows with a gap at the line 1, for the columns `types`.
fn case(types: &[(SqlType, Fill)], keys: usize) -> Case {
    let rng = &mut StdRng::seed_from_u64(3);
    let mut case = Case::new(types, keys, 1, 4, 100, rng);
    case.relation.rows.retain(|row| line_of(row) != 1);
    case.relation.rows.sort_by_key(line_of);
    case.lines = Some(5);
    case
}

fn descriptions(case: &Case) -> Vec<FillDesc> {
    let fill = |fill: &Fill| match *fill {
        Fill::Bucket => (0, 0),
        Fill::Key => (1, 0),
        Fill::Constant => (2, 0),
        Fill::Previous(of) => (3, of as i32),
        Fill::Linear => (4, 0),
        Fill::Way => (5, 0),
        Fill::Null => (6, 0),
    };
    let columns = case.types().iter().zip(case.fills.iter().map(fill));
    columns
        .map(|(ty, (fill, source))| FillDesc { ty: ty.code(), fill, source })
        .collect()
}

fn grid(case: &Case) -> GridDesc {
    let grid = case.grid();
    GridDesc {
        zone: null(),
        zone_size: 0,
        ahead: 0,
        origin: grid.origin,
        first: grid.first,
        end: grid.end,
        unit: grid.unit as i32,
        stride: grid.stride,
        is_nano: 0,
    }
}

fn input(batch: &Batch, rows: usize) -> InputDesc {
    InputDesc {
        columns: batch.descs.as_ptr(),
        column_count: batch.descs.len() as i64,
        rows: rows as i64,
        first_token: 0,
    }
}

#[test]
fn a_fill_with_keys_runs_through_the_entry_points() {
    let types = [(SqlType::LONG, Fill::Key), (SqlType::DOUBLE, Fill::Linear)];
    let case = case(&types, 1);
    let rng = &mut StdRng::seed_from_u64(5);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let columns = descriptions(&case);
    let constants = case
        .relation
        .batch(std::slice::from_ref(&case.constants), rng);
    let spec = address(qdb_fill_create_spec(columns.as_ptr(), 3, 0, allocator));
    let filling = address(qdb_fill_create(
        spec,
        allocator,
        constants.descs.as_ptr(),
        3,
        1,
    ));
    let driver = address(qdb_fill_create_driver(spec, allocator));
    let batch = case.relation.batch(&case.relation.rows, rng);
    let rows = case.relation.rows.len();
    assert_eq!(
        qdb_fill_push(filling, driver, &input(&batch, rows)),
        NEEDS_INPUT
    );
    assert_eq!(qdb_fill_failure(driver), 0);
    let mut first = 0;
    assert_eq!(qdb_fill_first_bucket(filling, &mut first), 0);
    assert_eq!(qdb_fill_finish(filling, driver), 0);
    assert_eq!(qdb_fill_first_bucket(filling, &mut first), 1);
    assert_eq!(first, START);
    let unknown = GridDesc { unit: b'x' as i32, ..grid(&case) };
    assert_eq!(qdb_fill_lay_grid(filling, &unknown), FAILED_CALL);
    assert_eq!(failure_message(), "native FILL: no grid of 1 'x'");
    assert_eq!(qdb_fill_lay_grid(filling, &grid(&case)), 0);
    assert_eq!(qdb_fill_parts(filling), FAILED_CALL);
    // so few rows need no other thread
    assert_eq!(
        qdb_fill_next_round(filling, driver),
        0,
        "{}",
        failure_message()
    );
    assert_eq!(qdb_fill_merge(filling, driver, 0), FAILED_CALL);
    assert_eq!(qdb_fill_parts(filling), 1);
    let reader = address(qdb_fill_create_reader(spec, allocator));
    let output: *mut Held<RowBatch> = address(qdb_batch_create(allocator));
    assert_eq!(qdb_fill_reader_begin(reader, filling, 0), 0);
    assert_eq!(qdb_fill_reader_next(reader, filling, output), NEEDS_INPUT);
    let expected: Vec<Row> = case.expected().into_iter().flatten().collect();
    assert_eq!(rows_of(output), expected);
    qdb_batch_destroy(output);
    assert_eq!(qdb_fill_renew_reader(reader, i64::MAX), 0);
    qdb_fill_destroy_reader(reader);
    qdb_fill_destroy(filling, driver);
    assert_eq!(qdb_fill_renew_driver(driver, i64::MAX), 0);
    qdb_fill_destroy_driver(driver);
    qdb_fill_destroy_spec(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn a_fill_without_a_key_runs_through_the_entry_points() {
    let case = case(&[(SqlType::LONG, Fill::Previous(1))], 0);
    let rng = &mut StdRng::seed_from_u64(5);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let columns = descriptions(&case);
    let constants = case
        .relation
        .batch(std::slice::from_ref(&case.constants), rng);
    let spec = address(qdb_fill_create_spec(columns.as_ptr(), 2, 0, allocator));
    let row = constants.descs.as_ptr();
    let stream = address(qdb_fill_create_stream(spec, allocator));
    assert_eq!(qdb_fill_stream_set_constants(stream, row, 2), 0);
    let output: *mut Held<RowBatch> = address(qdb_batch_create(allocator));
    let batch = case.relation.batch(&case.relation.rows, rng);
    let input = input(&batch, case.relation.rows.len());
    assert_eq!(qdb_fill_stream_push(stream, &input, output), EVALUATE);
    let mut first = 0;
    assert_eq!(qdb_fill_stream_first_bucket(stream, &mut first), 0);
    assert_eq!(first, START);
    assert_eq!(qdb_fill_stream_lay_grid(stream, &grid(&case)), 0);
    assert_eq!(qdb_fill_stream_push(stream, &input, output), NEEDS_INPUT);
    let mut actual = rows_of(output);
    assert_eq!(actual.len(), 4);
    assert_eq!(qdb_fill_stream_finish(stream), 0);
    // the grid is over
    assert_ne!(qdb_fill_stream_next(stream, output), HAS_OUTPUT);
    actual.extend(rows_of(output));
    let expected: Vec<Row> = case.expected().into_iter().flatten().collect();
    assert_eq!(actual, expected);
    qdb_batch_destroy(output);
    assert_eq!(qdb_fill_renew_stream(stream, i64::MAX), 0);
    qdb_fill_destroy_stream(stream);
    qdb_fill_destroy_spec(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn an_entry_point_tells_the_cell_that_failed() {
    let mut case = case(&[(SqlType::LONG, Fill::Previous(1))], 0);
    case.relation.rows[1][0] = failed(9);
    let rng = &mut StdRng::seed_from_u64(5);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let columns = descriptions(&case);
    let constants = case
        .relation
        .batch(std::slice::from_ref(&case.constants), rng);
    let spec = address(qdb_fill_create_spec(columns.as_ptr(), 2, 0, allocator));
    let row = constants.descs.as_ptr();
    let stream = address(qdb_fill_create_stream(spec, allocator));
    assert_eq!(qdb_fill_stream_set_constants(stream, row, 2), 0);
    let output: *mut Held<RowBatch> = address(qdb_batch_create(allocator));
    let batch = case.relation.batch(&case.relation.rows, rng);
    let input = input(&batch, case.relation.rows.len());
    assert_eq!(qdb_fill_stream_push(stream, &input, output), FAILED);
    let error: *mut crate::kernel::expr::errors::CellError =
        address(qdb_fill_stream_failure(stream));
    // SAFETY: the error lies in the stream.
    assert_eq!(unsafe { ((*error).row, (*error).position) }, (1, 9));
    qdb_batch_destroy(output);
    qdb_fill_destroy_stream(stream);
    qdb_fill_destroy_spec(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn an_entry_point_returns_errors() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let create = |fill: i32, ty: SqlType| {
        let columns = [
            FillDesc {
                ty: SqlType::TIMESTAMP_MICRO.code(),
                fill: 0,
                source: 0,
            },
            FillDesc { ty: ty.code(), fill, source: 0 },
        ];
        assert_eq!(
            qdb_fill_create_spec(columns.as_ptr(), 2, 0, allocator),
            FAILED_CALL
        );
        failure_message()
    };
    assert_eq!(create(7, SqlType::LONG), "native FILL: no fill 7");
    assert_eq!(
        create(4, SqlType::UUID),
        "native FILL: no FILL of the UUID column 1 by Linear"
    );
    assert_eq!(
        create(0, SqlType::LONG),
        "native FILL: no FILL of the LONG column 1 by Bucket"
    );
    assert_eq!(qdb_fill_stream_next(null_mut(), null_mut()), FAILED_CALL);
}

#[test]
fn kept_fill_stream_and_keyed_reopen_across_executions() {
    let rng = &mut StdRng::seed_from_u64(11);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // 1. Reuse a kept FillStream across executions with renew(0) and renew(i64::MAX).
    let s_types = [
        (SqlType::LONG, Fill::Previous(1)),
        (SqlType::DOUBLE, Fill::Linear),
    ];
    let c0 = case(&s_types, 0);
    let s_cols = descriptions(&c0);
    let s_spec = address(qdb_fill_create_spec(s_cols.as_ptr(), 3, 0, allocator));
    let stream = address(qdb_fill_create_stream(s_spec, allocator));
    let output: *mut Held<RowBatch> = address(qdb_batch_create(allocator));
    for (run, excess) in [0i64, 0, i64::MAX, 0].into_iter().enumerate() {
        let mut c = Case::new(&s_types, 0, 1, 6 + run * 4, 65, rng);
        c.is_data_first = false;
        c.relation.rows.sort_by_key(line_of);
        c.lines = Some(8 + run * 4);
        for row in &mut c.relation.rows {
            for (cell, &ty) in row.iter_mut().zip(&c.relation.types) {
                if is_failed(cell) {
                    *cell = null_of(ty);
                }
            }
        }
        if c.relation.rows.is_empty() {
            continue;
        }
        let constants = c.relation.batch(std::slice::from_ref(&c.constants), rng);
        assert_eq!(
            qdb_fill_stream_set_constants(stream, constants.descs.as_ptr(), 3),
            0
        );
        let batch = c.relation.batch(&c.relation.rows, rng);
        let inp = input(&batch, c.relation.rows.len());
        assert_eq!(qdb_fill_stream_push(stream, &inp, output), EVALUATE);
        let mut first = 0;
        assert_eq!(qdb_fill_stream_first_bucket(stream, &mut first), 0);
        assert_eq!(qdb_fill_stream_lay_grid(stream, &grid(&c)), 0);
        let mut actual = vec![];
        let mut progress = qdb_fill_stream_push(stream, &inp, output);
        actual.extend(rows_of(output));
        while progress == HAS_OUTPUT {
            progress = qdb_fill_stream_next(stream, output);
            actual.extend(rows_of(output));
        }
        assert_eq!(qdb_fill_stream_finish(stream), 0);
        loop {
            let p = qdb_fill_stream_next(stream, output);
            actual.extend(rows_of(output));
            if p != HAS_OUTPUT {
                break;
            }
        }
        let expected: Vec<Row> = c.expected().into_iter().flatten().collect();
        assert_eq!(c.plain(actual), c.plain(expected));
        assert_eq!(qdb_fill_renew_stream(stream, excess), 0);
    }
    qdb_fill_destroy_stream(stream);
    qdb_fill_destroy_spec(s_spec);

    // 2. Reuse a kept FillDriver and FillReader across executions with different sizes.
    let k_types = [
        (SqlType::LONG, Fill::Key),
        (SqlType::DOUBLE, Fill::Linear),
        (SqlType::VARCHAR, Fill::Previous(3)),
    ];
    let k0 = case(&k_types, 1);
    let k_cols = descriptions(&k0);
    let k_spec = address(qdb_fill_create_spec(k_cols.as_ptr(), 4, 0, allocator));
    let driver = address(qdb_fill_create_driver(k_spec, allocator));
    let reader = address(qdb_fill_create_reader(k_spec, allocator));
    for (groups, lines, excess) in [(3u64, 10usize, 0i64), (20, 25, i64::MAX), (5, 12, 0)] {
        let mut c = Case::new(&k_types, 1, groups, lines, 75, rng);
        c.is_data_first = false;
        c.lines = Some(lines + 2);
        for row in &mut c.relation.rows {
            for (cell, &ty) in row.iter_mut().zip(&c.relation.types) {
                if is_failed(cell) {
                    *cell = null_of(ty);
                }
            }
        }
        let constants = c.relation.batch(std::slice::from_ref(&c.constants), rng);
        let filling = address(qdb_fill_create(
            k_spec,
            allocator,
            constants.descs.as_ptr(),
            4,
            1,
        ));
        let batch = c.relation.batch(&c.relation.rows, rng);
        assert_eq!(
            qdb_fill_push(filling, driver, &input(&batch, c.relation.rows.len())),
            NEEDS_INPUT
        );
        assert_eq!(qdb_fill_finish(filling, driver), 0);
        assert_eq!(qdb_fill_lay_grid(filling, &grid(&c)), 0);
        loop {
            let tasks = qdb_fill_next_round(filling, driver);
            assert!(tasks >= 0, "{}", failure_message());
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                assert_eq!(qdb_fill_merge(filling, driver, task), 0);
            }
        }
        let parts = qdb_fill_parts(filling);
        assert!(parts >= 1);
        let mut actual = vec![];
        for part in 0..parts {
            assert_eq!(qdb_fill_reader_begin(reader, filling, part), 0);
            loop {
                let p = qdb_fill_reader_next(reader, filling, output);
                actual.extend(rows_of(output));
                if p != HAS_OUTPUT {
                    break;
                }
            }
        }
        let expected: Vec<Row> = c.expected().into_iter().flatten().collect();
        assert_eq!(c.plain(actual), c.plain(expected));
        qdb_fill_destroy(filling, driver);
        assert_eq!(qdb_fill_renew_driver(driver, excess), 0);
        assert_eq!(qdb_fill_renew_reader(reader, excess), 0);
    }
    qdb_batch_destroy(output);
    qdb_fill_destroy_reader(reader);
    qdb_fill_destroy_driver(driver);
    qdb_fill_destroy_spec(k_spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn kept_filling_reopen_recycle_oom_and_ffi_validation() {
    let rng = &mut StdRng::seed_from_u64(19);
    let tas = TestAllocatorState::new().with_memory_tracker();
    let allocator = &tas.allocator();

    let types = [
        (SqlType::LONG, Fill::Key),
        (SqlType::VARCHAR, Fill::Constant),
        (SqlType::DOUBLE, Fill::Linear),
        (SqlType::VARCHAR, Fill::Previous(4)),
    ];
    let c0 = case(&types, 1);
    let cols = descriptions(&c0);
    let spec = address(qdb_fill_create_spec(cols.as_ptr(), 5, 0, allocator));
    let driver0 = address(qdb_fill_create_driver(spec, allocator));
    let driver1 = address(qdb_fill_create_driver(spec, allocator));
    let reader = address(qdb_fill_create_reader(spec, allocator));
    let output: *mut Held<RowBatch> = address(qdb_batch_create(allocator));

    let long_const = "z".repeat(400);
    let constant_vals: [Option<&str>; 5] = [
        Some("alpha"),
        Some(""),
        Some(long_const.as_str()),
        None,
        Some("omega"),
    ];
    let first_consts = c0.relation.batch(std::slice::from_ref(&c0.constants), rng);
    let filling = address(qdb_fill_create(
        spec,
        allocator,
        first_consts.descs.as_ptr(),
        5,
        1,
    ));
    first_consts.end();

    for (run, (drivers, renew_driver, excess)) in [
        (1i32, true, 0i64),
        (2, false, 0), // recycle -> reopen -> push WITHOUT renew_driver (proves spare clears!)
        (1, true, i64::MAX),
        (2, true, 0),
        (1, false, 0),
    ]
    .into_iter()
    .enumerate()
    {
        let mut c = Case::new(&types, 1, 4 + run as u64, 12 + run * 3, 60, rng);
        c.is_data_first = false;
        c.lines = Some(14 + run * 3);
        c.constants[2] = constant_vals[run].map(|s| s.as_bytes().to_vec());
        for row in &mut c.relation.rows {
            for (cell, &ty) in row.iter_mut().zip(&c.relation.types) {
                if is_failed(cell) {
                    *cell = null_of(ty);
                }
            }
        }
        let constants = c.relation.batch(std::slice::from_ref(&c.constants), rng);
        assert_eq!(
            qdb_fill_reopen(filling, constants.descs.as_ptr(), 5, drivers),
            0,
            "{}",
            failure_message()
        );
        constants.end();

        let mid = c.relation.rows.len() / 2;
        if drivers == 1 {
            let batch = c.relation.batch(&c.relation.rows, rng);
            assert_eq!(
                qdb_fill_push(filling, driver0, &input(&batch, c.relation.rows.len())),
                NEEDS_INPUT
            );
            batch.end();
            assert_eq!(qdb_fill_finish(filling, driver0), 0);
        } else {
            let b0 = c.relation.batch(&c.relation.rows[..mid], rng);
            let b1 = c.relation.batch(&c.relation.rows[mid..], rng);
            assert_eq!(
                qdb_fill_push(filling, driver0, &input(&b0, mid)),
                NEEDS_INPUT
            );
            let inp1 = InputDesc {
                first_token: mid as i64,
                ..input(&b1, c.relation.rows.len() - mid)
            };
            assert_eq!(qdb_fill_push(filling, driver1, &inp1), NEEDS_INPUT);
            b0.end();
            b1.end();
            assert_eq!(qdb_fill_finish(filling, driver0), 0);
            assert_eq!(qdb_fill_finish(filling, driver1), 0);
        }
        assert_eq!(qdb_fill_lay_grid(filling, &grid(&c)), 0);
        loop {
            let tasks = qdb_fill_next_round(filling, driver0);
            assert!(tasks >= 0, "{}", failure_message());
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                assert_eq!(qdb_fill_merge(filling, driver0, task), 0);
            }
        }
        let parts = qdb_fill_parts(filling);
        assert!(parts >= 1);
        let mut actual = vec![];
        for part in 0..parts {
            assert_eq!(qdb_fill_reader_begin(reader, filling, part), 0);
            loop {
                let p = qdb_fill_reader_next(reader, filling, output);
                actual.extend(rows_of(output));
                if p != HAS_OUTPUT {
                    break;
                }
            }
        }
        let expected: Vec<Row> = c.expected().into_iter().flatten().collect();
        assert_eq!(c.plain(actual), c.plain(expected), "run {run}");

        qdb_fill_recycle(filling, driver0);
        assert_eq!(qdb_fill_renew(filling, excess), 0);
        if renew_driver {
            assert_eq!(qdb_fill_renew_driver(driver0, excess), 0);
        }
        assert_eq!(qdb_fill_renew_driver(driver1, i64::MAX), 0);
        assert_eq!(qdb_fill_renew_reader(reader, excess), 0);
    }

    // Mid-query OOM followed by recycle + renew + clean reuse on the same `Filling`.
    let mut big = Case::new(&types, 1, 20, 60, 80, rng);
    big.is_data_first = false;
    big.lines = Some(62);
    big.constants[2] = Some(b"after_oom".to_vec());
    for row in &mut big.relation.rows {
        for (cell, &ty) in row.iter_mut().zip(&big.relation.types) {
            if is_failed(cell) {
                *cell = null_of(ty);
            }
        }
    }
    let big_consts = big
        .relation
        .batch(std::slice::from_ref(&big.constants), rng);
    assert_eq!(qdb_fill_reopen(filling, big_consts.descs.as_ptr(), 5, 1), 0);
    let big_batch = big.relation.batch(&big.relation.rows, rng);
    tas.set_tracker_limit(tas.tracker_used() + 512);
    assert_eq!(
        qdb_fill_push(
            filling,
            driver0,
            &input(&big_batch, big.relation.rows.len())
        ),
        FAILED_CALL
    );
    tas.set_tracker_limit(usize::MAX);
    qdb_fill_recycle(filling, driver0);
    assert_eq!(qdb_fill_renew(filling, i64::MAX), 0);
    assert_eq!(qdb_fill_renew_driver(driver0, i64::MAX), 0);
    // Clean recovery on the same `Filling` after OOM.
    assert_eq!(qdb_fill_reopen(filling, big_consts.descs.as_ptr(), 5, 1), 0);
    assert_eq!(
        qdb_fill_push(
            filling,
            driver0,
            &input(&big_batch, big.relation.rows.len())
        ),
        NEEDS_INPUT
    );
    big_consts.end();
    big_batch.end();
    assert_eq!(qdb_fill_finish(filling, driver0), 0);
    assert_eq!(qdb_fill_lay_grid(filling, &grid(&big)), 0);
    loop {
        let tasks = qdb_fill_next_round(filling, driver0);
        assert!(tasks >= 0, "{}", failure_message());
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            assert_eq!(qdb_fill_merge(filling, driver0, task), 0);
        }
    }
    let mut recovered = vec![];
    for part in 0..qdb_fill_parts(filling) {
        assert_eq!(qdb_fill_reader_begin(reader, filling, part), 0);
        loop {
            let p = qdb_fill_reader_next(reader, filling, output);
            recovered.extend(rows_of(output));
            if p != HAS_OUTPUT {
                break;
            }
        }
    }
    let expected: Vec<Row> = big.expected().into_iter().flatten().collect();
    assert_eq!(big.plain(recovered), big.plain(expected));

    // Invalid FFI inputs: negative drivers, negative excess, null handles.
    assert_eq!(qdb_fill_reopen(filling, null(), 0, -1), FAILED_CALL);
    assert_eq!(qdb_fill_reopen(null_mut(), null(), 0, 1), FAILED_CALL);
    assert_eq!(qdb_fill_set_output_drivers(filling, -1), FAILED_CALL);
    assert_eq!(qdb_fill_set_output_drivers(null_mut(), 2), FAILED_CALL);
    assert_eq!(qdb_fill_renew(filling, -1), FAILED_CALL);
    assert_eq!(qdb_fill_renew(null_mut(), 0), FAILED_CALL);
    assert_eq!(qdb_fill_renew_driver(driver0, -1), FAILED_CALL);
    assert_eq!(qdb_fill_renew_driver(null_mut(), 0), FAILED_CALL);
    assert_eq!(qdb_fill_renew_reader(reader, -1), FAILED_CALL);
    assert_eq!(qdb_fill_renew_reader(null_mut(), 0), FAILED_CALL);
    assert_eq!(qdb_fill_renew_stream(null_mut(), -1), FAILED_CALL);
    qdb_fill_recycle(null_mut(), null_mut());
    qdb_fill_recycle(filling, null_mut());
    qdb_fill_destroy(null_mut(), null_mut());

    qdb_batch_destroy(output);
    qdb_fill_destroy_reader(reader);
    qdb_fill_destroy(filling, driver0);
    qdb_fill_destroy_driver(driver0);
    qdb_fill_destroy_driver(driver1);
    qdb_fill_destroy_spec(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn unkeyed_parallel_ffi_lifecycle_and_output_drivers() {
    let rng = &mut StdRng::seed_from_u64(29);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    let types = [
        (SqlType::LONG, Fill::Previous(1)),
        (SqlType::DOUBLE, Fill::Linear),
        (SqlType::VARCHAR, Fill::Constant),
    ];
    let c0 = case(&types, 0);
    let cols = descriptions(&c0);
    let spec = address(qdb_fill_create_spec(cols.as_ptr(), 4, 0, allocator));
    let driver = address(qdb_fill_create_driver(spec, allocator));
    let reader = address(qdb_fill_create_reader(spec, allocator));
    let output: *mut Held<RowBatch> = address(qdb_batch_create(allocator));

    let mut c = Case::new(&types, 0, 1, 0, 0, rng);
    c.is_data_first = false;
    c.lines = Some(35_000);
    c.constants[3] = Some(b"const_ffi".to_vec());
    c.relation.rows = vec![
        vec![
            long(bucket(100)),
            long(10),
            Some(1.0f64.to_le_bytes().to_vec()),
            Some(b"a".to_vec()),
        ],
        vec![
            long(bucket(20_000)),
            long(20),
            Some(41.0f64.to_le_bytes().to_vec()),
            Some(b"b".to_vec()),
        ],
    ];
    let consts = c.relation.batch(std::slice::from_ref(&c.constants), rng);
    // Open with 1 input driver, then set 4 output drivers so expansion splits across workers.
    let filling = address(qdb_fill_create(
        spec,
        allocator,
        consts.descs.as_ptr(),
        4,
        1,
    ));
    consts.end();
    let batch = c.relation.batch(&c.relation.rows, rng);
    assert_eq!(
        qdb_fill_push(filling, driver, &input(&batch, c.relation.rows.len())),
        NEEDS_INPUT
    );
    batch.end();
    assert_eq!(qdb_fill_finish(filling, driver), 0);
    assert_eq!(qdb_fill_set_output_drivers(filling, 4), 0);
    assert_eq!(qdb_fill_lay_grid(filling, &grid(&c)), 0);
    loop {
        let tasks = qdb_fill_next_round(filling, driver);
        assert!(tasks >= 0, "{}", failure_message());
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            assert_eq!(qdb_fill_merge(filling, driver, task), 0);
        }
    }
    let parts = qdb_fill_parts(filling);
    assert!(
        parts >= 2,
        "expected >= 2 parts for 35k unkeyed expansion, got {parts}"
    );
    let mut actual = vec![];
    for part in 0..parts {
        assert_eq!(qdb_fill_reader_begin(reader, filling, part), 0);
        loop {
            let p = qdb_fill_reader_next(reader, filling, output);
            actual.extend(rows_of(output));
            if p != HAS_OUTPUT {
                break;
            }
        }
    }
    assert_eq!(actual.len(), 35_000);
    let tas_stream = TestAllocatorState::new();
    let expected = c.stream(BATCH_ROWS, rng, &tas_stream).unwrap().unwrap();
    let expected = c.plain(expected);
    assert_eq!(tas_stream.rss_mem_used(), 0);
    assert_eq!(c.plain(actual), expected);

    // Recycle, renew, and reopen with 1 output driver -> collapses back to 1 part.
    qdb_fill_recycle(filling, driver);
    assert_eq!(qdb_fill_renew(filling, 0), 0);
    assert_eq!(qdb_fill_renew_driver(driver, 0), 0);
    assert_eq!(qdb_fill_renew_reader(reader, 0), 0);
    let consts2 = c.relation.batch(std::slice::from_ref(&c.constants), rng);
    assert_eq!(qdb_fill_reopen(filling, consts2.descs.as_ptr(), 4, 1), 0);
    consts2.end();
    let batch2 = c.relation.batch(&c.relation.rows, rng);
    assert_eq!(
        qdb_fill_push(filling, driver, &input(&batch2, c.relation.rows.len())),
        NEEDS_INPUT
    );
    batch2.end();
    assert_eq!(qdb_fill_finish(filling, driver), 0);
    assert_eq!(qdb_fill_set_output_drivers(filling, 1), 0);
    assert_eq!(qdb_fill_lay_grid(filling, &grid(&c)), 0);
    loop {
        let tasks = qdb_fill_next_round(filling, driver);
        assert!(tasks >= 0, "{}", failure_message());
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            assert_eq!(qdb_fill_merge(filling, driver, task), 0);
        }
    }
    assert_eq!(qdb_fill_parts(filling), 1);
    let mut actual2 = vec![];
    assert_eq!(qdb_fill_reader_begin(reader, filling, 0), 0);
    loop {
        let p = qdb_fill_reader_next(reader, filling, output);
        actual2.extend(rows_of(output));
        if p != HAS_OUTPUT {
            break;
        }
    }
    assert_eq!(c.plain(actual2), expected);

    // 5f: Hostile qdb_fill_set_output_drivers inputs (0, i32::MAX, i32::MIN, after lay_grid/next_round)
    // and verify recycle/renew resets output_drivers back to open drivers.
    // Calling after grid is laid / next_round must fail cleanly!
    assert_eq!(qdb_fill_set_output_drivers(filling, 4), FAILED_CALL);
    assert!(
        failure_message().contains("output drivers cannot be set after grid is laid"),
        "unexpected message: {}",
        failure_message()
    );
    assert_eq!(qdb_fill_set_output_drivers(filling, i32::MIN), FAILED_CALL);

    // Recycle + renew without calling set_output_drivers resets output_drivers to open drivers (1).
    qdb_fill_recycle(filling, driver);
    assert_eq!(qdb_fill_renew(filling, 0), 0);
    assert_eq!(qdb_fill_renew_driver(driver, 0), 0);
    assert_eq!(qdb_fill_renew_reader(reader, 0), 0);
    let consts3 = c.relation.batch(std::slice::from_ref(&c.constants), rng);
    assert_eq!(qdb_fill_reopen(filling, consts3.descs.as_ptr(), 4, 1), 0);
    consts3.end();
    // drivers = 0 clamps to 1, drivers = i32::MAX is capped cleanly by MAX_PARTS, i32::MIN fails.
    assert_eq!(qdb_fill_set_output_drivers(filling, i32::MIN), FAILED_CALL);
    assert_eq!(qdb_fill_set_output_drivers(filling, i32::MAX), 0);
    assert_eq!(qdb_fill_set_output_drivers(filling, 0), 0);
    let batch3 = c.relation.batch(&c.relation.rows, rng);
    assert_eq!(
        qdb_fill_push(filling, driver, &input(&batch3, c.relation.rows.len())),
        NEEDS_INPUT
    );
    batch3.end();
    assert_eq!(qdb_fill_finish(filling, driver), 0);
    assert_eq!(qdb_fill_lay_grid(filling, &grid(&c)), 0);
    // Reject set_output_drivers immediately after lay_grid (even before next_round!).
    assert_eq!(qdb_fill_set_output_drivers(filling, 4), FAILED_CALL);
    assert!(
        failure_message().contains("output drivers cannot be set after grid is laid"),
        "unexpected message: {}",
        failure_message()
    );
    loop {
        let tasks = qdb_fill_next_round(filling, driver);
        assert!(tasks >= 0, "{}", failure_message());
        if tasks == 0 {
            break;
        }
        // Also reject set_output_drivers mid-merge.
        assert_eq!(qdb_fill_set_output_drivers(filling, 2), FAILED_CALL);
        for task in 0..tasks {
            assert_eq!(qdb_fill_merge(filling, driver, task), 0);
        }
    }
    // drivers = 0 clamped to 1 -> collapsed to 1 part.
    assert_eq!(qdb_fill_parts(filling), 1);

    // Now test drivers = i32::MAX before lay_grid -> caps safely, produces exact output, and
    // recycle + renew resets output_drivers back to 1 on the next run!
    qdb_fill_recycle(filling, driver);
    assert_eq!(qdb_fill_renew(filling, 0), 0);
    assert_eq!(qdb_fill_renew_driver(driver, 0), 0);
    assert_eq!(qdb_fill_renew_reader(reader, 0), 0);
    let consts4 = c.relation.batch(std::slice::from_ref(&c.constants), rng);
    assert_eq!(qdb_fill_reopen(filling, consts4.descs.as_ptr(), 4, 1), 0);
    consts4.end();
    assert_eq!(qdb_fill_set_output_drivers(filling, i32::MAX), 0);
    let batch4 = c.relation.batch(&c.relation.rows, rng);
    assert_eq!(
        qdb_fill_push(filling, driver, &input(&batch4, c.relation.rows.len())),
        NEEDS_INPUT
    );
    batch4.end();
    assert_eq!(qdb_fill_finish(filling, driver), 0);
    assert_eq!(qdb_fill_lay_grid(filling, &grid(&c)), 0);
    loop {
        let tasks = qdb_fill_next_round(filling, driver);
        assert!(tasks >= 0, "{}", failure_message());
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            assert_eq!(qdb_fill_merge(filling, driver, task), 0);
        }
    }
    let capped_parts = qdb_fill_parts(filling);
    assert!(
        capped_parts >= 2,
        "expected >= 2 parts for i32::MAX output drivers, got {capped_parts}"
    );
    let mut actual4 = vec![];
    for part in 0..capped_parts {
        assert_eq!(qdb_fill_reader_begin(reader, filling, part), 0);
        loop {
            let p = qdb_fill_reader_next(reader, filling, output);
            actual4.extend(rows_of(output));
            if p != HAS_OUTPUT {
                break;
            }
        }
    }
    assert_eq!(c.plain(actual4), expected);

    // Recycle directly (without renew or reopen) resets output_drivers back to open drivers (1).
    qdb_fill_recycle(filling, driver);
    assert_eq!(qdb_fill_renew_driver(driver, 0), 0);
    assert_eq!(qdb_fill_renew_reader(reader, 0), 0);
    let batch5 = c.relation.batch(&c.relation.rows, rng);
    assert_eq!(
        qdb_fill_push(filling, driver, &input(&batch5, c.relation.rows.len())),
        NEEDS_INPUT
    );
    batch5.end();
    assert_eq!(qdb_fill_finish(filling, driver), 0);
    assert_eq!(qdb_fill_lay_grid(filling, &grid(&c)), 0);
    loop {
        let tasks = qdb_fill_next_round(filling, driver);
        assert!(tasks >= 0, "{}", failure_message());
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            assert_eq!(qdb_fill_merge(filling, driver, task), 0);
        }
    }
    assert_eq!(qdb_fill_parts(filling), 1);
    let mut actual5 = vec![];
    assert_eq!(qdb_fill_reader_begin(reader, filling, 0), 0);
    loop {
        let p = qdb_fill_reader_next(reader, filling, output);
        actual5.extend(rows_of(output));
        if p != HAS_OUTPUT {
            break;
        }
    }
    assert_eq!(c.plain(actual5), expected);

    qdb_batch_destroy(output);
    qdb_fill_destroy_reader(reader);
    qdb_fill_destroy(filling, driver);
    qdb_fill_destroy_driver(driver);
    qdb_fill_destroy_spec(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}
