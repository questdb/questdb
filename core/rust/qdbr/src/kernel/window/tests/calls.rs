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

use crate::allocator::{QdbAllocator, TestAllocatorState};
use crate::kernel::boundary::failure_message;
use crate::kernel::expr::types::SqlType;
use crate::kernel::fixtures::calls::*;
use crate::kernel::fixtures::*;
use crate::kernel::held::{qdb_batch_create, qdb_batch_destroy, Held, TypedColumn};
use crate::kernel::row_store::RowBatch;
use crate::kernel::sort::keys::KeyDesc;
use crate::kernel::window::create::Family;
use crate::kernel::window::ffi::*;
use rand::rngs::StdRng;
use rand::SeedableRng;

use std::ptr::null;

const HAS_OUTPUT: i64 = 1;
const FAILED: i64 = 4;
const ROWS: usize = 300;
static KEY: TypedColumn = TypedColumn { column: 0, ty: SqlType::INT.code() };
static KEPT: [KeptDesc; 3] = [
    KeptDesc { column: 1, ty: SqlType::LONG.code(), is_output: 1 },
    KeptDesc {
        column: 2,
        ty: SqlType::SYMBOL.code(),
        is_output: 1,
    },
    KeptDesc { column: 0, ty: SqlType::INT.code(), is_output: 1 },
];
/// The kept columns that the calls read.
static ARGS: [u32; 2] = [1, 0];
static OFFSET: [i64; 1] = [2];

/// `lag(symbol, 2)` and `max(long)`, which looks at three rows.
fn calls() -> [CallDesc; 2] {
    let lag = CallDesc {
        family: family("LAG") as i32,
        result: SqlType::SYMBOL.code(),
        args: &raw const ARGS[0],
        arg_count: 1,
        params: OFFSET.as_ptr(),
        param_count: 1,
        lo: [0; 4],
        hi: [0; 4],
        frame_mode: 0, // Rows
        lo_kind: 0,    // UnboundedPreceding
        hi_kind: 2,    // CurrentRow
        exclusion: 0,  // NoOthers
        is_ignoring_nulls: 0,
        order: 0,
        position: 21,
    };
    let max = CallDesc {
        family: family("MAX") as i32,
        result: SqlType::LONG.code(),
        args: &raw const ARGS[1],
        params: null(),
        param_count: 0,
        lo: [2, 0, 0, 0],
        lo_kind: 1, // Preceding
        ..lag
    };
    [lag, max]
}

fn family(name: &str) -> i64 {
    qdb_window_family(name.as_ptr(), name.len() as i64)
}

/// The windows of [`calls`] by the INT, in the order of the input or by the LONG.
fn with_description<T>(is_sorted: bool, run: impl FnOnce(&SpecDesc) -> T) -> T {
    let calls = calls();
    let key = KeyDesc {
        column: 0,
        ty: SqlType::LONG.code(),
        ..KeyDesc::default()
    };
    let order = OrderDesc {
        keys: &key,
        key_count: is_sorted as i64,
        delivered_keys: 0,
        has_exact_peers: 0,
    };
    run(&SpecDesc {
        keys: &KEY,
        key_count: 1,
        kept: KEPT.as_ptr(),
        kept_count: 3,
        orders: &order,
        order_count: 1,
        calls: calls.as_ptr(),
        call_count: 2,
        time: -1,
    })
}

/// Rows of an INT, a LONG without duplicates and a SYMBOL.
fn relation(rng: &mut StdRng) -> Relation {
    let row = |row: usize| {
        let text = value(SqlType::SYMBOL, row as u64 % 11, false);
        vec![
            value(SqlType::INT, row as u64 % 5, false),
            long((row * 7919 % 1009) as i64),
            text,
        ]
    };
    let types = vec![SqlType::INT, SqlType::LONG, SqlType::SYMBOL];
    Relation::new(types, (0..ROWS).map(row).collect(), 1, rng)
}

/// The rows of `relation`, each the kept columns and the results.
fn expected(relation: &Relation, is_sorted: bool) -> Vec<Row> {
    let number = |row: usize| {
        i64::from_le_bytes(
            relation.rows[row][1]
                .as_deref()
                .unwrap()
                .try_into()
                .unwrap(),
        )
    };
    let result = |row: usize| {
        let mut own: Vec<usize> = (0..ROWS)
            .filter(|&other| relation.rows[other][0] == relation.rows[row][0])
            .collect();
        if is_sorted {
            own.sort_by_key(|&row| number(row));
        }
        let at = own.iter().position(|&other| other == row).unwrap();
        let lag = at
            .checked_sub(2)
            .and_then(|at| relation.rows[own[at]][2].clone());
        let max = own[at.saturating_sub(2)..=at]
            .iter()
            .map(|&row| number(row))
            .max()
            .unwrap();
        let own = |column: usize| relation.rows[row][column].clone();
        vec![own(1), own(2), own(0), lag, long(max)]
    };
    (0..ROWS).map(result).collect()
}

fn input_of(batch: &Batch, rows: usize) -> InputDesc {
    InputDesc {
        columns: batch.descs.as_ptr(),
        column_count: 3,
        rows: rows as i64,
        first_token: 5,
        lasting: null(),
        owners: null(),
    }
}

#[test]
fn a_window_runs_through_the_entry_points() {
    let mut rng = StdRng::seed_from_u64(1);
    let relation = relation(&mut rng);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let allocator: *const QdbAllocator = &allocator;
    let spec = address(with_description(true, |desc| {
        qdb_window_create_spec(desc, allocator)
    }));
    assert_eq!(qdb_window_is_stream(spec), 0);
    let execution = address(qdb_window_create(spec, allocator, ROWS as i64, 0));
    let driver = address(qdb_window_create_driver(spec, allocator));
    let batch = relation.batch(&relation.rows, &mut rng);
    let pushed = qdb_window_push(execution, driver, &input_of(&batch, ROWS));
    assert_eq!(pushed, NEEDS_INPUT, "{}", failure_message());
    batch.end();
    assert_eq!(qdb_window_failure(driver), 0);
    assert_eq!(qdb_window_finish(execution, driver), 0);
    let symbols = relation.symbols();
    let symbols = [0, symbols[2], 0];
    assert_eq!(qdb_window_parts(execution), FAILED_CALL);
    loop {
        let calls = qdb_window_next_round(execution, symbols.as_ptr(), 3);
        assert_ne!(calls, FAILED_CALL, "{}", failure_message());
        if calls == 0 {
            break;
        }
        for call in 0..calls {
            assert_eq!(
                qdb_window_run(execution, driver, call),
                0,
                "{}",
                failure_message()
            );
        }
    }
    qdb_window_destroy_driver(driver);
    let outputs = [0u32, 1, 2, 3, 4];
    let reader = address(qdb_window_create_reader(
        spec,
        allocator,
        outputs.as_ptr(),
        5,
    ));
    let output: *mut Held<RowBatch> = address(qdb_batch_create(allocator));
    let mut rows = vec![];
    for part in 0..qdb_window_parts(execution) {
        assert_eq!(qdb_window_reader_begin(reader, execution, part), 0);
        while qdb_window_reader_next(reader, execution, output) == HAS_OUTPUT {
            rows.extend(rows_of(output));
        }
        rows.extend(rows_of(output));
    }
    assert_eq!(rows, expected(&relation, true));
    qdb_batch_destroy(output);
    qdb_window_destroy_reader(reader);
    qdb_window_destroy(execution);
    qdb_window_destroy_spec(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// The rows that a call of the stream wrote. A stream does not tell the dictionary of a result,
/// which is that of the caller's argument.
fn streamed(output: *const Held<RowBatch>, relation: &Relation) -> Vec<Row> {
    // SAFETY: the batch is live.
    let batch = &unsafe { &*output }.value;
    let mut columns = batch.columns().to_vec();
    assert_eq!(columns[3].symbols, 0);
    columns[3].symbols = relation.symbols()[2];
    read(&columns, batch.rows())
}

#[test]
fn a_stream_runs_through_the_entry_points() {
    let mut rng = StdRng::seed_from_u64(2);
    let mut relation = relation(&mut rng);
    let expected = expected(&relation, false);
    relation.rows[290][1] = failed(33);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let allocator: *const QdbAllocator = &allocator;
    let spec = address(with_description(false, |desc| {
        qdb_window_create_spec(desc, allocator)
    }));
    assert_eq!(qdb_window_is_stream(spec), 1);
    let mut rows = vec![];
    for batches in [
        vec![0..200, 200..ROWS],
        (0..ROWS).map(|row| row..row + 1).collect(),
    ] {
        let stream = address(qdb_stream_window_create(spec, allocator, 1, 0));
        let output: *mut Held<RowBatch> = address(qdb_batch_create(allocator));
        assert_eq!(qdb_stream_window_begin(stream, 0, 0), 0);
        rows.clear();
        for own in batches {
            let batch = relation.batch(&relation.rows[own.clone()], &mut rng);
            let mut progress =
                qdb_stream_window_push(stream, 0, &input_of(&batch, own.len()), output);
            while progress == HAS_OUTPUT {
                rows.extend(streamed(output, &relation));
                progress = qdb_stream_window_next(stream, 0, output);
            }
            if own.contains(&290) {
                assert_eq!(progress, FAILED);
                // SAFETY: the batch is live.
                let failure = unsafe { &*output }.value.failure();
                assert_eq!(failure.unwrap().position, 33);
                break;
            }
            assert_eq!(progress, NEEDS_INPUT, "{}", failure_message());
            rows.extend(streamed(output, &relation));
            batch.end();
        }
        // the stream takes no batch after that
        let batch = relation.batch(&relation.rows[..1], &mut rng);
        assert_eq!(
            qdb_stream_window_push(stream, 0, &input_of(&batch, 1), output),
            FAILED_CALL
        );
        assert_eq!(rows, expected[..290]);
        qdb_batch_destroy(output);
        qdb_stream_window_destroy(stream);
    }
    qdb_window_destroy_spec(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn descriptions_that_are_wrong_are_errors() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let allocator: *const QdbAllocator = &allocator;
    let check = |change: &dyn Fn(&mut SpecDesc), message: &str| {
        let result = with_description(true, |desc| {
            let mut desc = *desc;
            change(&mut desc);
            qdb_window_create_spec(&desc, allocator)
        });
        assert_eq!(result, FAILED_CALL);
        assert!(failure_message().contains(message), "{}", failure_message());
    };
    check(
        &|desc| desc.kept_count = -1,
        "kept column count must not be negative",
    );
    check(&|desc| desc.kept = null(), "kept column pointer is null");
    check(
        &|desc| desc.kept_count = 1,
        "a call of a column that the rows do not keep",
    );
    check(&|desc| desc.order_count = 0, "a call over no order");
    check(
        &|desc| desc.time = 3,
        "a RANGE frame of a column that the rows do not keep",
    );
    let wrong = |change: &dyn Fn(&mut CallDesc), message: &str| {
        let mut calls = calls();
        change(&mut calls[1]);
        check(&|desc| desc.calls = calls.as_ptr(), message);
    };
    wrong(&|call| call.family = 99, "no window function 99");
    wrong(&|call| call.lo_kind = 4, "invalid frame bounds");
    wrong(&|call| call.frame_mode = 9, "invalid frame mode");
    wrong(&|call| call.exclusion = 9, "invalid frame exclusion");
    wrong(&|call| call.order = -1, "order must not be negative");
    assert_eq!(qdb_window_create_spec(null(), allocator), FAILED_CALL);
    assert_eq!(qdb_window_is_stream(null()), FAILED_CALL);
    assert_eq!(qdb_window_next_round(null(), null(), 0), FAILED_CALL);
    assert_eq!((family("RANK"), family("rank")), (Family::Rank as i64, -1));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn window_free_part_ffi_handles_errors_pre_completion_and_partial_teardown() {
    // Null handle checks across all three FFI entry points.
    assert_eq!(qdb_window_free_parts(null()), FAILED_CALL);
    assert_eq!(qdb_window_part_bytes(null()), FAILED_CALL);
    assert_eq!(qdb_window_free_part(null(), 0), FAILED_CALL);

    let mut rng = StdRng::seed_from_u64(7);
    let relation = relation(&mut rng);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let allocator: *const QdbAllocator = &allocator;

    let spec = address(with_description(true, |desc| {
        qdb_window_create_spec(desc, allocator)
    }));
    let execution = address(qdb_window_create(spec, allocator, ROWS as i64, 0));
    let driver = address(qdb_window_create_driver(spec, allocator));
    let batch = relation.batch(&relation.rows, &mut rng);
    assert_eq!(
        qdb_window_push(execution, driver, &input_of(&batch, ROWS)),
        NEEDS_INPUT,
        "{}",
        failure_message()
    );
    batch.end();

    // Before completion: 0 freeable parts, 0 part bytes, and `free_part` fails cleanly.
    assert_eq!(qdb_window_free_parts(execution), 0);
    assert_eq!(qdb_window_part_bytes(execution), 0);
    assert_eq!(qdb_window_free_part(execution, 0), FAILED_CALL);
    assert!(!failure_message().is_empty());

    // Finish and run rounds to completion.
    assert_eq!(qdb_window_finish(execution, driver), 0);
    let symbols = relation.symbols();
    let symbols = [0, symbols[2], 0];
    loop {
        let calls = qdb_window_next_round(execution, symbols.as_ptr(), 3);
        assert_ne!(calls, FAILED_CALL, "{}", failure_message());
        if calls == 0 {
            break;
        }
        for call in 0..calls {
            assert_eq!(qdb_window_run(execution, driver, call), 0);
        }
    }
    qdb_window_destroy_driver(driver);

    let parts = qdb_window_free_parts(execution);
    assert!(parts >= 1);
    assert!(qdb_window_part_bytes(execution) > 0);
    assert_eq!(qdb_window_free_part(execution, -1), FAILED_CALL);
    assert_eq!(qdb_window_free_part(execution, parts), FAILED_CALL);

    // Partial teardown: free part 0 twice idempotently, leave remaining parts for destroy.
    assert_eq!(qdb_window_free_part(execution, 0), 0);
    assert_eq!(qdb_window_free_part(execution, 0), 0);
    qdb_window_destroy(execution);
    qdb_window_destroy_spec(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}
