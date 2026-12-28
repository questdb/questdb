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
use crate::kernel::boundary::failure_message;
use crate::kernel::expr::errors::CellError;
use crate::kernel::fixtures::calls::*;
use crate::kernel::held::{qdb_batch_create, qdb_batch_destroy, Held, TypedColumn};
use crate::kernel::latest::ffi::*;
use crate::kernel::row_store::RowBatch;
use std::ptr::{null, null_mut};

const HAS_OUTPUT: i64 = 1;
const FAILED: i64 = 4;
const DONE_EARLY: i64 = 5;

fn columns(case: &Case, columns: Range<usize>) -> Vec<TypedColumn> {
    let typed = case.typed(columns).into_iter();
    let desc = |(column, ty): (u32, SqlType)| TypedColumn { column: column as i32, ty: ty.code() };
    typed.map(desc).collect()
}

fn description(case: &Case, keys: &[TypedColumn], kept: &[TypedColumn]) -> SpecDesc {
    let newness = match case.newness() {
        Newness::Time(..) => 0,
        Newness::Last => 1,
        Newness::First => 2,
    };
    let order = match case.order {
        Order::Rows => 0,
        Order::Keys => 1,
        Order::Listed => 2,
    };
    let (is_rank_id, flip) = match case.rank() {
        Rank::Token => (0, 0),
        Rank::Id { flip } => (1, flip),
    };
    SpecDesc {
        keys: keys.as_ptr(),
        key_count: keys.len() as i64,
        kept: kept.as_ptr(),
        kept_count: kept.len() as i64,
        time: kept[0],
        newness,
        order,
        is_rank_id,
        has_ids: case.has_ids as i32,
        flip,
    }
}

fn input(batch: &mut Batch, rows: usize) -> InputDesc {
    let (ids, columns) = batch.descs.split_last_mut().unwrap();
    ids.layout = layout::ROW_ID;
    InputDesc {
        columns: columns.as_ptr(),
        column_count: columns.len() as i64,
        rows: rows as i64,
        first_token: 0,
        ids,
    }
}

fn keys_of(symbols: &u32, count: usize) -> KeysDesc {
    KeysDesc {
        symbols,
        column_count: 1,
        count: count as i64,
        listed: null(),
        listed_count: 0,
        is_excluded: 0,
    }
}

/// Runs two drivers over the rows of `case`, which end with the progress `end`: the second one
/// gets them again, as rows behind the others.
fn check(case: &Case, end: i64) {
    let rng = &mut StdRng::seed_from_u64(5);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let (keys, kept) = (columns(case, 1..2), columns(case, 0..3));
    let spec = address(qdb_latest_create_spec(
        &description(case, &keys, &kept),
        allocator,
    ));
    let expected = case.expected();
    let dictionary = case.relation.dictionaries[1].as_ref();
    let symbols = dictionary.map_or(0, |dictionary| dictionary.desc.count as u32);
    let keys = keys_of(&symbols, expected.len());
    let keys = if case.has_array { &keys } else { null() };
    let latest = address(qdb_latest_create(spec, allocator, keys, 1));
    let drivers = [(); 2].map(|_| address(qdb_latest_create_driver(allocator)));
    let rows = case.relation.rows.len();
    for (morsel, &driver) in (0..).zip(&drivers) {
        let mut batch = case.relation.batch(&case.relation.rows, rng);
        batch.add_row_ids(0..rows, rng);
        let input = InputDesc {
            first_token: morsel << 32,
            ..input(&mut batch, rows)
        };
        assert_eq!(qdb_latest_push(latest, driver, &input), end);
        batch.end();
        assert_eq!(qdb_latest_failure(driver), 0);
        assert_eq!(qdb_latest_parts(latest), FAILED_CALL);
        assert_eq!(qdb_latest_finish(driver), 0);
    }
    let mut merged = vec![];
    loop {
        let tasks = qdb_latest_next_round(latest);
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            assert_eq!(
                qdb_latest_merge(latest, drivers[0], task),
                0,
                "{}",
                failure_message()
            );
        }
        merged.push(tasks);
    }
    // two drivers with rows of the same keys: a task spreads those of each, and one merges them
    let expected_rounds: &[i64] = if case.has_array { &[] } else { &[2, 1] };
    assert_eq!(merged, expected_rounds, "{}", failure_message());
    assert_eq!(qdb_latest_parts(latest), 1);
    let reader = address(qdb_latest_create_reader(allocator));
    let output: *mut Held<RowBatch> = address(qdb_batch_create(allocator));
    assert_eq!(qdb_latest_reader_begin(reader, latest, 1), FAILED_CALL);
    assert_eq!(qdb_latest_reader_begin(reader, latest, 0), 0);
    let progress = qdb_latest_reader_next(reader, latest, 1_000, output);
    assert_eq!(progress, NEEDS_INPUT);
    // the dictionary of a SYMBOL is left to Java, so the values are those of the others
    let values = |rows: Vec<Row>| -> Vec<Vec<Cell>> {
        rows.into_iter()
            .map(|row| [&row[..1], &row[2..]].concat())
            .collect()
    };
    if !case.has_array {
        assert_eq!(values(rows_of(output)), values(expected));
    }
    qdb_batch_destroy(output);
    assert_eq!(qdb_latest_renew_reader(reader, i64::MAX), 0);
    qdb_latest_destroy_reader(reader);
    qdb_latest_destroy(latest, drivers[0]);
    assert_eq!(qdb_latest_renew_driver(drivers[0], i64::MAX), 0);
    for driver in drivers {
        qdb_latest_destroy_driver(driver);
    }
    qdb_latest_destroy_spec(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn a_latest_on_runs_through_the_entry_points() {
    let rng = &mut StdRng::seed_from_u64(3);
    let mut case = Case::new(&[SqlType::LONG], &[SqlType::VARCHAR], 1_000, 50, rng);
    case.has_ids = true;
    check(&case, NEEDS_INPUT);
    (case.is_reversed, case.is_rank_id) = (true, true);
    check(&case, NEEDS_INPUT);
    (case.is_reversed, case.is_ordered, case.has_ids) = (false, true, false);
    check(&case, NEEDS_INPUT);
    let mut case = Case::new(&[SqlType::SYMBOL], &[SqlType::INT], 1_000, 50, rng);
    (case.is_reversed, case.has_array) = (true, true);
    check(&case, DONE_EARLY);
}

#[test]
fn an_entry_point_tells_the_cell_that_failed() {
    let rng = &mut StdRng::seed_from_u64(3);
    let mut case = Case::new(&[SqlType::LONG], &[], 100, 50, rng);
    case.relation.rows[1][1] = failed(9);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let (keys, kept) = (columns(&case, 1..2), columns(&case, 0..2));
    let spec = address(qdb_latest_create_spec(
        &description(&case, &keys, &kept),
        allocator,
    ));
    let latest = address(qdb_latest_create(spec, allocator, null(), 1));
    let driver = address(qdb_latest_create_driver(allocator));
    let mut batch = case.relation.batch(&case.relation.rows, rng);
    batch.add_row_ids(0..100, rng);
    assert_eq!(
        qdb_latest_push(latest, driver, &input(&mut batch, 100)),
        FAILED
    );
    let error: *mut CellError = address(qdb_latest_failure(driver));
    // SAFETY: the error lies in the driver.
    assert_eq!(unsafe { ((*error).row, (*error).position) }, (1, 9));
    qdb_latest_destroy_driver(driver);
    qdb_latest_destroy(latest, null_mut());
    qdb_latest_destroy_spec(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn an_entry_point_reads_an_index() {
    // blocks of two rows, and one that a writer changes
    let entries = [[0u64; 4], [3, 0, 32, 3], [1, 64, 64, 1], [2, 64, 64, 1]];
    let blocks = [2u64, 5, 0, 32, 9, 0, 0, 0, 7, 0, 0, 0];
    let found = [const { AtomicU32::new(i32::MAX as u32) }; 3];
    let keys = [1, 2, 3];
    let mut rows = [-1; 3];
    let mut desc = IndexDesc {
        index: BitmapIndex {
            entries: entries.as_ptr() as u64,
            key_count: 4,
            blocks: blocks.as_ptr() as u64,
            blocks_size: 96,
            block_mask: 1,
            column_top: 0,
        },
        first_row: 1,
        end_row: 9,
        keys: keys.as_ptr(),
        found: found.as_ptr(),
        key_count: 2,
        frame: 7,
        rows: rows.as_mut_ptr(),
        read_keys: 0,
        read_rows: 0,
        new_keys: 0,
    };
    assert_eq!(qdb_latest_read_index(&mut desc), 0);
    assert_eq!((desc.read_keys, desc.read_rows, desc.new_keys), (2, 2, 2));
    assert_eq!(rows, [4, 6, -1]);
    desc.key_count = 3;
    assert_eq!(qdb_latest_read_index(&mut desc), 0);
    assert_eq!((desc.read_keys, desc.read_rows, desc.new_keys), (0, 0, 0));
    desc.rows = std::ptr::null_mut();
    assert_eq!(qdb_latest_read_index(&mut desc), FAILED_CALL);
    assert_eq!(failure_message(), "native LATEST ON: no room for the rows");
}

#[test]
fn an_entry_point_returns_errors() {
    let rng = &mut StdRng::seed_from_u64(3);
    let mut case = Case::new(&[SqlType::SYMBOL], &[], 10, 5, rng);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let (keys, kept) = (columns(&case, 1..2), columns(&case, 0..2));
    let refused = |change: fn(&mut SpecDesc)| {
        let mut desc = description(&case, &keys, &kept);
        change(&mut desc);
        assert_eq!(qdb_latest_create_spec(&desc, allocator), FAILED_CALL);
        failure_message()
    };
    let message = refused(|desc| desc.order = 3);
    assert_eq!(message, "native LATEST ON: no order 3");
    let message = refused(|desc| desc.newness = 3);
    assert_eq!(message, "native LATEST ON: no newness 3");
    let message = refused(|desc| desc.has_ids = 1);
    assert_eq!(message, "native LATEST ON: ids of rows that no rank tells");
    // an array needs an input that comes newest first
    let create = |case: &Case, symbols: u32, listed: Option<i32>| {
        let spec = address(qdb_latest_create_spec(
            &description(case, &keys, &kept),
            allocator,
        ));
        let keys = keys_of(&symbols, 5);
        let listed_count = listed.is_some() as i64;
        let listed = listed.as_ref().map_or(null(), |key| key as *const i32);
        let keys = KeysDesc { listed, listed_count, ..keys };
        assert_eq!(qdb_latest_create(spec, allocator, &keys, 1), FAILED_CALL);
        qdb_latest_destroy_spec(spec);
        failure_message()
    };
    assert_eq!(
        create(&case, 5, Some(5)),
        "native LATEST ON: a LATEST ON that has no array of symbols"
    );
    case.is_reversed = true;
    let missing = "native LATEST ON: a list of keys that the table has not";
    assert_eq!(create(&case, 5, Some(5)), missing);
    assert_eq!(create(&case, 1 << 14, Some(1 << 14)), missing);
    assert_eq!(create(&case, 1 << 14, Some(i32::MAX)), missing);
    // more bytes than the limit of the memory
    tas.set_mem_rss_limit(1 << 20);
    assert!(
        create(&case, 1 << 20, None).contains("memory limit"),
        "{}",
        failure_message()
    );
    let mut batch = case.relation.batch(&case.relation.rows, rng);
    batch.add_row_ids(0..10, rng);
    let input = input(&mut batch, 10);
    assert_eq!(
        qdb_latest_push(null(), std::ptr::null_mut(), &input),
        FAILED_CALL
    );
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn reopen_and_recycle_reuse_latest_across_shapes() {
    let rng = &mut StdRng::seed_from_u64(17);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let driver = address(qdb_latest_create_driver(allocator));
    let reader = address(qdb_latest_create_reader(allocator));
    let output: *mut Held<RowBatch> = address(qdb_batch_create(allocator));

    // 1. Symbols + Order::Listed: all keys won in one batch (`is_all_won`), then partial keys
    // across two batches, reusing the same kept `latest`, `driver`, and `reader`.
    let mut sym_case = Case::new(&[SqlType::SYMBOL], &[SqlType::DOUBLE], 200, 12, rng);
    sym_case.is_reversed = true;
    sym_case.has_array = true;
    sym_case.order = Order::Listed;
    let (s_keys, s_kept) = (
        columns(&sym_case, 1..2),
        vec![
            TypedColumn { column: 0, ty: SqlType::TIMESTAMP_MICRO.code() },
            TypedColumn { column: 2, ty: SqlType::DOUBLE.code() },
        ],
    );
    let s_spec = address(qdb_latest_create_spec(
        &description(&sym_case, &s_keys, &s_kept),
        allocator,
    ));
    let dict = sym_case.relation.dictionaries[1].as_ref().unwrap();
    let symbols = dict.desc.count as u32;
    let listed: Vec<i32> = (0..symbols as i32).rev().collect();
    let k_desc = KeysDesc {
        symbols: &symbols,
        column_count: 1,
        count: listed.len() as i64,
        listed: listed.as_ptr(),
        listed_count: listed.len() as i64,
        is_excluded: 0,
    };
    let latest = address(qdb_latest_create(s_spec, allocator, &k_desc, 1));
    let sym_expected_for = |rows: &[Row]| -> Vec<Row> {
        let mut by_key = std::collections::HashMap::new();
        for row in rows {
            if let Some(ref bytes) = row[1] {
                if let Some(key) = dict.key(bytes) {
                    by_key
                        .entry(key)
                        .or_insert_with(|| vec![row[0].clone(), row[2].clone()]);
                }
            }
        }
        listed
            .iter()
            .filter_map(|k| by_key.get(k).cloned())
            .collect()
    };
    for (run, excess) in [0i64, 0, i64::MAX].into_iter().enumerate() {
        if run > 0 {
            assert_eq!(qdb_latest_reopen(latest, s_spec, &k_desc, 1), 0);
        }
        // Run 0: single batch with all listed keys (exercises `is_all_won` fast path).
        // Runs 1-2: two batches where batch 0 has half the keys and batch 1 supplies the rest.
        let mut batch_rows = sym_case.relation.rows.clone();
        let expected_sym = if run == 0 {
            let mut seen = std::collections::HashSet::new();
            batch_rows.retain(|r| r[1].is_some() && seen.insert(r[1].clone()));
            let exp = sym_expected_for(&batch_rows);
            let mut batch = sym_case.relation.batch(&batch_rows, rng);
            batch.add_row_ids(0..batch_rows.len(), rng);
            let inp = input(&mut batch, batch_rows.len());
            let p = qdb_latest_push(latest, driver, &inp);
            assert!(p == NEEDS_INPUT || p == DONE_EARLY);
            batch.end();
            exp
        } else {
            let exp = sym_expected_for(&batch_rows);
            let mid = batch_rows.len() / 2;
            for (morsel, slice) in [&batch_rows[..mid], &batch_rows[mid..]]
                .into_iter()
                .enumerate()
            {
                let mut batch = sym_case.relation.batch(slice, rng);
                batch.add_row_ids(0..slice.len(), rng);
                let inp = InputDesc {
                    first_token: (morsel as i64) << 32,
                    ..input(&mut batch, slice.len())
                };
                let p = qdb_latest_push(latest, driver, &inp);
                assert!(p == NEEDS_INPUT || p == DONE_EARLY);
                batch.end();
            }
            exp
        };
        assert_eq!(qdb_latest_finish(driver), 0);
        assert_eq!(qdb_latest_next_round(latest), 0);
        let parts = qdb_latest_parts(latest);
        assert_eq!(parts, 1);
        assert_eq!(qdb_latest_reader_begin(reader, latest, 0), 0);
        let mut got = vec![];
        loop {
            let p = qdb_latest_reader_next(reader, latest, 1_000, output);
            got.extend(rows_of(output));
            if p != HAS_OUTPUT {
                break;
            }
        }
        assert_eq!(got, expected_sym);
        qdb_latest_recycle(latest, driver);
        assert_eq!(qdb_latest_renew(latest, excess), 0);
        assert_eq!(qdb_latest_renew_driver(driver, excess), 0);
        assert_eq!(qdb_latest_renew_reader(reader, excess), 0);
    }

    // 2. Reopen the SAME `latest` into `Keys` (`Order::Rows`) and run single-driver `plan_sort`
    // (MergeScratch reuse) twice with different data sizes.
    let k_case = Case::new(&[SqlType::LONG], &[SqlType::VARCHAR], 300, 40, rng);
    let (k_keys, k_kept) = (columns(&k_case, 1..2), columns(&k_case, 0..3));
    let k_spec = address(qdb_latest_create_spec(
        &description(&k_case, &k_keys, &k_kept),
        allocator,
    ));
    let expected = k_case.expected();
    for excess in [0i64, i64::MAX, 0] {
        assert_eq!(qdb_latest_reopen(latest, k_spec, null(), 1), 0);
        let rows = k_case.relation.rows.len();
        let mut batch = k_case.relation.batch(&k_case.relation.rows, rng);
        batch.add_row_ids(0..rows, rng);
        assert_eq!(
            qdb_latest_push(latest, driver, &input(&mut batch, rows)),
            NEEDS_INPUT
        );
        batch.end();
        assert_eq!(qdb_latest_finish(driver), 0);
        loop {
            let tasks = qdb_latest_next_round(latest);
            assert!(tasks >= 0, "{}", failure_message());
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                assert_eq!(qdb_latest_merge(latest, driver, task), 0);
            }
        }
        assert_eq!(qdb_latest_parts(latest), 1);
        assert_eq!(qdb_latest_reader_begin(reader, latest, 0), 0);
        let mut actual = vec![];
        loop {
            let p = qdb_latest_reader_next(reader, latest, 1_000, output);
            actual.extend(rows_of(output));
            if p != HAS_OUTPUT {
                break;
            }
        }
        assert_eq!(actual, expected);
        qdb_latest_recycle(latest, driver);
        assert_eq!(qdb_latest_renew(latest, excess), 0);
        assert_eq!(qdb_latest_renew_driver(driver, excess), 0);
        assert_eq!(qdb_latest_renew_reader(reader, excess), 0);
    }

    qdb_batch_destroy(output);
    qdb_latest_destroy_reader(reader);
    qdb_latest_destroy(latest, driver);
    qdb_latest_destroy_driver(driver);
    qdb_latest_destroy_spec(s_spec);
    qdb_latest_destroy_spec(k_spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn recycle_never_leaks_secondary_driver_allocator_memory() {
    let rng = &mut StdRng::seed_from_u64(23);
    let tas_kept = TestAllocatorState::new();
    let kept_alloc = &tas_kept.allocator();
    let tas_query = TestAllocatorState::new().with_memory_tracker();
    let query_alloc = &tas_query.allocator();

    let mut case = Case::new(&[SqlType::SYMBOL], &[SqlType::INT], 100, 12, rng);
    case.is_reversed = true;
    case.has_array = true;
    let (keys, kept) = (columns(&case, 1..2), columns(&case, 0..3));
    let spec = address(qdb_latest_create_spec(
        &description(&case, &keys, &kept),
        kept_alloc,
    ));
    let dict = case.relation.dictionaries[1].as_ref().unwrap();
    let symbols = dict.desc.count as u32;
    let k_desc = keys_of(&symbols, symbols as usize);
    let latest = address(qdb_latest_create(spec, kept_alloc, &k_desc, 2));
    let driver0 = address(qdb_latest_create_driver(kept_alloc));
    let driver1 = address(qdb_latest_create_driver(query_alloc));
    let reader = address(qdb_latest_create_reader(kept_alloc));
    let output: *mut Held<RowBatch> = address(qdb_batch_create(kept_alloc));

    let mid = case.relation.rows.len() / 2;
    for (morsel, (driver, slice)) in [
        (driver0, &case.relation.rows[..mid]),
        (driver1, &case.relation.rows[mid..]),
    ]
    .into_iter()
    .enumerate()
    {
        let mut batch = case.relation.batch(slice, rng);
        batch.add_row_ids(0..slice.len(), rng);
        let inp = InputDesc {
            first_token: (morsel as i64) << 32,
            ..input(&mut batch, slice.len())
        };
        let p = qdb_latest_push(latest, driver, &inp);
        assert!(p == NEEDS_INPUT || p == DONE_EARLY);
        batch.end();
        assert_eq!(qdb_latest_finish(driver), 0);
    }
    loop {
        let tasks = qdb_latest_next_round(latest);
        assert!(tasks >= 0, "{}", failure_message());
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            assert_eq!(qdb_latest_merge(latest, driver1, task), 0);
        }
    }
    let parts = qdb_latest_parts(latest);
    assert!(parts >= 1);
    for part in 0..parts {
        assert_eq!(qdb_latest_reader_begin(reader, latest, part), 0);
        while qdb_latest_reader_next(reader, latest, 1_000, output) == HAS_OUTPUT {}
    }
    qdb_latest_recycle(latest, driver0);
    qdb_latest_destroy_driver(driver1);
    // All memory allocated on the secondary driver's per-query tracker must be freed immediately
    // after recycle + secondary driver destruction, even while `latest` and `driver0` stay kept.
    assert_eq!(tas_query.tracker_used(), 0);
    assert_eq!(tas_query.rss_mem_used(), 0);

    qdb_batch_destroy(output);
    qdb_latest_destroy_reader(reader);
    qdb_latest_destroy(latest, driver0);
    qdb_latest_destroy_driver(driver0);
    qdb_latest_destroy_spec(spec);
    assert_eq!(tas_kept.rss_mem_used(), 0);
}

/// An idle kept driver whose `Reading` matches Exec 0 (`Symbols`) and Exec 2 (`Symbols`), after
/// skipping Exec 1 (`Keys`, where another driver on the same allocator populated `Found::Keys` and
/// recycled it into `driver0.spare`), must drop the mismatched `Found` instead of causing UB.
#[test]
fn idle_driver_cross_mode_and_cross_spec_recycle() {
    let rng = &mut StdRng::seed_from_u64(53);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    let mut sym_case = Case::new(&[SqlType::SYMBOL], &[SqlType::LONG], 60, 8, rng);
    sym_case.is_reversed = true;
    sym_case.has_array = true;
    let (s_keys, s_kept) = (columns(&sym_case, 1..2), columns(&sym_case, 0..3));
    let s_spec = address(qdb_latest_create_spec(
        &description(&sym_case, &s_keys, &s_kept),
        allocator,
    ));
    let dict = sym_case.relation.dictionaries[1].as_ref().unwrap();
    let sym_count = dict.desc.count as u32;
    let k_desc = keys_of(&sym_count, sym_count as usize);

    let key_case = Case::new(&[SqlType::LONG], &[SqlType::VARCHAR], 60, 12, rng);
    let (k_keys, k_kept) = (columns(&key_case, 1..2), columns(&key_case, 0..3));
    let k_spec = address(qdb_latest_create_spec(
        &description(&key_case, &k_keys, &k_kept),
        allocator,
    ));

    let latest = address(qdb_latest_create(s_spec, allocator, &k_desc, 1));
    let driver0 = address(qdb_latest_create_driver(allocator));
    let driver1 = address(qdb_latest_create_driver(allocator));
    let reader = address(qdb_latest_create_reader(allocator));
    let output: *mut Held<RowBatch> = address(qdb_batch_create(allocator));

    // Exec 0: `driver0` runs in `Symbols` mode (`driver0.reading` becomes `(s_spec, Symbols)`).
    let mut b0 = sym_case.relation.batch(&sym_case.relation.rows, rng);
    b0.add_row_ids(0..sym_case.relation.rows.len(), rng);
    let p = qdb_latest_push(
        latest,
        driver0,
        &input(&mut b0, sym_case.relation.rows.len()),
    );
    assert!(p == NEEDS_INPUT || p == DONE_EARLY);
    b0.end();
    assert_eq!(qdb_latest_finish(driver0), 0);
    assert_eq!(qdb_latest_next_round(latest), 0);
    qdb_latest_recycle(latest, driver0);
    assert_eq!(qdb_latest_renew(latest, 0), 0);
    assert_eq!(qdb_latest_renew_driver(driver0, 0), 0);

    // Exec 1: reopen in `Keys` mode; `driver0` skips Exec 1, `driver1` populates `Found::Keys`,
    // and `recycle(latest, driver0)` hands `driver1`'s `Found::Keys` (same allocator!) to `driver0`.
    assert_eq!(qdb_latest_reopen(latest, k_spec, null(), 1), 0);
    let mut b1 = key_case.relation.batch(&key_case.relation.rows, rng);
    b1.add_row_ids(0..key_case.relation.rows.len(), rng);
    assert_eq!(
        qdb_latest_push(
            latest,
            driver1,
            &input(&mut b1, key_case.relation.rows.len())
        ),
        NEEDS_INPUT
    );
    b1.end();
    assert_eq!(qdb_latest_finish(driver1), 0);
    assert_eq!(qdb_latest_next_round(latest), 0);
    qdb_latest_recycle(latest, driver0);
    // Intentionally do NOT call `renew_driver(driver0)` so `spare` survives into Exec 2.

    // Exec 2: reopen back to `s_spec` (`Symbols`) — `driver0.reading` matches `(s_spec, Symbols)`
    // while `driver0.spare` holds `(k_spec, Found::Keys)`. `add_place` must drop the mismatched spare.
    assert_eq!(qdb_latest_reopen(latest, s_spec, &k_desc, 1), 0);
    let mut b2 = sym_case.relation.batch(&sym_case.relation.rows, rng);
    b2.add_row_ids(0..sym_case.relation.rows.len(), rng);
    let p = qdb_latest_push(
        latest,
        driver0,
        &input(&mut b2, sym_case.relation.rows.len()),
    );
    assert!(p == NEEDS_INPUT || p == DONE_EARLY);
    b2.end();
    assert_eq!(qdb_latest_finish(driver0), 0);
    assert_eq!(qdb_latest_next_round(latest), 0);
    assert_eq!(qdb_latest_reader_begin(reader, latest, 0), 0);
    let mut got = vec![];
    let sym_addrs = [0u64, dict.address(), 0u64];
    loop {
        let p = qdb_latest_reader_next(reader, latest, 1_000, output);
        // SAFETY: `output` points to the RowBatch written by `qdb_latest_reader_next`.
        let batch_rows = unsafe {
            let desc = &*output.cast::<crate::kernel::row_store::RowBatchDesc>();
            let cols = crate::kernel::boundary::slice_at(
                desc.columns as *const ColumnDesc,
                desc.column_count as usize,
                "column",
            )
            .unwrap();
            let mut with_syms = cols.to_vec();
            for (c, &s) in with_syms.iter_mut().zip(&sym_addrs) {
                c.symbols = s;
            }
            read(&with_syms, desc.rows as usize)
        };
        got.extend(batch_rows);
        if p != HAS_OUTPUT {
            break;
        }
    }
    assert_eq!(got, sym_case.expected());

    qdb_batch_destroy(output);
    qdb_latest_destroy_reader(reader);
    qdb_latest_destroy(latest, driver0);
    qdb_latest_destroy_driver(driver0);
    qdb_latest_destroy_driver(driver1);
    qdb_latest_destroy_spec(s_spec);
    qdb_latest_destroy_spec(k_spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// `Latest::reopen` without `recycle`/`renew` resets `rounds`; multi-driver `Task::Group`
/// allocates `driver.merger` on `driver`'s allocator and `spread()` on `Latest`'s execution
/// allocator (never the plan allocator).
#[test]
fn reopen_without_recycle_and_cross_allocator_task_group_merger() {
    let rng = &mut StdRng::seed_from_u64(59);
    let tas_plan = TestAllocatorState::new();
    let tas_exec = TestAllocatorState::new().with_memory_tracker();
    let tas_driver = TestAllocatorState::new();
    let plan_alloc = &tas_plan.allocator();
    let exec_alloc = &tas_exec.allocator();
    let driver_alloc = &tas_driver.allocator();

    let case = Case::new(&[SqlType::LONG], &[SqlType::VARCHAR], 400, 80, rng);
    let (keys, kept) = (columns(&case, 1..2), columns(&case, 0..3));
    let spec = address(qdb_latest_create_spec(
        &description(&case, &keys, &kept),
        plan_alloc,
    ));
    let plan_used_after_spec = tas_plan.rss_mem_used();

    let latest = address(qdb_latest_create(spec, exec_alloc, null(), 2));
    let driver0 = address(qdb_latest_create_driver(driver_alloc));
    let driver1 = address(qdb_latest_create_driver(exec_alloc));
    let reader = address(qdb_latest_create_reader(exec_alloc));
    let output: *mut Held<RowBatch> = address(qdb_batch_create(exec_alloc));

    let expected = case.expected();
    for pass in 0..2 {
        if pass > 0 {
            // Reopen directly without `recycle` or `renew` to verify `rounds` resets cleanly.
            assert_eq!(qdb_latest_reopen(latest, spec, null(), 2), 0);
            assert_eq!(qdb_latest_renew_driver(driver0, 0), 0);
            assert_eq!(qdb_latest_renew_driver(driver1, 0), 0);
        }
        let mid = case.relation.rows.len() / 2;
        let mut b0 = case.relation.batch(&case.relation.rows[..mid], rng);
        b0.add_row_ids(0..mid, rng);
        let mut b1 = case.relation.batch(&case.relation.rows[mid..], rng);
        b1.add_row_ids(mid..case.relation.rows.len(), rng);
        assert_eq!(
            qdb_latest_push(latest, driver0, &input(&mut b0, mid)),
            NEEDS_INPUT
        );
        let inp1 = InputDesc {
            first_token: mid as i64,
            ..input(&mut b1, case.relation.rows.len() - mid)
        };
        assert_eq!(qdb_latest_push(latest, driver1, &inp1), NEEDS_INPUT);
        b0.end();
        b1.end();
        assert_eq!(qdb_latest_finish(driver0), 0);
        assert_eq!(qdb_latest_finish(driver1), 0);
        loop {
            let tasks = qdb_latest_next_round(latest);
            assert!(tasks >= 0, "{}", failure_message());
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                assert_eq!(qdb_latest_merge(latest, driver0, task), 0);
            }
        }
        // Plan allocator must never be charged by `spread()` or `Task::Group`.
        assert_eq!(tas_plan.rss_mem_used(), plan_used_after_spec);
        let mut actual = vec![];
        for part in 0..qdb_latest_parts(latest) {
            assert_eq!(qdb_latest_reader_begin(reader, latest, part), 0);
            loop {
                let p = qdb_latest_reader_next(reader, latest, 1_000, output);
                actual.extend(rows_of(output));
                if p != HAS_OUTPUT {
                    break;
                }
            }
        }
        assert_eq!(actual, expected, "pass {pass}");
    }

    // Destroy `latest` BEFORE `driver0`: `driver0.merger` lives on `driver_alloc`, so `tas_exec`
    // must drop to 0 immediately while `driver0` stays alive.
    qdb_batch_destroy(output);
    qdb_latest_destroy_reader(reader);
    qdb_latest_destroy(latest, null_mut());
    qdb_latest_destroy_driver(driver1);
    assert_eq!(tas_exec.rss_mem_used(), 0);
    qdb_latest_destroy_driver(driver0);
    assert_eq!(tas_driver.rss_mem_used(), 0);

    // Also verify `spread()` obeys a tight query limit on the execution allocator.
    let tas_tight = TestAllocatorState::new().with_memory_tracker();
    let tight_alloc = &tas_tight.allocator();
    let latest2 = address(qdb_latest_create(spec, tight_alloc, null(), 2));
    let d0 = address(qdb_latest_create_driver(tight_alloc));
    let d1 = address(qdb_latest_create_driver(tight_alloc));
    let mid = case.relation.rows.len() / 2;
    let mut b0 = case.relation.batch(&case.relation.rows[..mid], rng);
    b0.add_row_ids(0..mid, rng);
    let mut b1 = case.relation.batch(&case.relation.rows[mid..], rng);
    b1.add_row_ids(mid..case.relation.rows.len(), rng);
    assert_eq!(
        qdb_latest_push(latest2, d0, &input(&mut b0, mid)),
        NEEDS_INPUT
    );
    let inp1 = InputDesc {
        first_token: mid as i64,
        ..input(&mut b1, case.relation.rows.len() - mid)
    };
    assert_eq!(qdb_latest_push(latest2, d1, &inp1), NEEDS_INPUT);
    b0.end();
    b1.end();
    assert_eq!(qdb_latest_finish(d0), 0);
    assert_eq!(qdb_latest_finish(d1), 0);
    let tasks = qdb_latest_next_round(latest2);
    assert!(tasks > 0);
    tas_tight.set_tracker_limit(tas_tight.tracker_used() + 64);
    assert_eq!(qdb_latest_merge(latest2, d0, 0), FAILED_CALL);
    assert_eq!(tas_plan.rss_mem_used(), plan_used_after_spec);
    tas_tight.set_tracker_limit(usize::MAX);
    qdb_latest_destroy(latest2, null_mut());
    qdb_latest_destroy_driver(d0);
    qdb_latest_destroy_driver(d1);
    assert_eq!(tas_tight.rss_mem_used(), 0);

    qdb_latest_destroy_spec(spec);
    assert_eq!(tas_plan.rss_mem_used(), 0);
}

#[test]
fn qdb_latest_read_index_and_push_validation() {
    use crate::kernel::bitmap_index::files::Files;
    use std::sync::atomic::AtomicU32;

    let rng = &mut StdRng::seed_from_u64(61);
    let files = Files::new(&[vec![1], vec![2]], 4, rng);
    let valid_index = files.index(0);
    let keys = [0i32, 1];
    let found = [
        AtomicU32::new(i32::MAX as u32),
        AtomicU32::new(i32::MAX as u32),
    ];
    let mut rows = [0i32; 2];

    let mut base_desc = || IndexDesc {
        index: valid_index,
        first_row: 0,
        end_row: 10,
        keys: keys.as_ptr(),
        found: found.as_ptr(),
        key_count: 2,
        frame: 0,
        rows: rows.as_mut_ptr(),
        read_keys: 0,
        read_rows: 0,
        new_keys: 0,
    };

    // key_count == 0 with null rows pointer succeeds cleanly.
    let mut empty = IndexDesc { key_count: 0, rows: null_mut(), ..base_desc() };
    assert_eq!(qdb_latest_read_index(&mut empty), 0);

    // Misaligned rows pointer fails cleanly instead of UB.
    let mut unaligned_buf = [0u8; 16];
    let mut misaligned = IndexDesc {
        rows: unaligned_buf.as_mut_ptr().wrapping_add(1).cast(),
        ..base_desc()
    };
    assert_eq!(qdb_latest_read_index(&mut misaligned), FAILED_CALL);

    // Invalid frame (< 0 or >= NOT_FOUND) and inverted row range fail cleanly.
    let mut bad_frame = IndexDesc { frame: i32::MAX as i64, ..base_desc() };
    assert_eq!(qdb_latest_read_index(&mut bad_frame), FAILED_CALL);
    let mut neg_frame = IndexDesc { frame: -1, ..base_desc() };
    assert_eq!(qdb_latest_read_index(&mut neg_frame), FAILED_CALL);
    let mut bad_range = IndexDesc { first_row: 10, end_row: 5, ..base_desc() };
    assert_eq!(qdb_latest_read_index(&mut bad_range), FAILED_CALL);

    // Invalid BitmapIndex descriptors fail cleanly.
    let mut max_mask = base_desc();
    max_mask.index.block_mask = u64::MAX;
    assert_eq!(qdb_latest_read_index(&mut max_mask), FAILED_CALL);
    let mut non_pow2 = base_desc();
    non_pow2.index.block_mask = 2;
    assert_eq!(qdb_latest_read_index(&mut non_pow2), FAILED_CALL);
    let mut null_entries = base_desc();
    null_entries.index.entries = 0;
    assert_eq!(qdb_latest_read_index(&mut null_entries), FAILED_CALL);

    // Negative first_token in `qdb_latest_push` fails cleanly.
    let rng = &mut StdRng::seed_from_u64(61);
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();
    let case = Case::new(&[SqlType::LONG], &[SqlType::INT], 4, 2, rng);
    let (k_cols, kept_cols) = (columns(&case, 1..2), columns(&case, 0..3));
    let spec = address(qdb_latest_create_spec(
        &description(&case, &k_cols, &kept_cols),
        alloc,
    ));
    let latest = address(qdb_latest_create(spec, alloc, null(), 1));
    let driver = address(qdb_latest_create_driver(alloc));
    let mut batch = case.relation.batch(&case.relation.rows, rng);
    batch.add_row_ids(0..case.relation.rows.len(), rng);
    let neg_tok = InputDesc {
        first_token: -1,
        ..input(&mut batch, case.relation.rows.len())
    };
    assert_eq!(qdb_latest_push(latest, driver, &neg_tok), FAILED_CALL);
    batch.end();
    qdb_latest_destroy(latest, driver);
    qdb_latest_destroy_driver(driver);
    qdb_latest_destroy_spec(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}
