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

use super::table::numbered;
use super::*;
use crate::allocator::QdbAllocator;
use crate::kernel::boundary::failure_message;
use crate::kernel::fixtures::calls::*;
use crate::kernel::held::{qdb_batch_create, qdb_batch_destroy, Held, KeyDesc, TypedColumn};
use crate::kernel::join::ffi::*;
use crate::kernel::join::{EitherBuild, EitherSpec};
use crate::kernel::row_store::RowBatchDesc;
use rand::SeedableRng;
use std::ptr::null;

fn description() -> SpecDesc {
    SpecDesc {
        kind: 0,
        extension: 0,
        is_counting: 0,
        keys: null(),
        key_count: 0,
        stored: null(),
        stored_count: 0,
        output: null(),
        output_count: 0,
        residual: null(),
        residual_count: -1,
        paired: -1,
        extremes: -1,
        is_ordered: 0,
        deferred: null(),
        deferred_count: -1,
        numbers_near_keys: 0,
    }
}

fn next_round_step(
    build: *const Held<EitherBuild>,
    symbols: *const u64,
    column_count: i32,
    symbol_maps: *const crate::kernel::symbol_map::SymbolMapDesc,
    key_count: i32,
    drivers: i32,
) -> i64 {
    loop {
        let tasks = qdb_join_next_round_step(
            build,
            symbols,
            column_count,
            symbol_maps,
            key_count,
            drivers,
        );
        if tasks != -1 {
            return tasks;
        }
    }
}

struct Inputs {
    probe: Batch,
    build: Batch,
    rows: (Vec<Row>, Vec<Row>),
    _relations: (Relation, Relation),
}

fn inputs() -> Inputs {
    inputs_of([5, 9, 7, 7])
}

/// A probing batch of the keys 1, 5, 7 and 5, and a build batch of `build`.
fn inputs_of(build: [i64; 4]) -> Inputs {
    let mut rng = StdRng::seed_from_u64(3);
    let types = vec![SqlType::LONG, SqlType::LONG];
    let probe = numbered(SqlType::LONG, [1, 5, 7, 5].into_iter());
    let build = numbered(SqlType::LONG, build.into_iter());
    let rows = (probe.clone(), build.clone());
    let probe = Relation::new(types.clone(), probe, 1, &mut rng);
    let build = Relation::new(types, build, 2, &mut rng);
    Inputs {
        probe: probe.batch(&probe.rows, &mut rng),
        build: build.batch(&build.rows, &mut rng),
        rows,
        _relations: (probe, build),
    }
}

#[test]
fn a_full_join_runs_through_the_entry_points() {
    let inputs = inputs();
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let allocator: *const QdbAllocator = &allocator;
    let keys = [KeyDesc {
        ty: SqlType::LONG.code(),
        build: 0,
        probe: 0,
        is_null_equal: 1,
    }];
    let stored = [0, 1].map(|column| TypedColumn { column, ty: SqlType::LONG.code() });
    let output = [0u32, 1];
    // no pair fails a residual without a program: the test lets all pass
    let residual = [PairColumnDesc { is_build: 1, column: 1 }];
    let desc = SpecDesc {
        kind: 3,
        keys: keys.as_ptr(),
        key_count: 1,
        stored: stored.as_ptr(),
        stored_count: 2,
        output: output.as_ptr(),
        output_count: 2,
        residual: residual.as_ptr(),
        residual_count: 1,
        ..description()
    };
    let spec = address(qdb_join_create_spec(&desc, allocator));
    let build = address(qdb_join_create_build(spec, allocator, 4, 0));
    let driver = address(qdb_join_create_build_driver(spec, allocator));
    let lasting = [0u8; 2];
    let columns = inputs.build.descs.as_ptr();
    assert_eq!(
        qdb_join_push(build, driver, columns, 2, 4, lasting.as_ptr()),
        1
    );
    assert_eq!(qdb_join_build_failure(driver), 0);
    assert_eq!(qdb_join_finish(build, driver), 0);
    let next_round = || next_round_step(build, [0u64; 2].as_ptr(), 2, null(), 0, 1);
    // the plan runs the only task of a small build
    assert_eq!(next_round(), 0, "{}", failure_message());
    assert_eq!(
        (qdb_join_build_rows(build), qdb_join_is_done_early(build)),
        (4, 0)
    );
    qdb_join_destroy_build_driver(driver);

    let probe = address(qdb_join_create_probe(spec, 0, allocator));
    let columns = inputs.probe.descs.as_ptr();
    assert_eq!(qdb_join_begin(probe, build, columns, 2, 4), 0);
    let batch: *mut Held<RowBatch> = address(qdb_batch_create(allocator));
    let pairs: *const RowBatchDesc = address(qdb_join_pairs(probe));
    let mut returned = vec![];
    let mut tested = 0;
    loop {
        let progress = qdb_join_next(probe, build, std::ptr::null_mut(), i64::MAX, batch);
        if progress == 3 {
            // the residual reads the number of the build row
            let pairs = rows_of(pairs);
            tested += pairs.len();
            assert!(pairs.iter().all(|row| row.len() == 1));
            let passing: Vec<u32> = (0..pairs.len() as u32).collect();
            let count = passing.len() as i32;
            assert_eq!(
                qdb_join_resolve(probe, build, passing.as_ptr(), count, null(), 0),
                0
            );
            continue;
        }
        assert!(progress != FAILED_CALL, "{}", failure_message());
        returned.extend(rows_of(batch));
        if progress == NEEDS_INPUT {
            break;
        }
    }
    assert_eq!(tested, 4);
    qdb_join_destroy_probe(probe);

    let reader = address(qdb_join_create_reader(spec, allocator));
    let mut unmatched = vec![];
    for unit in 0..qdb_join_units(build) {
        assert_eq!(qdb_join_reader_begin(reader, build, unit), 0);
        assert_eq!(qdb_join_reader_next(reader, build, batch), NEEDS_INPUT);
        unmatched.extend(rows_of(batch));
    }
    qdb_batch_destroy(batch);
    qdb_join_destroy_reader(reader);
    qdb_join_destroy_build(build);
    qdb_join_destroy_spec(spec);
    assert_eq!(tas.rss_mem_used(), 0);

    let (probe, build) = &inputs.rows;
    let null = || vec![null_of(SqlType::LONG); 2];
    let row = |probe: usize, build: Row| [inputs.rows.0[probe].clone(), build].concat();
    let mut expected = vec![
        row(0, null()),
        row(1, build[0].clone()),
        row(2, build[2].clone()),
        row(2, build[3].clone()),
        row(3, build[0].clone()),
    ];
    assert_eq!(probe.len(), 4);
    returned.sort();
    expected.sort();
    assert_eq!(returned, expected);
    assert_eq!(unmatched, [build[1].clone()]);
}

/// A build that collects the four rows of `batch`.
fn build_of(
    spec: *const Held<EitherSpec>,
    batch: &Batch,
    allocator: *const QdbAllocator,
) -> *mut Held<EitherBuild> {
    let build = address(qdb_join_create_build(spec, allocator, 4, 0));
    let driver = address(qdb_join_create_build_driver(spec, allocator));
    let columns = batch.descs.as_ptr();
    assert_eq!(
        qdb_join_push(build, driver, columns, 2, 4, [0u8; 2].as_ptr()),
        1
    );
    assert_eq!(qdb_join_finish(build, driver), 0);
    loop {
        let tasks = next_round_step(build, [0u64; 2].as_ptr(), 2, null(), 0, 1);
        assert!(tasks >= 0, "{}", failure_message());
        if tasks == 0 {
            break;
        }
        (0..tasks).for_each(|task| assert_eq!(qdb_join_merge(build, driver, task), 0));
    }
    qdb_join_destroy_build_driver(driver);
    build
}

/// The build rows of a SEMI join without an equality, which the readers return.
#[test]
fn a_join_without_an_equality_runs_through_the_same_entry_points() {
    let inputs = inputs();
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let allocator: *const QdbAllocator = &allocator;
    let stored = [0, 1].map(|column| TypedColumn { column, ty: SqlType::LONG.code() });
    let residual = [
        PairColumnDesc { is_build: 0, column: 0 },
        PairColumnDesc { is_build: 1, column: 0 },
    ];
    let output = [0u32, 1];
    let desc = SpecDesc {
        kind: 7,
        stored: stored.as_ptr(),
        stored_count: 2,
        output: output.as_ptr(),
        output_count: 2,
        residual: residual.as_ptr(),
        residual_count: 2,
        ..description()
    };
    let spec = address(qdb_join_create_spec(&desc, allocator));
    let build = build_of(spec, &inputs.build, allocator);
    let (rows, is_done_early) = (qdb_join_build_rows(build), qdb_join_is_done_early(build));
    assert_eq!((rows, is_done_early, qdb_join_units(build)), (4, 0, 1));
    let probe = address(qdb_join_create_probe(spec, 0, allocator));
    assert_eq!(
        qdb_join_begin(probe, build, inputs.probe.descs.as_ptr(), 2, 4),
        0
    );
    // the probing key is above 6 and that of the build row is 7
    let is_passed = |row: &Row| as_long(&row[0]) > Some(6) && as_long(&row[1]) == Some(7);
    let batch: *mut Held<RowBatch> = address(qdb_batch_create(allocator));
    let pairs: *const RowBatchDesc = address(qdb_join_pairs(probe));
    loop {
        let next = qdb_join_next(probe, build, std::ptr::null_mut(), i64::MAX, batch);
        if next != 3 {
            assert_eq!((next, rows_of(batch).len()), (NEEDS_INPUT, 0));
            break;
        }
        let pairs = rows_of(pairs);
        let passing = (0..).zip(&pairs).filter(|(_, row)| is_passed(row));
        let passing: Vec<u32> = passing.map(|(at, _)| at).collect();
        let count = passing.len() as i32;
        let resolved = qdb_join_resolve(probe, build, passing.as_ptr(), count, null(), 0);
        assert_eq!(resolved, 0);
    }
    let reader = address(qdb_join_create_reader(spec, allocator));
    assert_eq!(qdb_join_reader_begin(reader, build, 0), 0);
    assert_eq!(qdb_join_reader_next(reader, build, batch), NEEDS_INPUT);
    assert_eq!(rows_of(batch), inputs.rows.1[2..]);
    // the unit is read
    assert_eq!(qdb_join_reader_next(reader, build, batch), NEEDS_INPUT);
    assert_eq!(rows_of(batch).len(), 0);
    qdb_batch_destroy(batch);
    qdb_join_destroy_reader(reader);
    qdb_join_destroy_probe(probe);
    qdb_join_destroy_build(build);
    qdb_join_destroy_spec(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// A LEFT join that defers a build column returns the numbers of rows whose keys differ, and
/// the column where they do not or where the number would tell no more than the key.
#[test]
fn the_number_of_a_build_row_leads_to_its_values() {
    let key = KeyDesc {
        ty: SqlType::LONG.code(),
        build: 0,
        probe: 0,
        is_null_equal: 1,
    };
    let stored = [0, 1].map(|column| TypedColumn { column, ty: SqlType::LONG.code() });
    let columns = [1u32, 0];
    let fails = |result: i64, message: &str| {
        assert_eq!(result, FAILED_CALL);
        assert_eq!(failure_message(), format!("native join: {message}"));
    };
    let ways = [(3, 1, false), (3, 1, true), (3, 0, false), (7, 1, false)];
    for (last, numbers_near_keys, is_dropped) in ways {
        let has_numbers = last == 3 && numbers_near_keys != 0 && !is_dropped;
        let inputs = inputs_of([5, 9, 7, last]);
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let allocator: *const QdbAllocator = &allocator;
        let desc = SpecDesc {
            kind: 1,
            keys: &key,
            key_count: 1,
            stored: stored.as_ptr(),
            stored_count: 2,
            output: &columns[0],
            output_count: 1,
            deferred: &columns[1],
            deferred_count: 1,
            numbers_near_keys,
            ..description()
        };
        let spec = address(qdb_join_create_spec(&desc, allocator));
        let build = build_of(spec, &inputs.build, allocator);
        assert_eq!(qdb_join_has_unique_keys(build), (last == 3) as i64);
        if is_dropped {
            assert!(qdb_join_row_numbers(build) > 4);
            assert_eq!(qdb_join_drop_row_numbers(build), 0);
        }
        assert_eq!(qdb_join_row_numbers(build) > 4, has_numbers);
        let probe = address(qdb_join_create_probe(spec, 0, allocator));
        let batch: *mut Held<RowBatch> = address(qdb_batch_create(allocator));
        let probing = inputs.probe.descs.as_ptr();
        assert_eq!(qdb_join_begin(probe, build, probing, 2, 4), 0);
        let progress = qdb_join_next(probe, build, std::ptr::null_mut(), i64::MAX, batch);
        assert_eq!(progress, NEEDS_INPUT);
        let reader = qdb_join_create_numbered_reader(spec, columns.as_ptr(), 2, allocator);
        let reader = address(reader);
        // behind the two columns of a probing row are two of the build row, then its number
        let mut rows = rows_of(batch);
        let read = |column| qdb_join_read_numbered(reader, build, batch, column);
        if has_numbers {
            assert_eq!(read(4), 0);
            let own = std::mem::replace(&mut rows, rows_of(batch));
            for (own, row) in own.iter().zip(&mut rows) {
                assert_eq!(own[..], row[..5]);
                assert_eq!(own[3], null_of(SqlType::LONG));
                *row = row.split_off(5);
                assert_eq!(own[2], row[0]);
            }
            fails(read(9), "a batch without the numbers of build rows");
            fails(read(-1), "column must not be negative [value=-1]");
        } else {
            fails(read(4), "a build without numbers for its rows");
            for row in &mut rows {
                assert_eq!(row.pop(), Some(null_of(SqlType::INT)));
                *row = row.split_off(2);
            }
        }
        let row = |row: &Row| vec![row[1].clone(), row[0].clone()];
        let (null, own) = (null_of(SqlType::LONG), &inputs.rows.1);
        let mut expected = vec![vec![null.clone(), null], row(&own[0]), row(&own[2])];
        if last == 7 {
            expected.push(row(&own[3]));
        }
        expected.push(row(&own[0]));
        rows.sort();
        expected.sort();
        assert_eq!(rows, expected);
        qdb_join_destroy_numbered_reader(reader);
        let reader = qdb_join_create_numbered_reader(spec, &2, 1, allocator);
        fails(reader, "a join stores no build column 2");
        qdb_batch_destroy(batch);
        qdb_join_destroy_probe(probe);
        qdb_join_destroy_build(build);
        qdb_join_destroy_spec(spec);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

/// The rows of a batch that counts, of a probe and then of a reader.
#[test]
fn a_join_that_counts_returns_as_many_rows_without_a_column() {
    let inputs = inputs();
    let key = KeyDesc {
        ty: SqlType::LONG.code(),
        build: 0,
        probe: 0,
        is_null_equal: 1,
    };
    // keys 1, 5, 7, 5 probe 5, 9, 7, 7
    for (key_count, expected) in [(1, (5, 1)), (0, (16, 0))] {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let allocator: *const QdbAllocator = &allocator;
        let desc = SpecDesc {
            kind: 3,
            is_counting: 1,
            keys: &key,
            key_count,
            ..description()
        };
        let spec = address(qdb_join_create_spec(&desc, allocator));
        let build = build_of(spec, &inputs.build, allocator);
        let probe = address(qdb_join_create_probe(spec, 0, allocator));
        let batch: *mut Held<RowBatch> = address(qdb_batch_create(allocator));
        let rows = || {
            let desc: *const RowBatchDesc = batch.cast();
            // SAFETY: the batch is live and starts with its description.
            unsafe { ((*desc).rows, (*desc).column_count) }
        };
        assert_eq!(
            qdb_join_begin(probe, build, inputs.probe.descs.as_ptr(), 2, 4),
            0
        );
        let mut probed = 0;
        while qdb_join_next(probe, build, std::ptr::null_mut(), i64::MAX, batch) != NEEDS_INPUT {
            probed += rows().0;
        }
        probed += rows().0;
        assert_eq!(rows().1, 0);
        let reader = address(qdb_join_create_reader(spec, allocator));
        let mut read = 0;
        for unit in 0..qdb_join_units(build) {
            assert_eq!(qdb_join_reader_begin(reader, build, unit), 0);
            assert_eq!(qdb_join_reader_next(reader, build, batch), NEEDS_INPUT);
            read += rows().0;
        }
        assert_eq!((probed, read), expected);
        qdb_batch_destroy(batch);
        qdb_join_destroy_reader(reader);
        qdb_join_destroy_probe(probe);
        qdb_join_destroy_build(build);
        qdb_join_destroy_spec(spec);
        assert_eq!(tas.rss_mem_used(), 0);
    }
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
    assert_eq!(
        failure(qdb_join_create_spec(null(), allocator)),
        "native join: parent pointer is null"
    );
    for (desc, message) in [
        (
            SpecDesc { kind: 9, ..description() },
            "native join: no join kind 9",
        ),
        (
            SpecDesc { extension: 4, ..description() },
            "native join: no extension 4",
        ),
        (
            SpecDesc { key_count: 1, ..description() },
            "native join: key pointer is null",
        ),
        (
            SpecDesc { stored_count: -1, ..description() },
            "native join: stored column count must not be negative [value=-1]",
        ),
        (
            SpecDesc { paired: 0, is_ordered: 1, ..description() },
            "native join: an order of rows that pair with none",
        ),
        (
            SpecDesc { deferred: &0, deferred_count: 1, ..description() },
            "native join: a join without a key by the numbers of its rows",
        ),
    ] {
        assert_eq!(failure(qdb_join_create_spec(&desc, allocator)), message);
    }
    assert_eq!(
        failure(qdb_join_build_rows(null())),
        "native join: build pointer is null"
    );
    // nothing to free
    qdb_join_destroy_spec(std::ptr::null_mut());
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn next_round_with_symbol_maps_and_renew_reader_through_entry_points() {
    use crate::kernel::bitmap_index::BitmapIndex;
    use crate::kernel::symbol_map::SymbolMapDesc;

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let allocator_ptr: *const QdbAllocator = &allocator;

    let distinct = 4_500usize;
    let build_texts: Vec<Vec<u8>> = (1..=distinct).map(|i| utf16(&format!("sym_{i}"))).collect();
    let probe_texts: Vec<Vec<u8>> = (1..=distinct + 10)
        .map(|i| utf16(&format!("sym_{i}")))
        .collect();
    let build_dict = Dictionary::new(build_texts.clone(), 1);
    let probe_dict = Dictionary::new(probe_texts, 2);
    let map_desc = build_dict.map();

    let mut rng = StdRng::seed_from_u64(11);
    let build_rows: Vec<Row> = (0..distinct)
        .map(|i| vec![Some(build_texts[i].clone()), long(i as i64)])
        .collect();
    let probe_rows: Vec<Row> = [0usize, 10, 42, distinct + 5]
        .into_iter()
        .map(|i| vec![Some(utf16(&format!("sym_{}", i + 1))), long(i as i64)])
        .collect();
    let mut build_rel = Relation::new(
        vec![SqlType::SYMBOL, SqlType::LONG],
        build_rows,
        1,
        &mut rng,
    );
    build_rel.dictionaries[0] = Some(build_dict);
    let mut probe_rel = Relation::new(
        vec![SqlType::SYMBOL, SqlType::LONG],
        probe_rows,
        2,
        &mut rng,
    );
    probe_rel.dictionaries[0] = Some(probe_dict);
    let build_batch = build_rel.batch(&build_rel.rows, &mut rng);
    let probe_batch = probe_rel.batch(&probe_rel.rows, &mut rng);

    let keys = [KeyDesc {
        ty: SqlType::SYMBOL.code(),
        build: 0,
        probe: 0,
        is_null_equal: 0,
    }];
    let stored = [
        TypedColumn { column: 0, ty: SqlType::SYMBOL.code() },
        TypedColumn { column: 1, ty: SqlType::LONG.code() },
    ];
    let output = [0u32, 1];
    let desc = SpecDesc {
        kind: 3, // FULL
        keys: keys.as_ptr(),
        key_count: 1,
        stored: stored.as_ptr(),
        stored_count: 2,
        output: output.as_ptr(),
        output_count: 2,
        ..description()
    };
    let spec = address(qdb_join_create_spec(&desc, allocator_ptr));
    let build = address(qdb_join_create_build(
        spec,
        allocator_ptr,
        distinct as i64,
        0,
    ));
    let driver = address(qdb_join_create_build_driver(spec, allocator_ptr));
    let lasting = [0u8; 2];
    assert_eq!(
        qdb_join_push(
            build,
            driver,
            build_batch.descs.as_ptr(),
            2,
            distinct as i64,
            lasting.as_ptr()
        ),
        1
    );
    assert_eq!(qdb_join_finish(build, driver), 0);

    // 1. Valid non-null `symbol_maps` through `qdb_join_next_round_step`
    let build_syms = build_rel.symbols();
    loop {
        let tasks = next_round_step(
            build,
            build_syms.as_ptr(),
            build_syms.len() as i32,
            &map_desc,
            1,
            1,
        );
        assert!(tasks != FAILED_CALL, "{}", failure_message());
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            assert_eq!(qdb_join_merge(build, driver, task), 0);
        }
    }

    // Probe and read unmatched rows via reader, then renew reader with 0 and i64::MAX and re-read
    let probe = address(qdb_join_create_probe(spec, 0, allocator_ptr));
    let batch: *mut Held<RowBatch> = address(qdb_batch_create(allocator_ptr));
    let batch_rows = || {
        let desc: *const RowBatchDesc = batch.cast();
        // SAFETY: the batch is live and starts with its description.
        unsafe { (*desc).rows as usize }
    };
    assert_eq!(
        qdb_join_begin(probe, build, probe_batch.descs.as_ptr(), 2, 4),
        0
    );
    let mut matched = 0usize;
    loop {
        let p = qdb_join_next(probe, build, std::ptr::null_mut(), i64::MAX, batch);
        assert!(p != FAILED_CALL, "{}", failure_message());
        matched += batch_rows();
        if p == NEEDS_INPUT {
            break;
        }
    }
    // 3 probe rows match + 1 unmatched probe row in FULL join = 4 rows
    assert_eq!(matched, 4);

    let reader = address(qdb_join_create_reader(spec, allocator_ptr));
    let units = qdb_join_units(build);
    assert!(units > 0);
    let read_unmatched = |reader| {
        let mut count = 0usize;
        for unit in 0..units {
            assert_eq!(qdb_join_reader_begin(reader, build, unit), 0);
            loop {
                let p = qdb_join_reader_next(reader, build, batch);
                assert!(p != FAILED_CALL, "{}", failure_message());
                count += batch_rows();
                if p == NEEDS_INPUT {
                    break;
                }
            }
        }
        count
    };
    let unmatched = read_unmatched(reader);
    assert_eq!(unmatched, distinct - 3);
    // Renew reader (0 excess and i64::MAX excess) and verify re-read works cleanly
    assert_eq!(qdb_join_renew_reader(reader, 0), 0);
    assert_eq!(read_unmatched(reader), distinct - 3);
    assert_eq!(qdb_join_renew_reader(reader, i64::MAX), 0);
    assert_eq!(read_unmatched(reader), distinct - 3);
    // Null reader handle must fail cleanly
    assert_eq!(qdb_join_renew_reader(std::ptr::null_mut(), 0), FAILED_CALL);

    // 2. Malformed `symbol_maps` descriptors must return FAILED_CALL cleanly with zero leaks
    for (bad, expected_msg) in [
        (
            SymbolMapDesc {
                index: BitmapIndex { entries: 0, ..map_desc.index },
                ..map_desc
            },
            "native join: a symbol map without index entries",
        ),
        (
            SymbolMapDesc {
                index: BitmapIndex { blocks: 0, ..map_desc.index },
                ..map_desc
            },
            "native join: a symbol map without index blocks",
        ),
        (
            SymbolMapDesc { last_hash: 6, ..map_desc },
            "native join: a symbol map with an invalid hash mask",
        ),
        (
            SymbolMapDesc {
                index: BitmapIndex { block_mask: u64::MAX, ..map_desc.index },
                ..map_desc
            },
            "native join: a symbol map with an invalid block mask",
        ),
    ] {
        let bad_build = address(qdb_join_create_build(spec, allocator_ptr, 16, 0));
        let bad_driver = address(qdb_join_create_build_driver(spec, allocator_ptr));
        assert_eq!(
            qdb_join_push(
                bad_build,
                bad_driver,
                build_batch.descs.as_ptr(),
                2,
                16,
                lasting.as_ptr()
            ),
            1
        );
        assert_eq!(qdb_join_finish(bad_build, bad_driver), 0);
        let res = loop {
            let tasks = next_round_step(
                bad_build,
                build_syms.as_ptr(),
                build_syms.len() as i32,
                &bad,
                1,
                1,
            );
            if tasks <= 0 {
                break tasks;
            }
            for task in 0..tasks {
                assert_eq!(qdb_join_merge(bad_build, bad_driver, task), 0);
            }
        };
        assert_eq!(res, FAILED_CALL);
        assert_eq!(failure_message(), expected_msg);
        qdb_join_destroy_build_driver(bad_driver);
        qdb_join_destroy_build(bad_build);
    }

    qdb_batch_destroy(batch);
    qdb_join_destroy_reader(reader);
    qdb_join_destroy_probe(probe);
    qdb_join_destroy_build_driver(driver);
    qdb_join_destroy_build(build);
    qdb_join_destroy_spec(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Incompatible specs (narrow vs wide linked, mismatched deferred/fold/residual/field types,
/// and mismatched block SideSpec) must be rejected cleanly across all FFI and Rust entry points,
/// `ProbeDriver::resolve` must reject a changed `build_id`, and `EitherReader::begin` must
/// reject `unit >= side.units()`.
#[test]
fn incompatible_specs_and_changed_build_id_are_rejected() {
    use crate::kernel::join::block::{Side, SideDriver, SideSpec};
    use crate::kernel::join::{
        Build, BuildDriver, BuildReader, Deferred, EitherBuild, EitherBuildDriver, EitherReader,
        EitherSpec, Extension, JoinKind, JoinSpec, KeyColumn, NumberedReader, PairColumn,
        ProbeDriver, SpecParts,
    };
    use crate::kernel::lists::Excess;
    use crate::kernel::progress::Progress;
    use std::sync::Arc;

    let tas = TestAllocatorState::new();
    {
        let allocator = &tas.allocator();

        let key_long = [KeyColumn {
            ty: SqlType::LONG,
            build: 0,
            probe: 0,
            is_null_equal: false,
        }];
        let narrow_stored = [(0u32, SqlType::LONG), (1, SqlType::LONG)];
        let diff_type_stored = [(0u32, SqlType::LONG), (1, SqlType::DOUBLE)];
        // Wide stored (> 128 B) triggers linked payload layout
        let wide_stored: Vec<(u32, SqlType)> = (0..18u32).map(|c| (c, SqlType::LONG)).collect();
        let wide_output: Vec<u32> = (0..18u32).collect();

        let make_spec = |parts: SpecParts| {
            Arc::try_new_in(JoinSpec::new(parts, allocator).unwrap(), allocator.clone()).unwrap()
        };

        let base_spec = make_spec(SpecParts {
            kind: JoinKind::Pairs { keeps_probe: true, keeps_build: true },
            keys: &key_long,
            stored: &narrow_stored,
            output: &[0, 1],
            deferred: None,
            residual: None,
            extension: Extension::ByKeys,
            is_counting: false,
            extremes: None,
        });
        let wide_spec = make_spec(SpecParts {
            kind: JoinKind::Pairs { keeps_probe: true, keeps_build: true },
            keys: &key_long,
            stored: &wide_stored,
            output: &wide_output,
            deferred: None,
            residual: None,
            extension: Extension::ByKeys,
            is_counting: false,
            extremes: None,
        });
        let diff_type_spec = make_spec(SpecParts {
            kind: JoinKind::Pairs { keeps_probe: true, keeps_build: true },
            keys: &key_long,
            stored: &diff_type_stored,
            output: &[0, 1],
            deferred: None,
            residual: None,
            extension: Extension::ByKeys,
            is_counting: false,
            extremes: None,
        });
        let deferred_spec = make_spec(SpecParts {
            kind: JoinKind::Pairs { keeps_probe: true, keeps_build: false },
            keys: &key_long,
            stored: &narrow_stored,
            output: &[0],
            deferred: Some(Deferred { columns: &[1], numbers_near_keys: true }),
            residual: None,
            extension: Extension::ByKeys,
            is_counting: false,
            extremes: None,
        });
        let no_deferred_spec = make_spec(SpecParts {
            kind: JoinKind::Pairs { keeps_probe: true, keeps_build: false },
            keys: &key_long,
            stored: &narrow_stored,
            output: &[0],
            deferred: None,
            residual: None,
            extension: Extension::ByKeys,
            is_counting: false,
            extremes: None,
        });
        let residual_a = [PairColumn::Probe(0), PairColumn::Build(1)];
        let residual_b = [PairColumn::Probe(1), PairColumn::Build(1)];
        let fold_spec = make_spec(SpecParts {
            kind: JoinKind::Semi,
            keys: &key_long,
            stored: &narrow_stored,
            output: &[],
            deferred: None,
            residual: Some(&residual_a),
            extension: Extension::ByKeys,
            is_counting: false,
            extremes: Some(1),
        });
        let no_fold_spec = make_spec(SpecParts {
            kind: JoinKind::Semi,
            keys: &key_long,
            stored: &narrow_stored,
            output: &[],
            deferred: None,
            residual: Some(&residual_a),
            extension: Extension::ByKeys,
            is_counting: false,
            extremes: None,
        });
        let diff_residual_spec = make_spec(SpecParts {
            kind: JoinKind::Semi,
            keys: &key_long,
            stored: &narrow_stored,
            output: &[],
            deferred: None,
            residual: Some(&residual_b),
            extension: Extension::ByKeys,
            is_counting: false,
            extremes: None,
        });

        // Build a finished table for `base_spec` and `deferred_spec`
        let inputs = inputs();
        let build_base = Build::new(Arc::clone(&base_spec), 4, 0, allocator).unwrap();
        let mut base_driver = BuildDriver::new(Arc::clone(&base_spec), allocator).unwrap();
        // SAFETY: `inputs.build` lives through `push`.
        unsafe {
            assert!(base_driver
                .push(build_base.partitioning(), &inputs.build.descs, 4, &[0, 0])
                .unwrap());
        }
        build_base.finish(&mut base_driver).unwrap();
        loop {
            // SAFETY: no symbol columns.
            let tasks = unsafe { build_base.next_round(&[0, 0], 1).unwrap() };
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                build_base.merge(&mut base_driver, task).unwrap();
            }
        }

        // 1. `ProbeDriver::begin`, `BuildReader::begin`/`next`, `Build::finish`/`merge` reject
        //    incompatible specs (narrow vs wide linked, mismatched field types, deferred, fold, residual).
        for other in [&wide_spec, &diff_type_spec] {
            let mut probe = ProbeDriver::new(Arc::clone(other), allocator).unwrap();
            // SAFETY: rejected on spec check before reading columns.
            let err = unsafe { probe.begin(&build_base, &inputs.probe.descs, 4) }.unwrap_err();
            assert_eq!(err.message(), "a part of another join");

            let mut reader = BuildReader::new(Arc::clone(other), allocator).unwrap();
            assert_eq!(
                reader.begin(&build_base, 0).unwrap_err().message(),
                "a part of another join"
            );
            let mut out = RowBatch::new(allocator);
            // SAFETY: rejected on spec check before reading table.
            assert_eq!(
                unsafe { reader.next(&build_base, &mut out) }
                    .unwrap_err()
                    .message(),
                "a part of another join"
            );

            let mut wrong_driver = BuildDriver::new(Arc::clone(other), allocator).unwrap();
            let fresh_build = Build::new(Arc::clone(&base_spec), 4, 0, allocator).unwrap();
            assert_eq!(
                fresh_build.finish(&mut wrong_driver).unwrap_err().message(),
                "a part of another join"
            );
            assert_eq!(
                fresh_build
                    .merge(&mut wrong_driver, 0)
                    .unwrap_err()
                    .message(),
                "a part of another join"
            );
        }

        // Mismatched `deferred`, `fold`, and `residual` specs are rejected too
        for (spec_a, spec_b) in [
            (&deferred_spec, &no_deferred_spec),
            (&fold_spec, &no_fold_spec),
            (&no_fold_spec, &diff_residual_spec),
        ] {
            let mut build_a =
                EitherBuild::Keyed(Build::new(Arc::clone(spec_a), 4, 0, allocator).unwrap());
            let mut driver_b =
                EitherBuildDriver::Keyed(BuildDriver::new(Arc::clone(spec_b), allocator).unwrap());
            // SAFETY: rejected on spec check.
            assert_eq!(
                unsafe { driver_b.push(&build_a, &inputs.build.descs, 4, &[0, 0]) }
                    .unwrap_err()
                    .message(),
                "a part of another join"
            );
            assert_eq!(
                driver_b
                    .renew(&mut build_a, &mut Excess::new(0))
                    .unwrap_err()
                    .message(),
                "a part of another join"
            );
            assert_eq!(
                build_a.finish(&mut driver_b).unwrap_err().message(),
                "a part of another join"
            );
        }

        // `NumberedReader::read` rejects incompatible spec
        let mut num_reader = NumberedReader::new(Arc::clone(&wide_spec), &[0], allocator).unwrap();
        let mut out = RowBatch::new(allocator);
        // SAFETY: rejected on spec check before reading batch.
        assert_eq!(
            unsafe { num_reader.read(&build_base, &mut out, 0) }
                .unwrap_err()
                .message(),
            "a part of another join"
        );

        // 2. `ProbeDriver::resolve` rejects a changed `build_id` (both another build and renewed build).
        let build_res_1 = Build::new(Arc::clone(&no_fold_spec), 4, 0, allocator).unwrap();
        let mut drv_res = BuildDriver::new(Arc::clone(&no_fold_spec), allocator).unwrap();
        // SAFETY: `inputs.build` lives through `push`.
        unsafe {
            assert!(drv_res
                .push(build_res_1.partitioning(), &inputs.build.descs, 4, &[0, 0])
                .unwrap());
        }
        build_res_1.finish(&mut drv_res).unwrap();
        loop {
            // SAFETY: no symbols.
            let tasks = unsafe { build_res_1.next_round(&[0, 0], 1).unwrap() };
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                build_res_1.merge(&mut drv_res, task).unwrap();
            }
        }
        let build_res_2 = Build::new(Arc::clone(&no_fold_spec), 4, 0, allocator).unwrap();
        let mut drv_res_2 = BuildDriver::new(Arc::clone(&no_fold_spec), allocator).unwrap();
        // SAFETY: `inputs.build` lives through `push`.
        unsafe {
            assert!(drv_res_2
                .push(build_res_2.partitioning(), &inputs.build.descs, 4, &[0, 0])
                .unwrap());
        }
        build_res_2.finish(&mut drv_res_2).unwrap();
        loop {
            // SAFETY: no symbols.
            let tasks = unsafe { build_res_2.next_round(&[0, 0], 1).unwrap() };
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                build_res_2.merge(&mut drv_res_2, task).unwrap();
            }
        }
        let mut probe_res = ProbeDriver::new(Arc::clone(&no_fold_spec), allocator).unwrap();
        // SAFETY: `inputs.probe` stays alive through `begin`, `next`, and `resolve`.
        unsafe {
            probe_res
                .begin(&build_res_1, &inputs.probe.descs, 4)
                .unwrap();
            let progress = probe_res
                .next(&build_res_1, None, usize::MAX, &mut out)
                .unwrap();
            assert_eq!(progress, Progress::Evaluate);
            assert_eq!(
                probe_res
                    .resolve(&build_res_2, &[], &[])
                    .unwrap_err()
                    .message(),
                "a probe that changes its table"
            );
            // Resolving with the original build still succeeds cleanly afterwards.
            probe_res.resolve(&build_res_1, &[], &[]).unwrap();
        }

        // 3. `Side::finish` and `EitherBuildDriver::{push,renew}` reject mismatched `SideSpec`,
        //    and `EitherReader::begin` rejects `unit >= side.units()`.
        let side_a_spec = Arc::try_new_in(
            SideSpec::new(&[(0, SqlType::LONG)], true, allocator).unwrap(),
            allocator.clone(),
        )
        .unwrap();
        let side_b_type = Arc::try_new_in(
            SideSpec::new(&[(0, SqlType::DOUBLE)], true, allocator).unwrap(),
            allocator.clone(),
        )
        .unwrap();
        let side_b_unmarked = Arc::try_new_in(
            SideSpec::new(&[(0, SqlType::LONG)], false, allocator).unwrap(),
            allocator.clone(),
        )
        .unwrap();
        let side_a = Side::new(side_a_spec, allocator);
        for wrong_side in [side_b_type, side_b_unmarked] {
            let mut wrong_drv = SideDriver::new(wrong_side, allocator).unwrap();
            assert_eq!(
                side_a.finish(&mut wrong_drv).unwrap_err().message(),
                "a part of another join"
            );
        }

        let block_spec_a = EitherSpec::new(
            SpecParts {
                kind: JoinKind::Pairs { keeps_probe: true, keeps_build: true },
                keys: &[],
                stored: &[(0, SqlType::LONG)],
                output: &[0],
                deferred: None,
                residual: None,
                extension: Extension::ByKeys,
                is_counting: false,
                extremes: None,
            },
            None,
            false,
            allocator,
        )
        .unwrap();
        let block_spec_b = EitherSpec::new(
            SpecParts {
                kind: JoinKind::Pairs { keeps_probe: true, keeps_build: true },
                keys: &[],
                stored: &[(0, SqlType::DOUBLE)],
                output: &[0],
                deferred: None,
                residual: None,
                extension: Extension::ByKeys,
                is_counting: false,
                extremes: None,
            },
            None,
            false,
            allocator,
        )
        .unwrap();
        let mut block_build = EitherBuild::new(&block_spec_a, 4, 0, allocator).unwrap();
        let mut block_drv_ok = EitherBuildDriver::new(&block_spec_a, allocator).unwrap();
        let mut block_drv_bad = EitherBuildDriver::new(&block_spec_b, allocator).unwrap();
        // SAFETY: rejected on spec check.
        assert_eq!(
            unsafe { block_drv_bad.push(&block_build, &inputs.build.descs, 4, &[0, 0]) }
                .unwrap_err()
                .message(),
            "a part of another join"
        );
        assert_eq!(
            block_drv_bad
                .renew(&mut block_build, &mut Excess::new(0))
                .unwrap_err()
                .message(),
            "a part of another join"
        );
        // Finish a valid block build and test `EitherReader::begin` rejecting `unit >= side.units()`.
        // SAFETY: `inputs.build` stays alive through `push`.
        unsafe {
            assert!(block_drv_ok
                .push(&block_build, &inputs.build.descs, 4, &[0, 0])
                .unwrap());
        }
        block_build.finish(&mut block_drv_ok).unwrap();
        // SAFETY: no symbol columns.
        assert_eq!(unsafe { block_build.next_round(&[0, 0], 1).unwrap() }, 0);
        let mut either_reader = EitherReader::new(&block_spec_a, allocator).unwrap();
        let units = block_build.units().unwrap();
        assert_eq!(units, 1);
        assert_eq!(
            either_reader
                .begin(&block_build, units)
                .unwrap_err()
                .message(),
            "no such unit of build rows"
        );
        assert_eq!(
            either_reader
                .begin(&block_build, usize::MAX)
                .unwrap_err()
                .message(),
            "no such unit of build rows"
        );
        either_reader.begin(&block_build, 0).unwrap();
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn join_free_part_ffi_handles_errors_block_joins_and_partial_teardown() {
    // Null handle checks across all three FFI entry points.
    assert_eq!(qdb_join_free_parts(null()), FAILED_CALL);
    assert_eq!(qdb_join_part_bytes(null()), FAILED_CALL);
    assert_eq!(qdb_join_free_part(null(), 0), FAILED_CALL);

    let inputs = inputs();
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let allocator: *const QdbAllocator = &allocator;

    // 1) Hash join (`EitherBuild::Hash`): pre-completion, bounds errors, partial free + renew,
    //    and partial free + destroy.
    let key = KeyDesc {
        ty: SqlType::LONG.code(),
        build: 0,
        probe: 0,
        is_null_equal: 1,
    };
    let stored = [0, 1].map(|column| TypedColumn { column, ty: SqlType::LONG.code() });
    let output = [0u32, 1];
    let hash_desc = SpecDesc {
        kind: 0,
        keys: &key,
        key_count: 1,
        stored: stored.as_ptr(),
        stored_count: 2,
        output: output.as_ptr(),
        output_count: 2,
        ..description()
    };
    let hash_spec = address(qdb_join_create_spec(&hash_desc, allocator));
    let build = address(qdb_join_create_build(hash_spec, allocator, 4, 0));
    let driver = address(qdb_join_create_build_driver(hash_spec, allocator));
    let columns = inputs.build.descs.as_ptr();
    let lasting = [0u8; 2];

    // Before completion: 0 freeable parts, 0 part bytes, and `free_part` fails cleanly.
    assert_eq!(
        qdb_join_push(build, driver, columns, 2, 4, lasting.as_ptr()),
        1
    );
    assert_eq!(qdb_join_free_parts(build), 0);
    assert_eq!(qdb_join_part_bytes(build), 0);
    assert_eq!(qdb_join_free_part(build, 0), FAILED_CALL);
    assert!(!failure_message().is_empty());

    // Complete build.
    assert_eq!(qdb_join_finish(build, driver), 0);
    loop {
        let tasks = next_round_step(build, [0u64; 2].as_ptr(), 2, null(), 0, 1);
        assert!(tasks >= 0, "{}", failure_message());
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            assert_eq!(qdb_join_merge(build, driver, task), 0);
        }
    }

    let parts = qdb_join_free_parts(build);
    assert!(parts >= 1);
    assert!(qdb_join_part_bytes(build) > 0);
    assert_eq!(qdb_join_free_part(build, -1), FAILED_CALL);
    assert_eq!(qdb_join_free_part(build, parts), FAILED_CALL);

    // Partial teardown (free part 0 twice idempotently) followed by renew + second build.
    assert_eq!(qdb_join_free_part(build, 0), 0);
    assert_eq!(qdb_join_free_part(build, 0), 0);
    assert_eq!(qdb_join_renew_build(build, 4, 0), 0);
    assert_eq!(qdb_join_renew_build_driver(driver, build, 0), 0);
    assert_eq!(qdb_join_free_parts(build), 0);
    assert_eq!(
        qdb_join_push(build, driver, columns, 2, 4, lasting.as_ptr()),
        1
    );
    assert_eq!(qdb_join_finish(build, driver), 0);
    loop {
        let tasks = next_round_step(build, [0u64; 2].as_ptr(), 2, null(), 0, 1);
        assert!(tasks >= 0, "{}", failure_message());
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            assert_eq!(qdb_join_merge(build, driver, task), 0);
        }
    }
    assert!(qdb_join_free_parts(build) >= 1);
    // Partial free + destroy releases everything with zero leaks.
    assert_eq!(qdb_join_free_part(build, 0), 0);
    qdb_join_destroy_build_driver(driver);
    qdb_join_destroy_build(build);
    qdb_join_destroy_spec(hash_spec);

    // 2) Block join (`EitherBuild::Block`, 0 keys): 0 freeable parts and `free_part` fails.
    let block_desc = SpecDesc {
        kind: 0,
        stored: stored.as_ptr(),
        stored_count: 2,
        output: output.as_ptr(),
        output_count: 2,
        ..description()
    };
    let block_spec = address(qdb_join_create_spec(&block_desc, allocator));
    let block_build = build_of(block_spec, &inputs.build, allocator);
    assert_eq!(qdb_join_free_parts(block_build), 0);
    assert_eq!(qdb_join_part_bytes(block_build), 0);
    assert_eq!(qdb_join_free_part(block_build, 0), FAILED_CALL);
    qdb_join_destroy_build(block_build);
    qdb_join_destroy_spec(block_spec);
    assert_eq!(tas.rss_mem_used(), 0);
}
