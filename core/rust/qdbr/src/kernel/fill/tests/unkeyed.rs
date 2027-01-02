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

//! Parallel unkeyed FILL and lock-free single-block `StepStates` tests.

use super::*;
use crate::allocator::{AcVec, TestAllocatorState};
use crate::kernel::fill::tests::ways::Ride;
use crate::kernel::fill::{FillDriver, FillReader, Filling};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::{test_seed, BATCH_ROWS};
use rand::SeedableRng;
use std::sync::Mutex;

/// Runs `Filling` with explicit `input_drivers` and `output_drivers`, returning
/// `(rows, parts, has_step_states)`.
fn run_filling(
    case: &Case,
    input_drivers: usize,
    output_drivers: usize,
    has_threads: bool,
    shuffle_parts: bool,
    rng: &mut StdRng,
    tas: &TestAllocatorState,
) -> KernelResult<(Vec<Row>, u64, bool)> {
    let allocator = &tas.allocator();
    let spec = case.spec(allocator)?;
    let constants = case
        .relation
        .batch(std::slice::from_ref(&case.constants), rng);
    // SAFETY: `constants` lives for the call.
    let filling = unsafe {
        Filling::new(
            Arc::clone(&spec),
            &constants.descs,
            input_drivers,
            allocator,
        )
    }?;
    constants.end();
    if output_drivers != input_drivers {
        filling.set_output_drivers(output_drivers)?;
    }
    let mut inputs = Vec::with_capacity(input_drivers);
    for _ in 0..input_drivers {
        inputs.push((FillDriver::new(Arc::clone(&spec), allocator)?, vec![]));
    }
    let rows = &case.relation.rows;
    for range in cut(rows.len(), BATCH_ROWS, rng) {
        let batch = case.relation.batch(&rows[range.clone()], rng);
        let d = rng.random_range(0..input_drivers);
        inputs[d].1.push((batch, range));
    }
    let idle = Mutex::new(vec![]);
    for_each_driver(inputs, has_threads, |_, (mut driver, batches)| {
        for (batch, range) in batches {
            // SAFETY: `batch` lives for the call.
            let progress =
                unsafe { driver.push(&filling, &batch.descs, range.len(), range.start as u64) }?;
            batch.end();
            assert_eq!(progress, Progress::NeedsInput);
        }
        filling.finish(&mut driver)?;
        idle.lock().unwrap().push(Passed(driver));
        Ok(())
    })?;
    let expected_first = rows.iter().map(|row| as_long(&row[0])).min();
    assert_eq!(filling.first_bucket(), expected_first);
    filling.lay_grid(&case.grid())?;
    let mut idle: Vec<FillDriver> = idle
        .into_inner()
        .unwrap()
        .into_iter()
        .map(|d| d.0)
        .collect();
    run_rounds(
        &mut idle,
        has_threads,
        rng,
        || filling.next_round(None),
        |driver, task| filling.merge(driver, task),
    )?;
    let parts = filling.parts()?;
    let has_step_states = filling.has_step_states()?;
    let mut part_ids: Vec<u64> = (0..parts).collect();
    if shuffle_parts && part_ids.len() > 1 {
        part_ids.reverse();
    }
    let reader_count = output_drivers.max(1);
    let mut readers = Vec::with_capacity(reader_count);
    for r in 0..reader_count {
        let own: Vec<u64> = part_ids
            .iter()
            .copied()
            .skip(r)
            .step_by(reader_count)
            .collect();
        let symbols = case.relation.symbols();
        readers.push((FillReader::new(&spec, &symbols, allocator)?, own));
    }
    let output = Mutex::new(vec![]);
    for_each_driver(readers, has_threads, |_, (mut reader, own_parts)| {
        let mut outputs = Outputs::new(allocator);
        for part in own_parts {
            reader.begin(&filling, part)?;
            let mut part_rows = vec![];
            loop {
                let p = reader.next(&filling, outputs.batch())?;
                part_rows.extend(outputs.take());
                match p {
                    Progress::HasOutput => (),
                    Progress::NeedsInput => break,
                    other => panic!("unexpected progress {other:?}"),
                }
            }
            output.lock().unwrap().push((part, part_rows));
        }
        outputs.end();
        Ok(())
    })?;
    drop((filling, idle, spec));
    let mut output = output.into_inner().unwrap();
    output.sort_by_key(|(part, _)| *part);
    Ok((
        output.into_iter().flat_map(|(_, r)| r).collect(),
        parts,
        has_step_states,
    ))
}

/// Verifies bit-exact equivalence between `Filling` and `FillStream` for an unkeyed case.
fn assert_unkeyed_matches_stream(
    case: &mut Case,
    input_drivers: usize,
    output_drivers: usize,
    rng: &mut StdRng,
) -> (u64, bool) {
    let tas = TestAllocatorState::new();
    let (actual, parts, has_step_states) = run_filling(
        case,
        input_drivers,
        output_drivers,
        output_drivers > 1,
        true,
        rng,
        &tas,
    )
    .unwrap();
    assert_eq!(tas.rss_mem_used(), 0);

    let saved_rows = case.relation.rows.clone();
    let saved_lines = case.lines;
    case.relation.rows.sort_by_key(|row| as_long(&row[0]));
    if case.relation.rows.is_empty() && case.lines.is_none() {
        case.lines = Some(0);
    }
    let tas_stream = TestAllocatorState::new();
    let expected = case.stream(BATCH_ROWS, rng, &tas_stream).unwrap().unwrap();
    assert_eq!(tas_stream.rss_mem_used(), 0);
    case.relation.rows = saved_rows;
    case.lines = saved_lines;

    let actual = case.plain(actual);
    let expected = case.plain(expected);
    assert_eq!(actual.len(), expected.len());
    for (line, (a, e)) in actual.iter().zip(&expected).enumerate() {
        assert_eq!(a, e, "line {line}, fills={:?}", case.fills);
    }
    (parts, has_step_states)
}

#[test]
fn unkeyed_shape_cutoffs_and_balanced_partitioning() {
    let rng = &mut StdRng::seed_from_u64(101);
    let carried_cols = [
        (SqlType::LONG, Fill::Previous(1)),
        (SqlType::DOUBLE, Fill::Linear),
    ];
    let stateless_cols = [
        (SqlType::LONG, Fill::Null),
        (SqlType::DOUBLE, Fill::Constant),
    ];

    // 1. At exact threshold 16_384 buckets with 4 drivers -> collapses to 1 part, no StepStates.
    let mut at_limit = Case::new(&carried_cols, 0, 1, 16_384, 1, rng);
    at_limit.lines = Some(16_384);
    at_limit.relation.rows.sort_by_key(line_of);
    let (parts, has_step_states) = assert_unkeyed_matches_stream(&mut at_limit, 4, 4, rng);
    assert_eq!(parts, 1);
    assert!(!has_step_states);

    // 2. Just above threshold 16_385 buckets with 4 drivers -> splits into >= 2 parts with StepStates.
    let mut above_limit = Case::new(&carried_cols, 0, 1, 16_385, 1, rng);
    above_limit.lines = Some(16_385);
    above_limit.relation.rows.sort_by_key(line_of);
    let (parts, has_step_states) = assert_unkeyed_matches_stream(&mut above_limit, 4, 4, rng);
    assert!(parts >= 2, "expected >= 2 parts above 16_384, got {parts}");
    assert!(has_step_states, "expected lock-free StepStates");

    // 3. Above threshold with drivers == 1 -> collapses to 1 part, no StepStates.
    let (parts_1d, has_ss_1d) = assert_unkeyed_matches_stream(&mut above_limit, 1, 1, rng);
    assert_eq!(parts_1d, 1);
    assert!(!has_ss_1d);

    // 4. Huge expansion: 10 input rows expanding to 100_000 buckets with input_drivers=1, output_drivers=4.
    let mut sparse = Case::new(&carried_cols, 0, 1, 100_000, 0, rng);
    sparse.lines = Some(100_000);
    sparse.relation.rows = (0..10)
        .map(|i| {
            let line = 2_000 + i * 9_500;
            vec![
                long(bucket(line)),
                long((i as i64 + 1) * 100),
                Some(((i as f64) * 12.5).to_le_bytes().to_vec()),
            ]
        })
        .collect();
    let (parts, has_step_states) = assert_unkeyed_matches_stream(&mut sparse, 1, 4, rng);
    assert!(
        (4..=32).contains(&parts),
        "expected balanced 4..=32 parts for 100k expansion, got {parts}"
    );
    assert!(has_step_states);

    // 5. Stateless NULL / CONSTANT above threshold -> parallel parts, ZERO StepStates.
    let mut stateless = Case::new(&stateless_cols, 0, 1, 40_000, 1, rng);
    stateless.lines = Some(40_000);
    stateless.relation.rows.sort_by_key(line_of);
    let (parts, has_step_states) = assert_unkeyed_matches_stream(&mut stateless, 4, 4, rng);
    assert!(parts >= 2, "expected >= 2 parts for stateless fill");
    assert!(
        !has_step_states,
        "stateless NULL/CONSTANT must not build StepStates"
    );
}

#[test]
fn unkeyed_parallel_all_types_and_strategies_match_stream() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    // Cover EVERY supported SQL type across NULL, CONSTANT, PREV, PREV(other), and LINEAR.
    let mut columns = vec![];
    for ty in types() {
        columns.push((ty, Fill::Null));
        columns.push((ty, Fill::Constant));
        let prev_col = (1 + columns.len()) as u32;
        columns.push((ty, Fill::Previous(prev_col)));
        if ty != SqlType::SYMBOL {
            // PREV(other_col) referencing the preceding column of the same type
            columns.push((ty, Fill::Previous(prev_col)));
        }
        if is_linear(ty) {
            columns.push((ty, Fill::Linear));
        }
    }
    let mut case = Case::new(&columns, 0, 1, 20_000, 2, rng);
    case.lines = Some(20_500);
    for row in &mut case.relation.rows {
        for (cell, &ty) in row.iter_mut().zip(&case.relation.types) {
            if is_failed(cell) {
                *cell = null_of(ty);
            }
        }
    }
    // Keep input unordered to verify parallel sort + unkeyed Filling matches sorted FillStream.
    let (parts, has_step_states) = assert_unkeyed_matches_stream(&mut case, 4, 4, rng);
    assert!(parts >= 2);
    assert!(has_step_states);

    // Also test bucket-ordered input (zero-sort `cut_runs` fast path) with 2 and 7 drivers.
    case.relation.rows.sort_by_key(line_of);
    for drivers in [1, 2, 7] {
        let (parts, has_step_states) =
            assert_unkeyed_matches_stream(&mut case, drivers, drivers, rng);
        if drivers > 1 {
            assert!(parts >= 2);
            assert!(has_step_states);
        } else {
            assert_eq!(parts, 1);
            assert!(!has_step_states);
        }
    }
}

#[test]
fn unkeyed_empty_single_and_two_rows_with_from_to() {
    let rng = &mut StdRng::seed_from_u64(103);
    let columns = [
        (SqlType::LONG, Fill::Null),
        (SqlType::VARCHAR, Fill::Constant),
        (SqlType::INT, Fill::Constant),
        (SqlType::VARCHAR, Fill::Previous(4)),
        (SqlType::DOUBLE, Fill::Linear),
        (SqlType::LONG, Fill::Linear),
    ];

    // 1. Empty input with explicit FROM..TO across 40_000 buckets (multi-part).
    let mut empty = Case::new(&columns, 0, 1, 0, 0, rng);
    empty.lines = Some(40_000);
    empty.constants[2] = Some(b"const_empty_table".to_vec());
    empty.constants[3] = Some(77i32.to_le_bytes().to_vec());
    let (parts, has_step_states) = assert_unkeyed_matches_stream(&mut empty, 4, 4, rng);
    assert!(parts >= 2);
    assert!(has_step_states);

    // 2. Empty input with no TO -> 0 parts, 0 rows.
    let mut no_to = Case::new(&columns, 0, 1, 0, 0, rng);
    no_to.lines = None;
    let tas = TestAllocatorState::new();
    let (rows, parts, _) = run_filling(&no_to, 4, 4, true, false, rng, &tas).unwrap();
    assert_eq!(parts, 0);
    assert!(rows.is_empty());
    assert_eq!(tas.rss_mem_used(), 0);

    // 3. Single observed row at line 20_000 with FROM 0 TO 40_000:
    //    leading buckets must be NULL for PREV & LINEAR; trailing must repeat row's values.
    let mut single = Case::new(&columns, 0, 1, 0, 0, rng);
    single.lines = Some(40_000);
    single.constants[2] = Some(b"const_one".to_vec());
    single.constants[3] = Some((-5i32).to_le_bytes().to_vec());
    single.relation.rows = vec![vec![
        long(bucket(20_000)),
        long(11),
        Some(b"c".to_vec()),
        Some(22i32.to_le_bytes().to_vec()),
        Some(b"observed_payload".to_vec()),
        Some(42.5f64.to_le_bytes().to_vec()),
        long(999),
    ]];
    let (parts, has_step_states) = assert_unkeyed_matches_stream(&mut single, 2, 4, rng);
    assert!(parts >= 2);
    assert!(has_step_states);

    // 4. Two observed rows spanning multiple parts (5_000 and 35_000) with FROM 0 TO 50_000:
    //    leading NULL, multi-part interpolation, and trailing repetition (not extrapolation!).
    let mut two = Case::new(&columns, 0, 1, 0, 0, rng);
    two.lines = Some(50_000);
    two.constants[2] = Some(b"const_two".to_vec());
    two.constants[3] = Some(3i32.to_le_bytes().to_vec());
    two.relation.rows = vec![
        vec![
            long(bucket(5_000)),
            long(1),
            Some(b"a".to_vec()),
            Some(1i32.to_le_bytes().to_vec()),
            Some(b"first_str".to_vec()),
            Some(10.0f64.to_le_bytes().to_vec()),
            long(100),
        ],
        vec![
            long(bucket(35_000)),
            long(2),
            Some(b"b".to_vec()),
            Some(2i32.to_le_bytes().to_vec()),
            Some(b"second_str".to_vec()),
            Some(70.0f64.to_le_bytes().to_vec()),
            long(700),
        ],
    ];
    let (parts, has_step_states) = assert_unkeyed_matches_stream(&mut two, 4, 4, rng);
    assert!(parts >= 3);
    assert!(has_step_states);
}

#[test]
fn unkeyed_linear_extreme_values_and_way_across_parts() {
    let rng = &mut StdRng::seed_from_u64(107);
    let columns = [
        (SqlType::BYTE, Fill::Linear),
        (SqlType::SHORT, Fill::Linear),
        (SqlType::CHAR, Fill::Linear),
        (SqlType::INT, Fill::Linear),
        (SqlType::LONG, Fill::Linear),
        (SqlType::FLOAT, Fill::Linear),
        (SqlType::DOUBLE, Fill::Linear),
    ];
    let mut case = Case::new(&columns, 0, 1, 0, 0, rng);
    case.lines = Some(40_000);
    let b = |v: i8| Some(v.to_le_bytes().to_vec());
    let s = |v: i16| Some(v.to_le_bytes().to_vec());
    let ch = |v: u16| Some(v.to_le_bytes().to_vec());
    let i32c = |v: i32| Some(v.to_le_bytes().to_vec());
    let f32c = |v: f32| Some(v.to_le_bytes().to_vec());
    let f64c = |v: f64| Some(v.to_le_bytes().to_vec());
    case.relation.rows = vec![
        vec![
            long(bucket(100)),
            b(i8::MIN),
            s(i16::MIN),
            ch(b'A' as u16),
            i32c(i32::MIN + 1),
            long(i64::MIN + 1),
            f32c(-0.0),
            f64c(-0.0),
        ],
        vec![
            long(bucket(17_000)),
            b(i8::MAX),
            s(i16::MAX),
            ch(b'Z' as u16),
            i32c(i32::MAX),
            long(i64::MAX),
            f32c(f32::MAX),
            f64c(f64::MAX),
        ],
        vec![
            long(bucket(25_000)),
            b(0),
            s(0),
            ch(0),          // CHAR NULL
            i32c(i32::MIN), // INT NULL
            long(i64::MIN), // LONG NULL
            f32c(f32::NAN),
            f64c(f64::NAN),
        ],
        vec![
            long(bucket(30_000)),
            b(5),
            s(50),
            ch(b'M' as u16),
            i32c(10),
            long(100),
            f32c(f32::NEG_INFINITY),
            f64c(f64::INFINITY),
        ],
        vec![
            long(bucket(38_000)),
            b(15),
            s(150),
            ch(b'Q' as u16),
            i32c(20),
            long(200),
            f32c(f32::INFINITY),
            f64c(f64::MIN_POSITIVE),
        ],
    ];
    let (parts, has_step_states) = assert_unkeyed_matches_stream(&mut case, 4, 4, rng);
    assert!(parts >= 2);
    assert!(has_step_states);

    // Unkeyed Fill::Way (`haversine_dist_deg`) across multiple parts (both joined and unjoined).
    for first_line in [0usize, 100usize] {
        let mut way_case = Case::new(&[(SqlType::BINARY, Fill::Way)], 0, 1, 0, 0, rng);
        way_case.lines = Some(35_000);
        let mut rides = vec![];
        for &line in &[first_line, 5_000, 18_000, 30_000] {
            let p0 = (
                10.0f64 + (line as f64) * 1e-4,
                20.0f64,
                bucket(line) + 1_000,
            );
            let p1 = (
                10.05f64 + (line as f64) * 1e-4,
                20.05f64,
                bucket(line) + HOUR - 1_000,
            );
            let mut bytes = Vec::with_capacity(64);
            for (lat, lon, ts) in [p0, p1] {
                bytes.extend(lat.to_le_bytes());
                bytes.extend(lon.to_le_bytes());
                bytes.extend(ts.to_le_bytes());
            }
            let len = 1.25f64;
            bytes.extend(len.to_le_bytes());
            bytes.extend(p1.0.to_radians().cos().to_le_bytes());
            way_case
                .relation
                .rows
                .push(vec![long(bucket(line)), Some(bytes)]);
            rides.push(Ride::new_for_test(line, p0, p1, len));
        }
        way_case.rides = vec![rides];
        let tas = TestAllocatorState::new();
        let (actual, parts, has_step_states) =
            run_filling(&way_case, 4, 4, true, true, rng, &tas).unwrap();
        assert_eq!(tas.rss_mem_used(), 0);
        assert!(parts >= 2);
        assert!(has_step_states);
        assert_eq!(actual.len(), 35_000);
        way_case.check_ways(&actual);

        // Also bit-exact vs FillStream.
        let tas_stream = TestAllocatorState::new();
        let expected = way_case
            .stream(BATCH_ROWS, rng, &tas_stream)
            .unwrap()
            .unwrap();
        assert_eq!(tas_stream.rss_mem_used(), 0);
        assert_eq!(way_case.plain(actual), way_case.plain(expected));
    }
}

#[test]
fn unkeyed_unordered_multi_range_and_carried_varlen_freed_ranges() {
    let rng = &mut StdRng::seed_from_u64(113);
    // 40_000 rows (~2 MiB fixed + wide VARCHAR/STRING/BINARY/DOUBLE[]) -> multiple ranges & parts!
    let columns = [
        (SqlType::VARCHAR, Fill::Previous(1)),
        (SqlType::STRING, Fill::Previous(2)),
        (SqlType::BINARY, Fill::Previous(3)),
        (SqlType::double_array(1), Fill::Previous(4)),
        (SqlType::DOUBLE, Fill::Linear),
    ];
    let lines = 40_000usize;
    let mut case = Case::new(&columns, 0, 1, 0, 0, rng);
    case.lines = Some(lines);
    let mut rows = Vec::with_capacity(lines / 2);
    for line in (0..lines).step_by(2) {
        let vc = if line % 10 == 0 {
            None
        } else if line % 10 == 2 {
            Some(Vec::new())
        } else {
            Some(format!("vc-{line:05}-{}", "x".repeat(48)).into_bytes())
        };
        let s_bytes: Vec<u8> = format!("st-{line:05}")
            .encode_utf16()
            .flat_map(u16::to_le_bytes)
            .collect();
        let bin = vec![(line & 0xff) as u8; 32];
        let mut arr = Vec::with_capacity(24);
        arr.extend_from_slice(&2u32.to_le_bytes());
        arr.extend_from_slice(&0u32.to_le_bytes());
        arr.extend_from_slice(&(line as f64).to_le_bytes());
        arr.extend_from_slice(&((line + 1) as f64).to_le_bytes());
        rows.push(vec![
            long(bucket(line)),
            vc,
            Some(s_bytes),
            Some(bin),
            Some(arr),
            Some((line as f64 * 0.5).to_le_bytes().to_vec()),
        ]);
    }
    // Shuffle rows to force parallel sort (`is_ordered == false`, multi-range `Task::Split` + `Task::Sort`).
    for i in (1..rows.len()).rev() {
        rows.swap(i, rng.random_range(0..=i));
    }
    case.relation.rows = rows;
    let (parts, has_step_states) = assert_unkeyed_matches_stream(&mut case, 4, 4, rng);
    assert!(parts >= 2);
    assert!(has_step_states);
}

#[test]
fn unkeyed_calendars_dst_and_nano_match_stream() {
    let rng = &mut StdRng::seed_from_u64(127);
    let columns = [
        (SqlType::LONG, Fill::Previous(1)),
        (SqlType::DOUBLE, Fill::Linear),
        (SqlType::INT, Fill::Constant),
    ];
    for step in CALENDARS {
        let mut case = Case::new(&columns, 0, 1, 400, 30, rng).on(step);
        case.lines = Some(420);
        for row in &mut case.relation.rows {
            for (cell, &ty) in row.iter_mut().zip(&case.relation.types) {
                if is_failed(cell) {
                    *cell = null_of(ty);
                }
            }
        }
        assert_unkeyed_matches_stream(&mut case, 4, 4, rng);
    }
    // NanoHours above 16_384 buckets -> multi-part parallel!
    let mut nano_big = Case::new(&columns, 0, 1, 20_000, 5, rng).on(Step::NanoHours);
    nano_big.lines = Some(20_000);
    for row in &mut nano_big.relation.rows {
        for (cell, &ty) in row.iter_mut().zip(&nano_big.relation.types) {
            if is_failed(cell) {
                *cell = null_of(ty);
            }
        }
    }
    let (parts, has_step_states) = assert_unkeyed_matches_stream(&mut nano_big, 4, 4, rng);
    assert!(parts >= 2);
    assert!(has_step_states);
}

#[test]
fn unkeyed_cell_errors_off_grid_and_bucket_failure() {
    let rng = &mut StdRng::seed_from_u64(131);
    let columns = [
        (SqlType::LONG, Fill::Linear),
        (SqlType::LONG, Fill::Previous(2)),
    ];
    // 1. Failed value cells across part boundaries (including last row failing -> trailing fail).
    let mut fail_case = Case::new(&columns, 0, 1, 0, 0, rng);
    fail_case.lines = Some(35_000);
    fail_case.relation.rows = vec![
        vec![long(bucket(0)), long(10), long(100)],
        vec![long(bucket(10_000)), failed(7), long(200)],
        vec![long(bucket(20_000)), long(30), failed(11)],
        vec![long(bucket(30_000)), failed(13), failed(17)],
    ];
    let (parts, has_step_states) = assert_unkeyed_matches_stream(&mut fail_case, 4, 4, rng);
    assert!(parts >= 2);
    assert!(has_step_states);

    // 2. Bucket failure in batch > BATCH_ROWS reports exact `first + error.row`.
    {
        let tas = TestAllocatorState::new();
        let alloc = &tas.allocator();
        let mut big = Case::new(&columns, 0, 1, 0, 0, rng);
        let fail_row = BATCH_ROWS + 29;
        big.relation.rows = (0..BATCH_ROWS + 40)
            .map(|i| {
                let b = if i == fail_row {
                    failed(55)
                } else {
                    long(bucket(i))
                };
                vec![b, long(i as i64), long(i as i64)]
            })
            .collect();
        let spec = big.spec(alloc).unwrap();
        let consts = big
            .relation
            .batch(std::slice::from_ref(&big.constants), rng);
        // SAFETY: `consts` lives for the call.
        let filling = unsafe { Filling::new(Arc::clone(&spec), &consts.descs, 1, alloc) }.unwrap();
        consts.end();
        let mut driver = FillDriver::new(Arc::clone(&spec), alloc).unwrap();
        let batch = big.relation.batch(&big.relation.rows, rng);
        // SAFETY: `batch` lives for the call.
        let progress =
            unsafe { driver.push(&filling, &batch.descs, big.relation.rows.len(), 0) }.unwrap();
        batch.end();
        assert_eq!(progress, Progress::Failed);
        let err = driver.failure().expect("expected bucket failure");
        assert_eq!((err.row as usize, err.position), (fail_row, 55));
        drop((driver, filling, spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // 3. off_grid errors: before grid.first, mid-part, step boundary, and duplicate bucket.
    for &(bad_ts, extra_row) in &[
        (bucket(0) - 1, None),
        (bucket(10) + 1, None),
        (bucket(20_479) + 1, None),
        (bucket(10), Some(bucket(10))),
    ] {
        let mut bad = Case::new(&columns, 0, 1, 0, 0, rng);
        bad.lines = Some(35_000);
        bad.relation.rows.push(vec![long(bad_ts), long(1), long(2)]);
        if let Some(dup) = extra_row {
            bad.relation.rows.push(vec![long(dup), long(3), long(4)]);
        }
        let tas = TestAllocatorState::new();
        let err = run_filling(&bad, 2, 4, false, false, rng, &tas).unwrap_err();
        assert!(
            err.message().contains("precedes next bucket"),
            "unexpected error for ts={bad_ts}: {}",
            err.message()
        );
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn unkeyed_renew_reuse_and_oom_zero_leaks() {
    let rng = &mut StdRng::seed_from_u64(137);
    let columns = [
        (SqlType::VARCHAR, Fill::Previous(1)),
        (SqlType::DOUBLE, Fill::Linear),
        (SqlType::VARCHAR, Fill::Constant),
    ];

    // 1. Warm reuse across changing constants, drivers (1 -> 4 -> 1), empty input, and excess trim.
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();
    let template = Case::new(&columns, 0, 1, 10, 50, rng);
    let spec = template.spec(alloc).unwrap();
    let init_consts = template
        .relation
        .batch(std::slice::from_ref(&template.constants), rng);
    // SAFETY: `init_consts` lives for the call.
    let mut filling =
        unsafe { Filling::new(Arc::clone(&spec), &init_consts.descs, 1, alloc) }.unwrap();
    init_consts.end();
    let mut driver = FillDriver::new(Arc::clone(&spec), alloc).unwrap();
    let mut reader = FillReader::new(&spec, &[], alloc).unwrap();
    let mut outputs = Outputs::new(alloc);

    for (run, (lines, drivers, excess)) in [
        (200usize, 1usize, 0usize),
        (25_000, 4, 0),
        (0, 4, usize::MAX),
        (25_000, 4, 0),
        (500, 1, usize::MAX),
    ]
    .into_iter()
    .enumerate()
    {
        let mut c = Case::new(&columns, 0, 1, lines.min(500), 10, rng);
        c.lines = Some(lines.max(if run == 2 { 20_000 } else { lines }));
        if run == 2 {
            c.relation.rows.clear();
        }
        c.constants[3] = Some(format!("const_run_{run}").into_bytes());
        for row in &mut c.relation.rows {
            for (cell, &ty) in row.iter_mut().zip(&c.relation.types) {
                if is_failed(cell) {
                    *cell = null_of(ty);
                }
            }
        }
        let consts = c.relation.batch(std::slice::from_ref(&c.constants), rng);
        // SAFETY: `consts` lives for the call.
        unsafe { filling.reopen(&consts.descs, drivers) }.unwrap();
        consts.end();
        if !c.relation.rows.is_empty() {
            let batch = c.relation.batch(&c.relation.rows, rng);
            // SAFETY: `batch` lives for the call.
            unsafe { driver.push(&filling, &batch.descs, c.relation.rows.len(), 0) }.unwrap();
            batch.end();
        }
        filling.finish(&mut driver).unwrap();
        filling.lay_grid(&c.grid()).unwrap();
        loop {
            let tasks = filling.next_round(Some(&mut driver)).unwrap();
            if tasks == 0 {
                break;
            }
            for t in 0..tasks {
                filling.merge(&mut driver, t).unwrap();
            }
        }
        let parts = filling.parts().unwrap();
        let mut actual = vec![];
        for p in 0..parts {
            reader.begin(&filling, p).unwrap();
            loop {
                let prog = reader.next(&filling, outputs.batch()).unwrap();
                actual.extend(outputs.take());
                if prog != Progress::HasOutput {
                    break;
                }
            }
        }
        outputs.end();
        let expected: Vec<Row> = c.expected().into_iter().flatten().collect();
        assert_eq!(c.plain(actual), c.plain(expected), "run={run}");
        filling.recycle(Some(&mut driver));
        filling.renew(&mut Excess::new(excess));
        driver.renew(&mut Excess::new(excess));
        reader.renew(&mut Excess::new(excess));
    }

    // Prove both `recycle` and `renew` independently reset `output_drivers` back to `drivers` (1)
    // without calling `reopen`.
    let init_consts2 = template
        .relation
        .batch(std::slice::from_ref(&template.constants), rng);
    // SAFETY: `init_consts2` lives for the call.
    unsafe { filling.reopen(&init_consts2.descs, 1) }.unwrap();
    init_consts2.end();
    filling.set_output_drivers(8).unwrap();
    assert_eq!(filling.output_drivers(), 8);
    filling.recycle(Some(&mut driver));
    assert_eq!(
        filling.output_drivers(),
        1,
        "Filling::recycle must reset output_drivers to open drivers"
    );
    filling.set_output_drivers(8).unwrap();
    assert_eq!(filling.output_drivers(), 8);
    filling.renew(&mut Excess::new(0));
    assert_eq!(
        filling.output_drivers(),
        1,
        "Filling::renew must reset output_drivers to open drivers"
    );

    drop((outputs, reader, driver, filling, spec));
    assert_eq!(tas.rss_mem_used(), 0);

    // 2. OOM breach across every allocation site of unkeyed parallel Filling (including StepStates).
    let mut oom_case = Case::new(&columns, 0, 1, 20_000, 1, rng);
    oom_case.lines = Some(20_000);
    for row in &mut oom_case.relation.rows {
        for (cell, &ty) in row.iter_mut().zip(&oom_case.relation.types) {
            if is_failed(cell) {
                *cell = null_of(ty);
            }
        }
    }
    breach_everywhere(|tas| run_filling(&oom_case, 2, 4, false, true, rng, tas).map(|_| ()));
}

#[test]
fn low_cardinality_keyed_step_states_lock_free_and_budget_fallback() {
    let rng = &mut StdRng::seed_from_u64(149);
    let columns = [
        (SqlType::LONG, Fill::Key),
        (SqlType::VARCHAR, Fill::Previous(2)),
        (SqlType::DOUBLE, Fill::Linear),
        (SqlType::LONG, Fill::Constant),
    ];

    // 1. Low-cardinality keyed fills (keys = 1, 10, 100) on 4 drivers engage lock-free StepStates.
    for &(groups, lines) in &[(1u64, 25_000usize), (10, 8_000), (100, 1_500)] {
        let mut case = Case::new(&columns, 1, groups, lines, 20, rng);
        case.lines = Some(lines + 20);
        for row in &mut case.relation.rows {
            for (cell, &ty) in row.iter_mut().zip(&case.relation.types) {
                if is_failed(cell) {
                    *cell = null_of(ty);
                }
            }
        }
        let tas = TestAllocatorState::new();
        let (actual, parts, has_step_states) =
            run_filling(&case, 4, 4, true, true, rng, &tas).unwrap();
        assert_eq!(tas.rss_mem_used(), 0);
        assert!(
            parts >= 2,
            "groups={groups}: expected >= 2 parts, got {parts}"
        );
        assert!(
            has_step_states,
            "groups={groups}: expected lock-free StepStates for single-block parallel fill"
        );
        let expected: Vec<Row> = case.expected().into_iter().flatten().collect();
        assert_eq!(case.plain(actual), case.plain(expected), "groups={groups}");
    }

    // 2. When variable-width carried texts exceed STEP_STATE_BUDGET (4 MiB), falls back cleanly
    //    to Mutex<Chain> without error and produces exact results.
    {
        let wide_cols = [
            (SqlType::LONG, Fill::Key),
            (SqlType::VARCHAR, Fill::Previous(2)),
        ];
        let groups = 200u64;
        let lines = 1_200usize; // batch_lines = 10, step_lines = 160 -> 8 steps, 200 keys * 8 steps * 4 KiB > 4 MiB!
        let mut wide = Case::new(&wide_cols, 1, groups, 0, 0, rng);
        wide.lines = Some(lines);
        for step_line in (0..lines).step_by(160) {
            for g in 0..groups {
                let payload = format!("k{g:03}-l{step_line:04}-{}", "z".repeat(4_096)).into_bytes();
                wide.relation.rows.push(vec![
                    long(bucket(step_line)),
                    long(g as i64),
                    Some(payload),
                ]);
            }
        }
        let tas = TestAllocatorState::new();
        let (actual, parts, has_step_states) =
            run_filling(&wide, 4, 4, true, true, rng, &tas).unwrap();
        assert_eq!(tas.rss_mem_used(), 0);
        assert!(parts >= 6);
        assert!(
            !has_step_states,
            "wide texts exceeding 4 MiB STEP_STATE_BUDGET must fall back to Chain"
        );
        let expected: Vec<Row> = wide.expected().into_iter().flatten().collect();
        assert_eq!(wide.plain(actual), wide.plain(expected));
    }

    // 3. OOM across every allocation site of keyed StepStates (and fallback to Chain) leaks 0 bytes.
    let mut keyed_oom = Case::new(&columns, 1, 10, 6_000, 15, rng);
    keyed_oom.lines = Some(6_000);
    for row in &mut keyed_oom.relation.rows {
        for (cell, &ty) in row.iter_mut().zip(&keyed_oom.relation.types) {
            if is_failed(cell) {
                *cell = null_of(ty);
            }
        }
    }
    breach_everywhere(|tas| run_filling(&keyed_oom, 2, 4, false, true, rng, tas).map(|_| ()));
}

#[test]
fn keyed_step_states_carried_cell_errors_across_parts() {
    let rng = &mut StdRng::seed_from_u64(151);
    // 5a: Keyed StepStates with carried CellError across part boundaries (PREV, PREV(col), LINEAR),
    // including error in Start (first row), middle row across boundary, and last row (tail).
    let columns = [
        (SqlType::LONG, Fill::Key),
        (SqlType::LONG, Fill::Previous(2)),
        (SqlType::LONG, Fill::Previous(2)), // PREV(other_col) referencing column 2
        (SqlType::DOUBLE, Fill::Linear),
    ];
    let lines = 12_000usize;
    let mut case = Case::new(&columns, 1, 4, 0, 0, rng);
    case.lines = Some(lines);
    let f64c = |v: f64| Some(v.to_le_bytes().to_vec());
    // Key 0: error in first row (Start for LINEAR) + valid later row across multiple steps
    case.relation.rows.push(vec![
        long(bucket(500)),
        long(0),
        failed(21),
        long(10),
        failed(22),
    ]);
    case.relation.rows.push(vec![
        long(bucket(9_000)),
        long(0),
        long(77),
        long(88),
        f64c(40.0),
    ]);
    // Key 1: valid start, error in middle spanning across step boundary, then valid row
    case.relation.rows.push(vec![
        long(bucket(0)),
        long(1),
        long(100),
        long(200),
        f64c(1.0),
    ]);
    case.relation.rows.push(vec![
        long(bucket(3_500)),
        long(1),
        failed(31),
        long(300),
        failed(32),
    ]);
    case.relation.rows.push(vec![
        long(bucket(10_500)),
        long(1),
        long(150),
        long(250),
        f64c(50.0),
    ]);
    // Key 2: valid start + error on last row (tail carry-over across trailing parts)
    case.relation.rows.push(vec![
        long(bucket(100)),
        long(2),
        long(500),
        long(600),
        f64c(5.0),
    ]);
    case.relation.rows.push(vec![
        long(bucket(4_000)),
        long(2),
        failed(41),
        long(700),
        failed(42),
    ]);
    // Key 3: clean control key
    case.relation.rows.push(vec![
        long(bucket(200)),
        long(3),
        long(9),
        long(19),
        f64c(2.0),
    ]);
    case.relation.rows.push(vec![
        long(bucket(8_000)),
        long(3),
        long(29),
        long(39),
        f64c(18.0),
    ]);

    let tas = TestAllocatorState::new();
    let (actual, parts, has_step_states) = run_filling(&case, 4, 4, true, true, rng, &tas).unwrap();
    assert_eq!(tas.rss_mem_used(), 0);
    assert!(parts >= 2, "expected >= 2 parts, got {parts}");
    assert!(has_step_states, "expected lock-free StepStates");
    let expected: Vec<Row> = case.expected().into_iter().flatten().collect();
    assert_eq!(case.plain(actual), case.plain(expected));
}

#[test]
fn step_states_observed_null_overwrites_non_null_prev() {
    let rng = &mut StdRng::seed_from_u64(157);
    // 5b: Observed NULL overwriting non-NULL PREV across StepStates boundaries for fixed and
    // varlen types (LONG, DOUBLE, VARCHAR, STRING, BINARY, DOUBLE[]).
    let arr_val = {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&2i32.to_le_bytes()); // shape: 1D len 2
        bytes.extend_from_slice(&0i32.to_le_bytes()); // 8-byte alignment padding
        bytes.extend_from_slice(&1.25f64.to_le_bytes());
        bytes.extend_from_slice(&2.5f64.to_le_bytes());
        Some(bytes)
    };
    let arr_val2 = {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&1i32.to_le_bytes());
        bytes.extend_from_slice(&0i32.to_le_bytes()); // 8-byte alignment padding
        bytes.extend_from_slice(&9.5f64.to_le_bytes());
        Some(bytes)
    };
    let utf16 = |s: &str| {
        let mut out = Vec::with_capacity(s.len() * 2);
        for u in s.encode_utf16() {
            out.extend_from_slice(&u.to_le_bytes());
        }
        Some(out)
    };
    let f64c = |v: f64| Some(v.to_le_bytes().to_vec());

    // Part 1: Unkeyed across >= 5 steps (100_000 lines with 4 drivers -> step_lines ~ 16_384).
    let unkeyed_cols = [
        (SqlType::LONG, Fill::Previous(1)),
        (SqlType::DOUBLE, Fill::Previous(2)),
        (SqlType::VARCHAR, Fill::Previous(3)),
        (SqlType::STRING, Fill::Previous(4)),
        (SqlType::BINARY, Fill::Previous(5)),
        (SqlType::double_array(1), Fill::Previous(6)),
    ];
    let mut u = Case::new(&unkeyed_cols, 0, 1, 0, 0, rng);
    u.lines = Some(100_000);
    // Step 0: non-NULL
    u.relation.rows.push(vec![
        long(bucket(100)),
        long(42),
        f64c(3.25),
        Some(b"non_null_vc_step0".to_vec()),
        utf16("non_null_str_step0"),
        Some(vec![1, 2, 3, 4]),
        arr_val.clone(),
    ]);
    // Step 1 (~18_000): observed NULL in every column -> overwrites non-NULL PREV!
    u.relation.rows.push(vec![
        long(bucket(18_000)),
        null_of(SqlType::LONG),
        null_of(SqlType::DOUBLE),
        None,
        None,
        None,
        None,
    ]);
    // Steps 2-3 (35_000..75_000): pure gaps -> MUST emit NULL!
    // Step 4 (~82_000): fresh non-NULL
    u.relation.rows.push(vec![
        long(bucket(82_000)),
        long(99),
        f64c(7.5),
        Some(b"fresh_vc_step4".to_vec()),
        utf16("fresh_str_step4"),
        Some(vec![9, 8]),
        arr_val2.clone(),
    ]);
    let (parts, has_step_states) = assert_unkeyed_matches_stream(&mut u, 4, 4, rng);
    assert!(parts >= 5, "expected >= 5 parts, got {parts}");
    assert!(has_step_states);

    // Explicitly verify gap rows in steps 2-3 emitted NULL for every column.
    let tas = TestAllocatorState::new();
    let (actual, _, _) = run_filling(&u, 4, 4, true, true, rng, &tas).unwrap();
    assert_eq!(tas.rss_mem_used(), 0);
    for &gap_line in &[40_000usize, 60_000usize, 79_000usize] {
        assert_eq!(actual[gap_line][1], null_of(SqlType::LONG));
        assert_eq!(actual[gap_line][2], null_of(SqlType::DOUBLE));
        assert_eq!(actual[gap_line][3], None);
        assert_eq!(actual[gap_line][4], None);
        assert_eq!(actual[gap_line][5], None);
        assert_eq!(actual[gap_line][6], None);
    }
    assert_eq!(actual[90_000][1], long(99));
    assert_eq!(actual[90_000][3], Some(b"fresh_vc_step4".to_vec()));

    // Part 2: Low-cardinality keyed across >= 4 steps.
    let keyed_cols = [
        (SqlType::LONG, Fill::Key),
        (SqlType::LONG, Fill::Previous(2)),
        (SqlType::DOUBLE, Fill::Previous(3)),
        (SqlType::VARCHAR, Fill::Previous(4)),
        (SqlType::STRING, Fill::Previous(5)),
        (SqlType::BINARY, Fill::Previous(6)),
        (SqlType::double_array(1), Fill::Previous(7)),
    ];
    let mut k = Case::new(&keyed_cols, 1, 4, 0, 0, rng);
    // 4 keys -> batch_lines = 512, step_lines = 8_192 -> 40_000 lines = 5 steps (0..8192, 8192..16384, ...).
    k.lines = Some(40_000);
    for g in 0..4i64 {
        // Step 0: non-NULL
        k.relation.rows.push(vec![
            long(bucket(10)),
            long(g),
            long(100 + g),
            f64c(1.5 + g as f64),
            Some(format!("k{g}_init").into_bytes()),
            utf16(&format!("k{g}_s0")),
            Some(vec![g as u8, 10]),
            arr_val.clone(),
        ]);
        // Step 1 (8_192..16_384): observed NULL for even keys, updated value for odd keys
        if g % 2 == 0 {
            k.relation.rows.push(vec![
                long(bucket(9_000)),
                long(g),
                null_of(SqlType::LONG),
                null_of(SqlType::DOUBLE),
                None,
                None,
                None,
                None,
            ]);
        } else {
            k.relation.rows.push(vec![
                long(bucket(9_000)),
                long(g),
                long(200 + g),
                f64c(9.5 + g as f64),
                Some(format!("k{g}_step1").into_bytes()),
                utf16(&format!("k{g}_s1")),
                Some(vec![g as u8, 20]),
                arr_val2.clone(),
            ]);
        }
        // Steps 2-3 (16_384..32_768): pure gaps!
        // Step 4 (32_768..40_000): fresh non-NULL
        k.relation.rows.push(vec![
            long(bucket(35_000)),
            long(g),
            long(300 + g),
            f64c(12.5),
            Some(format!("k{g}_end").into_bytes()),
            utf16(&format!("k{g}_s4")),
            Some(vec![7]),
            arr_val.clone(),
        ]);
    }
    let tas_k = TestAllocatorState::new();
    let (actual_k, parts_k, has_ss_k) = run_filling(&k, 4, 4, true, true, rng, &tas_k).unwrap();
    assert_eq!(tas_k.rss_mem_used(), 0);
    assert!(parts_k >= 4, "expected >= 4 keyed parts, got {parts_k}");
    assert!(has_ss_k);
    let expected_k: Vec<Row> = k.expected().into_iter().flatten().collect();
    assert_eq!(k.plain(actual_k), k.plain(expected_k));
}

#[test]
fn multi_part_linear_and_way_gap_spanning_four_empty_steps() {
    let rng = &mut StdRng::seed_from_u64(163);
    // 5c: Multi-part LINEAR and FILL_WAY gap spanning >= 4 consecutive empty steps (k-1 to k+4).
    let lines = 110_000usize;
    let lin_cols = [
        (SqlType::INT, Fill::Linear),
        (SqlType::LONG, Fill::Linear),
        (SqlType::DOUBLE, Fill::Linear),
    ];
    let mut lin = Case::new(&lin_cols, 0, 1, 0, 0, rng);
    lin.lines = Some(lines);
    // Observed rows ONLY at line 500 (step 0) and line 105_000 (last step) -> >= 5 consecutive empty steps!
    lin.relation.rows = vec![
        vec![
            long(bucket(500)),
            Some(10i32.to_le_bytes().to_vec()),
            long(1_000),
            Some((-12.5f64).to_le_bytes().to_vec()),
        ],
        vec![
            long(bucket(105_000)),
            Some(50_010i32.to_le_bytes().to_vec()),
            long(105_500),
            Some(987.5f64.to_le_bytes().to_vec()),
        ],
    ];
    let (parts, has_ss) = assert_unkeyed_matches_stream(&mut lin, 4, 4, rng);
    assert!(
        parts >= 6,
        "expected >= 6 parts for 110k lines, got {parts}"
    );
    assert!(has_ss);

    // Same >= 4 consecutive empty steps for Fill::Way (both joined first_line=0 and unjoined first_line=500).
    for first_line in [0usize, 500usize] {
        let mut way = Case::new(&[(SqlType::BINARY, Fill::Way)], 0, 1, 0, 0, rng);
        way.lines = Some(lines);
        let mut rides = vec![];
        for &(line, lat0, lon0) in &[
            (first_line, 48.10f64, 11.50f64),
            (105_000, 48.90f64, 12.10f64),
        ] {
            let p0 = (lat0, lon0, bucket(line) + 1_000);
            let p1 = (lat0 + 0.02, lon0 + 0.02, bucket(line) + HOUR - 1_000);
            let mut bytes = Vec::with_capacity(64);
            for (lat, lon, ts) in [p0, p1] {
                bytes.extend(lat.to_le_bytes());
                bytes.extend(lon.to_le_bytes());
                bytes.extend(ts.to_le_bytes());
            }
            let len = 2.75f64;
            bytes.extend(len.to_le_bytes());
            bytes.extend(p1.0.to_radians().cos().to_le_bytes());
            way.relation
                .rows
                .push(vec![long(bucket(line)), Some(bytes)]);
            rides.push(Ride::new_for_test(line, p0, p1, len));
        }
        way.rides = vec![rides];
        let tas = TestAllocatorState::new();
        let (actual, parts_w, has_ss_w) = run_filling(&way, 4, 4, true, true, rng, &tas).unwrap();
        assert_eq!(tas.rss_mem_used(), 0);
        assert!(
            parts_w >= 6,
            "expected >= 6 parts for Fill::Way, got {parts_w}"
        );
        assert!(has_ss_w);
        way.check_ways(&actual);

        let tas_stream = TestAllocatorState::new();
        let expected = way.stream(BATCH_ROWS, rng, &tas_stream).unwrap().unwrap();
        assert_eq!(tas_stream.rss_mem_used(), 0);
        assert_eq!(way.plain(actual), way.plain(expected));
    }
}

#[test]
fn step_states_oom_and_limit_quarter_text_budget_fallback() {
    let rng = &mut StdRng::seed_from_u64(167);

    // 5d Part A: Variable-width carried texts exceed `limit / 4` (while well below 4 MiB
    // STEP_STATE_BUDGET) -> cleanly falls back to Mutex<Chain>, succeeds with exact results.
    {
        let cols = [
            (SqlType::LONG, Fill::Key),
            (SqlType::VARCHAR, Fill::Previous(2)),
        ];
        let groups = 20u64;
        // 20 keys -> batch_lines = 102, step_lines = 1_632 -> 12_000 lines = 8 steps.
        let lines = 12_000usize;
        let mut case = Case::new(&cols, 1, groups, 0, 0, rng);
        case.lines = Some(lines);
        // 20 keys * 2 KiB each = 40 KiB per step; across 7 carried step boundaries = ~280 KiB << 4 MiB,
        // while `table_bytes` is only 20 * 8 * 16 = 2.5 KiB.
        for step_line in (0..lines).step_by(1_632) {
            for g in 0..groups {
                let payload = format!("k{g:02}-l{step_line:04}-{}", "v".repeat(2_048)).into_bytes();
                case.relation.rows.push(vec![
                    long(bucket(step_line)),
                    long(g as i64),
                    Some(payload),
                ]);
            }
        }
        let tas = TestAllocatorState::new().with_memory_tracker();
        // Set query_limit = 800 KiB -> limit / 4 = 200 KiB < ~280 KiB carried texts, yet 800 KiB fits execution.
        tas.set_tracker_limit(800 * 1024);
        let (actual, parts, has_step_states) =
            run_filling(&case, 4, 4, false, true, rng, &tas).unwrap();
        assert_eq!(tas.rss_mem_used(), 0);
        assert!(parts >= 2, "expected >= 2 parts, got {parts}");
        assert!(
            !has_step_states,
            "carried texts exceeding limit/4 must fall back to Chain"
        );
        let expected: Vec<Row> = case.expected().into_iter().flatten().collect();
        assert_eq!(case.plain(actual), case.plain(expected));
    }

    // 5d Part B: Deterministic OOM *inside* StepStates::try_new after `table_bytes <= limit / 4`
    // passes -> Ranges::new catches OutOfMemory and falls back to Mutex<Chain> cleanly with 0 leaks.
    {
        let cols = [
            (SqlType::LONG, Fill::Key),
            (SqlType::LONG, Fill::Previous(2)),
            (SqlType::LONG, Fill::Previous(3)),
        ];
        let groups = 400u64;
        let lines = 3_200usize; // batch_lines = 5, step_lines = 80 -> 40 steps -> table_bytes = 400 * 40 * 16 = 256 KiB
        let mut case = Case::new(&cols, 1, groups, 0, 0, rng);
        case.lines = Some(lines);
        for g in 0..groups {
            for &line in &[0usize, 1_500usize, 3_000usize] {
                case.relation.rows.push(vec![
                    long(bucket(line)),
                    long(g as i64),
                    long(g as i64 * 10 + line as i64),
                    long(g as i64 * 100 + line as i64),
                ]);
            }
        }
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = &tas.allocator();
        let spec = case.spec(allocator).unwrap();
        let constants = case
            .relation
            .batch(std::slice::from_ref(&case.constants), rng);
        // SAFETY: `constants` lives for the call.
        let filling =
            unsafe { Filling::new(Arc::clone(&spec), &constants.descs, 4, allocator) }.unwrap();
        constants.end();
        let mut driver = FillDriver::new(Arc::clone(&spec), allocator).unwrap();
        // Sort by bucket so Spread/Number/Split/Order take minimal working memory (~60 KiB).
        case.relation.rows.sort_by_key(line_of);
        let batch = case.relation.batch(&case.relation.rows, rng);
        // SAFETY: `batch` lives for the call.
        unsafe { driver.push(&filling, &batch.descs, case.relation.rows.len(), 0) }.unwrap();
        batch.end();
        filling.finish(&mut driver).unwrap();
        filling.lay_grid(&case.grid()).unwrap();

        // Hold a 2 MiB ballast so `limit / 4` (~550 KiB) comfortably exceeds `table_bytes`
        // (400 keys * 40 steps * 16 bytes = 256 KiB), passing the budget pre-check while
        // leaving only ~180 KiB headroom so allocating the StepStates columns inside
        // `StepStates::try_new` deterministically hits OutOfMemory and falls back to Chain.
        let mut ballast: AcVec<u8> = AcVec::new_in(allocator.clone());
        ballast.resize(2 * 1024 * 1024, 0).unwrap();
        let used = tas.tracker_used();
        tas.set_tracker_limit(used + 180 * 1024);
        loop {
            let tasks = filling.next_round(Some(&mut driver)).unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                filling.merge(&mut driver, task).unwrap();
            }
        }
        tas.set_tracker_limit(usize::MAX);
        drop(ballast);

        let parts = filling.parts().unwrap();
        assert!(parts >= 10, "expected >= 10 parts, got {parts}");
        assert!(
            !filling.has_step_states().unwrap(),
            "deterministic OOM inside StepStates::try_new must fall back cleanly to Chain"
        );
        let mut reader = FillReader::new(&spec, &[], allocator).unwrap();
        let mut outputs = Outputs::new(allocator);
        let mut actual = vec![];
        for p in 0..parts {
            reader.begin(&filling, p).unwrap();
            loop {
                let prog = reader.next(&filling, outputs.batch()).unwrap();
                actual.extend(outputs.take());
                if prog != Progress::HasOutput {
                    break;
                }
            }
        }
        outputs.end();
        drop((outputs, reader, driver, filling, spec));
        assert_eq!(tas.rss_mem_used(), 0);
        let expected: Vec<Row> = case.expected().into_iter().flatten().collect();
        assert_eq!(case.plain(actual), case.plain(expected));
    }
}

#[test]
fn fill_reader_warm_reuse_non_consecutive_steps_and_has_failed_flips() {
    let rng = &mut StdRng::seed_from_u64(173);
    // 5e Part 1: Reuse a SINGLE FillReader across non-consecutive steps (5 -> 2 -> 9 -> 0 -> ...)
    // on a >= 10-part StepStates fill.
    let cols = [
        (SqlType::LONG, Fill::Key),
        (SqlType::VARCHAR, Fill::Previous(2)),
        (SqlType::DOUBLE, Fill::Linear),
    ];
    let groups = 16u64;
    // 16 keys -> batch_lines = 128, step_lines = 2_048 -> 24_000 lines = 12 parts (>= 10)!
    let lines = 24_000usize;
    let mut big = Case::new(&cols, 1, groups, lines, 25, rng);
    big.lines = Some(lines);
    for row in &mut big.relation.rows {
        for (cell, &ty) in row.iter_mut().zip(&big.relation.types) {
            if is_failed(cell) {
                *cell = null_of(ty);
            }
        }
    }
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let spec = big.spec(allocator).unwrap();
    let constants = big
        .relation
        .batch(std::slice::from_ref(&big.constants), rng);
    // SAFETY: `constants` lives for the call.
    let mut filling =
        unsafe { Filling::new(Arc::clone(&spec), &constants.descs, 4, allocator) }.unwrap();
    constants.end();
    let mut driver = FillDriver::new(Arc::clone(&spec), allocator).unwrap();
    let mut reader = FillReader::new(&spec, &[], allocator).unwrap();
    let mut outputs = Outputs::new(allocator);

    let batch = big.relation.batch(&big.relation.rows, rng);
    // SAFETY: `batch` lives for the call.
    unsafe { driver.push(&filling, &batch.descs, big.relation.rows.len(), 0) }.unwrap();
    batch.end();
    filling.finish(&mut driver).unwrap();
    filling.lay_grid(&big.grid()).unwrap();
    loop {
        let tasks = filling.next_round(Some(&mut driver)).unwrap();
        if tasks == 0 {
            break;
        }
        for t in 0..tasks {
            filling.merge(&mut driver, t).unwrap();
        }
    }
    let parts = filling.parts().unwrap();
    assert!(parts >= 10, "expected >= 10 parts, got {parts}");
    assert!(filling.has_step_states().unwrap());

    // Build explicit non-consecutive part order starting with 5 -> 2 -> 9 -> 0, then remaining parts.
    let mut order = vec![5u64, 2, 9, 0];
    for p in (0..parts).rev() {
        if !order.contains(&p) {
            order.push(p);
        }
    }
    let mut by_part: Vec<(u64, Vec<Row>)> = Vec::with_capacity(parts as usize);
    for p in order {
        reader.begin(&filling, p).unwrap();
        let mut part_rows = vec![];
        loop {
            let prog = reader.next(&filling, outputs.batch()).unwrap();
            part_rows.extend(outputs.take());
            if prog != Progress::HasOutput {
                break;
            }
        }
        by_part.push((p, part_rows));
    }
    outputs.end();
    by_part.sort_by_key(|(p, _)| *p);
    let actual: Vec<Row> = by_part.into_iter().flat_map(|(_, r)| r).collect();
    let expected: Vec<Row> = big.expected().into_iter().flatten().collect();
    assert_eq!(big.plain(actual), big.plain(expected));

    filling.recycle(Some(&mut driver));
    filling.renew(&mut Excess::new(0));
    driver.renew(&mut Excess::new(0));
    reader.renew(&mut Excess::new(0));

    // 5e Part 2: Reuse the same kept Filling/FillDriver/FillReader across Renew runs flipping
    // `has_failed` (true -> false -> true) and changing key counts across single-step (exercising
    // Column::resize_nulls in Ranges::enter!) and multi-step shapes.
    let prev_only_cols = [
        (SqlType::LONG, Fill::Key),
        (SqlType::LONG, Fill::Previous(2)),
        (SqlType::VARCHAR, Fill::Previous(3)),
    ];
    let mut init_case = Case::new(&prev_only_cols, 1, 2, 10, 50, rng);
    init_case.is_data_first = false;
    let p_spec = init_case.spec(allocator).unwrap();
    let init_consts = init_case
        .relation
        .batch(std::slice::from_ref(&init_case.constants), rng);
    // SAFETY: `init_consts` lives for the call.
    let mut p_filling =
        unsafe { Filling::new(Arc::clone(&p_spec), &init_consts.descs, 4, allocator) }.unwrap();
    init_consts.end();
    let mut p_driver = FillDriver::new(Arc::clone(&p_spec), allocator).unwrap();
    let mut p_reader = FillReader::new(&p_spec, &[], allocator).unwrap();
    let mut p_out = Outputs::new(allocator);

    // (groups, lines, drivers, inject_failure, excess)
    for (run, &(groups, run_lines, drivers, with_fail, excess)) in [
        (3u64, 50usize, 1usize, true, 0usize), // single-step, 3 keys, has_failed=true
        (12, 50, 1, false, 0), // single-step, 12 keys (grows own via resize_nulls!), has_failed=false
        (2, 50, 1, true, 0), // single-step, 2 keys (shrinks own via resize_nulls!), has_failed=true
        (6, 12_000, 4, false, 0), // multi-step StepStates, 6 keys, has_failed=false
        (10, 12_000, 4, true, 0), // multi-step StepStates, 10 keys, has_failed=true
        (4, 40, 1, false, usize::MAX), // back to single-step + full trim
    ]
    .iter()
    .enumerate()
    {
        let mut c = Case::new(&prev_only_cols, 1, groups, run_lines, 35, rng);
        c.is_data_first = false;
        c.lines = Some(run_lines + 5);
        for row in &mut c.relation.rows {
            for (cell, &ty) in row.iter_mut().zip(&c.relation.types) {
                if is_failed(cell) {
                    *cell = null_of(ty);
                }
            }
        }
        if with_fail && !c.relation.rows.is_empty() {
            c.relation.rows[0][2] = failed(50 + run as i32);
        }
        let consts = c.relation.batch(std::slice::from_ref(&c.constants), rng);
        // SAFETY: `consts` lives for the call.
        unsafe { p_filling.reopen(&consts.descs, drivers) }.unwrap();
        consts.end();
        let b = c.relation.batch(&c.relation.rows, rng);
        // SAFETY: `b` lives for the call.
        unsafe { p_driver.push(&p_filling, &b.descs, c.relation.rows.len(), 0) }.unwrap();
        b.end();
        p_filling.finish(&mut p_driver).unwrap();
        p_filling.lay_grid(&c.grid()).unwrap();
        loop {
            let tasks = p_filling.next_round(Some(&mut p_driver)).unwrap();
            if tasks == 0 {
                break;
            }
            for t in 0..tasks {
                p_filling.merge(&mut p_driver, t).unwrap();
            }
        }
        let p_parts = p_filling.parts().unwrap();
        let mut run_actual = vec![];
        for p in 0..p_parts {
            p_reader.begin(&p_filling, p).unwrap();
            loop {
                let prog = p_reader.next(&p_filling, p_out.batch()).unwrap();
                run_actual.extend(p_out.take());
                if prog != Progress::HasOutput {
                    break;
                }
            }
        }
        p_out.end();
        let run_expected: Vec<Row> = c.expected().into_iter().flatten().collect();
        assert_eq!(c.plain(run_actual), c.plain(run_expected), "run={run}");

        p_filling.recycle(Some(&mut p_driver));
        p_filling.renew(&mut Excess::new(excess));
        p_driver.renew(&mut Excess::new(excess));
        p_reader.renew(&mut Excess::new(excess));
    }

    drop((p_out, p_reader, p_driver, p_filling, p_spec));
    drop((outputs, reader, driver, filling, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn coalesced_previous_of_columns_emit_all_fields() {
    let mut rng = StdRng::seed_from_u64(0xC1_F111);
    // Adjacent Source::PreviousOf(1) columns (columns 2 and 3 both referencing column 1)
    // alongside FILL(PREV) and FILL(NULL), for both fixed-width and variable-width types.
    for columns in [
        vec![
            (SqlType::LONG, Fill::Previous(1)),
            (SqlType::LONG, Fill::Previous(1)),
            (SqlType::LONG, Fill::Previous(1)),
            (SqlType::LONG, Fill::Null),
        ],
        vec![
            (SqlType::VARCHAR, Fill::Previous(1)),
            (SqlType::VARCHAR, Fill::Previous(1)),
            (SqlType::VARCHAR, Fill::Previous(1)),
            (SqlType::DOUBLE, Fill::Null),
        ],
    ] {
        for keys in [0usize, 1] {
            let offset = keys as u32;
            let mut shifted: Vec<(SqlType, Fill)> = Vec::with_capacity(columns.len() + keys);
            if keys == 1 {
                shifted.push((SqlType::LONG, Fill::Key));
            }
            for &(ty, fill) in &columns {
                shifted.push(match fill {
                    Fill::Previous(src) => (ty, Fill::Previous(src + offset)),
                    other => (ty, other),
                });
            }
            let mut case = Case::new(&shifted, keys, 4, 30, 50, &mut rng);
            if keys == 0 {
                case.is_data_first = false;
                case.lines = Some(40);
                assert_unkeyed_matches_stream(&mut case, 1, 1, &mut rng);
                assert_unkeyed_matches_stream(&mut case, 4, 4, &mut rng);
            } else {
                let tas = TestAllocatorState::new();
                let actual = case.fill(4, true, &mut rng, &tas).unwrap().unwrap();
                let expected: Vec<Row> = case.expected().into_iter().flatten().collect();
                assert_eq!(case.plain(actual), case.plain(expected));
                assert_eq!(tas.rss_mem_used(), 0);
            }
        }
    }
}
