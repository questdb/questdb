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

//! Tests for Wave 5E probe-only admission cap (`GROUP BY ... LIMIT N` without `ORDER BY`).

use super::*;
use crate::allocator::TestAllocatorState;
use crate::kernel::expr::errors::{CellError, ErrorKind};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::group::capped::{
    ADMISSION_SCAN_ROWS, MAX_CAPPED_GROUPS, STATE_ADMITTING, STATE_DISABLED, STATE_FROZEN,
};
use crate::kernel::group::{GroupDriver, GroupInput, GroupReader, GroupSpec, Grouping};
use crate::kernel::lists::Excess;
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::tokens::Tokens;
use rand::SeedableRng;
use std::collections::HashMap;
use std::sync::Arc;

/// All capped-compatible fixed-state calls (excludes growing-state aggregates,
/// `Median`/`NinthTenth` (`can_fail_update`), and `Ordered` (`IsOrdered`, `merges_in_order`)).
const CAPPED_CALLS: [Call; 9] = [
    (Aggregated::Rows, false),
    (Aggregated::Sum, false),
    (Aggregated::Sum, true),
    (Aggregated::Values, false),
    (Aggregated::Values, true),
    (Aggregated::Mean, true),
    (Aggregated::Texts, false),
    (Aggregated::Last, false),
    (Aggregated::FirstValue, false),
];

/// Runs a `Case` with `cap` across `drivers` threads using the exact Phase 1 -> Phase 2 -> Phase 3
/// protocol and validates every returned group and aggregate against the independent full-table
/// oracle in `HashMap`.
fn run_capped_and_verify(
    case: &Case,
    cap: usize,
    drivers: usize,
    chunk_size: usize,
    expect_frozen: Option<bool>,
    rng: &mut StdRng,
) {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let keys = case.key_columns(0..case.keys);
    let spec = case
        .with_calls(|calls| GroupSpec::new(&keys, calls, &allocator))
        .unwrap();
    let spec = shared(spec, &allocator).unwrap();
    let mut grouping = Grouping::new(Arc::clone(&spec), drivers, 0, 0, &allocator).unwrap();
    grouping.set_admission_cap(cap).unwrap();

    let mut drv0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();

    let total_rows = case.relation.rows.len();
    let mut slices: Vec<(usize, usize)> = Vec::new();
    let mut pos = 0usize;
    while pos < total_rows {
        let len = chunk_size.min(total_rows - pos);
        slices.push((pos, pos + len));
        pos += len;
    }

    // Phase 1: Driver 0 pushes slices until admission decides or input exhausts.
    let mut next_slice = 0usize;
    while next_slice < slices.len() && !grouping.is_admission_decided() {
        let (lo, hi) = slices[next_slice];
        next_slice += 1;
        let batch = case.relation.batch(&case.relation.rows[lo..hi], rng);
        let input = GroupInput {
            columns: &batch.descs,
            rows: hi - lo,
            tokens: Tokens::From(lo as u64),
            lasting: &[],
        };
        let progress = unsafe { drv0.push(&grouping, &input) }.unwrap();
        assert_eq!(progress, Progress::NeedsInput);
        batch.end();
    }

    if let Some(should_freeze) = expect_frozen {
        assert_eq!(
            grouping.capped_state_for_test(),
            if should_freeze {
                STATE_FROZEN
            } else {
                STATE_DISABLED
            },
            "unexpected capped state for cap={cap}"
        );
    }

    // Phase 2: All drivers process remaining slices in parallel.
    let remaining: Vec<(usize, usize)> = slices[next_slice..].to_vec();
    let mut per_driver: Vec<Vec<(usize, usize)>> = vec![Vec::new(); drivers];
    for (idx, slice) in remaining.into_iter().enumerate() {
        per_driver[idx % drivers].push(slice);
    }

    let grouping_ref = &grouping;
    let spec_ref = &spec;
    let alloc_ref = &allocator;
    let mut per_iter = per_driver.into_iter();
    let drv0_slices = per_iter.next().unwrap();
    std::thread::scope(|scope| {
        for (d_idx, my_slices) in per_iter.enumerate() {
            let mut thread_rng = StdRng::seed_from_u64(0xCAFE_0001 + d_idx as u64);
            scope.spawn(move || {
                let mut driver = GroupDriver::new(Arc::clone(spec_ref), alloc_ref).unwrap();
                for (lo, hi) in my_slices {
                    let batch = case
                        .relation
                        .batch(&case.relation.rows[lo..hi], &mut thread_rng);
                    let input = GroupInput {
                        columns: &batch.descs,
                        rows: hi - lo,
                        tokens: Tokens::From(lo as u64),
                        lasting: &[],
                    };
                    let progress = unsafe { driver.push(grouping_ref, &input) }.unwrap();
                    assert_eq!(progress, Progress::NeedsInput);
                    batch.end();
                }
                grouping_ref.finish(&mut driver).unwrap();
            });
        }
        // Driver 0 processes its remaining slices concurrently on the calling thread.
        let mut d0_rng = StdRng::seed_from_u64(0xCAFE_0000);
        for (lo, hi) in drv0_slices {
            let batch = case
                .relation
                .batch(&case.relation.rows[lo..hi], &mut d0_rng);
            let input = GroupInput {
                columns: &batch.descs,
                rows: hi - lo,
                tokens: Tokens::From(lo as u64),
                lasting: &[],
            };
            let progress = unsafe { drv0.push(grouping_ref, &input) }.unwrap();
            assert_eq!(progress, Progress::NeedsInput);
            batch.end();
        }
        grouping_ref.finish(&mut drv0).unwrap();
    });

    // Phase 3: Merge rounds and read all emitted groups.
    while let Ok(tasks) = grouping.next_round() {
        if tasks == 0 {
            break;
        }
        for t in 0..tasks {
            grouping.merge(&mut drv0, t).unwrap();
        }
    }

    let mut reader = GroupReader::new(Arc::clone(&spec), None, &allocator).unwrap();
    let mut outputs = Outputs::with_symbols(case.symbols(), &allocator);
    let mut actual_rows: Vec<Row> = Vec::new();
    for part in 0..grouping.parts().unwrap() {
        reader.begin(part);
        loop {
            let progress = unsafe { reader.next(&grouping, outputs.batch()) }.unwrap();
            actual_rows.extend(outputs.take());
            if progress == Progress::NeedsInput {
                break;
            }
            assert_eq!(progress, Progress::HasOutput);
        }
    }

    // Independent full-table oracle.
    let expected = case.expected();
    let expected_map: HashMap<&[Cell], &Row> = expected
        .iter()
        .map(|row| (&row[..case.keys], row))
        .collect();

    let expected_count = if cap == 0 || cap > MAX_CAPPED_GROUPS || expected.len() < cap {
        expected.len()
    } else if grouping.capped_state_for_test() == STATE_FROZEN {
        cap
    } else {
        expected.len()
    };
    assert_eq!(
        actual_rows.len(),
        expected_count,
        "group count mismatch (cap={cap}, total_distinct={})",
        expected.len()
    );

    let mut seen_keys = std::collections::HashSet::new();
    for row in &actual_rows {
        let key_slice = &row[..case.keys];
        assert!(
            seen_keys.insert(key_slice.to_vec()),
            "duplicate group key emitted: {key_slice:?}"
        );
        let exp = expected_map
            .get(key_slice)
            .unwrap_or_else(|| panic!("emitted unknown key: {key_slice:?}"));
        assert_eq!(
            row, *exp,
            "aggregate mismatch for key {key_slice:?} (cap={cap})"
        );
    }
}

#[test]
fn capped_q17_composite_long_varchar_exact_and_bloom_caps() {
    let mut rng = StdRng::seed_from_u64(0x5E_0001);
    let types = [SqlType::LONG, SqlType::VARCHAR];
    let mut keys = Vec::with_capacity(12_000);
    for i in 0..12_000usize {
        // Mix of hot early keys, NULLs, inline <=12B strings, long >12B strings, and 4-byte UTF-8.
        let k = if i % 250 == 0 { i % 15 } else { i % 5_000 };
        let uid = if k == 0 {
            long(i64::MIN) // NULL UserID
        } else {
            long(k as i64 * 17 - 100)
        };
        let phrase = match k % 5 {
            0 => None,
            1 => Some(format!("s{k}").into_bytes()),
            2 => Some(format!("longer_search_phrase_value_{k:06}").into_bytes()),
            3 => Some(format!("utf8_🚀_🎉_{k}").into_bytes()),
            _ => Some(Vec::new()),
        };
        keys.push(vec![uid, phrase]);
    }
    let case = Case::new(&types, keys, &CAPPED_CALLS, &mut rng);

    for &(cap, drivers, chunk, expected_frozen) in &[
        (1, 1, 512, Some(true)),
        (1, 4, 2_048, Some(true)),
        (4, 4, 1_024, Some(true)),
        (8, 4, 3_000, Some(true)),
        (10, 1, 4_096, Some(true)),
        (10, 4, 4_096, Some(true)),
        (16, 4, 2_048, Some(true)),
        (17, 4, 2_048, Some(true)),
        (64, 4, 2_048, Some(true)),
        (512, 4, 2_048, Some(true)),
        (4_096, 4, 4_096, Some(true)),
    ] {
        run_capped_and_verify(&case, cap, drivers, chunk, expected_frozen, &mut rng);
    }
}

#[test]
fn capped_single_fixed_width_keys_and_all_widths() {
    let mut rng = StdRng::seed_from_u64(0x5E_0002);
    // Test 8B (LONG), 4B (INT), 2B (SHORT), 1B (BYTE), and DOUBLE (with -0.0, +0.0, NaN, +/-Inf).
    for (ty, distinct_count, caps) in [
        (SqlType::LONG, 80usize, vec![1, 10, 16, 17, 64]),
        (SqlType::INT, 80, vec![1, 10, 16, 17, 64]),
        (SqlType::SHORT, 80, vec![1, 10, 16, 17, 64]),
        (SqlType::BYTE, 80, vec![1, 10, 16, 17, 64]),
        (SqlType::DOUBLE, 40, vec![1, 10, 16, 17, 32]),
    ] {
        let mut keys = Vec::with_capacity(4_000);
        for i in 0..4_000usize {
            let k = i % distinct_count;
            let cell = match ty.tag() {
                crate::kernel::expr::types::tag::LONG => {
                    if k == 0 {
                        long(i64::MIN)
                    } else {
                        long(k as i64 * 1_000_003)
                    }
                }
                crate::kernel::expr::types::tag::INT => {
                    let v = if k == 0 { i32::MIN } else { k as i32 - 30 };
                    Some(v.to_le_bytes().to_vec())
                }
                crate::kernel::expr::types::tag::SHORT => {
                    let v = (k as i16) - 40;
                    Some(v.to_le_bytes().to_vec())
                }
                crate::kernel::expr::types::tag::BYTE => {
                    Some(vec![(k as i8).wrapping_sub(40) as u8])
                }
                crate::kernel::expr::types::tag::DOUBLE => {
                    let v = match k {
                        0 => f64::NAN,
                        1 => 0.0,
                        2 => -0.0,
                        3 => f64::INFINITY,
                        4 => f64::NEG_INFINITY,
                        _ => (k as f64) * 1.25 - 10.0,
                    };
                    Some(v.to_le_bytes().to_vec())
                }
                _ => unreachable!(),
            };
            keys.push(vec![cell]);
        }
        let case = Case::new(&[ty], keys, &CAPPED_CALLS[..6], &mut rng);
        for cap in caps {
            run_capped_and_verify(&case, cap, 4, 1_500, Some(true), &mut rng);
        }
    }
}

#[test]
fn capped_all_variable_keys_use_hash_filter() {
    let mut rng = StdRng::seed_from_u64(0x5E_0003);
    let types = [SqlType::VARCHAR, SqlType::VARCHAR];
    let mut keys = Vec::with_capacity(4_000);
    for i in 0..4_000usize {
        let k = i % 100;
        let a = if k == 0 {
            None
        } else if k % 2 == 0 {
            Some(format!("a_{k}").into_bytes())
        } else {
            Some(format!("long_key_prefix_a_{k:05}").into_bytes())
        };
        let b = if k % 3 == 0 {
            None
        } else {
            Some(format!("second_col_value_{k:04}_🔥").into_bytes())
        };
        keys.push(vec![a, b]);
    }
    let case = Case::new(&types, keys, &CAPPED_CALLS[..8], &mut rng);
    for cap in [1, 10, 16, 17, 64] {
        run_capped_and_verify(&case, cap, 4, 1_024, Some(true), &mut rng);
    }
}

#[test]
fn capped_low_cardinality_falls_back_after_admission_scan_rows() {
    let mut rng = StdRng::seed_from_u64(0x5E_0004);
    let total = ADMISSION_SCAN_ROWS + 8_192;
    let mut keys = Vec::with_capacity(total);
    for i in 0..total {
        // Only 5 distinct keys in the first ADMISSION_SCAN_ROWS, then 20 more distinct keys later!
        let k = if i < ADMISSION_SCAN_ROWS + 1_024 {
            i % 5
        } else {
            i % 25
        };
        keys.push(vec![long(k as i64)]);
    }
    let case = Case::new(
        &[SqlType::LONG],
        keys,
        &[(Aggregated::Rows, false), (Aggregated::Sum, false)],
        &mut rng,
    );
    // cap = 10 > 5 keys seen in first 65,536 rows -> MUST fall back to STATE_DISABLED and find all 25 keys!
    run_capped_and_verify(&case, 10, 4, 4_096, Some(false), &mut rng);
}

#[test]
fn capped_end_admission_mid_phase1_preserves_all_groups_and_frozen_stays_frozen() {
    let mut rng = StdRng::seed_from_u64(0x5E_0005);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut keys = Vec::with_capacity(4_000);
    for i in 0..4_000usize {
        let k = if i < 1_000 { i % 3 } else { i % 50 };
        keys.push(vec![long(k as i64)]);
    }
    let case = Case::new(
        &[SqlType::LONG],
        keys,
        &[(Aggregated::Rows, false), (Aggregated::Sum, false)],
        &mut rng,
    );
    let key_cols = case.key_columns(0..1);
    let spec = shared(
        case.with_calls(|calls| GroupSpec::new(&key_cols, calls, &allocator))
            .unwrap(),
        &allocator,
    )
    .unwrap();
    let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &allocator).unwrap();
    grouping.set_admission_cap(10).unwrap();

    let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();
    let mut d1 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();

    let b0 = case.relation.batch(&case.relation.rows[0..1_000], &mut rng);
    let in0 = GroupInput {
        columns: &b0.descs,
        rows: 1_000,
        tokens: Tokens::From(0),
        lasting: &[],
    };
    assert_eq!(
        unsafe { d0.push(&grouping, &in0) }.unwrap(),
        Progress::NeedsInput
    );
    b0.end();
    assert_eq!(grouping.capped_state_for_test(), STATE_ADMITTING);

    // Coordinator ends admission early -> transitions to DISABLED.
    grouping.end_admission();
    assert_eq!(grouping.capped_state_for_test(), STATE_DISABLED);
    assert!(grouping.is_admission_decided());

    let b1 = case
        .relation
        .batch(&case.relation.rows[1_000..2_500], &mut rng);
    let b2 = case
        .relation
        .batch(&case.relation.rows[2_500..4_000], &mut rng);
    let in1 = GroupInput {
        columns: &b1.descs,
        rows: 1_500,
        tokens: Tokens::From(1_000),
        lasting: &[],
    };
    let in2 = GroupInput {
        columns: &b2.descs,
        rows: 1_500,
        tokens: Tokens::From(2_500),
        lasting: &[],
    };
    assert_eq!(
        unsafe { d0.push(&grouping, &in1) }.unwrap(),
        Progress::NeedsInput
    );
    assert_eq!(
        unsafe { d1.push(&grouping, &in2) }.unwrap(),
        Progress::NeedsInput
    );
    b1.end();
    b2.end();
    grouping.finish(&mut d0).unwrap();
    grouping.finish(&mut d1).unwrap();
    while let Ok(t) = grouping.next_round() {
        if t == 0 {
            break;
        }
        for i in 0..t {
            grouping.merge(&mut d0, i).unwrap();
        }
    }
    assert_eq!(grouping.count().unwrap(), 50);

    // Calling end_admission() AFTER freezing must keep STATE_FROZEN.
    let mut excess = Excess::new(0);
    grouping.renew(2, &mut excess);
    d0.renew(&mut grouping, &mut excess);
    grouping.set_admission_cap(10).unwrap();
    let b_all = case
        .relation
        .batch(&case.relation.rows[1_000..2_000], &mut rng);
    let in_all = GroupInput {
        columns: &b_all.descs,
        rows: 1_000,
        tokens: Tokens::From(0),
        lasting: &[],
    };
    assert_eq!(
        unsafe { d0.push(&grouping, &in_all) }.unwrap(),
        Progress::NeedsInput
    );
    b_all.end();
    assert_eq!(grouping.capped_state_for_test(), STATE_FROZEN);
    grouping.end_admission();
    assert_eq!(grouping.capped_state_for_test(), STATE_FROZEN);
}

#[test]
fn capped_non_dense_indexed_backward_scalar_and_absent_layouts() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let spec = shared(
        GroupSpec::new(
            &[(0, SqlType::LONG)],
            &[AggregateCall {
                function: Function::CountStar,
                args: &[],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            }],
            &allocator,
        )
        .unwrap(),
        &allocator,
    )
    .unwrap();

    let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &allocator).unwrap();
    grouping.set_admission_cap(3).unwrap();
    let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();
    let mut d1 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();

    // Freeze keys {10, 20, 30} on Driver 0.
    let init_vals: [i64; 3] = [10, 20, 30];
    let init_desc = ColumnDesc {
        layout: layout::FIXED,
        ty: SqlType::LONG.code(),
        data: init_vals.as_ptr() as u64,
        data_size: size_of_val(&init_vals) as u64,
        identity_start: 0,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    let in0 = GroupInput {
        columns: &[init_desc],
        rows: 3,
        tokens: Tokens::From(0),
        lasting: &[],
    };
    assert_eq!(
        unsafe { d0.push(&grouping, &in0) }.unwrap(),
        Progress::NeedsInput
    );
    assert_eq!(grouping.capped_state_for_test(), STATE_FROZEN);

    // 1. Indexed column (`index != 0`): selects rows [0 (10), 4 (99), 2 (30), 1 (20)] -> +1 each.
    let data: [i64; 5] = [10, 20, 30, 40, 99];
    let indices: [i32; 4] = [0, 4, 2, 1];
    let idx_desc = ColumnDesc {
        layout: layout::FIXED,
        ty: SqlType::LONG.code(),
        data: data.as_ptr() as u64,
        data_size: size_of_val(&data) as u64,
        index: indices.as_ptr() as u64,
        identity_start: 0,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    assert_eq!(
        unsafe {
            d1.push(
                &grouping,
                &GroupInput {
                    columns: &[idx_desc],
                    rows: 4,
                    tokens: Tokens::From(3),
                    lasting: &[],
                },
            )
        }
        .unwrap(),
        Progress::NeedsInput
    );

    // 2. Backward column (`identity_step == -1`): reads rows 4..=0 -> +1 each for 10, 20, 30.
    let bwd_desc = ColumnDesc {
        layout: layout::FIXED,
        ty: SqlType::LONG.code(),
        data: data.as_ptr() as u64,
        data_size: size_of_val(&data) as u64,
        identity_start: 4,
        identity_step: -1,
        ..ColumnDesc::default()
    };
    assert_eq!(
        unsafe {
            d1.push(
                &grouping,
                &GroupInput {
                    columns: &[bwd_desc],
                    rows: 5,
                    tokens: Tokens::From(7),
                    lasting: &[],
                },
            )
        }
        .unwrap(),
        Progress::NeedsInput
    );

    // 3. Scalar HIT (`identity_step == 0`, value = 20, 7 rows) -> +7 for 20.
    let scalar_hit = ColumnDesc {
        layout: layout::FIXED,
        ty: SqlType::LONG.code(),
        data: data.as_ptr() as u64,
        data_size: size_of_val(&data) as u64,
        identity_start: 1,
        identity_step: 0,
        ..ColumnDesc::default()
    };
    assert_eq!(
        unsafe {
            d1.push(
                &grouping,
                &GroupInput {
                    columns: &[scalar_hit],
                    rows: 7,
                    tokens: Tokens::From(12),
                    lasting: &[],
                },
            )
        }
        .unwrap(),
        Progress::NeedsInput
    );

    // 4. Scalar MISS (`identity_step == 0`, value = 99, 100 rows) -> +0.
    let scalar_miss = ColumnDesc {
        layout: layout::FIXED,
        ty: SqlType::LONG.code(),
        data: data.as_ptr() as u64,
        data_size: size_of_val(&data) as u64,
        identity_start: 4,
        identity_step: 0,
        ..ColumnDesc::default()
    };
    assert_eq!(
        unsafe {
            d1.push(
                &grouping,
                &GroupInput {
                    columns: &[scalar_miss],
                    rows: 100,
                    tokens: Tokens::From(19),
                    lasting: &[],
                },
            )
        }
        .unwrap(),
        Progress::NeedsInput
    );

    // 5. ABSENT column (all NULLs, not in {10, 20, 30}) -> +0.
    let absent_desc = ColumnDesc {
        layout: layout::ABSENT,
        ty: SqlType::LONG.code(),
        identity_start: 0,
        identity_step: 0,
        ..ColumnDesc::default()
    };
    assert_eq!(
        unsafe {
            d1.push(
                &grouping,
                &GroupInput {
                    columns: &[absent_desc],
                    rows: 50,
                    tokens: Tokens::From(119),
                    lasting: &[],
                },
            )
        }
        .unwrap(),
        Progress::NeedsInput
    );

    grouping.finish(&mut d0).unwrap();
    grouping.finish(&mut d1).unwrap();
    assert_eq!(grouping.next_round().unwrap(), 0);
    assert_eq!(grouping.count().unwrap(), 3);

    let mut reader = GroupReader::new(Arc::clone(&spec), None, &allocator).unwrap();
    let mut outputs = Outputs::new(&allocator);
    reader.begin(0);
    assert_eq!(
        unsafe { reader.next(&grouping, outputs.batch()) }.unwrap(),
        Progress::NeedsInput
    );
    let rows = outputs.take();
    let mut counts: HashMap<i64, i64> = HashMap::new();
    for r in rows {
        let k = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
        let c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
        counts.insert(k, c);
    }
    assert_eq!(counts.get(&10), Some(&3)); // 1 init + 1 indexed + 1 backward
    assert_eq!(counts.get(&20), Some(&10)); // 1 init + 1 indexed + 1 backward + 7 scalar
    assert_eq!(counts.get(&30), Some(&3)); // 1 init + 1 indexed + 1 backward
}

#[test]
fn capped_cell_errors_on_rejected_rows_and_filter_guard() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let arg_col = [(1u32, SqlType::LONG)];
    // `SUM(v) FILTER (WHERE cond)`
    let spec = shared(
        GroupSpec::new(
            &[(0, SqlType::LONG)],
            &[AggregateCall {
                function: Function::Sum,
                args: &arg_col,
                result: SqlType::LONG,
                params: &[],
                condition: Some(2),
                position: 7,
            }],
            &allocator,
        )
        .unwrap(),
        &allocator,
    )
    .unwrap();

    let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &allocator).unwrap();
    grouping.set_admission_cap(2).unwrap();
    let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();
    let mut d1 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();

    // Freeze keys {1, 2}.
    let k0: [i64; 2] = [1, 2];
    let v0: [i64; 2] = [10, 20];
    let c0: [u8; 2] = [1, 1];
    let cols0 = [
        ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: k0.as_ptr() as u64,
            data_size: 16,
            identity_step: 1,
            ..ColumnDesc::default()
        },
        ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: v0.as_ptr() as u64,
            data_size: 16,
            identity_step: 1,
            ..ColumnDesc::default()
        },
        ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::BOOLEAN.code(),
            data: c0.as_ptr() as u64,
            data_size: 2,
            identity_step: 1,
            ..ColumnDesc::default()
        },
    ];
    assert_eq!(
        unsafe {
            d0.push(
                &grouping,
                &GroupInput {
                    columns: &cols0,
                    rows: 2,
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )
        }
        .unwrap(),
        Progress::NeedsInput
    );
    assert_eq!(grouping.capped_state_for_test(), STATE_FROZEN);

    // Case 1: Error in arg column on row 1 (key=999, NOT in frozen set), guarded by cond=0 -> MUST NOT fail!
    let k1: [i64; 2] = [1, 999];
    let v1: [i64; 2] = [5, 0];
    let c1_false: [u8; 2] = [1, 0];
    let err = [CellError {
        row: 1,
        kind: ErrorKind::DecimalOperation as u16,
        position: 42,
        ..CellError::default()
    }];
    let cols1_guarded = [
        ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: k1.as_ptr() as u64,
            data_size: 16,
            identity_step: 1,
            ..ColumnDesc::default()
        },
        ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: v1.as_ptr() as u64,
            data_size: 16,
            identity_step: 1,
            errors: err.as_ptr() as u64,
            error_count: 1,
            ..ColumnDesc::default()
        },
        ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::BOOLEAN.code(),
            data: c1_false.as_ptr() as u64,
            data_size: 2,
            identity_step: 1,
            ..ColumnDesc::default()
        },
    ];
    assert_eq!(
        unsafe {
            d1.push(
                &grouping,
                &GroupInput {
                    columns: &cols1_guarded,
                    rows: 2,
                    tokens: Tokens::From(2),
                    lasting: &[],
                },
            )
        }
        .unwrap(),
        Progress::NeedsInput
    );

    // Case 2: Same error on row 1 (key=999, rejected key!) with cond=1 -> MUST fail with Progress::Failed!
    let c1_true: [u8; 2] = [1, 1];
    let cols1_unguarded = [
        cols1_guarded[0],
        cols1_guarded[1],
        ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::BOOLEAN.code(),
            data: c1_true.as_ptr() as u64,
            data_size: 2,
            identity_step: 1,
            ..ColumnDesc::default()
        },
    ];
    assert_eq!(
        unsafe {
            d1.push(
                &grouping,
                &GroupInput {
                    columns: &cols1_unguarded,
                    rows: 2,
                    tokens: Tokens::From(4),
                    lasting: &[],
                },
            )
        }
        .unwrap(),
        Progress::Failed
    );
    assert_eq!(d1.failure().unwrap().position, 42);
}

#[test]
fn capped_renew_across_changing_caps_and_unsupported_specs() {
    let mut rng = StdRng::seed_from_u64(0x5E_0006);
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let mut keys = Vec::with_capacity(2_000);
    for i in 0..2_000usize {
        keys.push(vec![
            long((i % 200) as i64),
            Some(format!("v_{}", i % 200).into_bytes()),
        ]);
    }
    let case = Case::new(
        &[SqlType::LONG, SqlType::VARCHAR],
        keys,
        &[(Aggregated::Rows, false), (Aggregated::Sum, false)],
        &mut rng,
    );
    let key_cols = case.key_columns(0..2);
    let spec = shared(
        case.with_calls(|calls| GroupSpec::new(&key_cols, calls, &allocator))
            .unwrap(),
        &allocator,
    )
    .unwrap();
    let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &allocator).unwrap();
    let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();
    let mut d1 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();

    for &(cap, expected_count) in &[
        (10usize, 10usize),
        (0, 200),
        (25, 25),
        (MAX_CAPPED_GROUPS + 1, 200),
        (10, 10),
    ] {
        grouping.set_admission_cap(cap).unwrap();
        let b0 = case.relation.batch(&case.relation.rows[0..1_000], &mut rng);
        let b1 = case
            .relation
            .batch(&case.relation.rows[1_000..2_000], &mut rng);
        assert_eq!(
            unsafe {
                d0.push(
                    &grouping,
                    &GroupInput {
                        columns: &b0.descs,
                        rows: 1_000,
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )
            }
            .unwrap(),
            Progress::NeedsInput
        );
        assert_eq!(
            unsafe {
                d1.push(
                    &grouping,
                    &GroupInput {
                        columns: &b1.descs,
                        rows: 1_000,
                        tokens: Tokens::From(1_000),
                        lasting: &[],
                    },
                )
            }
            .unwrap(),
            Progress::NeedsInput
        );
        b0.end();
        b1.end();
        grouping.finish(&mut d0).unwrap();
        grouping.finish(&mut d1).unwrap();
        while let Ok(t) = grouping.next_round() {
            if t == 0 {
                break;
            }
            for i in 0..t {
                grouping.merge(&mut d0, i).unwrap();
            }
        }
        assert_eq!(grouping.count().unwrap(), expected_count, "cap={cap}");
        let mut excess = Excess::new(0);
        grouping.renew(2, &mut excess);
        d0.renew(&mut grouping, &mut excess);
        d1.renew(&mut grouping, &mut excess);
    }

    // Unsupported specs must gracefully disable admission cap without error.
    let unkeyed_spec = shared(
        GroupSpec::new(
            &[],
            &[AggregateCall {
                function: Function::CountStar,
                args: &[],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            }],
            &allocator,
        )
        .unwrap(),
        &allocator,
    )
    .unwrap();
    let mut unkeyed = Grouping::new(unkeyed_spec, 2, 0, 0, &allocator).unwrap();
    unkeyed.set_admission_cap(10).unwrap();
    assert!(unkeyed.is_admission_decided());
    assert_eq!(unkeyed.capped_state_for_test(), STATE_DISABLED);

    let key_only_spec = shared(
        GroupSpec::new(&[(0, SqlType::LONG)], &[], &allocator).unwrap(),
        &allocator,
    )
    .unwrap();
    let mut key_only = Grouping::new(key_only_spec, 2, 0, 0, &allocator).unwrap();
    key_only.set_admission_cap(10).unwrap();
    assert!(key_only.is_admission_decided());
    assert_eq!(key_only.capped_state_for_test(), STATE_DISABLED);

    // ApproxMedian (`can_fail_update`) and IsOrdered (`merges_in_order`) must also disable capping.
    let med_params = [3i64, 0, 0, 0.5f64.to_bits() as i64];
    let med_spec = shared(
        GroupSpec::new(
            &[(0, SqlType::LONG)],
            &[AggregateCall {
                function: Function::ApproxMedian,
                args: &[(1, SqlType::LONG)],
                result: SqlType::LONG,
                params: &med_params,
                condition: None,
                position: 0,
            }],
            &allocator,
        )
        .unwrap(),
        &allocator,
    )
    .unwrap();
    let mut med_grouping = Grouping::new(med_spec, 2, 0, 0, &allocator).unwrap();
    med_grouping.set_admission_cap(10).unwrap();
    assert!(med_grouping.is_admission_decided());
    assert_eq!(med_grouping.capped_state_for_test(), STATE_DISABLED);

    let ordered_case = Case::new(
        &[SqlType::LONG],
        (0..200).map(|i| vec![long((i % 50) as i64)]).collect(),
        &[(Aggregated::Ordered, false)],
        &mut rng,
    );
    let ord_keys = ordered_case.key_columns(0..1);
    let ord_spec = shared(
        ordered_case
            .with_calls(|calls| GroupSpec::new(&ord_keys, calls, &allocator))
            .unwrap(),
        &allocator,
    )
    .unwrap();
    let mut ord_grouping = Grouping::new(ord_spec, 2, 0, 0, &allocator).unwrap();
    ord_grouping.set_admission_cap(10).unwrap();
    assert!(ord_grouping.is_admission_decided());
    assert_eq!(ord_grouping.capped_state_for_test(), STATE_DISABLED);
}

#[test]
fn capped_symbol_composite_key_exact_and_bloom() {
    let mut rng = StdRng::seed_from_u64(0x5E_0008);
    let mut keys = Vec::with_capacity(6_000);
    for i in 0..6_000usize {
        let k = i % 120;
        let sym = if k == 0 {
            Some((-1i32).to_le_bytes().to_vec()) // NULL SYMBOL
        } else {
            Some(((k % 30) as i32).to_le_bytes().to_vec())
        };
        let sub = Some((k as i32).to_le_bytes().to_vec());
        keys.push(vec![sym, sub]);
    }
    let case = Case::new(
        &[SqlType::SYMBOL, SqlType::INT],
        keys,
        &CAPPED_CALLS[..8],
        &mut rng,
    );
    for cap in [1usize, 10, 16, 17, 64] {
        run_capped_and_verify(&case, cap, 4, 1_500, Some(true), &mut rng);
    }
}

#[test]
fn capped_oom_leaves_no_memory_leaks() {
    let mut rng = StdRng::seed_from_u64(0x5E_0007);
    let mut keys = Vec::with_capacity(2_048);
    for i in 0..2_048usize {
        keys.push(vec![
            long((i % 200) as i64),
            Some(format!("oom_test_long_string_payload_{:06}", i % 200).into_bytes()),
        ]);
    }
    let case = Case::new(
        &[SqlType::LONG, SqlType::VARCHAR],
        keys,
        &[(Aggregated::Rows, false), (Aggregated::Sum, false)],
        &mut rng,
    );
    for limit in [2_048usize, 4_096, 8_192, 16_384, 32_768, 65_536] {
        let tas = TestAllocatorState::new();
        tas.set_mem_rss_limit(limit);
        let allocator = tas.allocator();
        let _ = (|| -> KernelResult<()> {
            let key_cols = case.key_columns(0..2);
            let spec = shared(
                case.with_calls(|calls| GroupSpec::new(&key_cols, calls, &allocator))?,
                &allocator,
            )?;
            let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &allocator)?;
            grouping.set_admission_cap(10)?;
            let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator)?;
            let mut d1 = GroupDriver::new(Arc::clone(&spec), &allocator)?;
            let b0 = case.relation.batch(&case.relation.rows[0..1_024], &mut rng);
            let b1 = case
                .relation
                .batch(&case.relation.rows[1_024..2_048], &mut rng);
            unsafe {
                d0.push(
                    &grouping,
                    &GroupInput {
                        columns: &b0.descs,
                        rows: 1_024,
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )?;
                d1.push(
                    &grouping,
                    &GroupInput {
                        columns: &b1.descs,
                        rows: 1_024,
                        tokens: Tokens::From(1_024),
                        lasting: &[],
                    },
                )?;
            }
            b0.end();
            b1.end();
            grouping.finish(&mut d0)?;
            grouping.finish(&mut d1)?;
            loop {
                let tasks = grouping.next_round()?;
                if tasks == 0 {
                    break;
                }
                for t in 0..tasks {
                    grouping.merge(&mut d0, t)?;
                }
            }
            Ok(())
        })();
        assert_eq!(tas.rss_mem_used(), 0, "memory leak at OOM limit={limit}");
    }
}

#[test]
fn capped_rejects_string_agg_and_string_distinct_agg() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    let sep: [i64; 2] = [',' as i64, 1_048_576];
    let sep_params = &sep[..];

    for func in [Function::StringAgg, Function::StringDistinctAgg] {
        let mut keys: Vec<i64> = Vec::with_capacity(2_000);
        let mut texts: Vec<String> = Vec::with_capacity(2_000);
        for i in 0..2_000 {
            keys.push((i % 200) as i64);
            texts.push(format!("v{}", i % 7));
        }
        let entries: Vec<u64> = texts
            .iter()
            .flat_map(|s| [(s.len() as u64) << 4 | 2, s.as_ptr() as u64])
            .collect();

        let call = AggregateCall {
            function: func,
            args: &[(1, SqlType::VARCHAR)],
            result: SqlType::VARCHAR,
            params: sep_params,
            condition: None,
            position: 0,
        };
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::LONG)], &[call], &allocator).unwrap(),
            &allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &allocator).unwrap();
        grouping.set_admission_cap(10).unwrap();
        assert_eq!(
            grouping.capped_state_for_test(),
            STATE_DISABLED,
            "func={func:?} must disable admission capping"
        );
        assert!(grouping.is_admission_decided());

        let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let descs = [
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: keys.as_ptr() as u64,
                data_size: (keys.len() * 8) as u64,
                identity_start: 0,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::VARCHAR_SLICE,
                ty: SqlType::VARCHAR.code(),
                aux: entries.as_ptr() as u64,
                aux_size: (entries.len() * 8) as u64,
                identity_start: 0,
                identity_step: 1,
                ..ColumnDesc::default()
            },
        ];
        let input = GroupInput {
            columns: &descs,
            rows: keys.len(),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        assert_eq!(
            unsafe { d0.push(&grouping, &input) }.unwrap(),
            Progress::NeedsInput
        );
        grouping.finish(&mut d0).unwrap();
        while let Ok(tasks) = grouping.next_round() {
            if tasks == 0 {
                break;
            }
            for t in 0..tasks {
                grouping.merge(&mut d0, t).unwrap();
            }
        }
        assert_eq!(grouping.count().unwrap(), 200, "func={func:?} full groups");
    }
}

#[test]
fn capped_absent_key_with_identity_step_and_index_exercises_scalar_paths() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let count_call = AggregateCall {
        function: Function::CountStar,
        args: &[],
        result: SqlType::LONG,
        params: &[],
        condition: None,
        position: 0,
    };
    let sum_call = AggregateCall {
        function: Function::Sum,
        args: &[(2, SqlType::LONG)],
        result: SqlType::LONG,
        params: &[],
        condition: None,
        position: 0,
    };

    // Case 1: Sole key is LONG with NULL admitted in Phase 1 (cap = 1), followed by ABSENT batches
    // having identity_step == 1 and index != 0 (exercising Fast Path C -> ScalarExact!).
    {
        let spec = shared(
            GroupSpec::new(
                &[(0, SqlType::LONG)],
                &[
                    count_call,
                    AggregateCall { args: &[(1, SqlType::LONG)], ..sum_call },
                ],
                &allocator,
            )
            .unwrap(),
            &allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &allocator).unwrap();
        grouping.set_admission_cap(1).unwrap();
        let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();

        let p1_keys = [i64::MIN, 7, 9];
        let p1_vals = [10i64, 20, 30];
        let p1_descs = [
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: p1_keys.as_ptr() as u64,
                data_size: (p1_keys.len() * 8) as u64,
                identity_start: 0,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: p1_vals.as_ptr() as u64,
                data_size: (p1_vals.len() * 8) as u64,
                identity_start: 0,
                identity_step: 1,
                ..ColumnDesc::default()
            },
        ];
        assert_eq!(
            unsafe {
                d0.push(
                    &grouping,
                    &GroupInput {
                        columns: &p1_descs,
                        rows: p1_keys.len(),
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )
            }
            .unwrap(),
            Progress::NeedsInput
        );
        assert_eq!(grouping.capped_state_for_test(), STATE_FROZEN);

        // Batch with ABSENT key and identity_step = 1 (forces Fast Path C -> reader.load -> ScalarExact).
        let vals_a: Vec<i64> = (1..=64).collect();
        let descs_a = [
            ColumnDesc {
                layout: layout::ABSENT,
                ty: SqlType::LONG.code(),
                identity_start: 0,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: vals_a.as_ptr() as u64,
                data_size: (vals_a.len() * 8) as u64,
                identity_start: 0,
                identity_step: 1,
                ..ColumnDesc::default()
            },
        ];
        assert_eq!(
            unsafe {
                d1.push(
                    &grouping,
                    &GroupInput {
                        columns: &descs_a,
                        rows: vals_a.len(),
                        tokens: Tokens::From(100),
                        lasting: &[],
                    },
                )
            }
            .unwrap(),
            Progress::NeedsInput
        );

        // Batch with ABSENT key and explicit index != 0 (also exercises Fast Path C -> ScalarExact).
        let idx_b: Vec<i32> = (0..32).rev().collect();
        let vals_b: Vec<i64> = (101..=132).collect();
        let descs_b = [
            ColumnDesc {
                layout: layout::ABSENT,
                ty: SqlType::LONG.code(),
                index: idx_b.as_ptr() as u64,
                identity_start: 0,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: vals_b.as_ptr() as u64,
                data_size: (vals_b.len() * 8) as u64,
                index: idx_b.as_ptr() as u64,
                identity_start: 0,
                identity_step: 1,
                ..ColumnDesc::default()
            },
        ];
        assert_eq!(
            unsafe {
                d1.push(
                    &grouping,
                    &GroupInput {
                        columns: &descs_b,
                        rows: idx_b.len(),
                        tokens: Tokens::From(200),
                        lasting: &[],
                    },
                )
            }
            .unwrap(),
            Progress::NeedsInput
        );

        grouping.finish(&mut d0).unwrap();
        grouping.finish(&mut d1).unwrap();
        while let Ok(t) = grouping.next_round() {
            if t == 0 {
                break;
            }
            for i in 0..t {
                grouping.merge(&mut d0, i).unwrap();
            }
        }
        assert_eq!(grouping.count().unwrap(), 1);
        let mut reader = GroupReader::new(Arc::clone(&spec), None, &allocator).unwrap();
        let mut out = RowBatch::new(&allocator);
        reader.begin(0);
        assert_eq!(
            unsafe { reader.next(&grouping, &mut out) }.unwrap(),
            Progress::NeedsInput
        );
        assert_eq!(out.rows(), 1);
        let cols = out.columns();
        let count_val = unsafe { *(cols[1].data as *const i64) };
        let sum_val = unsafe { *(cols[2].data as *const i64) };
        let expected_sum: i64 = 10 + vals_a.iter().sum::<i64>() + vals_b.iter().sum::<i64>();
        assert_eq!(count_val, 1 + 64 + 32);
        assert_eq!(sum_val, expected_sum);
    }

    // Case 2: Composite key (LONG, LONG) where key0 is ABSENT with identity_step == 1 and index != 0
    // (exercising Fast Path C -> ScalarProbe + build_indexed_columns ABSENT handling!).
    {
        let spec = shared(
            GroupSpec::new(
                &[(0, SqlType::LONG), (1, SqlType::LONG)],
                &[count_call, sum_call],
                &allocator,
            )
            .unwrap(),
            &allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &allocator).unwrap();
        grouping.set_admission_cap(2).unwrap();
        let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();

        // Admit (NULL, 1) and (NULL, 2), rejecting (NULL, 3).
        let p1_k0 = [i64::MIN, i64::MIN, i64::MIN];
        let p1_k1 = [1i64, 2, 3];
        let p1_v = [5i64, 6, 999];
        let p1_descs = [
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: p1_k0.as_ptr() as u64,
                data_size: (p1_k0.len() * 8) as u64,
                identity_start: 0,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: p1_k1.as_ptr() as u64,
                data_size: (p1_k1.len() * 8) as u64,
                identity_start: 0,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: p1_v.as_ptr() as u64,
                data_size: (p1_v.len() * 8) as u64,
                identity_start: 0,
                identity_step: 1,
                ..ColumnDesc::default()
            },
        ];
        assert_eq!(
            unsafe {
                d0.push(
                    &grouping,
                    &GroupInput {
                        columns: &p1_descs,
                        rows: 3,
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )
            }
            .unwrap(),
            Progress::NeedsInput
        );
        assert_eq!(grouping.capped_state_for_test(), STATE_FROZEN);

        // Phase 2: key0 is ABSENT with identity_step = 1 (ScalarProbe!), key1 has {1, 2, 3, 4}.
        let p2_k1: Vec<i64> = (0..40).map(|i| (i % 4) + 1).collect();
        let p2_v: Vec<i64> = (1..=40).collect();
        let p2_idx: Vec<i32> = (0..40).collect();
        let p2_descs = [
            ColumnDesc {
                layout: layout::ABSENT,
                ty: SqlType::LONG.code(),
                index: p2_idx.as_ptr() as u64,
                identity_start: 0,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: p2_k1.as_ptr() as u64,
                data_size: (p2_k1.len() * 8) as u64,
                identity_start: 0,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: p2_v.as_ptr() as u64,
                data_size: (p2_v.len() * 8) as u64,
                identity_start: 0,
                identity_step: 1,
                ..ColumnDesc::default()
            },
        ];
        assert_eq!(
            unsafe {
                d1.push(
                    &grouping,
                    &GroupInput {
                        columns: &p2_descs,
                        rows: p2_k1.len(),
                        tokens: Tokens::From(100),
                        lasting: &[],
                    },
                )
            }
            .unwrap(),
            Progress::NeedsInput
        );

        grouping.finish(&mut d0).unwrap();
        grouping.finish(&mut d1).unwrap();
        while let Ok(t) = grouping.next_round() {
            if t == 0 {
                break;
            }
            for i in 0..t {
                grouping.merge(&mut d0, i).unwrap();
            }
        }
        assert_eq!(grouping.count().unwrap(), 2);
        let mut reader = GroupReader::new(Arc::clone(&spec), None, &allocator).unwrap();
        let mut out = RowBatch::new(&allocator);
        reader.begin(0);
        assert_eq!(
            unsafe { reader.next(&grouping, &mut out) }.unwrap(),
            Progress::NeedsInput
        );
        assert_eq!(out.rows(), 2);
        let cols = out.columns();
        let mut got = std::collections::HashMap::new();
        for r in 0..2 {
            let k0 = unsafe { *(cols[0].data as *const i64).add(r) };
            let k1 = unsafe { *(cols[1].data as *const i64).add(r) };
            let cnt = unsafe { *(cols[2].data as *const i64).add(r) };
            let sum = unsafe { *(cols[3].data as *const i64).add(r) };
            got.insert((k0, k1), (cnt, sum));
        }
        let exp1: i64 = 5 + p2_v
            .iter()
            .enumerate()
            .filter(|&(i, _)| p2_k1[i] == 1)
            .map(|(_, &v)| v)
            .sum::<i64>();
        let exp2: i64 = 6 + p2_v
            .iter()
            .enumerate()
            .filter(|&(i, _)| p2_k1[i] == 2)
            .map(|(_, &v)| v)
            .sum::<i64>();
        assert_eq!(got.get(&(i64::MIN, 1)), Some(&(11, exp1)));
        assert_eq!(got.get(&(i64::MIN, 2)), Some(&(11, exp2)));
    }
}

#[test]
fn scan_frozen_prefilter_exact_bloom_bitset_absent_and_mismatch() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let count_call = AggregateCall {
        function: Function::CountStar,
        args: &[],
        result: SqlType::LONG,
        params: &[],
        condition: None,
        position: 0,
    };
    let mut out = vec![0u32; 4_096 + 64];

    // 1. ExactU64 (cap=10): before freeze -> -1; after freeze -> col 0, exact matching offsets.
    {
        let spec = shared(
            GroupSpec::new(
                &[(0, SqlType::LONG), (1, SqlType::VARCHAR)],
                &[count_call],
                &allocator,
            )
            .unwrap(),
            &allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &allocator).unwrap();
        grouping.set_admission_cap(10).unwrap();
        assert_eq!(grouping.frozen_prefilter_column(), -1);
        assert_eq!(
            grouping
                .scan_frozen_prefilter(&[], SqlType::LONG.code(), 0, false, &mut [])
                .unwrap(),
            -1
        );

        let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let init_k0: Vec<i64> = (0..10).map(|i| i * 100).collect();
        let descs = [
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: init_k0.as_ptr() as u64,
                data_size: (init_k0.len() * 8) as u64,
                identity_start: 0,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::ABSENT,
                ty: SqlType::VARCHAR.code(),
                identity_start: 0,
                identity_step: 0,
                ..ColumnDesc::default()
            },
        ];
        unsafe {
            d0.push(
                &grouping,
                &GroupInput {
                    columns: &descs,
                    rows: init_k0.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )
        }
        .unwrap();
        assert_eq!(grouping.frozen_prefilter_column(), 0);

        // Probe 1000 values with known hits at 7, 123, 999.
        let mut probe = vec![-1i64; 1_000];
        probe[7] = 0;
        probe[123] = 500;
        probe[999] = 900;
        let bytes =
            unsafe { std::slice::from_raw_parts(probe.as_ptr() as *const u8, probe.len() * 8) };
        let n = grouping
            .scan_frozen_prefilter(bytes, SqlType::LONG.code(), probe.len(), false, &mut out)
            .unwrap();
        assert_eq!(n, 3);
        assert_eq!(&out[..3], &[7, 123, 999]);

        // Absent column without NULL in frozen keys -> 0 matches.
        let absent_miss = grouping
            .scan_frozen_prefilter(&[], SqlType::LONG.code(), 100, true, &mut [])
            .unwrap();
        assert_eq!(absent_miss, 0);

        // Column type mismatch -> PREFILTER_SCAN_UNSUPPORTED (-1).
        let mismatch = grouping
            .scan_frozen_prefilter(bytes, SqlType::INT.code(), 10, false, &mut out)
            .unwrap();
        assert_eq!(mismatch, -1);

        // Short output buffer -> error.
        assert!(grouping
            .scan_frozen_prefilter(bytes, SqlType::LONG.code(), 100, false, &mut out[..100])
            .is_err());

        // Short data buffer -> error.
        assert!(grouping
            .scan_frozen_prefilter(&bytes[..40], SqlType::LONG.code(), 10, false, &mut out)
            .is_err());
    }

    // 2. Absent column WITH NULL (LONG_NULL = i64::MIN) in frozen keys -> PREFILTER_SCAN_MATCH_ALL (-2).
    {
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::LONG)], &[count_call], &allocator).unwrap(),
            &allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, &allocator).unwrap();
        grouping.set_admission_cap(2).unwrap();
        let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let init = [i64::MIN, 42i64];
        let descs = [ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: init.as_ptr() as u64,
            data_size: (init.len() * 8) as u64,
            identity_start: 0,
            identity_step: 1,
            ..ColumnDesc::default()
        }];
        unsafe {
            d0.push(
                &grouping,
                &GroupInput {
                    columns: &descs,
                    rows: init.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )
        }
        .unwrap();
        assert_eq!(grouping.frozen_prefilter_column(), 0);
        assert_eq!(
            grouping
                .scan_frozen_prefilter(&[], SqlType::LONG.code(), 50, true, &mut [])
                .unwrap(),
            -2
        );
    }

    // 3. Bloom (cap=32 > 16 on INT) and BitsetU8 (cap=20 > 16 on BYTE): zero false negatives.
    {
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::INT)], &[count_call], &allocator).unwrap(),
            &allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, &allocator).unwrap();
        grouping.set_admission_cap(32).unwrap();
        let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let init: Vec<i32> = (0..32).map(|i| i * 10 + 1).collect();
        let descs = [ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::INT.code(),
            data: init.as_ptr() as u64,
            data_size: (init.len() * 4) as u64,
            identity_start: 0,
            identity_step: 1,
            ..ColumnDesc::default()
        }];
        unsafe {
            d0.push(
                &grouping,
                &GroupInput {
                    columns: &descs,
                    rows: init.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )
        }
        .unwrap();
        assert_eq!(grouping.frozen_prefilter_column(), 0);
        let mut probe = vec![999_999i32; 500];
        probe[5] = 1;
        probe[250] = 311;
        let bytes =
            unsafe { std::slice::from_raw_parts(probe.as_ptr() as *const u8, probe.len() * 4) };
        let n = grouping
            .scan_frozen_prefilter(bytes, SqlType::INT.code(), probe.len(), false, &mut out)
            .unwrap() as usize;
        assert!(out[..n].contains(&5));
        assert!(out[..n].contains(&250));
        assert!(n < 20, "Bloom false-positive rate unexpectedly high: {n}");
    }

    {
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::BYTE)], &[count_call], &allocator).unwrap(),
            &allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, &allocator).unwrap();
        grouping.set_admission_cap(20).unwrap();
        let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let init: Vec<u8> = (0u8..20).map(|i| i * 3).collect();
        let descs = [ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::BYTE.code(),
            data: init.as_ptr() as u64,
            data_size: init.len() as u64,
            identity_start: 0,
            identity_step: 1,
            ..ColumnDesc::default()
        }];
        unsafe {
            d0.push(
                &grouping,
                &GroupInput {
                    columns: &descs,
                    rows: init.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )
        }
        .unwrap();
        assert_eq!(grouping.frozen_prefilter_column(), 0);
        let mut probe = vec![255u8; 300];
        probe[11] = 0;
        probe[200] = 57;
        let n = grouping
            .scan_frozen_prefilter(&probe, SqlType::BYTE.code(), probe.len(), false, &mut out)
            .unwrap() as usize;
        assert_eq!(&out[..n], &[11, 200]);

        #[cfg(target_pointer_width = "64")]
        {
            let overflow_rows = (u32::MAX as usize) + 1;
            assert!(grouping
                .scan_frozen_prefilter(&[], SqlType::BYTE.code(), overflow_rows, false, &mut out)
                .is_err());
            assert!(grouping
                .scan_frozen_prefilter(&[], SqlType::BYTE.code(), overflow_rows, true, &mut out)
                .is_err());
        }
    }
}

#[test]
fn capped_high_match_direct_array_and_time_clustered_burst_stay_frozen() {
    let mut rng = StdRng::seed_from_u64(0x5E_0027);
    // P1-27: `GROUP BY k1000 LIMIT 900` (including NULL and negative/out-of-range INTs) freezes
    // and probes via `KeyMap::find_integers_any` direct array lookup with exact results.
    let keys_1k: Vec<Vec<Cell>> = (0..12_000usize)
        .map(|i| {
            let v = if i == 3 || i % 1_003 == 0 {
                i32::MIN
            } else if i % 1_001 == 0 {
                -500
            } else {
                (i % 1_000) as i32
            };
            vec![Some(v.to_le_bytes().to_vec())]
        })
        .collect();
    let case_1k = Case::new(
        &[SqlType::INT],
        keys_1k,
        &[(Aggregated::Rows, false), (Aggregated::Sum, false)],
        &mut rng,
    );
    run_capped_and_verify(&case_1k, 900, 4, 2_048, Some(true), &mut rng);

    // High-cardinality low-match table (`cap = 4_096` of `25_000` groups) stays frozen.
    let keys_25k: Vec<Vec<Cell>> = (0..32_000usize)
        .map(|i| vec![long((i % 25_000) as i64)])
        .collect();
    let case_25k = Case::new(
        &[SqlType::LONG],
        keys_25k,
        &[(Aggregated::Rows, false), (Aggregated::Sum, false)],
        &mut rng,
    );
    run_capped_and_verify(&case_25k, 4_096, 4, 8_192, Some(true), &mut rng);

    // Time-clustered burst: first 1,000 rows repeat only 10 keys (99% match in Batch 0),
    // followed by 20,000 unique wide VARCHAR keys. Must freeze at 10 groups (never disabling
    // capping or ScanPrefilter on clustered time-series prefixes) and stay bounded in RAM.
    let pad = "x".repeat(220);
    let burst_keys: Vec<Vec<Cell>> = (0..21_000usize)
        .map(|i| {
            if i < 1_000 {
                let k = (i % 10) as i64;
                vec![long(k), Some(format!("seed_{k}").into_bytes())]
            } else if i % 500 == 0 {
                vec![long(1), Some(b"seed_1".to_vec())]
            } else {
                vec![
                    long(50_000 + i as i64),
                    Some(format!("miss_{i}_{pad}").into_bytes()),
                ]
            }
        })
        .collect();
    let burst_case = Case::new(
        &[SqlType::LONG, SqlType::VARCHAR],
        burst_keys,
        &[(Aggregated::Rows, false), (Aggregated::Sum, false)],
        &mut rng,
    );
    run_capped_and_verify(&burst_case, 10, 4, 1_024, Some(true), &mut rng);
}

#[test]
fn capped_rejects_decimal_sum_and_avg_but_allows_decimal_min_max() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let dec_ty = SqlType::decimal(9, 2);
    for (func, arg_ty, res_ty) in [
        (Function::Sum, dec_ty, SqlType::decimal(38, 2)),
        (Function::Avg, dec_ty, dec_ty),
        (
            Function::Sum,
            SqlType::decimal(76, 2),
            SqlType::decimal(76, 2),
        ),
        (
            Function::Avg,
            SqlType::decimal(76, 2),
            SqlType::decimal(76, 2),
        ),
    ] {
        let spec = shared(
            GroupSpec::new(
                &[(0, SqlType::LONG)],
                &[AggregateCall {
                    function: func,
                    args: &[(1, arg_ty)],
                    result: res_ty,
                    params: &[],
                    condition: None,
                    position: 0,
                }],
                &allocator,
            )
            .unwrap(),
            &allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(spec, 2, 0, 0, &allocator).unwrap();
        grouping.set_admission_cap(5).unwrap();
        assert!(grouping.is_admission_decided());
        assert_eq!(grouping.capped_state_for_test(), STATE_DISABLED);
    }
    for func in [Function::Min, Function::Max] {
        let spec = shared(
            GroupSpec::new(
                &[(0, SqlType::LONG)],
                &[AggregateCall {
                    function: func,
                    args: &[(1, dec_ty)],
                    result: dec_ty,
                    params: &[],
                    condition: None,
                    position: 0,
                }],
                &allocator,
            )
            .unwrap(),
            &allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(spec, 2, 0, 0, &allocator).unwrap();
        grouping.set_admission_cap(5).unwrap();
        assert!(!grouping.is_admission_decided());
        assert_eq!(grouping.capped_state_for_test(), STATE_ADMITTING);
    }
}

#[test]
fn capped_freeze_driver_map_cas_rollback_when_end_admission_wins() {
    // Deterministically exercises the `freeze_driver_map` CAS failure path when `end_admission()`
    // transitions `STATE_ADMITTING -> STATE_DISABLED` while Driver 0 is inside `push_admitting`,
    // covering large, small, and empty uncapped tail shapes:
    // - `(16, 2_000)`: `tail_rows = 1_984` (large uncapped tail)
    // - `(1_970, 2_000)`: `tail_rows = 30` (short uncapped tail)
    // - `(32, 32)`: `tail_rows = 0` (empty tail)
    for (cap, d0_rows) in [
        (16usize, 2_000usize),
        (1_970usize, 2_000usize),
        (32usize, 32usize),
    ] {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let spec = shared(
            GroupSpec::new(
                &[(0, SqlType::LONG)],
                &[
                    AggregateCall {
                        function: Function::CountStar,
                        args: &[],
                        result: SqlType::LONG,
                        params: &[],
                        condition: None,
                        position: 0,
                    },
                    AggregateCall {
                        function: Function::Sum,
                        args: &[(1, SqlType::LONG)],
                        result: SqlType::LONG,
                        params: &[],
                        condition: None,
                        position: 1,
                    },
                ],
                &allocator,
            )
            .unwrap(),
            &allocator,
        )
        .unwrap();

        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &allocator).unwrap();
        grouping.set_admission_cap(cap).unwrap();
        let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();

        // Simulate `end_admission()` completing just after Driver 0 entered `push_admitting`.
        grouping.end_admission();
        assert_eq!(grouping.capped_state_for_test(), STATE_DISABLED);

        let k0: Vec<i64> = (0..d0_rows as i64).collect();
        let v0: Vec<i64> = (0..d0_rows as i64).map(|k| k * 3 + 1).collect();
        let cols0 = [
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: k0.as_ptr() as u64,
                data_size: (d0_rows * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: v0.as_ptr() as u64,
                data_size: (d0_rows * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
        ];
        let capped = grouping.capped_for_test().unwrap();
        let progress = unsafe {
            crate::kernel::group::capped::push_admitting(
                &mut d0,
                &grouping,
                capped,
                &GroupInput {
                    columns: &cols0,
                    rows: d0_rows,
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )
        }
        .unwrap();
        assert_eq!(progress, Progress::NeedsInput);
        // Must stay STATE_DISABLED (never overwritten with STATE_FROZEN) and roll back cleanly.
        assert_eq!(grouping.capped_state_for_test(), STATE_DISABLED);
        assert!(capped.frozen().is_none());

        // Peer driver pushes overlapping keys (0..cap) plus fresh keys (2000..2500) uncapped.
        let mut k1 = Vec::new();
        let mut v1 = Vec::new();
        for k in 0..cap as i64 {
            k1.push(k);
            v1.push(100);
        }
        for k in (d0_rows as i64)..(d0_rows as i64 + 500) {
            k1.push(k);
            v1.push(k * 3 + 1);
        }
        let cols1 = [
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: k1.as_ptr() as u64,
                data_size: (k1.len() * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: v1.as_ptr() as u64,
                data_size: (v1.len() * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
        ];
        assert_eq!(
            unsafe {
                d1.push(
                    &grouping,
                    &GroupInput {
                        columns: &cols1,
                        rows: k1.len(),
                        tokens: Tokens::From(d0_rows as u64),
                        lasting: &[],
                    },
                )
            }
            .unwrap(),
            Progress::NeedsInput
        );

        grouping.finish(&mut d0).unwrap();
        grouping.finish(&mut d1).unwrap();
        let parts = grouping.next_round().unwrap();
        if parts > 0 {
            for p in 0..parts {
                grouping.merge(&mut d0, p).unwrap();
            }
            assert_eq!(grouping.next_round().unwrap(), 0);
        }
        assert_eq!(grouping.count().unwrap(), d0_rows + 500);

        let mut reader = GroupReader::new(Arc::clone(&spec), None, &allocator).unwrap();
        let mut outputs = Outputs::new(&allocator);
        let mut results: HashMap<i64, (i64, i64)> = HashMap::new();
        for part in 0..grouping.parts().unwrap() {
            reader.begin(part);
            loop {
                let p = unsafe { reader.next(&grouping, outputs.batch()) }.unwrap();
                for r in outputs.take() {
                    let k = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
                    let c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
                    let s = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
                    assert!(results.insert(k, (c, s)).is_none(), "duplicate key {k}");
                }
                if p == Progress::NeedsInput {
                    break;
                }
            }
        }
        assert_eq!(results.len(), d0_rows + 500);
        for k in 0..(d0_rows as i64 + 500) {
            let expected = if k < cap as i64 {
                (2, k * 3 + 1 + 100)
            } else {
                (1, k * 3 + 1)
            };
            assert_eq!(
                results.get(&k),
                Some(&expected),
                "mismatch for key {k} (cap={cap}, d0_rows={d0_rows})"
            );
        }

        drop((reader, outputs, d0, d1, grouping, spec, allocator));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn capped_concurrent_freeze_vs_end_admission_race() {
    use std::sync::Barrier;

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    for cap in [32usize, 1_500usize] {
        let calls = [
            AggregateCall {
                function: Function::CountStar,
                args: &[],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            },
            AggregateCall {
                function: Function::Sum,
                args: &[(1, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 1,
            },
        ];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, &allocator).unwrap(),
            &allocator,
        )
        .unwrap();

        let n0 = cap + 512;
        let k0: Vec<i64> = (0..n0 as i64).collect();
        let v0: Vec<i64> = (0..n0 as i64).map(|k| k * 5 + 7).collect();
        let k1: Vec<i64> = (0..(cap as i64 + 64)).collect();
        let v1: Vec<i64> = (0..(cap as i64 + 64)).map(|k| k * 2 + 1).collect();

        for iter in 0..24usize {
            let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &allocator).unwrap();
            grouping.set_admission_cap(cap).unwrap();
            let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();
            let mut d1 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();

            let barrier = Barrier::new(2);
            let grouping_ref = &grouping;
            std::thread::scope(|s| {
                let b = &barrier;
                s.spawn(move || {
                    b.wait();
                    // Stagger slightly across iterations to hit both sides of the freeze CAS.
                    for _ in 0..(iter % 8) {
                        std::hint::spin_loop();
                    }
                    grouping_ref.end_admission();
                });

                let cols0 = [
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::LONG.code(),
                        data: k0.as_ptr() as u64,
                        data_size: (k0.len() * 8) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::LONG.code(),
                        data: v0.as_ptr() as u64,
                        data_size: (v0.len() * 8) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                ];
                barrier.wait();
                assert_eq!(
                    unsafe {
                        d0.push(
                            grouping_ref,
                            &GroupInput {
                                columns: &cols0,
                                rows: k0.len(),
                                tokens: Tokens::From(0),
                                lasting: &[],
                            },
                        )
                    }
                    .unwrap(),
                    Progress::NeedsInput
                );
            });

            let state = grouping.capped_state_for_test();
            assert!(
                state == STATE_FROZEN || state == STATE_DISABLED,
                "unexpected state {state}"
            );

            let cols1 = [
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::LONG.code(),
                    data: k1.as_ptr() as u64,
                    data_size: (k1.len() * 8) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::LONG.code(),
                    data: v1.as_ptr() as u64,
                    data_size: (v1.len() * 8) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
            ];
            assert_eq!(
                unsafe {
                    d1.push(
                        &grouping,
                        &GroupInput {
                            columns: &cols1,
                            rows: k1.len(),
                            tokens: Tokens::From(k0.len() as u64),
                            lasting: &[],
                        },
                    )
                }
                .unwrap(),
                Progress::NeedsInput
            );

            grouping.finish(&mut d0).unwrap();
            grouping.finish(&mut d1).unwrap();
            let parts = grouping.next_round().unwrap();
            if parts > 0 {
                for p in 0..parts {
                    grouping.merge(&mut d0, p).unwrap();
                }
                assert_eq!(grouping.next_round().unwrap(), 0);
            }

            let expected_groups = if state == STATE_FROZEN { cap } else { n0 };
            assert_eq!(grouping.count().unwrap(), expected_groups);

            let mut reader = GroupReader::new(Arc::clone(&spec), None, &allocator).unwrap();
            let mut outputs = Outputs::new(&allocator);
            let mut seen = 0usize;
            for part in 0..grouping.parts().unwrap() {
                reader.begin(part);
                loop {
                    let p = unsafe { reader.next(&grouping, outputs.batch()) }.unwrap();
                    for r in outputs.take() {
                        let k = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
                        let c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
                        let s = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
                        let in_d1 = k < k1.len() as i64;
                        let exp_c = if in_d1 { 2 } else { 1 };
                        let exp_s = (k * 5 + 7) + if in_d1 { k * 2 + 1 } else { 0 };
                        assert_eq!((c, s), (exp_c, exp_s), "key {k} state={state} iter={iter}");
                        seen += 1;
                    }
                    if p == Progress::NeedsInput {
                        break;
                    }
                }
            }
            assert_eq!(seen, expected_groups);
        }
    }

    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn capped_sequential_cross_driver_admitting_disables_cleanly() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    {
        let calls = [
            AggregateCall {
                function: Function::CountStar,
                args: &[],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            },
            AggregateCall {
                function: Function::Sum,
                args: &[(1, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 1,
            },
        ];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, &allocator).unwrap(),
            &allocator,
        )
        .unwrap();

        let cap = 32usize;
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &allocator).unwrap();
        grouping.set_admission_cap(cap).unwrap();
        let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();

        // Driver 0 admits 10 < cap keys and exits while STATE_ADMITTING remains active.
        let k0: Vec<i64> = (0..10).collect();
        let v0: Vec<i64> = (0..10).map(|k| k * 3 + 1).collect();
        let cols0 = [
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: k0.as_ptr() as u64,
                data_size: (k0.len() * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: v0.as_ptr() as u64,
                data_size: (v0.len() * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
        ];
        assert_eq!(
            unsafe {
                d0.push(
                    &grouping,
                    &GroupInput {
                        columns: &cols0,
                        rows: k0.len(),
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )
            }
            .unwrap(),
            Progress::NeedsInput
        );
        assert_eq!(grouping.capped_state_for_test(), STATE_ADMITTING);

        // Driver 1 now enters `push_admitting` sequentially with `cap + 20` keys.
        // Ownership tracking must disable capping instead of freezing Driver 1's map while
        // Driver 0 holds 10 unaligned local groups.
        let k1: Vec<i64> = (100..(100 + cap as i64 + 20)).collect();
        let v1: Vec<i64> = k1.iter().map(|&k| k * 2).collect();
        let cols1 = [
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: k1.as_ptr() as u64,
                data_size: (k1.len() * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: v1.as_ptr() as u64,
                data_size: (v1.len() * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
        ];
        assert_eq!(
            unsafe {
                d1.push(
                    &grouping,
                    &GroupInput {
                        columns: &cols1,
                        rows: k1.len(),
                        tokens: Tokens::From(10),
                        lasting: &[],
                    },
                )
            }
            .unwrap(),
            Progress::NeedsInput
        );
        assert_eq!(grouping.capped_state_for_test(), STATE_DISABLED);

        // Push a follow-up batch on Driver 0 too, then finish + merge and verify exact totals.
        assert_eq!(
            unsafe {
                d0.push(
                    &grouping,
                    &GroupInput {
                        columns: &cols0,
                        rows: k0.len(),
                        tokens: Tokens::From(10 + k1.len() as u64),
                        lasting: &[],
                    },
                )
            }
            .unwrap(),
            Progress::NeedsInput
        );
        grouping.finish(&mut d0).unwrap();
        grouping.finish(&mut d1).unwrap();
        let parts = grouping.next_round().unwrap();
        for p in 0..parts {
            grouping.merge(&mut d0, p).unwrap();
        }
        assert_eq!(grouping.next_round().unwrap(), 0);
        assert_eq!(grouping.count().unwrap(), k0.len() + k1.len());

        let mut reader = GroupReader::new(Arc::clone(&spec), None, &allocator).unwrap();
        let mut outputs = Outputs::new(&allocator);
        let mut seen = 0usize;
        for part in 0..grouping.parts().unwrap() {
            reader.begin(part);
            loop {
                let p = unsafe { reader.next(&grouping, outputs.batch()) }.unwrap();
                for r in outputs.take() {
                    let k = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
                    let c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
                    let s = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
                    if k < 10 {
                        assert_eq!((c, s), (2, (k * 3 + 1) * 2));
                    } else {
                        assert_eq!((c, s), (1, k * 2));
                    }
                    seen += 1;
                }
                if p == Progress::NeedsInput {
                    break;
                }
            }
        }
        assert_eq!(seen, k0.len() + k1.len());
    }

    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn capped_concurrent_peer_drivers_push_admitting_race() {
    use std::sync::Barrier;

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    {
        let calls = [
            AggregateCall {
                function: Function::CountStar,
                args: &[],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            },
            AggregateCall {
                function: Function::Sum,
                args: &[(1, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 1,
            },
        ];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, &allocator).unwrap(),
            &allocator,
        )
        .unwrap();

        let cap = 32usize;
        let k0: Vec<i64> = (0..(cap as i64 + 512)).collect();
        let v0: Vec<i64> = k0.iter().map(|&k| k * 5 + 3).collect();
        let k1: Vec<i64> = (0..(cap as i64 + 256)).collect();
        let v1: Vec<i64> = k1.iter().map(|&k| k * 7 + 1).collect();

        for iter in 0..32usize {
            let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &allocator).unwrap();
            grouping.set_admission_cap(cap).unwrap();
            let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();

            let barrier = Barrier::new(2);
            let grouping_ref = &grouping;
            let spec_ref = &spec;
            let alloc_ref = &allocator;
            std::thread::scope(|s| {
                let b = &barrier;
                let k1_ref = &k1;
                let v1_ref = &v1;
                s.spawn(move || {
                    let mut d1 = GroupDriver::new(Arc::clone(spec_ref), alloc_ref).unwrap();
                    let cols1 = [
                        ColumnDesc {
                            layout: layout::FIXED,
                            ty: SqlType::LONG.code(),
                            data: k1_ref.as_ptr() as u64,
                            data_size: (k1_ref.len() * 8) as u64,
                            identity_step: 1,
                            ..ColumnDesc::default()
                        },
                        ColumnDesc {
                            layout: layout::FIXED,
                            ty: SqlType::LONG.code(),
                            data: v1_ref.as_ptr() as u64,
                            data_size: (v1_ref.len() * 8) as u64,
                            identity_step: 1,
                            ..ColumnDesc::default()
                        },
                    ];
                    b.wait();
                    for _ in 0..(iter % 16) {
                        std::hint::spin_loop();
                    }
                    // Push twice so any post-freeze batch also runs through `ensure_capped_states`.
                    assert_eq!(
                        unsafe {
                            d1.push(
                                grouping_ref,
                                &GroupInput {
                                    columns: &cols1,
                                    rows: k1_ref.len(),
                                    tokens: Tokens::From(10_000),
                                    lasting: &[],
                                },
                            )
                        }
                        .unwrap(),
                        Progress::NeedsInput
                    );
                    assert_eq!(
                        unsafe {
                            d1.push(
                                grouping_ref,
                                &GroupInput {
                                    columns: &cols1,
                                    rows: k1_ref.len(),
                                    tokens: Tokens::From(20_000),
                                    lasting: &[],
                                },
                            )
                        }
                        .unwrap(),
                        Progress::NeedsInput
                    );
                    grouping_ref.finish(&mut d1).unwrap();
                });

                let cols0 = [
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::LONG.code(),
                        data: k0.as_ptr() as u64,
                        data_size: (k0.len() * 8) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::LONG.code(),
                        data: v0.as_ptr() as u64,
                        data_size: (v0.len() * 8) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                ];
                barrier.wait();
                assert_eq!(
                    unsafe {
                        d0.push(
                            grouping_ref,
                            &GroupInput {
                                columns: &cols0,
                                rows: k0.len(),
                                tokens: Tokens::From(0),
                                lasting: &[],
                            },
                        )
                    }
                    .unwrap(),
                    Progress::NeedsInput
                );
                grouping_ref.finish(&mut d0).unwrap();
            });

            let parts = grouping.next_round().unwrap();
            for p in 0..parts {
                grouping.merge(&mut d0, p).unwrap();
            }
            assert_eq!(grouping.next_round().unwrap(), 0);

            let expected_groups = if grouping.capped_state_for_test() == STATE_FROZEN {
                cap
            } else {
                k0.len()
            };
            assert_eq!(grouping.count().unwrap(), expected_groups);

            let mut reader = GroupReader::new(Arc::clone(&spec), None, &allocator).unwrap();
            let mut outputs = Outputs::new(&allocator);
            let mut seen = 0usize;
            for part in 0..grouping.parts().unwrap() {
                reader.begin(part);
                loop {
                    let p = unsafe { reader.next(&grouping, outputs.batch()) }.unwrap();
                    for r in outputs.take() {
                        let k = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
                        let c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
                        let s = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
                        let in_d1 = (k as usize) < k1.len();
                        let exp_c = 1 + if in_d1 { 2 } else { 0 };
                        let exp_s = (k * 5 + 3) + if in_d1 { (k * 7 + 1) * 2 } else { 0 };
                        assert_eq!((c, s), (exp_c, exp_s), "key={k} iter={iter}");
                        seen += 1;
                    }
                    if p == Progress::NeedsInput {
                        break;
                    }
                }
            }
            assert_eq!(seen, expected_groups);
        }
    }

    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn capped_clustered_runs_stay_frozen_and_known_bound_disables_cap() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    tas.set_tracker_limit(8 << 20);
    let allocator = tas.allocator();
    let calls = [AggregateCall {
        function: Function::CountStar,
        args: &[],
        result: SqlType::LONG,
        params: &[],
        condition: None,
        position: 0,
    }];

    // 1. P1-123 regression: clustered/run-ordered high-cardinality stream (`(i / 5)` with 10,000
    //    groups across 50,000 rows) MUST stay `STATE_FROZEN` at `cap = 10` and `cap = 100`
    //    instead of abandoning the cap and grouping the entire table under an 8 MiB limit.
    for cap in [10usize, 100] {
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::INT)], &calls, &allocator).unwrap(),
            &allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &allocator).unwrap();
        grouping.set_admission_cap(cap).unwrap();
        let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let n = 50_000usize;
        let keys: Vec<i32> = (0..n as i32).map(|i| i / 5).collect();
        for chunk in keys.chunks(2_048) {
            let cols = [ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::INT.code(),
                data: chunk.as_ptr() as u64,
                data_size: (chunk.len() * 4) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            }];
            unsafe {
                d0.push(
                    &grouping,
                    &GroupInput {
                        columns: &cols,
                        rows: chunk.len(),
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )
            }
            .unwrap();
        }
        assert_eq!(
            grouping.capped_state_for_test(),
            STATE_FROZEN,
            "clustered run stream with cap={cap} must freeze instead of dropping admission cap"
        );
        grouping.finish(&mut d0).unwrap();
        let parts = grouping.next_round().unwrap();
        for p in 0..parts {
            grouping.merge(&mut d0, p).unwrap();
        }
        assert_eq!(grouping.next_round().unwrap(), 0);
        assert_eq!(grouping.count().unwrap(), cap);

        let mut reader = GroupReader::new(Arc::clone(&spec), None, &allocator).unwrap();
        let mut batch = RowBatch::new(&allocator);
        let mut seen = HashMap::new();
        for part in 0..grouping.parts().unwrap() {
            reader.begin(part);
            loop {
                let p = unsafe { reader.next(&grouping, &mut batch) }.unwrap();
                for row in read(batch.columns(), batch.rows()) {
                    let k = i32::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
                    let c = i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
                    seen.insert(k, c);
                }
                if p == Progress::NeedsInput {
                    break;
                }
            }
        }
        assert_eq!(seen.len(), cap);
        for k in 0..cap as i32 {
            assert_eq!(seen.get(&k), Some(&5), "exact count for clustered key {k}");
        }
    }

    // 2. Proven static `key_cardinality_bound <= cap * 2` cleanly disables the cap and returns
    //    all 100 groups with exact counts.
    {
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::INT), (1, SqlType::INT)], &calls, &allocator).unwrap(),
            &allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &allocator).unwrap();
        grouping.set_key_cardinality_bound(100);
        grouping.set_admission_cap(95).unwrap();
        let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let n = 4_000usize;
        let k0: Vec<i32> = (0..n as i32).map(|i| i % 20).collect();
        let k1: Vec<i32> = (0..n as i32).map(|i| (i / 20) % 5).collect();
        let mut oracle: HashMap<(i32, i32), i64> = HashMap::new();
        for (&a, &b) in k0.iter().zip(&k1) {
            *oracle.entry((a, b)).or_insert(0) += 1;
        }
        let cols = [
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::INT.code(),
                data: k0.as_ptr() as u64,
                data_size: (n * 4) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::INT.code(),
                data: k1.as_ptr() as u64,
                data_size: (n * 4) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
        ];
        unsafe {
            d0.push(
                &grouping,
                &GroupInput {
                    columns: &cols,
                    rows: n,
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )
        }
        .unwrap();
        assert_eq!(
            grouping.capped_state_for_test(),
            STATE_DISABLED,
            "known_bound <= cap * 2 must disable admission cap"
        );
        grouping.finish(&mut d0).unwrap();
        let parts = grouping.next_round().unwrap();
        for p in 0..parts {
            grouping.merge(&mut d0, p).unwrap();
        }
        assert_eq!(grouping.next_round().unwrap(), 0);
        assert_eq!(grouping.count().unwrap(), oracle.len());
    }

    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn capped_float_and_double_keys_merge_neg_zero_and_non_canonical_nan() {
    // P0-33 regression: with capped admission frozen on a dense column, `-0.0` MUST merge into
    // `+0.0` and negated / non-canonical payload `NaN`s MUST merge into the single `NaN` group
    // (raw-bit prefiltering must be skipped for FLOAT and DOUBLE key columns).
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let calls = [
        AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        },
        AggregateCall {
            function: Function::Sum,
            args: &[(1, SqlType::LONG)],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        },
    ];

    // 1. DOUBLE key column (`+0.0`, `-0.0`, canonical `NaN`, `-NaN`, custom payload `NaN`).
    {
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::DOUBLE)], &calls, &allocator).unwrap(),
            &allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &allocator).unwrap();
        grouping.set_admission_cap(10).unwrap();
        let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();

        // First 10 distinct keys admitted by driver 0 include `+0.0` and canonical `f64::NAN`.
        let mut keys0 = vec![0.0f64, f64::NAN, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0];
        // Follow with rows after cap freezes: `-0.0`, `-NaN`, custom NaN payload, `+0.0`, plus
        // un-admitted keys `99.0..120.0` that must be dropped.
        let neg_nan = f64::from_bits(f64::NAN.to_bits() | (1u64 << 63));
        let payload_nan = f64::from_bits(0x7FF8_0000_0000_1234);
        for _ in 0..500 {
            keys0.push(-0.0f64);
            keys0.push(neg_nan);
            keys0.push(payload_nan);
            keys0.push(99.0f64);
        }
        let vals0 = vec![1i64; keys0.len()];
        let cols0 = [
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::DOUBLE.code(),
                data: keys0.as_ptr() as u64,
                data_size: (keys0.len() * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: vals0.as_ptr() as u64,
                data_size: (vals0.len() * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
        ];
        unsafe {
            d0.push(
                &grouping,
                &GroupInput {
                    columns: &cols0,
                    rows: keys0.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )
        }
        .unwrap();
        assert_eq!(grouping.capped_state_for_test(), STATE_FROZEN);

        // Driver 1 probes frozen map with dense `-0.0`, `-NaN`, `payload_nan`, `+0.0`, and misses.
        let mut keys1 = Vec::new();
        for _ in 0..300 {
            keys1.push(-0.0f64);
            keys1.push(0.0f64);
            keys1.push(neg_nan);
            keys1.push(payload_nan);
            keys1.push(123.5f64);
        }
        let vals1 = vec![2i64; keys1.len()];
        let cols1 = [
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::DOUBLE.code(),
                data: keys1.as_ptr() as u64,
                data_size: (keys1.len() * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: vals1.as_ptr() as u64,
                data_size: (vals1.len() * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
        ];
        unsafe {
            d1.push(
                &grouping,
                &GroupInput {
                    columns: &cols1,
                    rows: keys1.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )
        }
        .unwrap();

        grouping.finish(&mut d0).unwrap();
        grouping.finish(&mut d1).unwrap();
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            for t in 0..tasks {
                grouping.merge(&mut d0, t).unwrap();
            }
        }
        assert_eq!(grouping.count().unwrap(), 10);

        let mut reader = GroupReader::new(Arc::clone(&spec), None, &allocator).unwrap();
        let mut batch = RowBatch::new(&allocator);
        let mut zero_res = None;
        let mut nan_res = None;
        for part in 0..grouping.parts().unwrap() {
            reader.begin(part);
            loop {
                let p = unsafe { reader.next(&grouping, &mut batch) }.unwrap();
                for row in read(batch.columns(), batch.rows()) {
                    let c = i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
                    let s = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
                    match &row[0] {
                        None => nan_res = Some((c, s)),
                        Some(bytes) => {
                            let v = f64::from_le_bytes(bytes[..].try_into().unwrap());
                            if v.is_nan() {
                                assert!(nan_res.is_none(), "expected single canonical NaN group");
                                nan_res = Some((c, s));
                            } else if v == 0.0 {
                                assert!(zero_res.is_none(), "expected single canonical 0.0 group");
                                zero_res = Some((c, s));
                            }
                        }
                    }
                }
                if p == Progress::NeedsInput {
                    break;
                }
            }
        }
        // `+0.0` (1 * 1) + d0 `-0.0` (500 * 1) + d1 `-0.0/+0.0` (600 * 2) => count=1101, sum=1701.
        assert_eq!(zero_res, Some((1 + 500 + 600, 1 + 500 + 1200)));
        // `NaN` (1 * 1) + d0 `-NaN/payload` (1000 * 1) + d1 `-NaN/payload` (600 * 2) => count=1601, sum=2201.
        assert_eq!(nan_res, Some((1 + 1000 + 600, 1 + 1000 + 1200)));
    }

    // 2. FLOAT key column (`+0.0f32`, `-0.0f32`, canonical `f32::NAN`, `-NaN`, custom payload `NaN`).
    {
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::FLOAT)], &calls, &allocator).unwrap(),
            &allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &allocator).unwrap();
        grouping.set_admission_cap(10).unwrap();
        let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();

        let mut keys = vec![0.0f32, f32::NAN, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0];
        let neg_nan = f32::from_bits(f32::NAN.to_bits() | (1u32 << 31));
        let payload_nan = f32::from_bits(0x7FC0_0321);
        for _ in 0..400 {
            keys.push(-0.0f32);
            keys.push(neg_nan);
            keys.push(payload_nan);
            keys.push(42.0f32);
        }
        let vals = vec![3i64; keys.len()];
        let cols = [
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::FLOAT.code(),
                data: keys.as_ptr() as u64,
                data_size: (keys.len() * 4) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: vals.as_ptr() as u64,
                data_size: (vals.len() * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
        ];
        unsafe {
            d0.push(
                &grouping,
                &GroupInput {
                    columns: &cols,
                    rows: keys.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )
        }
        .unwrap();
        assert_eq!(grouping.capped_state_for_test(), STATE_FROZEN);

        grouping.finish(&mut d0).unwrap();
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            for t in 0..tasks {
                grouping.merge(&mut d0, t).unwrap();
            }
        }
        assert_eq!(grouping.count().unwrap(), 10);

        let mut reader = GroupReader::new(Arc::clone(&spec), None, &allocator).unwrap();
        let mut batch = RowBatch::new(&allocator);
        let mut zero_res = None;
        let mut nan_res = None;
        for part in 0..grouping.parts().unwrap() {
            reader.begin(part);
            loop {
                let p = unsafe { reader.next(&grouping, &mut batch) }.unwrap();
                for row in read(batch.columns(), batch.rows()) {
                    let c = i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
                    let s = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
                    match &row[0] {
                        None => nan_res = Some((c, s)),
                        Some(bytes) => {
                            let v = f32::from_le_bytes(bytes[..].try_into().unwrap());
                            if v.is_nan() {
                                assert!(nan_res.is_none(), "expected single canonical NaN group");
                                nan_res = Some((c, s));
                            } else if v == 0.0 {
                                assert!(zero_res.is_none(), "expected single canonical 0.0 group");
                                zero_res = Some((c, s));
                            }
                        }
                    }
                }
                if p == Progress::NeedsInput {
                    break;
                }
            }
        }
        assert_eq!(zero_res, Some((401, 401 * 3)));
        assert_eq!(nan_res, Some((801, 801 * 3)));
    }

    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn capped_rejects_growing_aggregates() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let sep = [',' as i64, 1_048_576, 0];
    let mode_params = [0.5f64.to_bits() as i64, 0];
    let growing_calls: [AggregateCall; 5] = [
        AggregateCall {
            function: Function::CountDistinct,
            args: &[(1, SqlType::LONG)],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        },
        AggregateCall {
            function: Function::First,
            args: &[(1, SqlType::VARCHAR)],
            result: SqlType::VARCHAR,
            params: &[],
            condition: None,
            position: 0,
        },
        AggregateCall {
            function: Function::ArgMax,
            args: &[(1, SqlType::VARCHAR), (2, SqlType::LONG)],
            result: SqlType::VARCHAR,
            params: &[],
            condition: None,
            position: 0,
        },
        AggregateCall {
            function: Function::Mode,
            args: &[(1, SqlType::LONG)],
            result: SqlType::LONG,
            params: &mode_params,
            condition: None,
            position: 0,
        },
        AggregateCall {
            function: Function::StringAgg,
            args: &[(1, SqlType::VARCHAR)],
            result: SqlType::VARCHAR,
            params: &sep,
            condition: None,
            position: 0,
        },
    ];
    for call in growing_calls {
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::LONG)], &[call], &allocator).unwrap(),
            &allocator,
        )
        .unwrap();
        assert!(
            spec.has_growing_aggs,
            "expected growing agg for {:?}",
            call.function
        );
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &allocator).unwrap();
        grouping.set_admission_cap(16).unwrap();
        assert_eq!(
            grouping.capped_state_for_test(),
            STATE_DISABLED,
            "growing agg {:?} must disable admission cap",
            call.function
        );
        assert!(grouping.is_admission_decided());
    }
    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn capped_merge_swaps_populated_source_when_empty_peer_finishes_first() {
    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let calls = [
        AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        },
        AggregateCall {
            function: Function::Sum,
            args: &[(1, SqlType::LONG)],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 1,
        },
    ];
    let spec = shared(
        GroupSpec::new(&[(0, SqlType::LONG)], &calls, &allocator).unwrap(),
        &allocator,
    )
    .unwrap();
    let cap = 8usize;
    let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &allocator).unwrap();
    grouping.set_admission_cap(cap).unwrap();
    let mut d0 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();
    let mut d1 = GroupDriver::new(Arc::clone(&spec), &allocator).unwrap();

    // Driver 0 admits 8 keys `0..8` and freezes.
    let k0: Vec<i64> = (0..20).collect();
    let v0: Vec<i64> = (0..20).map(|k| k * 10 + 1).collect();
    let cols0 = [
        ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: k0.as_ptr() as u64,
            data_size: (k0.len() * 8) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        },
        ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: v0.as_ptr() as u64,
            data_size: (v0.len() * 8) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        },
    ];
    assert_eq!(
        unsafe {
            d0.push(
                &grouping,
                &GroupInput {
                    columns: &cols0,
                    rows: k0.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )
        }
        .unwrap(),
        Progress::NeedsInput
    );
    assert_eq!(grouping.capped_state_for_test(), STATE_FROZEN);

    // Peer Driver 1 sees ONLY non-matching keys (never allocates capped state slots) and finishes
    // BEFORE Driver 0 so `sources[0]` starts out as the empty peer source!
    let k1: Vec<i64> = (1_000..1_064).collect();
    let v1: Vec<i64> = vec![99i64; k1.len()];
    let cols1 = [
        ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: k1.as_ptr() as u64,
            data_size: (k1.len() * 8) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        },
        ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: v1.as_ptr() as u64,
            data_size: (v1.len() * 8) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        },
    ];
    assert_eq!(
        unsafe {
            d1.push(
                &grouping,
                &GroupInput {
                    columns: &cols1,
                    rows: k1.len(),
                    tokens: Tokens::From(100),
                    lasting: &[],
                },
            )
        }
        .unwrap(),
        Progress::NeedsInput
    );

    grouping.finish(&mut d1).unwrap();
    grouping.finish(&mut d0).unwrap();
    assert_eq!(grouping.next_round().unwrap(), 0);
    assert_eq!(grouping.count().unwrap(), cap);

    let mut reader = GroupReader::new(Arc::clone(&spec), None, &allocator).unwrap();
    let mut outputs = Outputs::new(&allocator);
    let mut got = Vec::new();
    for part in 0..grouping.parts().unwrap() {
        reader.begin(part);
        loop {
            let p = unsafe { reader.next(&grouping, outputs.batch()) }.unwrap();
            for r in outputs.take() {
                let k = i64::from_le_bytes(r[0].as_ref().unwrap()[..].try_into().unwrap());
                let c = i64::from_le_bytes(r[1].as_ref().unwrap()[..].try_into().unwrap());
                let s = i64::from_le_bytes(r[2].as_ref().unwrap()[..].try_into().unwrap());
                got.push((k, c, s));
            }
            if p == Progress::NeedsInput {
                break;
            }
        }
    }
    got.sort_unstable();
    let expected: Vec<(i64, i64, i64)> = (0..cap as i64).map(|k| (k, 1, k * 10 + 1)).collect();
    assert_eq!(got, expected);

    drop((reader, outputs, d0, d1, grouping, spec, allocator));
    assert_eq!(tas.rss_mem_used(), 0);
}
