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

//! Exhaustive tests for Wave 5D argument-row partitioning on `Pass::Skip`:
//! static compile-time eligibility, exact oracle parity across aggregate families, types,
//! edge values, mixed state+arg+run-heavy partitions, multi-level radix re-split,
//! S4 bounded step resume mid-arg-row merge and mid-compaction, tight MemoryTracker OOM,
//! input & decimal-overflow CellError propagation (including FusedTopN and FusedOuterAgg),
//! and Step::GroupPush pipeline integration.

use crate::allocator::{QdbAllocator, TestAllocatorState};
use crate::kernel::agg::create::Function;
use crate::kernel::agg::types::Decimal256;
use crate::kernel::expr::errors::{CellError, ErrorKind};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::symbols::{SymbolsDesc, FLAG_UNIQUE};
use crate::kernel::expr::types::SqlType;
use crate::kernel::fixtures::{long, read, Relation, Row};
use crate::kernel::group::hash::Limits;
use crate::kernel::group::{
    AggregateCall, GroupDriver, GroupInput, GroupReader, GroupSpec, Grouping, RoundStep,
};
use crate::kernel::held::TypedColumn;
use crate::kernel::lists::Excess;
use crate::kernel::order_by;
use crate::kernel::partition::Partitioning;
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::sort::driver::Limit;
use crate::kernel::sort::keys::{flags as key_flags, KeyDesc};
use crate::kernel::tokens::Tokens;
use crate::kernel::BATCH_ROWS;
use rand::rngs::StdRng;
use rand::SeedableRng;
use std::collections::HashMap;
use std::sync::Arc;

fn shared_spec(spec: GroupSpec, alloc: &QdbAllocator) -> Arc<GroupSpec, QdbAllocator> {
    Arc::try_new_in(spec, alloc.clone()).unwrap()
}

fn call<'a>(
    function: Function,
    args: &'a [(u32, SqlType)],
    result: SqlType,
    condition: Option<u32>,
    position: i32,
) -> AggregateCall<'a> {
    AggregateCall {
        function,
        args,
        result,
        params: &[],
        condition,
        position,
    }
}

/// Aggressive limits that force every driver to spill its local table into `Pass::Skip`
/// after only a few dozen groups so arg-row write, merge, and compaction run deterministically.
fn aggressive_skip_limits(compacted_rows: usize) -> Limits {
    Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 64,
        watched_rows: 128,
        skipped_rows: 1 << 20,
        compacted_rows,
    }
}

fn fixed_col<T>(slice: &[T], ty: SqlType) -> ColumnDesc {
    ColumnDesc {
        layout: layout::FIXED,
        ty: ty.code(),
        data: slice.as_ptr() as u64,
        data_size: std::mem::size_of_val(slice) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    }
}

fn constant_col<T>(val: &T, ty: SqlType) -> ColumnDesc {
    ColumnDesc {
        layout: layout::FIXED,
        ty: ty.code(),
        data: (val as *const T) as u64,
        data_size: size_of::<T>() as u64,
        identity_start: 0,
        identity_step: 0,
        ..ColumnDesc::default()
    }
}

fn compact_col(slice: &[i64], ty: SqlType) -> ColumnDesc {
    ColumnDesc {
        layout: layout::COMPACT,
        ty: ty.code(),
        data: slice.as_ptr() as u64,
        data_size: std::mem::size_of_val(slice) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    }
}

fn decode_utf16_msg(err: CellError) -> String {
    let units =
        unsafe { std::slice::from_raw_parts(err.data as *const u16, err.data_size as usize / 2) };
    String::from_utf16_lossy(units)
}

fn finish_and_read_all(
    grouping: &Grouping,
    spec: &Arc<GroupSpec, QdbAllocator>,
    drivers: &mut [GroupDriver],
    alloc: &QdbAllocator,
) -> Vec<Row> {
    for d in drivers.iter_mut() {
        grouping.finish(d).unwrap();
    }
    loop {
        let tasks = grouping.next_round().unwrap();
        if tasks == 0 {
            break;
        }
        let n = drivers.len();
        for task in 0..tasks {
            grouping.merge(&mut drivers[task % n], task).unwrap();
        }
    }
    let mut reader = GroupReader::new(Arc::clone(spec), None, alloc).unwrap();
    let mut out = RowBatch::new(alloc);
    let mut rows = Vec::new();
    for part in 0..grouping.parts().unwrap() {
        reader.begin(part);
        loop {
            let p = unsafe { reader.next(grouping, &mut out) }.unwrap();
            if out.rows() > 0 {
                rows.extend(read(out.columns(), out.rows()));
            }
            if p == Progress::NeedsInput {
                break;
            }
        }
    }
    rows
}

fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// Verifies static compile-time eligibility (`ArgRowSpec`) across eligible fixed-width
/// commutative aggregates and all ineligible forms (ordered, heap, ksum/nsum, variable-width
/// args, size >= state row, unkeyed, DISTINCT).
#[test]
fn arg_row_static_eligibility_and_layout_sizing() {
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();
    {
        let long_key = [(0u32, SqlType::LONG)];
        let a1_l = [(1u32, SqlType::LONG)];
        let a1_d = [(1u32, SqlType::DOUBLE)];
        let a2_d = [(2u32, SqlType::DOUBLE)];
        let a12_d = [(1u32, SqlType::DOUBLE), (2u32, SqlType::DOUBLE)];
        let a1_i = [(1u32, SqlType::INT)];
        let a1_b = [(1u32, SqlType::BOOLEAN)];
        let a1_vc = [(1u32, SqlType::VARCHAR)];
        let a1_str = [(1u32, SqlType::STRING)];
        let a1_sym = [(1u32, SqlType::SYMBOL)];
        let dec128 = SqlType::decimal(30, 4);
        let dec256 = SqlType::decimal(50, 4);
        let a1_d128 = [(1u32, dec128)];
        let a1_d256 = [(1u32, dec256)];

        // --- ELIGIBLE ---
        // count(*): key 8B, state 8B -> row 16B; arg_row 8B < 16B
        let s = GroupSpec::new(
            &long_key,
            &[call(Function::CountStar, &[], SqlType::LONG, None, 0)],
            alloc,
        )
        .unwrap();
        assert_eq!(s.arg_row_size(), Some(8));
        assert!(s.arg_row_size().unwrap() < s.row_size());

        // sum(LONG): state 16B (SumCounted), row 24B -> arg_row 16B
        let s = GroupSpec::new(
            &long_key,
            &[call(Function::Sum, &a1_l, SqlType::LONG, None, 0)],
            alloc,
        )
        .unwrap();
        assert_eq!(s.arg_row_size(), Some(16));

        // sum(LONG), count(*): state 24B, row 32B -> arg_row 16B
        let s = GroupSpec::new(
            &long_key,
            &[
                call(Function::Sum, &a1_l, SqlType::LONG, None, 0),
                call(Function::CountStar, &[], SqlType::LONG, None, 0),
            ],
            alloc,
        )
        .unwrap();
        assert_eq!(s.arg_row_size(), Some(16));

        // 4 aggs sharing 1 DOUBLE col (sum, min, max, avg): arg_row 16B < 40B
        let s = GroupSpec::new(
            &long_key,
            &[
                call(Function::Sum, &a1_d, SqlType::DOUBLE, None, 0),
                call(Function::Min, &a1_d, SqlType::DOUBLE, None, 0),
                call(Function::Max, &a1_d, SqlType::DOUBLE, None, 0),
                call(Function::Avg, &a1_d, SqlType::DOUBLE, None, 0),
            ],
            alloc,
        )
        .unwrap();
        assert_eq!(s.arg_row_size(), Some(16));
        assert!(s.row_size() >= 40);

        // 8 aggs sharing 1 DOUBLE col: arg_row 16B << row_size (~120B)
        let s = GroupSpec::new(
            &long_key,
            &[
                call(Function::Sum, &a1_d, SqlType::DOUBLE, None, 0),
                call(Function::Min, &a1_d, SqlType::DOUBLE, None, 0),
                call(Function::Max, &a1_d, SqlType::DOUBLE, None, 0),
                call(Function::Avg, &a1_d, SqlType::DOUBLE, None, 0),
                call(Function::Count, &a1_d, SqlType::LONG, None, 0),
                call(Function::StddevSamp, &a1_d, SqlType::DOUBLE, None, 0),
                call(Function::VarPop, &a1_d, SqlType::DOUBLE, None, 0),
                call(Function::SkewnessPop, &a1_d, SqlType::DOUBLE, None, 0),
            ],
            alloc,
        )
        .unwrap();
        assert_eq!(s.arg_row_size(), Some(16));
        assert!(s.row_size() >= 104);

        // corr(x, y): 2 DOUBLE args -> arg_row 24B < state 48B + 8B = 56B
        let s = GroupSpec::new(
            &long_key,
            &[call(Function::Corr, &a12_d, SqlType::DOUBLE, None, 0)],
            alloc,
        )
        .unwrap();
        assert_eq!(s.arg_row_size(), Some(24));

        // FILTER (WHERE c) deduplicates condition byte: 8B key + 8B arg + 1B cond -> 24B < 40B
        let s = GroupSpec::new(
            &long_key,
            &[
                call(Function::Sum, &a1_d, SqlType::DOUBLE, Some(2), 0),
                call(Function::Avg, &a1_d, SqlType::DOUBLE, Some(2), 0),
                call(Function::Min, &a1_d, SqlType::DOUBLE, Some(2), 0),
                call(Function::Max, &a1_d, SqlType::DOUBLE, Some(2), 0),
            ],
            alloc,
        )
        .unwrap();
        assert_eq!(s.arg_row_size(), Some(24));

        // bit_and + bit_or + bit_xor sharing 1 INT col: arg_row 8+4->16 < 8+24=32
        let s = GroupSpec::new(
            &long_key,
            &[
                call(Function::BitAnd, &a1_i, SqlType::INT, None, 0),
                call(Function::BitOr, &a1_i, SqlType::INT, None, 0),
                call(Function::BitXor, &a1_i, SqlType::INT, None, 0),
            ],
            alloc,
        )
        .unwrap();
        assert_eq!(s.arg_row_size(), Some(16));

        // bool_and + bool_or + count(*) sharing 1 BOOLEAN col: arg_row 8+1->16 < 8+16=24
        let s = GroupSpec::new(
            &long_key,
            &[
                call(Function::BoolAnd, &a1_b, SqlType::BOOLEAN, None, 0),
                call(Function::BoolOr, &a1_b, SqlType::BOOLEAN, None, 0),
                call(Function::CountStar, &[], SqlType::LONG, None, 0),
            ],
            alloc,
        )
        .unwrap();
        assert_eq!(s.arg_row_size(), Some(16));

        // SYMBOL fixed-width arg with count(sym) + count(*): arg_row 16 < 24
        let s = GroupSpec::new(
            &long_key,
            &[
                call(Function::Count, &a1_sym, SqlType::LONG, None, 0),
                call(Function::CountStar, &[], SqlType::LONG, None, 0),
            ],
            alloc,
        )
        .unwrap();
        assert_eq!(s.arg_row_size(), Some(16));

        // DECIMAL128 sum + avg: arg_row 8+16=24 < 8+40=48
        let s = GroupSpec::new(
            &long_key,
            &[
                call(Function::Sum, &a1_d128, dec128, None, 0),
                call(Function::Avg, &a1_d128, dec128, None, 0),
            ],
            alloc,
        )
        .unwrap();
        assert_eq!(s.arg_row_size(), Some(24));

        // DECIMAL256 sum: arg_row 8+32=40 < 8+48=56
        let s = GroupSpec::new(
            &long_key,
            &[call(Function::Sum, &a1_d256, dec256, None, 0)],
            alloc,
        )
        .unwrap();
        assert_eq!(s.arg_row_size(), Some(40));

        // --- INELIGIBLE (must return None) ---
        // Unkeyed GROUP BY
        let s = GroupSpec::new(
            &[],
            &[call(Function::Sum, &a1_l, SqlType::LONG, None, 0)],
            alloc,
        )
        .unwrap();
        assert_eq!(s.arg_row_size(), None);

        // DISTINCT (no calls)
        let s = GroupSpec::new(&long_key, &[], alloc).unwrap();
        assert_eq!(s.arg_row_size(), None);

        // arg_row_size >= state_row_size (min(LONG): 16 == 16; sum(DOUBLE): 16 == 16)
        let s = GroupSpec::new(
            &long_key,
            &[call(Function::Min, &a1_l, SqlType::LONG, None, 0)],
            alloc,
        )
        .unwrap();
        assert_eq!(s.arg_row_size(), None);
        let s = GroupSpec::new(
            &long_key,
            &[call(Function::Sum, &a1_d, SqlType::DOUBLE, None, 0)],
            alloc,
        )
        .unwrap();
        assert_eq!(s.arg_row_size(), None);

        // Order-dependent: first / last / first_not_null / last_not_null / arg_max / is_ordered
        for func in [
            Function::First,
            Function::Last,
            Function::FirstNotNull,
            Function::LastNotNull,
        ] {
            let s = GroupSpec::new(
                &long_key,
                &[
                    call(func, &a1_d, SqlType::DOUBLE, None, 0),
                    call(Function::StddevSamp, &a1_d, SqlType::DOUBLE, None, 0),
                ],
                alloc,
            )
            .unwrap();
            assert_eq!(s.arg_row_size(), None, "{func:?} must be ineligible");
        }
        let s = GroupSpec::new(
            &long_key,
            &[
                call(Function::ArgMax, &a12_d, SqlType::DOUBLE, None, 0),
                call(Function::StddevSamp, &a1_d, SqlType::DOUBLE, None, 0),
            ],
            alloc,
        )
        .unwrap();
        assert_eq!(s.arg_row_size(), None);
        let s = GroupSpec::new(
            &long_key,
            &[
                call(Function::IsOrdered, &a1_l, SqlType::BOOLEAN, None, 0),
                call(Function::Sum, &a1_l, SqlType::LONG, None, 0),
            ],
            alloc,
        )
        .unwrap();
        assert_eq!(s.arg_row_size(), None);

        // Compensated sums: ksum / nsum
        for func in [Function::Ksum, Function::Nsum] {
            let s = GroupSpec::new(
                &long_key,
                &[
                    call(func, &a1_d, SqlType::DOUBLE, None, 0),
                    call(Function::StddevSamp, &a1_d, SqlType::DOUBLE, None, 0),
                ],
                alloc,
            )
            .unwrap();
            assert_eq!(s.arg_row_size(), None, "{func:?} must be ineligible");
        }

        // Heap / distinct / sketch: count_distinct, approx_count_distinct, mode
        let s = GroupSpec::new(
            &long_key,
            &[
                call(Function::CountDistinct, &a1_l, SqlType::LONG, None, 0),
                call(Function::StddevSamp, &a2_d, SqlType::DOUBLE, None, 0),
            ],
            alloc,
        )
        .unwrap();
        assert_eq!(s.arg_row_size(), None);
        let s = GroupSpec::new(
            &long_key,
            &[
                AggregateCall {
                    function: Function::ApproxCountDistinct,
                    args: &a1_l,
                    result: SqlType::LONG,
                    params: &[10],
                    condition: None,
                    position: 0,
                },
                call(Function::StddevSamp, &a2_d, SqlType::DOUBLE, None, 0),
            ],
            alloc,
        )
        .unwrap();
        assert_eq!(s.arg_row_size(), None);

        // Variable-width arg columns: min(VARCHAR), max(STRING), count(VARCHAR)
        for (func, args, res) in [
            (Function::Min, &a1_vc[..], SqlType::VARCHAR),
            (Function::Max, &a1_str[..], SqlType::STRING),
            (Function::Count, &a1_vc[..], SqlType::LONG),
        ] {
            let s = GroupSpec::new(
                &long_key,
                &[
                    call(func, args, res, None, 0),
                    call(Function::StddevSamp, &a2_d, SqlType::DOUBLE, None, 0),
                ],
                alloc,
            )
            .unwrap();
            assert_eq!(
                s.arg_row_size(),
                None,
                "{func:?} on variable arg must be ineligible"
            );
        }
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Verifies exact oracle parity across 1, 2, 4, 8 aggregates sharing 1 col and 4+ distinct cols,
/// mixed pre-abandon `state_rows` + post-abandon `arg_rows` + run-heavy fallback in the same
/// partitions, covering NULLs, `INT`/`LONG` MIN+1/MAX, `DOUBLE` NaN/-0.0/+Inf/-Inf, `bit_*`,
/// `bool_*`, `corr`, `covar_samp`, `stddev_samp`, `var_pop`, `FILTER`, and constant columns.
#[test]
fn arg_row_exact_oracle_parity_all_shapes_and_edge_values() {
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();

    let n_rows = 24_000usize;
    let n_groups = 6_000usize;

    // Build data containing edge values on every group:
    // - first 2_000 rows have distinct keys (forces local table spill into Pass::Skip -> state_rows),
    // - middle 20_000 rows have mixed/unique keys (writes arg_rows in Pass::Skip),
    // - last 2_000 rows have sorted runs of length 50 (exercises run-heavy state_row fallback while skipping).
    let mut keys = Vec::with_capacity(n_rows);
    let mut v_long = Vec::with_capacity(n_rows);
    let mut v_int = Vec::with_capacity(n_rows);
    let mut v_pos_int = Vec::with_capacity(n_rows);
    let mut v_dbl0 = Vec::with_capacity(n_rows);
    let mut v_dbl1 = Vec::with_capacity(n_rows);
    let mut v_bool = Vec::with_capacity(n_rows);
    let mut v_cond = Vec::with_capacity(n_rows);
    let mut v_long2 = Vec::with_capacity(n_rows);
    let mut v_long3 = Vec::with_capacity(n_rows);
    let mut v_long4 = Vec::with_capacity(n_rows);

    let edge_dbls = [
        f64::NAN,
        -0.0,
        0.0,
        f64::INFINITY,
        f64::NEG_INFINITY,
        1.5,
        -2.25,
        1e-308,
        42.0,
        -100.5,
    ];
    let edge_longs = [
        i64::MIN,
        i64::MIN + 1,
        i64::MAX,
        0,
        -1,
        1,
        1_000_000,
        -999_999,
    ];
    let edge_ints = [i32::MIN, i32::MIN + 1, i32::MAX, 0, -1, 7, 0x5555_5555];
    let pos_ints = [i32::MIN, 0, 1, 7, 0x5555_5555, i32::MAX];

    for r in 0..n_rows {
        let k = if r < 2_000 {
            mix(r as u64) as i64
        } else if r < 22_000 {
            mix(((r - 2_000) % n_groups) as u64) as i64
        } else {
            mix(((r - 22_000) / 50) as u64) as i64
        };
        keys.push(k);
        v_long.push(edge_longs[r % edge_longs.len()]);
        v_int.push(edge_ints[r % edge_ints.len()]);
        v_pos_int.push(pos_ints[r % pos_ints.len()]);
        v_dbl0.push(edge_dbls[r % edge_dbls.len()]);
        v_dbl1.push(edge_dbls[(r * 3 + 1) % edge_dbls.len()]);
        v_bool.push((r % 3 != 0) as u8);
        v_cond.push((r % 5 < 3) as u8);
        v_long2.push((r as i64).wrapping_mul(3) - 5);
        v_long3.push((r as i64).wrapping_mul(7) + 11);
        v_long4.push((r as i64).wrapping_mul(13) - 17);
    }

    let const_dbl = 3.5f64;
    let const_true = 1u8;

    let run_compare = |calls: &[AggregateCall]| {
        let spec_arg = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG)], calls, alloc).unwrap(),
            alloc,
        );
        assert!(
            spec_arg.arg_row_size().is_some(),
            "expected test query to activate ArgRowSpec"
        );
        // Reference run: single driver with huge limits -> never skips, pure local table!
        let mut g_ref = Grouping::new(Arc::clone(&spec_arg), 1, 0, 0, alloc).unwrap();
        g_ref.limits = Limits {
            run_groups: usize::MAX,
            watched_groups: usize::MAX,
            max_groups: usize::MAX,
            watched_rows: usize::MAX,
            skipped_rows: usize::MAX,
            compacted_rows: usize::MAX,
        };
        let mut d_ref = [GroupDriver::new(Arc::clone(&spec_arg), alloc).unwrap()];

        // Arg-row run: 3 drivers with aggressive skip limits -> spills state_rows, writes
        // arg_rows in Pass::Skip, and falls back to state_rows on the sorted run tail.
        let mut g_arg = Grouping::new(Arc::clone(&spec_arg), 3, 0, 0, alloc).unwrap();
        g_arg.limits = aggressive_skip_limits(1 << 20);
        let mut d_arg = [
            GroupDriver::new(Arc::clone(&spec_arg), alloc).unwrap(),
            GroupDriver::new(Arc::clone(&spec_arg), alloc).unwrap(),
            GroupDriver::new(Arc::clone(&spec_arg), alloc).unwrap(),
        ];

        let mut ever_skipped = false;
        for (batch_idx, start) in (0..n_rows).step_by(BATCH_ROWS).enumerate() {
            let len = BATCH_ROWS.min(n_rows - start);
            let cols = [
                fixed_col(&keys[start..start + len], SqlType::LONG),
                fixed_col(&v_long[start..start + len], SqlType::LONG),
                fixed_col(&v_int[start..start + len], SqlType::INT),
                fixed_col(&v_dbl0[start..start + len], SqlType::DOUBLE),
                fixed_col(&v_dbl1[start..start + len], SqlType::DOUBLE),
                fixed_col(&v_bool[start..start + len], SqlType::BOOLEAN),
                fixed_col(&v_cond[start..start + len], SqlType::BOOLEAN),
                fixed_col(&v_long2[start..start + len], SqlType::LONG),
                fixed_col(&v_long3[start..start + len], SqlType::LONG),
                fixed_col(&v_long4[start..start + len], SqlType::LONG),
                constant_col(&const_dbl, SqlType::DOUBLE),
                constant_col(&const_true, SqlType::BOOLEAN),
                fixed_col(&v_pos_int[start..start + len], SqlType::INT),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: len,
                tokens: Tokens::From(start as u64),
                lasting: &[],
            };
            unsafe { d_ref[0].push(&g_ref, &input) }.unwrap();
            let drv = &mut d_arg[batch_idx % 3];
            unsafe { drv.push(&g_arg, &input) }.unwrap();
            ever_skipped |= drv.is_skipping();
        }
        assert!(ever_skipped, "expected drivers to enter Pass::Skip");

        let ref_rows = finish_and_read_all(&g_ref, &spec_arg, &mut d_ref, alloc);
        let arg_rows = finish_and_read_all(&g_arg, &spec_arg, &mut d_arg, alloc);
        assert_eq!(arg_rows.len(), ref_rows.len());

        let to_map = |rows: Vec<Row>| -> HashMap<i64, Vec<Option<Vec<u8>>>> {
            rows.into_iter()
                .map(|r| {
                    let k =
                        i64::from_le_bytes(r[0].as_ref().unwrap().as_slice().try_into().unwrap());
                    (k, r)
                })
                .collect()
        };
        let m_ref = to_map(ref_rows);
        let m_arg = to_map(arg_rows);
        assert_eq!(m_arg.len(), m_ref.len());

        for (k, exp) in &m_ref {
            let act = m_arg.get(k).expect("missing group key");
            assert_eq!(act.len(), exp.len());
            for (c_idx, (a, e)) in act.iter().zip(exp.iter()).enumerate() {
                if c_idx == 0 {
                    assert_eq!(a, e);
                    continue;
                }
                let ty = calls[c_idx - 1].result;
                if ty == SqlType::DOUBLE {
                    match (a, e) {
                        (None, None) => {}
                        (Some(ab), Some(eb)) => {
                            let av = f64::from_le_bytes(ab.as_slice().try_into().unwrap());
                            let ev = f64::from_le_bytes(eb.as_slice().try_into().unwrap());
                            if ev.is_nan() {
                                assert!(av.is_nan(), "key {k} col {c_idx}: expected NaN, got {av}");
                            } else if av != ev {
                                let tol = ev.abs() * 1e-11 + 1e-11;
                                assert!(
                                    (av - ev).abs() <= tol,
                                    "key {k} col {c_idx}: got {av}, expected {ev}"
                                );
                            }
                        }
                        _ => panic!("key {k} col {c_idx}: null mismatch act={a:?} exp={e:?}"),
                    }
                } else {
                    assert_eq!(a, e, "key {k} col {c_idx} mismatch");
                }
            }
        }
        drop((d_ref, g_ref, d_arg, g_arg, spec_arg));
    };

    // 1. count(*) only -> fused scatter_word64_0 (8B arg row)
    run_compare(&[call(Function::CountStar, &[], SqlType::LONG, None, 0)]);

    // 2. sum(LONG) -> fused scatter_word64_1x8 + gather_stride16_u64 (16B arg row)
    run_compare(&[call(
        Function::Sum,
        &[(1, SqlType::LONG)],
        SqlType::LONG,
        None,
        0,
    )]);

    // 3. sum(LONG), count(*) -> fused scatter_word64_1x8 (16B arg row)
    run_compare(&[
        call(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None, 0),
        call(Function::CountStar, &[], SqlType::LONG, None, 0),
    ]);

    // 4. 4 aggs sharing 1 DOUBLE col -> fused scatter_word64_1x8 + gather_stride16_u64
    let d0 = [(3, SqlType::DOUBLE)];
    run_compare(&[
        call(Function::Sum, &d0, SqlType::DOUBLE, None, 0),
        call(Function::Min, &d0, SqlType::DOUBLE, None, 0),
        call(Function::Max, &d0, SqlType::DOUBLE, None, 0),
        call(Function::Avg, &d0, SqlType::DOUBLE, None, 0),
    ]);

    // 5. 8 aggs sharing 1 DOUBLE col (256-row L1 chunking in merge!)
    run_compare(&[
        call(Function::Sum, &d0, SqlType::DOUBLE, None, 0),
        call(Function::Min, &d0, SqlType::DOUBLE, None, 0),
        call(Function::Max, &d0, SqlType::DOUBLE, None, 0),
        call(Function::Avg, &d0, SqlType::DOUBLE, None, 0),
        call(Function::Count, &d0, SqlType::LONG, None, 0),
        call(Function::StddevSamp, &d0, SqlType::DOUBLE, None, 0),
        call(Function::VarPop, &d0, SqlType::DOUBLE, None, 0),
        call(Function::SkewnessPop, &d0, SqlType::DOUBLE, None, 0),
    ]);

    // 6. 2 dense 8B cols -> fused scatter_word64_2x8 (corr + covar_samp + vwap)
    let d01 = [(3, SqlType::DOUBLE), (4, SqlType::DOUBLE)];
    run_compare(&[
        call(Function::Corr, &d01, SqlType::DOUBLE, None, 0),
        call(Function::CovarSamp, &d01, SqlType::DOUBLE, None, 0),
        call(Function::WeightedAvg, &d01, SqlType::DOUBLE, None, 0),
    ]);

    // 7. 4 distinct 8B cols -> exercises AVX2/AVX-512 4x8 transpose on scatter & gather!
    run_compare(&[
        call(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None, 0),
        call(Function::Sum, &[(7, SqlType::LONG)], SqlType::LONG, None, 0),
        call(Function::Sum, &[(8, SqlType::LONG)], SqlType::LONG, None, 0),
        call(Function::Sum, &[(9, SqlType::LONG)], SqlType::LONG, None, 0),
    ]);

    // 8. Mixed widths (INT extremes on sum/min/max/bit_or, positive+NULL INT on bit_and/bit_xor,
    //    BOOLEAN bool_*), FILTER conditions (partial + all-true), and CONSTANT/scalar input column!
    run_compare(&[
        call(Function::Sum, &[(2, SqlType::INT)], SqlType::LONG, None, 0),
        call(Function::Min, &[(2, SqlType::INT)], SqlType::INT, None, 0),
        call(Function::Max, &[(2, SqlType::INT)], SqlType::INT, None, 0),
        call(Function::BitOr, &[(2, SqlType::INT)], SqlType::INT, None, 0),
        call(
            Function::BitAnd,
            &[(12, SqlType::INT)],
            SqlType::INT,
            None,
            0,
        ),
        call(
            Function::BitXor,
            &[(12, SqlType::INT)],
            SqlType::INT,
            None,
            0,
        ),
        call(
            Function::BoolAnd,
            &[(5, SqlType::BOOLEAN)],
            SqlType::BOOLEAN,
            None,
            0,
        ),
        call(
            Function::BoolOr,
            &[(5, SqlType::BOOLEAN)],
            SqlType::BOOLEAN,
            None,
            0,
        ),
        call(Function::Sum, &d0, SqlType::DOUBLE, Some(6), 0),
        call(Function::Avg, &d0, SqlType::DOUBLE, Some(6), 0),
        call(
            Function::Sum,
            &[(10, SqlType::DOUBLE)],
            SqlType::DOUBLE,
            Some(11),
            0,
        ),
        call(
            Function::Avg,
            &[(10, SqlType::DOUBLE)],
            SqlType::DOUBLE,
            Some(11),
            0,
        ),
    ]);

    assert_eq!(tas.rss_mem_used(), 0);
}

/// Verifies exact parity across diverse key types: INT, SYMBOL, (LONG, LONG), VARCHAR
/// (inline <=12B, external >12B, empty "", NULL, lasting and non-lasting), and STRING (non-lasting).
#[test]
fn arg_row_key_types_int_symbol_pair_varchar_and_string() {
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();

    let n_rows = 12_000usize;
    let n_groups = 3_000usize;
    let d_vals: Vec<f64> = (0..n_rows)
        .map(|r| ((r % 97) as f64) * 1.25 - 10.0)
        .collect();

    // 1. VARCHAR keys mixing inline <=12B, external >12B, empty, and NULL, BOTH non-lasting and lasting.
    for is_lasting in [0u8, 1u8] {
        let mut strings: Vec<Option<String>> = Vec::with_capacity(n_groups);
        for g in 0..n_groups {
            let s = match g % 5 {
                0 => None,
                1 => Some(String::new()),
                2 => Some(format!("s{g:04}")),   // 5B inline
                3 => Some(format!("in_{g:09}")), // 12B exact inline boundary
                _ => Some(format!("external_long_key_value_{g:06}_payload")), // >12B external
            };
            strings.push(s);
        }
        let mut aux = Vec::with_capacity(n_rows);
        let mut expected: HashMap<Option<Vec<u8>>, (f64, i64, f64, f64)> = HashMap::new();
        for (r, &v) in d_vals.iter().enumerate() {
            let g = if r < 2_000 {
                r % n_groups
            } else {
                (mix(r as u64) as usize) % n_groups
            };
            let key_opt = strings[g].as_ref().map(|s| s.as_bytes().to_vec());
            match &strings[g] {
                None => aux.push([4u64, 0u64]), // VARCHAR NULL
                Some(s) => aux.push([(s.len() as u64) << 4 | 2, s.as_ptr() as u64]),
            }
            let entry =
                expected
                    .entry(key_opt)
                    .or_insert((0.0, 0, f64::INFINITY, f64::NEG_INFINITY));
            entry.0 += v;
            entry.1 += 1;
            entry.2 = entry.2.min(v);
            entry.3 = entry.3.max(v);
        }

        let calls = [
            call(
                Function::Sum,
                &[(1, SqlType::DOUBLE)],
                SqlType::DOUBLE,
                None,
                0,
            ),
            call(
                Function::Min,
                &[(1, SqlType::DOUBLE)],
                SqlType::DOUBLE,
                None,
                0,
            ),
            call(
                Function::Max,
                &[(1, SqlType::DOUBLE)],
                SqlType::DOUBLE,
                None,
                0,
            ),
            call(
                Function::Avg,
                &[(1, SqlType::DOUBLE)],
                SqlType::DOUBLE,
                None,
                0,
            ),
        ];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::VARCHAR)], &calls, alloc).unwrap(),
            alloc,
        );
        assert!(spec.arg_row_size().is_some());
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, alloc).unwrap();
        grouping.limits = aggressive_skip_limits(4_096);
        let mut drivers = [
            GroupDriver::new(Arc::clone(&spec), alloc).unwrap(),
            GroupDriver::new(Arc::clone(&spec), alloc).unwrap(),
        ];
        for (b, start) in (0..n_rows).step_by(BATCH_ROWS).enumerate() {
            let len = BATCH_ROWS.min(n_rows - start);
            let cols = [
                ColumnDesc {
                    layout: layout::VARCHAR_SLICE,
                    ty: SqlType::VARCHAR.code(),
                    aux: aux[start..].as_ptr() as u64,
                    aux_size: (len * 16) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                fixed_col(&d_vals[start..start + len], SqlType::DOUBLE),
            ];
            let lasting = [is_lasting, is_lasting];
            let input = GroupInput {
                columns: &cols,
                rows: len,
                tokens: Tokens::From(start as u64),
                lasting: &lasting,
            };
            unsafe { drivers[b % 2].push(&grouping, &input) }.unwrap();
        }
        // Drop source backing strings before reading when `is_lasting == 0` to prove arena copy!
        if is_lasting == 0 {
            drop(aux);
            drop(strings);
        }
        let rows = finish_and_read_all(&grouping, &spec, &mut drivers, alloc);
        assert_eq!(rows.len(), expected.len());
        for row in rows {
            let (exp_sum, exp_cnt, exp_min, exp_max) =
                *expected.get(&row[0]).expect("unexpected key");
            let sum = f64::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
            let min = f64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
            let max = f64::from_le_bytes(row[3].as_ref().unwrap().as_slice().try_into().unwrap());
            let avg = f64::from_le_bytes(row[4].as_ref().unwrap().as_slice().try_into().unwrap());
            assert!((sum - exp_sum).abs() < 1e-9);
            assert_eq!(min, exp_min);
            assert_eq!(max, exp_max);
            assert!((avg - exp_sum / exp_cnt as f64).abs() < 1e-9);
        }
        drop((drivers, grouping, spec));
    }

    // 2. INT, (LONG, LONG), and STRING keys via Relation fixture.
    let mut rng = StdRng::seed_from_u64(0x5D_0001);
    for key_types in [
        vec![SqlType::INT],
        vec![SqlType::LONG, SqlType::LONG],
        vec![SqlType::STRING],
    ] {
        let mut all_types = key_types.clone();
        all_types.push(SqlType::LONG);
        let key_cols: Vec<(u32, SqlType)> = key_types
            .iter()
            .enumerate()
            .map(|(i, &ty)| (i as u32, ty))
            .collect();
        let val_col = key_types.len() as u32;
        let val_arg = [(val_col, SqlType::LONG)];
        let calls = [
            call(Function::Sum, &val_arg, SqlType::LONG, None, 0),
            call(Function::CountStar, &[], SqlType::LONG, None, 0),
            call(Function::Avg, &val_arg, SqlType::DOUBLE, None, 0),
        ];
        let spec = shared_spec(GroupSpec::new(&key_cols, &calls, alloc).unwrap(), alloc);
        assert!(spec.arg_row_size().is_some());

        let mut rows_in: Vec<Row> = Vec::with_capacity(6_000);
        for r in 0..6_000usize {
            let g = (mix(r as u64) as usize) % 2_500;
            let mut row = Vec::with_capacity(all_types.len());
            for &kt in &key_types {
                match kt {
                    SqlType::INT => row.push(Some((g as i32 - 500).to_le_bytes().to_vec())),
                    SqlType::LONG => row.push(long(mix(g as u64) as i64)),
                    SqlType::STRING => {
                        let s = if g.is_multiple_of(4) {
                            format!("k{g:04}")
                        } else {
                            format!("long_string_key_value_{g:06}")
                        };
                        row.push(Some(s.encode_utf16().flat_map(u16::to_le_bytes).collect()));
                    }
                    _ => unreachable!(),
                }
            }
            row.push(long((r as i64 % 50) - 25));
            rows_in.push(row);
        }
        let rel = Relation::new(all_types, rows_in, 1, &mut rng);

        let mut g_ref = Grouping::new(Arc::clone(&spec), 1, 0, 0, alloc).unwrap();
        g_ref.limits = Limits {
            run_groups: usize::MAX,
            watched_groups: usize::MAX,
            max_groups: usize::MAX,
            watched_rows: usize::MAX,
            skipped_rows: usize::MAX,
            compacted_rows: usize::MAX,
        };
        let mut d_ref = [GroupDriver::new(Arc::clone(&spec), alloc).unwrap()];

        let mut g_arg = Grouping::new(Arc::clone(&spec), 2, 0, 0, alloc).unwrap();
        g_arg.limits = aggressive_skip_limits(4_096);
        let mut d_arg = [
            GroupDriver::new(Arc::clone(&spec), alloc).unwrap(),
            GroupDriver::new(Arc::clone(&spec), alloc).unwrap(),
        ];

        for (b, chunk) in rel.rows.chunks(BATCH_ROWS).enumerate() {
            let batch = rel.batch(chunk, &mut rng);
            let input = GroupInput {
                columns: &batch.descs,
                rows: chunk.len(),
                tokens: Tokens::From((b * BATCH_ROWS) as u64),
                lasting: &[],
            };
            unsafe { d_ref[0].push(&g_ref, &input) }.unwrap();
            unsafe { d_arg[b % 2].push(&g_arg, &input) }.unwrap();
            batch.end();
        }
        let mut ref_out = finish_and_read_all(&g_ref, &spec, &mut d_ref, alloc);
        let mut arg_out = finish_and_read_all(&g_arg, &spec, &mut d_arg, alloc);
        ref_out.sort();
        arg_out.sort();
        assert_eq!(arg_out, ref_out);
        drop((d_ref, g_ref, d_arg, g_arg, spec));
    }

    // 3. SYMBOL key with FLAG_UNIQUE dictionary.
    {
        let sym_keys: Vec<i32> = (0..6_000usize)
            .map(|r| (mix(r as u64) % 2_000) as i32)
            .collect();
        let vals: Vec<i64> = (0..6_000i64).map(|r| (r % 19) + 1).collect();
        let sym_desc = SymbolsDesc {
            offsets: 8,
            values: 8,
            count: 2_000,
            flags: FLAG_UNIQUE,
            ..SymbolsDesc::default()
        };
        let calls = [
            call(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None, 0),
            call(Function::CountStar, &[], SqlType::LONG, None, 0),
        ];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::SYMBOL)], &calls, alloc).unwrap(),
            alloc,
        );
        assert!(spec.arg_row_size().is_some());
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, alloc).unwrap();
        grouping.limits = aggressive_skip_limits(1 << 20);
        let mut drivers = [
            GroupDriver::new(Arc::clone(&spec), alloc).unwrap(),
            GroupDriver::new(Arc::clone(&spec), alloc).unwrap(),
        ];
        let mut exp: HashMap<i32, (i64, i64)> = HashMap::new();
        for (&k, &v) in sym_keys.iter().zip(&vals) {
            let e = exp.entry(k).or_insert((0, 0));
            e.0 += v;
            e.1 += 1;
        }
        for (b, start) in (0..sym_keys.len()).step_by(BATCH_ROWS).enumerate() {
            let len = BATCH_ROWS.min(sym_keys.len() - start);
            let mut key_col = fixed_col(&sym_keys[start..start + len], SqlType::SYMBOL);
            key_col.symbols = &raw const sym_desc as u64;
            let cols = [key_col, fixed_col(&vals[start..start + len], SqlType::LONG)];
            let input = GroupInput {
                columns: &cols,
                rows: len,
                tokens: Tokens::From(start as u64),
                lasting: &[],
            };
            unsafe { drivers[b % 2].push(&grouping, &input) }.unwrap();
        }
        for d in &mut drivers {
            grouping.finish(d).unwrap();
        }
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                grouping.merge(&mut drivers[task % 2], task).unwrap();
            }
        }
        let mut reader = GroupReader::new(Arc::clone(&spec), None, alloc).unwrap();
        let mut out = RowBatch::new(alloc);
        let mut seen = 0usize;
        for part in 0..grouping.parts().unwrap() {
            reader.begin(part);
            loop {
                let p = unsafe { reader.next(&grouping, &mut out) }.unwrap();
                let n = out.rows();
                if n > 0 {
                    let k_ptr = out.columns()[0].data as *const i32;
                    let s_ptr = out.columns()[1].data as *const i64;
                    let c_ptr = out.columns()[2].data as *const i64;
                    for r in 0..n {
                        let k = unsafe { *k_ptr.add(r) };
                        let sum = unsafe { *s_ptr.add(r) };
                        let cnt = unsafe { *c_ptr.add(r) };
                        assert_eq!((sum, cnt), exp[&k]);
                        seen += 1;
                    }
                }
                if p == Progress::NeedsInput {
                    break;
                }
            }
        }
        assert_eq!(seen, exp.len());
        drop((out, reader, drivers, grouping, spec));
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

/// Verifies compact 64-bit decimal inputs (`layout::COMPACT`, dense and constant/scalar) widened
/// into `DECIMAL128` (16B) and `DECIMAL256` (32B) arg rows, plus decimal overflow `CellError`
/// propagation in `GroupReader`, `FusedTopN`, and `FusedOuterAgg`.
#[test]
fn arg_row_compact_decimals_and_overflow_cell_error_including_fused_consumers() {
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();

    // 1. Compact DECIMAL128 and DECIMAL256 inputs (positive, negative, zero, i64::MIN NULL)
    //    both dense and scalar/constant.
    for dec_ty in [SqlType::decimal(30, 2), SqlType::decimal(50, 2)] {
        let arg_dec = [(1, dec_ty)];
        let calls = [
            call(Function::Sum, &arg_dec, dec_ty, None, 0),
            call(Function::Avg, &arg_dec, dec_ty, None, 0),
            call(Function::Min, &arg_dec, dec_ty, None, 0),
            call(Function::Max, &arg_dec, dec_ty, None, 0),
        ];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, alloc).unwrap(),
            alloc,
        );
        assert!(spec.arg_row_size().is_some());

        let n_rows = 8_000usize;
        let keys: Vec<i64> = (0..n_rows)
            .map(|r| mix((r % 2_000) as u64) as i64)
            .collect();
        let compact_vals: Vec<i64> = (0..n_rows)
            .map(|r| match r % 7 {
                0 => i64::MIN, // NULL
                1 => 0,
                2 => -12_345,
                3 => 99_999,
                4 => -(1i64 << 40),
                5 => 1i64 << 40,
                _ => -1,
            })
            .collect();

        let mut g_ref = Grouping::new(Arc::clone(&spec), 1, 0, 0, alloc).unwrap();
        g_ref.limits = Limits {
            run_groups: usize::MAX,
            watched_groups: usize::MAX,
            max_groups: usize::MAX,
            watched_rows: usize::MAX,
            skipped_rows: usize::MAX,
            compacted_rows: usize::MAX,
        };
        let mut d_ref = [GroupDriver::new(Arc::clone(&spec), alloc).unwrap()];

        let mut g_arg = Grouping::new(Arc::clone(&spec), 2, 0, 0, alloc).unwrap();
        g_arg.limits = aggressive_skip_limits(1 << 20);
        let mut d_arg = [
            GroupDriver::new(Arc::clone(&spec), alloc).unwrap(),
            GroupDriver::new(Arc::clone(&spec), alloc).unwrap(),
        ];

        for (b, start) in (0..n_rows).step_by(BATCH_ROWS).enumerate() {
            let len = BATCH_ROWS.min(n_rows - start);
            let cols = [
                fixed_col(&keys[start..start + len], SqlType::LONG),
                compact_col(&compact_vals[start..start + len], dec_ty),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: len,
                tokens: Tokens::From(start as u64),
                lasting: &[],
            };
            unsafe { d_ref[0].push(&g_ref, &input) }.unwrap();
            unsafe { d_arg[b % 2].push(&g_arg, &input) }.unwrap();
        }
        let mut ref_out = finish_and_read_all(&g_ref, &spec, &mut d_ref, alloc);
        let mut arg_out = finish_and_read_all(&g_arg, &spec, &mut d_arg, alloc);
        ref_out.sort();
        arg_out.sort();
        assert_eq!(arg_out, ref_out, "compact decimal mismatch for {dec_ty}");
        drop((d_ref, g_ref, d_arg, g_arg, spec));
    }

    // 2. DECIMAL256 overflow CellError during finish after arg-row Pass::Skip merge:
    //    verify normal GroupReader, FusedTopN, and FusedOuterAgg all propagate the exact CellError!
    let dec256 = SqlType::decimal(76, 0);
    let err_pos = 77i32;
    let arg_dec256 = [(1, dec256)];
    let calls = [AggregateCall {
        function: Function::Sum,
        args: &arg_dec256,
        result: dec256,
        params: &[err_pos as i64],
        condition: None,
        position: err_pos,
    }];
    let inner_spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG)], &calls, alloc).unwrap(),
        alloc,
    );
    assert_eq!(inner_spec.arg_row_size(), Some(40)); // 8 + 32 = 40 < 8 + 48 = 56!

    // Construct 4_000 rows so drivers spill into Pass::Skip (arg_rows), with group key `999_999`
    // receiving two huge DECIMAL256 values (`6 * 10^75` + `6 * 10^75` > `10^76`, overflowing!).
    // 6 * 10^75 ~= 0x05_4B40_B1F8_52BD_A000... (fits in 256 bits, sum exceeds 76 digits).
    // Simply use `i128::MAX` shifted into high limb: `[0x1000_0000_0000_0000, 0, 0, 0]`, which is
    // ~2^252 (~7.2e75) < 10^76; summing 2 of them gives ~1.44e76 >= 10^76 -> Failure::Group!
    let huge = Decimal256([0x1000_0000_0000_0000, 0, 0, 0]);
    let small = Decimal256([0, 0, 0, 1]);
    let n_rows = 4_000usize;
    let mut keys = Vec::with_capacity(n_rows);
    let mut vals = Vec::with_capacity(n_rows);
    for r in 0..n_rows {
        if r == 3_500 || r == 3_600 {
            // Both arrive during Pass::Skip!
            keys.push(999_999i64);
            vals.push(huge);
        } else {
            keys.push(mix(r as u64) as i64);
            vals.push(small);
        }
    }

    // 2a. Normal GroupReader catches CellError on overflowing group.
    {
        let mut grouping = Grouping::new(Arc::clone(&inner_spec), 2, 0, 0, alloc).unwrap();
        grouping.limits = aggressive_skip_limits(1 << 20);
        let mut drivers = [
            GroupDriver::new(Arc::clone(&inner_spec), alloc).unwrap(),
            GroupDriver::new(Arc::clone(&inner_spec), alloc).unwrap(),
        ];
        for (b, start) in (0..n_rows).step_by(BATCH_ROWS).enumerate() {
            let len = BATCH_ROWS.min(n_rows - start);
            let cols = [
                fixed_col(&keys[start..start + len], SqlType::LONG),
                fixed_col(&vals[start..start + len], dec256),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: len,
                tokens: Tokens::From(start as u64),
                lasting: &[],
            };
            unsafe { drivers[b % 2].push(&grouping, &input) }.unwrap();
        }
        for d in &mut drivers {
            grouping.finish(d).unwrap();
        }
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                grouping.merge(&mut drivers[task % 2], task).unwrap();
            }
        }
        let mut reader = GroupReader::new(Arc::clone(&inner_spec), None, alloc).unwrap();
        let mut out = RowBatch::new(alloc);
        let mut found_err: Option<CellError> = None;
        for part in 0..grouping.parts().unwrap() {
            reader.begin(part);
            loop {
                let p = unsafe { reader.next(&grouping, &mut out) }.unwrap();
                let sum_col = out.columns()[1];
                if sum_col.error_count > 0 {
                    let err = unsafe { *(sum_col.errors as *const CellError) };
                    assert_eq!(err.position, err_pos);
                    assert_eq!(
                        decode_utf16_msg(err),
                        "sum aggregation failed: an overflow occurred"
                    );
                    found_err = Some(err);
                }
                if p == Progress::NeedsInput {
                    break;
                }
            }
        }
        assert!(found_err.is_some(), "expected decimal overflow CellError");
        drop((out, reader, drivers, grouping));
    }

    // 2b. FusedTopN catches CellError after arg-row merge and renews cleanly.
    {
        let sort_keys = [KeyDesc {
            column: 1,
            ty: dec256.code(),
            flags: key_flags::DESC,
            symbol_count: 0,
        }];
        let dicts = [0u64];
        let out_cols = [
            TypedColumn { column: 0, ty: SqlType::LONG.code() },
            TypedColumn { column: 1, ty: dec256.code() },
        ];
        let order_spec = order_by::Spec {
            keys: &sort_keys,
            dictionaries: &dicts,
            columns: &out_cols,
            locator: None,
            has_ids: false,
            tie_mask: 0,
            is_reversed: false,
            limit: Limit { rows: 5, is_first: true, is_presorted: false },
            skip_first: 0,
            skip_last: 0,
            drivers: 2,
            expected_rows: 0,
        };
        let mut topn = unsafe {
            Grouping::new_topn(
                Arc::clone(&inner_spec),
                &order_spec,
                &[0, 0],
                2,
                0,
                0,
                alloc,
            )
        }
        .unwrap();
        topn.limits = aggressive_skip_limits(1 << 20);
        let mut drivers = [
            GroupDriver::new(Arc::clone(&inner_spec), alloc).unwrap(),
            GroupDriver::new(Arc::clone(&inner_spec), alloc).unwrap(),
        ];
        for (b, start) in (0..n_rows).step_by(BATCH_ROWS).enumerate() {
            let len = BATCH_ROWS.min(n_rows - start);
            let cols = [
                fixed_col(&keys[start..start + len], SqlType::LONG),
                fixed_col(&vals[start..start + len], dec256),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: len,
                tokens: Tokens::From(start as u64),
                lasting: &[],
            };
            unsafe { drivers[b % 2].push(&topn, &input) }.unwrap();
        }
        for d in &mut drivers {
            topn.finish(d).unwrap();
        }
        let mut saw_cell_failed = false;
        loop {
            match topn.next_round_step().unwrap() {
                RoundStep::NotDone => {}
                RoundStep::CellFailed => {
                    saw_cell_failed = true;
                    break;
                }
                RoundStep::Tasks(0) => break,
                RoundStep::Tasks(tasks) => {
                    for task in 0..tasks {
                        let _ = topn
                            .merge_worker(&mut drivers[task % 2], task, task % 2)
                            .unwrap();
                    }
                }
            }
        }
        assert!(saw_cell_failed, "expected FusedTopN RoundStep::CellFailed");
        let err = unsafe {
            *topn
                .fused_failure()
                .unwrap()
                .expect("expected fused CellError")
        };
        assert_eq!(err.kind, ErrorKind::Message as u16);
        assert_eq!(err.position, err_pos);
        assert_eq!(
            decode_utf16_msg(err),
            "sum aggregation failed: an overflow occurred"
        );
        drop((drivers, topn));
    }

    // 2c. FusedOuterAgg catches CellError after arg-row merge.
    {
        let outer_spec = shared_spec(
            GroupSpec::new(
                &[],
                &[call(Function::Sum, &[(1, dec256)], dec256, None, 99)],
                alloc,
            )
            .unwrap(),
            alloc,
        );
        let mut outer = unsafe {
            Grouping::new_outer_agg(
                Arc::clone(&inner_spec),
                Arc::clone(&outer_spec),
                &[],
                &[0, 0],
                2,
                0,
                0,
                alloc,
            )
        }
        .unwrap();
        outer.limits = aggressive_skip_limits(1 << 20);
        let mut drivers = [
            GroupDriver::new(Arc::clone(&inner_spec), alloc).unwrap(),
            GroupDriver::new(Arc::clone(&inner_spec), alloc).unwrap(),
        ];
        for (b, start) in (0..n_rows).step_by(BATCH_ROWS).enumerate() {
            let len = BATCH_ROWS.min(n_rows - start);
            let cols = [
                fixed_col(&keys[start..start + len], SqlType::LONG),
                fixed_col(&vals[start..start + len], dec256),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: len,
                tokens: Tokens::From(start as u64),
                lasting: &[],
            };
            unsafe { drivers[b % 2].push(&outer, &input) }.unwrap();
        }
        for d in &mut drivers {
            outer.finish(d).unwrap();
        }
        let mut saw_cell_failed = false;
        loop {
            match outer.next_round_step().unwrap() {
                RoundStep::NotDone => {}
                RoundStep::CellFailed => {
                    saw_cell_failed = true;
                    break;
                }
                RoundStep::Tasks(0) => break,
                RoundStep::Tasks(tasks) => {
                    for task in 0..tasks {
                        let _ = outer
                            .merge_worker(&mut drivers[task % 2], task, task % 2)
                            .unwrap();
                    }
                }
            }
        }
        assert!(
            saw_cell_failed,
            "expected FusedOuterAgg RoundStep::CellFailed"
        );
        let err = unsafe {
            *outer
                .fused_failure()
                .unwrap()
                .expect("expected fused CellError")
        };
        assert_eq!(err.position, err_pos);
        assert_eq!(
            decode_utf16_msg(err),
            "sum aggregation failed: an overflow occurred"
        );
        drop((drivers, outer, outer_spec));
    }

    // 3. Input CellError during Pass::Skip:
    //    - filtered out by FILTER (WHERE false) must NOT fail the query;
    //    - unfiltered input CellError must return Progress::Failed with exact position!
    {
        let calls_filtered = [
            call(
                Function::Sum,
                &[(1, SqlType::DOUBLE)],
                SqlType::DOUBLE,
                Some(2),
                10,
            ),
            call(
                Function::Avg,
                &[(1, SqlType::DOUBLE)],
                SqlType::DOUBLE,
                Some(2),
                11,
            ),
            call(
                Function::Min,
                &[(1, SqlType::DOUBLE)],
                SqlType::DOUBLE,
                Some(2),
                12,
            ),
            call(
                Function::Max,
                &[(1, SqlType::DOUBLE)],
                SqlType::DOUBLE,
                Some(2),
                13,
            ),
        ];
        let spec_f = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls_filtered, alloc).unwrap(),
            alloc,
        );
        assert!(spec_f.arg_row_size().is_some());
        let mut grouping = Grouping::new(Arc::clone(&spec_f), 2, 0, 0, alloc).unwrap();
        grouping.limits = aggressive_skip_limits(1 << 20);
        let mut driver = GroupDriver::new(Arc::clone(&spec_f), alloc).unwrap();

        // Push two clean unique batches (Group -> Watch -> Skip) to enter Pass::Skip.
        for batch_i in 0..2usize {
            let base = (batch_i * 2_048) as u64;
            let clean_keys: Vec<i64> = (base..base + 2_048).map(|i| mix(i) as i64).collect();
            let clean_vals = vec![1.0f64; 2_048];
            let clean_cond = vec![1u8; 2_048];
            let cols = [
                fixed_col(&clean_keys, SqlType::LONG),
                fixed_col(&clean_vals, SqlType::DOUBLE),
                fixed_col(&clean_cond, SqlType::BOOLEAN),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: 2_048,
                tokens: Tokens::From(base),
                lasting: &[],
            };
            unsafe { driver.push(&grouping, &input) }.unwrap();
        }
        assert!(driver.is_skipping());

        // Now push a Pass::Skip batch with a CellError on row 5, where cond[5] == 0 (filtered out)!
        let bad_keys: Vec<i64> = (2_048..4_096u64).map(|i| mix(i) as i64).collect();
        let bad_vals = vec![2.0f64; 2_048];
        let mut cond = vec![1u8; 2_048];
        cond[5] = 0;
        let cell_err = CellError {
            row: 5,
            kind: ErrorKind::DivisionByZero as u16,
            position: 42,
            ..CellError::default()
        };
        let mut val_desc = fixed_col(&bad_vals, SqlType::DOUBLE);
        val_desc.errors = &raw const cell_err as u64;
        val_desc.error_count = 1;
        let cols_err = [
            fixed_col(&bad_keys, SqlType::LONG),
            val_desc,
            fixed_col(&cond, SqlType::BOOLEAN),
        ];
        let input_err = GroupInput {
            columns: &cols_err,
            rows: 2_048,
            tokens: Tokens::From(2_048),
            lasting: &[],
        };
        let p = unsafe { driver.push(&grouping, &input_err) }.unwrap();
        assert_eq!(
            p,
            Progress::NeedsInput,
            "filtered-out cell error must not fail"
        );

        // Now set cond[5] = 1 -> MUST return Progress::Failed with position 42!
        cond[5] = 1;
        let cols_err2 = [
            fixed_col(&bad_keys, SqlType::LONG),
            val_desc,
            fixed_col(&cond, SqlType::BOOLEAN),
        ];
        let input_err2 = GroupInput {
            columns: &cols_err2,
            rows: 2_048,
            tokens: Tokens::From(4_096),
            lasting: &[],
        };
        let p2 = unsafe { driver.push(&grouping, &input_err2) }.unwrap();
        assert_eq!(p2, Progress::Failed);
        assert_eq!(driver.failure().unwrap().position, 42);
        drop((driver, grouping, spec_f));
    }

    drop(inner_spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Verifies Wave 4A multi-level radix re-split (`>64K` groups per partition) with `arg_rows`
/// across normal `GroupReader`, `FusedTopN`, and `FusedOuterAgg`, including non-lasting VARCHAR
/// keys (mix of <=12B inline and >12B external) and `free_part`.
#[test]
fn arg_row_multilevel_radix_resplit_normal_topn_and_outer_agg() {
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();

    let total_keys = 150_000usize;
    let texts: Vec<String> = (0..total_keys)
        .map(|i| {
            if i % 2 == 0 {
                format!("s{i:07}") // 8B inline
            } else {
                format!("long_resplit_key_{i:07}") // 24B external
            }
        })
        .collect();
    let entries: Vec<[u64; 2]> = texts
        .iter()
        .map(|s| [(s.len() as u64) << 4 | 2, s.as_ptr() as u64])
        .collect();
    let vals: Vec<f64> = (0..total_keys).map(|i| (i % 13) as f64 + 1.0).collect();
    let expected_sum: f64 = vals.iter().sum::<f64>() * 2.0;

    let calls = [
        call(
            Function::Sum,
            &[(1, SqlType::DOUBLE)],
            SqlType::DOUBLE,
            None,
            0,
        ),
        call(
            Function::Min,
            &[(1, SqlType::DOUBLE)],
            SqlType::DOUBLE,
            None,
            0,
        ),
        call(
            Function::Max,
            &[(1, SqlType::DOUBLE)],
            SqlType::DOUBLE,
            None,
            0,
        ),
        call(
            Function::Avg,
            &[(1, SqlType::DOUBLE)],
            SqlType::DOUBLE,
            None,
            0,
        ),
    ];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::VARCHAR)], &calls, alloc).unwrap(),
        alloc,
    );
    assert!(spec.arg_row_size().is_some());

    // 1. Normal mode: verify re-split creates >2 sub-partitions, exact results, and free_part.
    {
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, alloc).unwrap();
        grouping.partitioning = Partitioning { prior_bits: 0, bits: 1 };
        grouping.limits = aggressive_skip_limits(1 << 24);
        let mut d0 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
        for driver in [&mut d0, &mut d1] {
            for start in (0..total_keys).step_by(BATCH_ROWS) {
                let len = BATCH_ROWS.min(total_keys - start);
                let cols = [
                    ColumnDesc {
                        layout: layout::VARCHAR_SLICE,
                        ty: SqlType::VARCHAR.code(),
                        aux: entries[start..].as_ptr() as u64,
                        aux_size: (len * 16) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                    fixed_col(&vals[start..start + len], SqlType::DOUBLE),
                ];
                let input = GroupInput {
                    columns: &cols,
                    rows: len,
                    tokens: Tokens::From(start as u64),
                    lasting: &[0, 0],
                };
                unsafe { driver.push(&grouping, &input) }.unwrap();
            }
            assert!(driver.is_skipping());
            grouping.finish(driver).unwrap();
        }
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                grouping.merge(&mut d0, task).unwrap();
            }
        }
        assert_eq!(grouping.count().unwrap(), total_keys);
        let parts = grouping.parts().unwrap();
        assert!(
            parts > 2,
            "expected re-split >2 sub-partitions, got {parts}"
        );

        let mut reader = GroupReader::new(Arc::clone(&spec), None, alloc).unwrap();
        let mut out = RowBatch::new(alloc);
        let mut read_rows = 0usize;
        let mut read_sum = 0.0f64;
        for part in 0..parts {
            reader.begin(part);
            loop {
                let p = unsafe { reader.next(&grouping, &mut out) }.unwrap();
                let n = out.rows();
                if n > 0 {
                    let sum_ptr = out.columns()[1].data as *const f64;
                    let avg_ptr = out.columns()[4].data as *const f64;
                    for r in 0..n {
                        let s = unsafe { *sum_ptr.add(r) };
                        let a = unsafe { *avg_ptr.add(r) };
                        assert!((s - 2.0 * a).abs() < 1e-9);
                        read_sum += s;
                    }
                    read_rows += n;
                }
                if p == Progress::NeedsInput {
                    break;
                }
            }
            unsafe { grouping.free_part(part) }.unwrap();
        }
        assert_eq!(read_rows, total_keys);
        assert!((read_sum - expected_sum).abs() < 1e-6);
        assert_eq!(grouping.part_bytes().unwrap(), 0);
        drop((out, reader, d0, d1, grouping));
    }

    // 2. FusedTopN + resplit with arg_rows.
    {
        let sort_keys = [
            KeyDesc {
                column: 1,
                ty: SqlType::DOUBLE.code(),
                flags: key_flags::DESC,
                symbol_count: 0,
            },
            KeyDesc {
                column: 0,
                ty: SqlType::VARCHAR.code(),
                flags: 0,
                symbol_count: 0,
            },
        ];
        let dicts = [0u64; 2];
        let out_cols = [
            TypedColumn { column: 0, ty: SqlType::VARCHAR.code() },
            TypedColumn { column: 1, ty: SqlType::DOUBLE.code() },
        ];
        let order_spec = order_by::Spec {
            keys: &sort_keys,
            dictionaries: &dicts,
            columns: &out_cols,
            locator: None,
            has_ids: false,
            tie_mask: 0,
            is_reversed: false,
            limit: Limit { rows: 5, is_first: true, is_presorted: false },
            skip_first: 0,
            skip_last: 0,
            drivers: 2,
            expected_rows: 0,
        };
        let mut topn =
            unsafe { Grouping::new_topn(Arc::clone(&spec), &order_spec, &[0; 5], 2, 0, 0, alloc) }
                .unwrap();
        topn.partitioning = Partitioning { prior_bits: 0, bits: 1 };
        topn.limits = aggressive_skip_limits(1 << 24);
        let mut d0 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
        for driver in [&mut d0, &mut d1] {
            for start in (0..total_keys).step_by(BATCH_ROWS) {
                let len = BATCH_ROWS.min(total_keys - start);
                let cols = [
                    ColumnDesc {
                        layout: layout::VARCHAR_SLICE,
                        ty: SqlType::VARCHAR.code(),
                        aux: entries[start..].as_ptr() as u64,
                        aux_size: (len * 16) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                    fixed_col(&vals[start..start + len], SqlType::DOUBLE),
                ];
                let input = GroupInput {
                    columns: &cols,
                    rows: len,
                    tokens: Tokens::From(start as u64),
                    lasting: &[0, 0],
                };
                unsafe { driver.push(&topn, &input) }.unwrap();
            }
            topn.finish(driver).unwrap();
        }
        loop {
            let tasks = topn.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                topn.merge_worker(&mut d0, task, task % 2).unwrap();
            }
        }
        assert_eq!(topn.count().unwrap(), total_keys);
        assert_eq!(topn.topn_rows().unwrap(), 5);
        let mut out = RowBatch::new(alloc);
        topn.topn_read(0, 5, &mut out).unwrap();
        let decoded = read(out.columns(), out.rows());
        for row in decoded {
            let s = f64::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
            assert_eq!(s, 26.0); // max val is 13.0 * 2 drivers = 26.0
        }
        drop((out, d0, d1, topn));
    }

    // 3. FusedOuterAgg + resplit with arg_rows.
    {
        let outer_spec = shared_spec(
            GroupSpec::new(
                &[],
                &[
                    call(
                        Function::Sum,
                        &[(1, SqlType::DOUBLE)],
                        SqlType::DOUBLE,
                        None,
                        0,
                    ),
                    call(Function::CountStar, &[], SqlType::LONG, None, 0),
                ],
                alloc,
            )
            .unwrap(),
            alloc,
        );
        let mut outer = unsafe {
            Grouping::new_outer_agg(
                Arc::clone(&spec),
                Arc::clone(&outer_spec),
                &[],
                &[0; 5],
                2,
                0,
                0,
                alloc,
            )
        }
        .unwrap();
        outer.partitioning = Partitioning { prior_bits: 0, bits: 1 };
        outer.limits = aggressive_skip_limits(1 << 24);
        let mut d0 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
        for driver in [&mut d0, &mut d1] {
            for start in (0..total_keys).step_by(BATCH_ROWS) {
                let len = BATCH_ROWS.min(total_keys - start);
                let cols = [
                    ColumnDesc {
                        layout: layout::VARCHAR_SLICE,
                        ty: SqlType::VARCHAR.code(),
                        aux: entries[start..].as_ptr() as u64,
                        aux_size: (len * 16) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                    fixed_col(&vals[start..start + len], SqlType::DOUBLE),
                ];
                let input = GroupInput {
                    columns: &cols,
                    rows: len,
                    tokens: Tokens::From(start as u64),
                    lasting: &[0, 0],
                };
                unsafe { driver.push(&outer, &input) }.unwrap();
            }
            outer.finish(driver).unwrap();
        }
        loop {
            let tasks = outer.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                outer.merge_worker(&mut d0, task, task % 2).unwrap();
            }
        }
        let mut out = RowBatch::new(alloc);
        outer.outer_read(&mut out).unwrap();
        let decoded = read(out.columns(), out.rows());
        assert_eq!(decoded.len(), 1);
        let got_sum = f64::from_le_bytes(
            decoded[0][0]
                .as_ref()
                .unwrap()
                .as_slice()
                .try_into()
                .unwrap(),
        );
        let got_cnt = i64::from_le_bytes(
            decoded[0][1]
                .as_ref()
                .unwrap()
                .as_slice()
                .try_into()
                .unwrap(),
        );
        assert!((got_sum - expected_sum).abs() < 1e-6);
        assert_eq!(got_cnt, total_keys as i64);
        drop((out, d0, d1, outer, outer_spec));
    }

    drop(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Verifies S4 bounded `push_step` / `resume_compact` yields `Progress::NotDone` BOTH mid-partition
/// inside a large arg-row merge (>65,536 rows in partition 0) AND between partitions, resumes to
/// exact parity with single-shot execution, and drops/renews cleanly mid-step with zero leaks.
#[test]
fn arg_row_s4_bounded_resume_mid_arg_merge_and_compact() {
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();

    let calls = [
        call(
            Function::Sum,
            &[(1, SqlType::DOUBLE)],
            SqlType::DOUBLE,
            None,
            0,
        ),
        call(
            Function::Min,
            &[(1, SqlType::DOUBLE)],
            SqlType::DOUBLE,
            None,
            0,
        ),
        call(
            Function::Max,
            &[(1, SqlType::DOUBLE)],
            SqlType::DOUBLE,
            None,
            0,
        ),
        call(
            Function::Avg,
            &[(1, SqlType::DOUBLE)],
            SqlType::DOUBLE,
            None,
            0,
        ),
    ];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG)], &calls, alloc).unwrap(),
        alloc,
    );
    assert_eq!(spec.arg_row_size(), Some(16));

    // 160_000 rows over 10_000 keys with `bits = 1` (2 partitions -> ~80_000 arg rows per
    // partition, > COMPACT_STEP_ROWS = 65_536) and `compacted_rows = 150_000`:
    // `Sample` with cap 64 finishes quickly on 10_000 keys so the driver stays in `Pass::Skip`
    // accumulating ~160_000 arg rows; partition 0 has ~5_000 distinct keys out of ~80_000 rows
    // (<< 25% new, so compaction does NOT abort) AND yields mid-partition inside partition 0's
    // arg-row merge AND again before partition 1!
    let n_rows = 160_000usize;
    let n_groups = 10_000usize;
    let keys: Vec<i64> = (0..n_rows)
        .map(|r| mix((r % n_groups) as u64) as i64)
        .collect();
    let vals: Vec<f64> = (0..n_rows).map(|r| (r % 29) as f64 + 0.5).collect();

    let mut expected: HashMap<i64, (f64, i64, f64, f64)> = HashMap::new();
    for (&k, &v) in keys.iter().zip(&vals) {
        let e = expected
            .entry(k)
            .or_insert((0.0, 0, f64::INFINITY, f64::NEG_INFINITY));
        e.0 += v;
        e.1 += 1;
        e.2 = e.2.min(v);
        e.3 = e.3.max(v);
    }

    let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, alloc).unwrap();
    grouping.partitioning = Partitioning { prior_bits: 0, bits: 1 };
    grouping.limits = Limits {
        run_groups: 32,
        watched_groups: 64,
        max_groups: 64,
        watched_rows: 128,
        skipped_rows: 1 << 22,
        compacted_rows: 150_000,
    };

    let mut driver = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
    let mut not_done_yields = 0usize;
    let cols_all = [
        fixed_col(&keys, SqlType::LONG),
        fixed_col(&vals, SqlType::DOUBLE),
    ];
    let input_all = GroupInput {
        columns: &cols_all,
        rows: n_rows,
        tokens: Tokens::From(0),
        lasting: &[],
    };
    loop {
        let p = unsafe { driver.push_step(&grouping, &input_all) }.unwrap();
        if p == Progress::NotDone {
            not_done_yields += 1;
        } else {
            assert_eq!(p, Progress::NeedsInput);
            break;
        }
    }
    // 160_000 rows / 65_536 quantum -> MUST yield at least twice (mid-partition 0 + partition 1)!
    assert!(
        not_done_yields >= 2,
        "expected >=2 bounded NotDone yields mid-arg-row compaction, got {not_done_yields}"
    );

    // Also test aborting (drop AND renew) immediately after the first mid-partition NotDone yield!
    {
        let mut d_abort = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
        let p = unsafe { d_abort.push_step(&grouping, &input_all) }.unwrap();
        assert_eq!(p, Progress::NotDone);
        drop(d_abort);

        let mut d_renew = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
        let p = unsafe { d_renew.push_step(&grouping, &input_all) }.unwrap();
        assert_eq!(p, Progress::NotDone);
        let mut g_tmp = Grouping::new(Arc::clone(&spec), 2, 0, 0, alloc).unwrap();
        let mut excess = Excess::new(usize::MAX);
        d_renew.renew(&mut g_tmp, &mut excess);
        drop((d_renew, g_tmp));

        // Calling `finish()` while paused mid-partition compaction must error cleanly instead of
        // silently discarding rows moved into `merger.input`, with zero RSS leak.
        let mut d_mid = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
        let p = unsafe { d_mid.push_step(&grouping, &input_all) }.unwrap();
        assert_eq!(p, Progress::NotDone);
        let err = grouping
            .finish(&mut d_mid)
            .expect_err("finish mid-partition compaction must error");
        assert!(
            err.message().contains("mid-partition compaction"),
            "unexpected finish error: {}",
            err.message()
        );
        drop(d_mid);
    }

    let mut drivers = [driver];
    let rows = finish_and_read_all(&grouping, &spec, &mut drivers, alloc);
    assert_eq!(rows.len(), n_groups);
    for row in rows {
        let k = i64::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
        let (exp_sum, exp_cnt, exp_min, exp_max) = expected[&k];
        let sum = f64::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
        let min = f64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
        let max = f64::from_le_bytes(row[3].as_ref().unwrap().as_slice().try_into().unwrap());
        let avg = f64::from_le_bytes(row[4].as_ref().unwrap().as_slice().try_into().unwrap());
        assert!((sum - exp_sum).abs() < 1e-8);
        assert_eq!(min, exp_min);
        assert_eq!(max, exp_max);
        assert!((avg - exp_sum / exp_cnt as f64).abs() < 1e-8);
    }

    drop((drivers, grouping, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Verifies tight `MemoryTracker` OOM safety across `arg_partitions.place`, `arg_rows` compaction,
/// and `arg_rows` partition merge: asserts clean `Err`, zero RSS leaks, and clean `renew()` reuse.
#[test]
fn arg_row_tight_memory_tracker_oom_zero_leaks_and_renew() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    let alloc = &tas.allocator();

    let calls = [
        call(
            Function::Sum,
            &[(1, SqlType::DOUBLE)],
            SqlType::DOUBLE,
            None,
            0,
        ),
        call(
            Function::Min,
            &[(1, SqlType::DOUBLE)],
            SqlType::DOUBLE,
            None,
            0,
        ),
        call(
            Function::Max,
            &[(1, SqlType::DOUBLE)],
            SqlType::DOUBLE,
            None,
            0,
        ),
        call(
            Function::Avg,
            &[(1, SqlType::DOUBLE)],
            SqlType::DOUBLE,
            None,
            0,
        ),
    ];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::VARCHAR)], &calls, alloc).unwrap(),
        alloc,
    );
    assert!(spec.arg_row_size().is_some());

    let n_rows = 12_000usize;
    let texts: Vec<String> = (0..n_rows)
        .map(|i| format!("oom_test_key_{:07}_payload", i % 4_000))
        .collect();
    let entries: Vec<[u64; 2]> = texts
        .iter()
        .map(|s| [(s.len() as u64) << 4 | 2, s.as_ptr() as u64])
        .collect();
    let vals: Vec<f64> = (0..n_rows).map(|i| (i % 17) as f64 + 1.0).collect();

    let run_with_limit = |limit: usize| -> Result<usize, ()> {
        tas.set_tracker_limit(limit);
        let res = (|| -> crate::kernel::error::KernelResult<usize> {
            let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, alloc)?;
            grouping.limits = aggressive_skip_limits(4_096);
            let mut d0 = GroupDriver::new(Arc::clone(&spec), alloc)?;
            let mut d1 = GroupDriver::new(Arc::clone(&spec), alloc)?;
            for (b, start) in (0..n_rows).step_by(BATCH_ROWS).enumerate() {
                let len = BATCH_ROWS.min(n_rows - start);
                let cols = [
                    ColumnDesc {
                        layout: layout::VARCHAR_SLICE,
                        ty: SqlType::VARCHAR.code(),
                        aux: entries[start..].as_ptr() as u64,
                        aux_size: (len * 16) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                    fixed_col(&vals[start..start + len], SqlType::DOUBLE),
                ];
                let input = GroupInput {
                    columns: &cols,
                    rows: len,
                    tokens: Tokens::From(start as u64),
                    lasting: &[0, 0],
                };
                let drv = if b % 2 == 0 { &mut d0 } else { &mut d1 };
                unsafe { drv.push(&grouping, &input) }?;
            }
            grouping.finish(&mut d0)?;
            grouping.finish(&mut d1)?;
            loop {
                let tasks = grouping.next_round()?;
                if tasks == 0 {
                    break;
                }
                for task in 0..tasks {
                    grouping.merge(&mut d0, task)?;
                }
            }
            let count = grouping.count()?;
            // Verify renew works cleanly after completion.
            let mut excess = Excess::new(0);
            grouping.renew(2, &mut excess);
            d0.renew(&mut grouping, &mut excess);
            d1.renew(&mut grouping, &mut excess);
            Ok(count)
        })();
        tas.set_tracker_limit(0);
        match res {
            Ok(c) => Ok(c),
            Err(e) => {
                assert!(e.is_out_of_memory(), "expected OOM error, got: {e}");
                Err(())
            }
        }
    };

    // Sweep tight tracker limits across arg_partitions placement, compaction, and merge phases.
    let base_used = tas.tracker_used();
    let mut saw_oom = false;
    let mut saw_ok = false;
    for extra_kb in [16usize, 64, 128, 256, 512, 1_024, 2_048, 8_192] {
        match run_with_limit(base_used + (extra_kb << 10)) {
            Ok(count) => {
                assert_eq!(count, 4_000);
                saw_ok = true;
            }
            Err(()) => {
                saw_oom = true;
            }
        }
        assert_eq!(
            tas.tracker_used(),
            base_used,
            "memory leak after tracker limit {} KiB",
            extra_kb
        );
    }
    assert!(saw_oom, "expected at least one tight limit to trigger OOM");
    assert!(saw_ok, "expected generous limit to succeed");

    drop(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Verifies `Step::GroupPush` (`NativeRun` tail fusion) feeds `Pass::Skip` arg rows and merges
/// cleanly with exact parity against plain reference aggregation and zero RSS leaks.
#[test]
fn arg_row_pipeline_group_push_tail_fusion() {
    use crate::kernel::error::{KernelError, KernelResult};
    use crate::kernel::expr::output::Lifetime;
    use crate::kernel::expr::tests::{state as expr_state, Writer as ExprWriter};
    use crate::kernel::pipeline::{Pipeline, Sizing, Step, Use};
    use crate::kernel::row_store::RowBatch;
    use std::collections::BTreeMap;

    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();

    let total_rows = 200_000usize;
    let mut keys = Vec::with_capacity(total_rows);
    let mut vals = Vec::with_capacity(total_rows);
    let mut pass = Vec::with_capacity(total_rows);
    let mut expected: BTreeMap<i64, (i64, i64, i64, i64)> = BTreeMap::new();
    for i in 0..total_rows {
        // High cardinality pseudo-random keys so >90% are unseen and local table abandons to Pass::Skip.
        let k = (mix(i as u64) % 500_000) as i64;
        let v = ((i as i64) % 1_000) - 500;
        let keep = (i % 2) == 0;
        keys.push(k);
        vals.push(v);
        pass.push(u8::from(keep));
        if keep {
            let doubled = v * 2;
            let e = expected.entry(k).or_insert((0, 0, i64::MAX, i64::MIN));
            e.0 += doubled;
            e.1 += 1;
            e.2 = e.2.min(doubled);
            e.3 = e.3.max(doubled);
        }
    }

    let mut fw = ExprWriter::default();
    let f_col = fw.column(2, SqlType::BOOLEAN);
    fw.root(f_col);
    let mut flt_state = expr_state(&fw, &tas);
    flt_state.open().unwrap();

    let mut pw = ExprWriter::default();
    let p_c1 = pw.column(1, SqlType::LONG);
    let two = pw.constant(SqlType::LONG, &2i64.to_le_bytes());
    let mul = pw.call("MUL_LONG", SqlType::LONG, &[p_c1, two]);
    pw.root(mul);
    let mut proj_state = expr_state(&pw, &tas);
    proj_state.open().unwrap();
    let proj_cols = [0i32, !0i32];

    let args = [(1u32, SqlType::LONG)];
    let calls = [
        call(Function::Sum, &args, SqlType::LONG, None, 0),
        call(Function::CountStar, &[], SqlType::LONG, None, 0),
        call(Function::Min, &args, SqlType::LONG, None, 0),
        call(Function::Max, &args, SqlType::LONG, None, 0),
        call(Function::Avg, &args, SqlType::DOUBLE, None, 0),
    ];
    let spec = shared_spec(
        GroupSpec::new(&[(0u32, SqlType::LONG)], &calls, alloc).unwrap(),
        alloc,
    );
    assert!(spec.arg_row_size().is_some());

    let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, alloc).unwrap();
    let mut driver = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
    let mut pipeline = Pipeline::new(alloc);
    let mut target = RowBatch::new(alloc);
    let flt_ptr = &raw mut flt_state;
    let proj_ptr = &raw mut proj_state;
    let grp_ptr = &raw const grouping;
    let drv_ptr = &raw mut driver;
    let lasting = [0u8, 0u8];

    let cols = [
        fixed_col(&keys, SqlType::LONG),
        fixed_col(&vals, SqlType::LONG),
        fixed_col(&pass, SqlType::BOOLEAN),
    ];
    let mut step = |at: usize| -> KernelResult<Step<'_>> {
        match at {
            0 => Ok(Step::Filter { state: unsafe { &mut *flt_ptr }, share: 0 }),
            1 => Ok(Step::Project {
                state: Some(unsafe { &mut *proj_ptr }),
                share: 0,
                columns: &proj_cols,
            }),
            2 => Ok(Step::GroupPush {
                grouping: unsafe { &*grp_ptr },
                driver: unsafe { &mut *drv_ptr },
                lasting: &lasting,
                first_token: 0,
                is_backward: false,
            }),
            _ => Err(KernelError::invalid("unexpected step")),
        }
    };

    unsafe { pipeline.begin(&cols, total_rows, 3, Sizing { bytes: 0, is_first: true }) }.unwrap();
    loop {
        let p = unsafe {
            pipeline.next(
                &mut step,
                Use { lifetime: Lifetime::Batch, rows: usize::MAX },
                &mut target,
            )
        }
        .unwrap();
        assert_eq!(target.rows(), 0);
        if p == Progress::NeedsInput {
            break;
        }
    }
    assert_eq!(pipeline.group_pushed_rows(), (total_rows / 2) as u64);
    assert!(
        driver.is_skipping(),
        "Step::GroupPush should abandon local table into Pass::Skip arg rows"
    );

    let mut drivers = [driver];
    let rows = finish_and_read_all(&grouping, &spec, &mut drivers, alloc);
    assert_eq!(rows.len(), expected.len());
    for row in rows {
        let k = i64::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
        let (esum, ecnt, emin, emax) = *expected.get(&k).expect("unexpected key");
        let sum = i64::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
        let cnt = i64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
        let min = i64::from_le_bytes(row[3].as_ref().unwrap().as_slice().try_into().unwrap());
        let max = i64::from_le_bytes(row[4].as_ref().unwrap().as_slice().try_into().unwrap());
        let avg = f64::from_le_bytes(row[5].as_ref().unwrap().as_slice().try_into().unwrap());
        assert_eq!((sum, cnt, min, max), (esum, ecnt, emin, emax));
        assert!((avg - esum as f64 / ecnt as f64).abs() < 1e-9);
    }

    let mut excess = Excess::new(0);
    grouping.renew(1, &mut excess);
    drivers[0].renew(&mut grouping, &mut excess);
    drop((
        target, pipeline, flt_state, proj_state, drivers, grouping, spec,
    ));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Verifies `Merging::renew(&mut Excess::new(0))` preserves `ArgMergeWork.args` across cached-plan
/// reuse, full `Grouping::renew` runs a second query over different data cleanly, and
/// `Grouping::renew_topn` recovers and executes cleanly after a merge-phase `CellError`.
#[test]
fn arg_row_renew_reuse_second_execution_and_topn_after_error() {
    use crate::kernel::agg::heap::Heap;
    use crate::kernel::group::table::{Groups, Merging};
    use crate::kernel::lists::Renew;
    use crate::kernel::simd::Tier;
    use std::collections::HashMap;

    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();

    let calls = [
        call(
            Function::Sum,
            &[(1, SqlType::DOUBLE)],
            SqlType::DOUBLE,
            None,
            0,
        ),
        call(
            Function::Min,
            &[(1, SqlType::DOUBLE)],
            SqlType::DOUBLE,
            None,
            0,
        ),
        call(
            Function::Max,
            &[(1, SqlType::DOUBLE)],
            SqlType::DOUBLE,
            None,
            0,
        ),
        call(
            Function::Avg,
            &[(1, SqlType::DOUBLE)],
            SqlType::DOUBLE,
            None,
            0,
        ),
    ];
    let spec = shared_spec(
        GroupSpec::new(&[(0, SqlType::LONG)], &calls, alloc).unwrap(),
        alloc,
    );
    let arg_row = spec.arg_row.as_ref().expect("eligible for arg rows");

    // 1. Direct `Merging::renew(&mut Excess::new(0))` -> second `merge_arg_chunk` call!
    {
        let mut work = Merging::new(&spec, alloc);
        let mut groups = Groups::new(&spec, Tier::detect(), alloc).unwrap();
        let mut heaps: Vec<Heap> = (0..calls.len()).map(|_| Heap::new(alloc.clone())).collect();
        let mut raw_rows = [[0u64; 2]; 32];
        for (i, slot) in raw_rows.iter_mut().enumerate() {
            slot[0] = (i % 8) as u64;
            slot[1] = ((i as f64) + 1.0).to_bits();
        }
        unsafe {
            groups
                .merge_arg_chunk(
                    &spec,
                    arg_row,
                    raw_rows.as_ptr() as u64,
                    raw_rows.len(),
                    false,
                    &mut work,
                    &mut heaps,
                )
                .unwrap();
        }
        assert_eq!(groups.len(), 8);

        // Renew with `Excess::new(0)` so `work.arg_work` stays `Some(...)` (cached-plan reuse).
        work.renew(&mut Excess::new(0));
        let mut groups2 = Groups::new(&spec, Tier::detect(), alloc).unwrap();
        let mut heaps2: Vec<Heap> = (0..calls.len()).map(|_| Heap::new(alloc.clone())).collect();
        for (i, slot) in raw_rows.iter_mut().enumerate() {
            slot[0] = (100 + (i % 4)) as u64;
            slot[1] = 10.0f64.to_bits();
        }
        unsafe {
            groups2
                .merge_arg_chunk(
                    &spec,
                    arg_row,
                    raw_rows.as_ptr() as u64,
                    raw_rows.len(),
                    false,
                    &mut work,
                    &mut heaps2,
                )
                .unwrap();
        }
        assert_eq!(groups2.len(), 4);
        drop((heaps2, groups2, heaps, groups, work));
    }

    // 2. Full `Grouping::renew` with `Excess::new(0)` followed by a second Pass::Skip execution!
    {
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, alloc).unwrap();
        grouping.partitioning = Partitioning { prior_bits: 0, bits: 2 };
        grouping.limits = Limits {
            run_groups: 64,
            watched_groups: 64,
            watched_rows: 128,
            max_groups: 64,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        let mut drivers = [
            GroupDriver::new(Arc::clone(&spec), alloc).unwrap(),
            GroupDriver::new(Arc::clone(&spec), alloc).unwrap(),
        ];
        for exec_round in 0..2usize {
            let n_rows = 12_000usize;
            let key_base = (exec_round as i64) * 100_000;
            // First 4_096 rows per driver (8_192 total) are unique so `Watch` enters `Pass::Skip`,
            // followed by a mix of unique keys and duplicates hitting existing groups.
            let keys: Vec<i64> = (0..n_rows)
                .map(|r| {
                    if r < 8_192 {
                        key_base + r as i64
                    } else if r.is_multiple_of(3) {
                        key_base + (r % 2_000) as i64
                    } else {
                        key_base + r as i64
                    }
                })
                .collect();
            let vals: Vec<f64> = (0..n_rows)
                .map(|r| ((r % 37) as f64) + (exec_round as f64) * 5.0)
                .collect();
            let mut expected: HashMap<i64, (f64, i64, f64, f64)> = HashMap::new();
            for (&k, &v) in keys.iter().zip(&vals) {
                let e = expected
                    .entry(k)
                    .or_insert((0.0, 0, f64::INFINITY, f64::NEG_INFINITY));
                e.0 += v;
                e.1 += 1;
                e.2 = e.2.min(v);
                e.3 = e.3.max(v);
            }
            let mut saw_skip = false;
            for (b, start) in (0..n_rows).step_by(BATCH_ROWS).enumerate() {
                let len = BATCH_ROWS.min(n_rows - start);
                let cols = [
                    fixed_col(&keys[start..start + len], SqlType::LONG),
                    fixed_col(&vals[start..start + len], SqlType::DOUBLE),
                ];
                let input = GroupInput {
                    columns: &cols,
                    rows: len,
                    tokens: Tokens::From(start as u64),
                    lasting: &[],
                };
                unsafe { drivers[b % 2].push(&grouping, &input) }.unwrap();
                saw_skip |= drivers[b % 2].is_skipping();
            }
            assert!(
                saw_skip,
                "round {exec_round} must spill into Pass::Skip arg rows"
            );
            let rows = finish_and_read_all(&grouping, &spec, &mut drivers, alloc);
            assert_eq!(rows.len(), expected.len());
            for row in rows {
                let k = i64::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
                let (es, ec, emin, emax) = expected[&k];
                let s = f64::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
                let mn =
                    f64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
                let mx =
                    f64::from_le_bytes(row[3].as_ref().unwrap().as_slice().try_into().unwrap());
                let av =
                    f64::from_le_bytes(row[4].as_ref().unwrap().as_slice().try_into().unwrap());
                assert!((s - es).abs() < 1e-8);
                assert_eq!(mn, emin);
                assert_eq!(mx, emax);
                assert!((av - es / ec as f64).abs() < 1e-8);
            }
            // Renew with `Excess::new(0)` between round 0 and round 1 to test full cached reuse.
            let mut excess = Excess::new(0);
            grouping.renew(2, &mut excess);
            grouping.limits = Limits {
                run_groups: 64,
                watched_groups: 64,
                watched_rows: 128,
                max_groups: 64,
                skipped_rows: 1 << 20,
                compacted_rows: 1 << 20,
            };
            for d in &mut drivers {
                d.renew(&mut grouping, &mut excess);
            }
        }
        drop((drivers, grouping));
    }

    // 3. `FusedTopN` `renew_topn` + second execution after a merge-phase DECIMAL256 overflow!
    {
        let err_pos = 19i32;
        let dec256 = SqlType::decimal(76, 0);
        let dec_arg = [(1, dec256)];
        let dec_params = [err_pos as i64];
        let dec_calls = [
            AggregateCall {
                function: Function::Sum,
                args: &dec_arg,
                result: dec256,
                params: &dec_params,
                condition: None,
                position: err_pos,
            },
            call(Function::CountStar, &[], SqlType::LONG, None, 0),
            call(Function::Min, &dec_arg, dec256, None, 0),
        ];
        let dec_spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG)], &dec_calls, alloc).unwrap(),
            alloc,
        );
        assert!(dec_spec.arg_row_size().is_some());
        let sort_keys = [KeyDesc {
            column: 1,
            ty: dec256.code(),
            flags: key_flags::DESC,
            symbol_count: 0,
        }];
        let dicts = [0u64];
        let out_cols = [
            TypedColumn { column: 0, ty: SqlType::LONG.code() },
            TypedColumn { column: 1, ty: dec256.code() },
            TypedColumn { column: 2, ty: SqlType::LONG.code() },
            TypedColumn { column: 3, ty: dec256.code() },
        ];
        let order_spec = order_by::Spec {
            keys: &sort_keys,
            dictionaries: &dicts,
            columns: &out_cols,
            locator: None,
            has_ids: false,
            tie_mask: 0,
            is_reversed: false,
            limit: Limit { rows: 5, is_first: true, is_presorted: false },
            skip_first: 0,
            skip_last: 0,
            drivers: 2,
            expected_rows: 0,
        };
        let col_dicts = [0u64; 4];
        let mut topn = unsafe {
            Grouping::new_topn(
                Arc::clone(&dec_spec),
                &order_spec,
                &col_dicts,
                2,
                0,
                0,
                alloc,
            )
        }
        .unwrap();
        topn.limits = aggressive_skip_limits(1 << 20);
        let mut d0 = GroupDriver::new(Arc::clone(&dec_spec), alloc).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&dec_spec), alloc).unwrap();

        // Execution 1: trigger overflow on merge of DECIMAL256 arg rows.
        let n_rows = 24_000usize;
        let mut keys_err = Vec::with_capacity(n_rows);
        let mut vals_err = Vec::with_capacity(n_rows);
        for r in 0..n_rows {
            keys_err.push(r as i64);
            vals_err.push([0u64, 0, 0, 1]);
        }
        // Place overflowing group at key `n_rows - 2` so it lands inside ORDER BY key DESC LIMIT 5!
        let overflow_key = n_rows - 2;
        keys_err[n_rows - 1] = overflow_key as i64;
        let huge_dec256 = [0x1000_0000_0000_0000u64, 0, 0, 0];
        vals_err[overflow_key] = huge_dec256;
        vals_err[n_rows - 1] = huge_dec256;
        for (b, start) in (0..n_rows).step_by(BATCH_ROWS).enumerate() {
            let len = BATCH_ROWS.min(n_rows - start);
            let cols = [
                fixed_col(&keys_err[start..start + len], SqlType::LONG),
                fixed_col(&vals_err[start..start + len], dec256),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: len,
                tokens: Tokens::From(start as u64),
                lasting: &[],
            };
            let drv = if b % 2 == 0 { &mut d0 } else { &mut d1 };
            unsafe { drv.push(&topn, &input) }.unwrap();
        }
        topn.finish(&mut d0).unwrap();
        topn.finish(&mut d1).unwrap();
        let mut saw_failed = false;
        loop {
            match topn.next_round_step().unwrap() {
                RoundStep::NotDone => continue,
                RoundStep::CellFailed => {
                    saw_failed = true;
                    break;
                }
                RoundStep::Tasks(0) => break,
                RoundStep::Tasks(tasks) => {
                    for task in 0..tasks {
                        let drv = if task % 2 == 0 { &mut d0 } else { &mut d1 };
                        let _ = topn.merge_worker(drv, task, task % 2).unwrap();
                    }
                }
            }
        }
        assert!(saw_failed);
        let err = unsafe {
            *topn
                .fused_failure()
                .unwrap()
                .expect("expected fused CellError")
        };
        assert_eq!(err.position, err_pos);

        // Renew `FusedTopN` with `Excess::new(0)` and run a valid second execution!
        let mut excess = Excess::new(0);
        unsafe { topn.renew_topn(2, &mut excess, &order_spec, &col_dicts) }.unwrap();
        topn.limits = aggressive_skip_limits(1 << 20);
        d0.renew(&mut topn, &mut excess);
        d1.renew(&mut topn, &mut excess);
        assert!(topn.fused_failure().unwrap().is_none());

        let n_ok = 24_000usize;
        let keys_ok: Vec<i64> = (0..n_ok).map(|r| (r % 12_000) as i64).collect();
        let vals_ok: Vec<[u64; 4]> = keys_ok
            .iter()
            .map(|&k| [0u64, 0, 0, (k + 1) as u64])
            .collect();
        let mut saw_skip_ok = false;
        for (b, start) in (0..n_ok).step_by(BATCH_ROWS).enumerate() {
            let len = BATCH_ROWS.min(n_ok - start);
            let cols = [
                fixed_col(&keys_ok[start..start + len], SqlType::LONG),
                fixed_col(&vals_ok[start..start + len], dec256),
            ];
            let input = GroupInput {
                columns: &cols,
                rows: len,
                tokens: Tokens::From(start as u64),
                lasting: &[],
            };
            let drv = if b % 2 == 0 { &mut d0 } else { &mut d1 };
            unsafe { drv.push(&topn, &input) }.unwrap();
            saw_skip_ok |= drv.is_skipping();
        }
        assert!(saw_skip_ok);
        topn.finish(&mut d0).unwrap();
        topn.finish(&mut d1).unwrap();
        loop {
            let tasks = topn.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                let drv = if task % 2 == 0 { &mut d0 } else { &mut d1 };
                topn.merge_worker(drv, task, task % 2).unwrap();
            }
        }
        assert!(topn.fused_failure().unwrap().is_none());
        let mut out = RowBatch::new(alloc);
        topn.topn_read(0, 5, &mut out).unwrap();
        let decoded = read(out.columns(), out.rows());
        assert_eq!(decoded.len(), 5);
        for (idx, row) in decoded.iter().enumerate() {
            let k = i64::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
            let cnt = i64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
            assert_eq!(k, 11_999 - idx as i64);
            assert_eq!(cnt, 2);
        }
        drop((out, d0, d1, topn, dec_spec));
    }

    drop(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Verifies special column layouts on `Pass::Skip` arg rows:
/// - `layout::ABSENT` as arg column, FILTER condition column, and key column;
/// - `layout::DICT` single-key `VARCHAR` dict key transitioning from dict cache to `Pass::Skip`
///   arg rows, plus fixed-width `layout::DICT` (`LONG`) arg column;
/// - `layout::ROW_ID` arg column;
/// - scalar/constant `layout::COMPACT` (`DECIMAL128`, `identity_step == 0`) through `Grouping`;
/// - 0-row batches and all-NULL / all-filtered-out groups on `Pass::Skip` arg rows.
#[test]
fn arg_row_special_layouts_absent_dict_rowid_and_compact_scalar() {
    use std::collections::HashMap;

    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();

    let fast_limits = Limits {
        run_groups: 64,
        watched_groups: 64,
        watched_rows: 128,
        max_groups: 64,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };

    // 1. `layout::ABSENT` arg + FILTER condition + `layout::ROW_ID` arg + scalar `layout::COMPACT`
    //    DECIMAL128 + 0-row batches interleaved during `Pass::Skip`.
    {
        let dec128 = SqlType::decimal(30, 0);
        let dec256_res = SqlType::decimal(50, 0);
        let dec128_arg = [(3, dec128)];
        let calls = [
            // col 1: ABSENT LONG (all NULL)
            call(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None, 0),
            call(
                Function::Count,
                &[(1, SqlType::LONG)],
                SqlType::LONG,
                None,
                0,
            ),
            // col 2: ROW_ID LONG (unfiltered + filtered by col 4 ABSENT BOOLEAN -> all false!)
            call(Function::Sum, &[(2, SqlType::LONG)], SqlType::LONG, None, 0),
            call(Function::Min, &[(2, SqlType::LONG)], SqlType::LONG, None, 0),
            call(
                Function::Sum,
                &[(2, SqlType::LONG)],
                SqlType::LONG,
                Some(4),
                0,
            ),
            call(Function::CountStar, &[], SqlType::LONG, Some(4), 0),
            // col 3: scalar COMPACT DECIMAL128 (identity_step == 0)
            call(Function::Sum, &dec128_arg, dec256_res, None, 0),
            call(Function::CountStar, &[], SqlType::LONG, None, 0),
        ];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, alloc).unwrap(),
            alloc,
        );
        assert!(spec.arg_row_size().is_some());

        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, alloc).unwrap();
        grouping.partitioning = Partitioning { prior_bits: 0, bits: 2 };
        grouping.limits = fast_limits;
        let mut drivers = [
            GroupDriver::new(Arc::clone(&spec), alloc).unwrap(),
            GroupDriver::new(Arc::clone(&spec), alloc).unwrap(),
        ];

        let n_rows = 12_000usize;
        let keys: Vec<i64> = (0..n_rows)
            .map(|r| {
                if r < 8_192 || !r.is_multiple_of(3) {
                    r as i64
                } else {
                    (r % 2_000) as i64
                }
            })
            .collect();
        let compact_scalar = [7i64];
        let mut expected: HashMap<i64, (i64, i64, i64)> = HashMap::new();
        for (r, &k) in keys.iter().enumerate() {
            let rid = 1_000i64 + r as i64;
            let e = expected.entry(k).or_insert((0, i64::MAX, 0));
            e.0 += rid;
            e.1 = e.1.min(rid);
            e.2 += 1;
        }

        for (b, start) in (0..n_rows).step_by(BATCH_ROWS).enumerate() {
            let len = BATCH_ROWS.min(n_rows - start);
            let cols = [
                fixed_col(&keys[start..start + len], SqlType::LONG),
                ColumnDesc {
                    layout: layout::ABSENT,
                    ty: SqlType::LONG.code(),
                    ..ColumnDesc::default()
                },
                ColumnDesc {
                    layout: layout::ROW_ID,
                    ty: SqlType::LONG.code(),
                    data: 0,
                    aux: (1_000 + start) as u64,
                    identity_start: 0,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                ColumnDesc {
                    layout: layout::COMPACT,
                    ty: dec128.code(),
                    data: compact_scalar.as_ptr() as u64,
                    data_size: 8,
                    identity_start: 0,
                    identity_step: 0, // scalar compact constant!
                    ..ColumnDesc::default()
                },
                ColumnDesc {
                    layout: layout::ABSENT,
                    ty: SqlType::BOOLEAN.code(),
                    ..ColumnDesc::default()
                },
            ];
            let drv = &mut drivers[b % 2];
            // Interleave 0-row batch before pushing real rows (both before and during Pass::Skip).
            let empty_in = GroupInput {
                columns: &cols,
                rows: 0,
                tokens: Tokens::From(start as u64),
                lasting: &[],
            };
            unsafe { drv.push(&grouping, &empty_in) }.unwrap();
            let real_in = GroupInput {
                columns: &cols,
                rows: len,
                tokens: Tokens::From(start as u64),
                lasting: &[],
            };
            unsafe { drv.push(&grouping, &real_in) }.unwrap();
        }
        assert!(drivers.iter().any(|d| d.is_skipping()));

        let rows = finish_and_read_all(&grouping, &spec, &mut drivers, alloc);
        assert_eq!(rows.len(), expected.len());
        for row in rows {
            let k = i64::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
            let (exp_rid_sum, exp_rid_min, exp_cnt) = expected[&k];
            // ABSENT arg -> sum is LONG NULL (`i64::MIN`), count is 0.
            let sum_absent =
                i64::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
            assert_eq!(sum_absent, i64::MIN, "sum(ABSENT) must be LONG NULL");
            let cnt_absent =
                i64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
            assert_eq!(cnt_absent, 0);
            // ROW_ID unfiltered sum & min.
            let rid_sum =
                i64::from_le_bytes(row[3].as_ref().unwrap().as_slice().try_into().unwrap());
            let rid_min =
                i64::from_le_bytes(row[4].as_ref().unwrap().as_slice().try_into().unwrap());
            assert_eq!((rid_sum, rid_min), (exp_rid_sum, exp_rid_min));
            // ABSENT FILTER -> sum is LONG NULL (`i64::MIN`), filtered count(*) is 0.
            let sum_flt =
                i64::from_le_bytes(row[5].as_ref().unwrap().as_slice().try_into().unwrap());
            assert_eq!(
                sum_flt,
                i64::MIN,
                "filtered sum with ABSENT condition must be LONG NULL"
            );
            let cnt_flt =
                i64::from_le_bytes(row[6].as_ref().unwrap().as_slice().try_into().unwrap());
            assert_eq!(cnt_flt, 0);
            // Scalar COMPACT DECIMAL128 sum (widened to DECIMAL256 result) == 7 * exp_cnt.
            let dec_bytes: [u8; 32] = row[7].as_ref().unwrap().as_slice().try_into().unwrap();
            let got_words = [
                u64::from_le_bytes(dec_bytes[0..8].try_into().unwrap()),
                u64::from_le_bytes(dec_bytes[8..16].try_into().unwrap()),
                u64::from_le_bytes(dec_bytes[16..24].try_into().unwrap()),
                u64::from_le_bytes(dec_bytes[24..32].try_into().unwrap()),
            ];
            assert_eq!(got_words, [0, 0, 0, (exp_cnt * 7) as u64]);
            let cnt_all =
                i64::from_le_bytes(row[8].as_ref().unwrap().as_slice().try_into().unwrap());
            assert_eq!(cnt_all, exp_cnt);
        }
        drop((drivers, grouping, spec));
    }

    // 2. `layout::ABSENT` key column (all-NULL single group) through `Grouping` with arg_row spec.
    {
        let calls = [
            call(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None, 0),
            call(Function::Min, &[(1, SqlType::LONG)], SqlType::LONG, None, 0),
            call(Function::Max, &[(1, SqlType::LONG)], SqlType::LONG, None, 0),
            call(
                Function::Avg,
                &[(1, SqlType::LONG)],
                SqlType::DOUBLE,
                None,
                0,
            ),
        ];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, alloc).unwrap(),
            alloc,
        );
        assert!(spec.arg_row_size().is_some());
        let grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, alloc).unwrap();
        let mut drivers = [GroupDriver::new(Arc::clone(&spec), alloc).unwrap()];
        let vals = [10i64, i64::MIN, 20, 30];
        let cols = [
            ColumnDesc {
                layout: layout::ABSENT,
                ty: SqlType::LONG.code(),
                ..ColumnDesc::default()
            },
            fixed_col(&vals, SqlType::LONG),
        ];
        let input = GroupInput {
            columns: &cols,
            rows: vals.len(),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { drivers[0].push(&grouping, &input) }.unwrap();
        let rows = finish_and_read_all(&grouping, &spec, &mut drivers, alloc);
        assert_eq!(rows.len(), 1);
        assert_eq!(
            i64::from_le_bytes(rows[0][0].as_ref().unwrap().as_slice().try_into().unwrap()),
            i64::MIN
        );
        assert_eq!(
            i64::from_le_bytes(rows[0][1].as_ref().unwrap().as_slice().try_into().unwrap()),
            60
        );
        assert_eq!(
            i64::from_le_bytes(rows[0][2].as_ref().unwrap().as_slice().try_into().unwrap()),
            10
        );
        assert_eq!(
            i64::from_le_bytes(rows[0][3].as_ref().unwrap().as_slice().try_into().unwrap()),
            30
        );
        drop((drivers, grouping, spec));
    }

    // 3. `layout::DICT` single-key `VARCHAR` dict key (transitioning from `DictGroupCache` in
    //    `Pass::Group` into `Pass::Skip` arg rows) + fixed-width `layout::DICT` (`LONG`) arg col!
    {
        let calls = [
            call(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None, 0),
            call(Function::Min, &[(1, SqlType::LONG)], SqlType::LONG, None, 0),
            call(Function::Max, &[(1, SqlType::LONG)], SqlType::LONG, None, 0),
            call(
                Function::Avg,
                &[(1, SqlType::LONG)],
                SqlType::DOUBLE,
                None,
                0,
            ),
        ];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::VARCHAR)], &calls, alloc).unwrap(),
            alloc,
        );
        assert!(spec.arg_row_size().is_some());

        let dict_len = 16_000usize;
        let dict_strings: Vec<String> = (0..dict_len)
            .map(|i| {
                if i == 0 {
                    String::new()
                } else if i.is_multiple_of(2) {
                    format!("d{i:04}") // <=12B inline
                } else {
                    format!("dict_external_varchar_{i:06}") // >12B external
                }
            })
            .collect();
        const VARCHAR_ASCII: u64 = 2;
        let dict_aux: Vec<[u64; 2]> = dict_strings
            .iter()
            .map(|s| {
                let len = s.len() as u64;
                let flags = VARCHAR_ASCII | 1;
                [
                    (len << 4) | flags,
                    if len == 0 { 0 } else { s.as_ptr() as u64 },
                ]
            })
            .collect();
        let val_dict: Vec<i64> = (0..256).map(|i| (i as i64 - 100) * 3).collect();

        let n_rows = 12_000usize;
        let mut key_codes = Vec::with_capacity(n_rows);
        let mut val_codes = Vec::with_capacity(n_rows);
        let mut expected: HashMap<Option<Vec<u8>>, (i64, i64, i64, i64)> = HashMap::new();
        for r in 0..n_rows {
            let kc = if r >= 8_192 && r.is_multiple_of(97) {
                -1i32 // NULL VARCHAR key
            } else if r < 8_192 || !r.is_multiple_of(3) {
                (r % dict_len) as i32
            } else {
                (r % 2_000) as i32
            };
            let vc = if r.is_multiple_of(19) {
                -1i32 // NULL LONG arg
            } else {
                (r % val_dict.len()) as i32
            };
            key_codes.push(kc);
            val_codes.push(vc);
            let k_opt = if kc < 0 {
                None
            } else {
                Some(dict_strings[kc as usize].as_bytes().to_vec())
            };
            let e = expected.entry(k_opt).or_insert((0, 0, i64::MAX, i64::MIN));
            if vc >= 0 {
                let v = val_dict[vc as usize];
                e.0 += v;
                e.1 += 1;
                e.2 = e.2.min(v);
                e.3 = e.3.max(v);
            }
        }

        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, alloc).unwrap();
        grouping.partitioning = Partitioning { prior_bits: 0, bits: 2 };
        grouping.limits = fast_limits;
        let mut drivers = [
            GroupDriver::new(Arc::clone(&spec), alloc).unwrap(),
            GroupDriver::new(Arc::clone(&spec), alloc).unwrap(),
        ];
        for (b, start) in (0..n_rows).step_by(BATCH_ROWS).enumerate() {
            let len = BATCH_ROWS.min(n_rows - start);
            let cols = [
                ColumnDesc {
                    layout: layout::DICT,
                    ty: SqlType::VARCHAR.code(),
                    data: key_codes[start..].as_ptr() as u64,
                    data_size: (len * 4) as u64,
                    aux: dict_aux.as_ptr() as u64,
                    aux_size: (dict_aux.len() * 16) as u64,
                    identity_step: 1,
                    symbols: 9001,
                    ..ColumnDesc::default()
                },
                ColumnDesc {
                    layout: layout::DICT,
                    ty: SqlType::LONG.code(),
                    data: val_codes[start..].as_ptr() as u64,
                    data_size: (len * 4) as u64,
                    aux: val_dict.as_ptr() as u64,
                    aux_size: (val_dict.len() * 8) as u64,
                    identity_step: 1,
                    symbols: 9002,
                    ..ColumnDesc::default()
                },
            ];
            let input = GroupInput {
                columns: &cols,
                rows: len,
                tokens: Tokens::From(start as u64),
                lasting: &[0, 0], // non-lasting -> arena must preserve external dict texts!
            };
            unsafe { drivers[b % 2].push(&grouping, &input) }.unwrap();
        }
        assert!(
            drivers.iter().any(|d| d.is_skipping()),
            "DICT VARCHAR key must transition from DictGroupCache to Pass::Skip arg rows"
        );
        // Drop dict backing storage before finish/read to prove non-lasting arena retention.
        drop((dict_aux, dict_strings, val_dict, key_codes, val_codes));

        let rows = finish_and_read_all(&grouping, &spec, &mut drivers, alloc);
        assert_eq!(rows.len(), expected.len());
        for row in rows {
            let (es, ec, emin, emax) = *expected.get(&row[0]).expect("unexpected dict key");
            let s = i64::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
            let mn = i64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
            let mx = i64::from_le_bytes(row[3].as_ref().unwrap().as_slice().try_into().unwrap());
            let av = f64::from_le_bytes(row[4].as_ref().unwrap().as_slice().try_into().unwrap());
            if ec == 0 {
                assert_eq!((s, mn, mx), (i64::MIN, i64::MIN, i64::MIN));
                assert!(av.is_nan());
            } else {
                assert_eq!((s, mn, mx), (es, emin, emax));
                assert!((av - es as f64 / ec as f64).abs() < 1e-8);
            }
        }
        drop((drivers, grouping, spec));
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

/// Verifies:
/// 1. True mixed `Direct` + `Skip` (Driver 0 stays in local `Groups` table, Driver 1 spills to
///    `Pass::Skip` arg rows with overlapping + distinct keys).
/// 2. Full 3-source Wave 4A multi-level radix re-split where the SAME partition holds:
///    (a) compacted `tables` with >12B external VARCHAR keys,
///    (b) uncompacted state `buffers`, AND
///    (c) uncompacted `arg_buffers`, exceeding the 64K-group re-split threshold!
#[test]
fn arg_row_direct_plus_skip_and_three_source_resplit() {
    use std::collections::HashMap;

    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();

    // 1. Mixed Direct (Driver 0 never spills) + Skip (Driver 1 spills into arg rows).
    {
        let calls = [
            call(
                Function::Sum,
                &[(1, SqlType::DOUBLE)],
                SqlType::DOUBLE,
                None,
                0,
            ),
            call(
                Function::Min,
                &[(1, SqlType::DOUBLE)],
                SqlType::DOUBLE,
                None,
                0,
            ),
            call(
                Function::Max,
                &[(1, SqlType::DOUBLE)],
                SqlType::DOUBLE,
                None,
                0,
            ),
            call(
                Function::Avg,
                &[(1, SqlType::DOUBLE)],
                SqlType::DOUBLE,
                None,
                0,
            ),
        ];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, alloc).unwrap(),
            alloc,
        );
        assert!(spec.arg_row_size().is_some());

        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, alloc).unwrap();
        grouping.partitioning = Partitioning { prior_bits: 0, bits: 2 };
        grouping.limits = Limits {
            run_groups: 256,
            watched_groups: 256,
            watched_rows: 256,
            max_groups: 256,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        let mut d0 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();

        let mut expected: HashMap<i64, (f64, i64, f64, f64)> = HashMap::new();
        // Driver 0: only 32 distinct keys -> NEVER spills (`Direct` local table).
        let d0_keys: Vec<i64> = (0..1_000).map(|r| (r % 32) as i64).collect();
        let d0_vals: Vec<f64> = (0..1_000).map(|r| (r % 17) as f64 + 1.0).collect();
        for (&k, &v) in d0_keys.iter().zip(&d0_vals) {
            let e = expected
                .entry(k)
                .or_insert((0.0, 0, f64::INFINITY, f64::NEG_INFINITY));
            e.0 += v;
            e.1 += 1;
            e.2 = e.2.min(v);
            e.3 = e.3.max(v);
        }
        let c0 = [
            fixed_col(&d0_keys, SqlType::LONG),
            fixed_col(&d0_vals, SqlType::DOUBLE),
        ];
        unsafe {
            d0.push(
                &grouping,
                &GroupInput {
                    columns: &c0,
                    rows: d0_keys.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )
        }
        .unwrap();
        assert!(!d0.is_skipping(), "driver 0 must stay Direct (unspilled)");

        // Driver 1: first 4_096 rows unique so Watch enters Pass::Skip, then overlap 0..32 with
        // Driver 0 plus repeated and unique keys through Pass::Skip arg rows.
        let d1_keys: Vec<i64> = (0..12_000usize)
            .map(|r| {
                if r < 4_096 {
                    1_000 + r as i64
                } else if r < 4_256 {
                    (r % 32) as i64
                } else if r.is_multiple_of(4) {
                    1_000 + (r % 512) as i64
                } else {
                    1_000 + r as i64
                }
            })
            .collect();
        let d1_vals: Vec<f64> = (0..12_000).map(|r| (r % 23) as f64 - 5.0).collect();
        for (&k, &v) in d1_keys.iter().zip(&d1_vals) {
            let e = expected
                .entry(k)
                .or_insert((0.0, 0, f64::INFINITY, f64::NEG_INFINITY));
            e.0 += v;
            e.1 += 1;
            e.2 = e.2.min(v);
            e.3 = e.3.max(v);
        }
        for start in (0..d1_keys.len()).step_by(BATCH_ROWS) {
            let len = BATCH_ROWS.min(d1_keys.len() - start);
            let c1 = [
                fixed_col(&d1_keys[start..start + len], SqlType::LONG),
                fixed_col(&d1_vals[start..start + len], SqlType::DOUBLE),
            ];
            unsafe {
                d1.push(
                    &grouping,
                    &GroupInput {
                        columns: &c1,
                        rows: len,
                        tokens: Tokens::From(start as u64),
                        lasting: &[],
                    },
                )
            }
            .unwrap();
        }
        assert!(
            d1.is_skipping(),
            "driver 1 must spill to Pass::Skip arg rows"
        );

        let mut drivers = [d0, d1];
        let rows = finish_and_read_all(&grouping, &spec, &mut drivers, alloc);
        assert_eq!(rows.len(), expected.len());
        for row in rows {
            let k = i64::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
            let (es, ec, emin, emax) = expected[&k];
            let s = f64::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
            let mn = f64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
            let mx = f64::from_le_bytes(row[3].as_ref().unwrap().as_slice().try_into().unwrap());
            let av = f64::from_le_bytes(row[4].as_ref().unwrap().as_slice().try_into().unwrap());
            assert!((s - es).abs() < 1e-8);
            assert_eq!(mn, emin);
            assert_eq!(mx, emax);
            assert!((av - es / ec as f64).abs() < 1e-8);
        }
        drop((drivers, grouping, spec));
    }

    // 2. Full 3-source Wave 4A multi-level radix re-split:
    //    Driver 0 compacts into `collected.merged` (`tables`) with >12B external VARCHAR keys AND
    //    also leaves uncompacted state `buffers`; Driver 1 contributes `arg_buffers` (>64K keys in
    //    partition 0 across 2 initial partitions -> forces Wave 4A re-split across all 3 sources!).
    {
        let calls = [
            call(
                Function::Sum,
                &[(1, SqlType::DOUBLE)],
                SqlType::DOUBLE,
                None,
                0,
            ),
            call(
                Function::Min,
                &[(1, SqlType::DOUBLE)],
                SqlType::DOUBLE,
                None,
                0,
            ),
            call(
                Function::Max,
                &[(1, SqlType::DOUBLE)],
                SqlType::DOUBLE,
                None,
                0,
            ),
            call(
                Function::Avg,
                &[(1, SqlType::DOUBLE)],
                SqlType::DOUBLE,
                None,
                0,
            ),
        ];
        let spec = shared_spec(
            GroupSpec::new(&[(0, SqlType::VARCHAR)], &calls, alloc).unwrap(),
            alloc,
        );
        assert!(spec.arg_row_size().is_some());

        let total_keys = 140_000usize;
        let texts: Vec<String> = (0..total_keys)
            .map(|i| {
                if i.is_multiple_of(3) {
                    format!("s{i:07}") // 8B inline
                } else {
                    format!("three_source_resplit_key_{i:07}") // 32B external (>12B)
                }
            })
            .collect();
        let entries: Vec<[u64; 2]> = texts
            .iter()
            .map(|s| [(s.len() as u64) << 4 | 2, s.as_ptr() as u64])
            .collect();

        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, alloc).unwrap();
        grouping.partitioning = Partitioning { prior_bits: 0, bits: 1 };
        grouping.limits = Limits {
            run_groups: 512,
            watched_groups: 512,
            watched_rows: 512,
            max_groups: 512,
            skipped_rows: 1 << 22,
            // Low compaction threshold so Driver 0 compacts its first batch into `tables`!
            compacted_rows: 4_096,
        };
        let mut d0 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();

        let mut expected_sum = 0.0f64;
        // Driver 0 Phase 1: push 16,384 rows of repeating 2,000 keys so compaction succeeds into
        // `collected.merged` (`tables`) with >12B external texts!
        let mut d0_p1_aux = Vec::with_capacity(16_384);
        let mut d0_p1_val = Vec::with_capacity(16_384);
        for r in 0..16_384usize {
            let k = r % 2_000;
            d0_p1_aux.push(entries[k]);
            let v = ((r % 11) + 1) as f64;
            d0_p1_val.push(v);
            expected_sum += v;
        }
        for start in (0..d0_p1_aux.len()).step_by(BATCH_ROWS) {
            let len = BATCH_ROWS.min(d0_p1_aux.len() - start);
            let cols = [
                ColumnDesc {
                    layout: layout::VARCHAR_SLICE,
                    ty: SqlType::VARCHAR.code(),
                    aux: d0_p1_aux[start..].as_ptr() as u64,
                    aux_size: (len * 16) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                fixed_col(&d0_p1_val[start..start + len], SqlType::DOUBLE),
            ];
            unsafe {
                d0.push(
                    &grouping,
                    &GroupInput {
                        columns: &cols,
                        rows: len,
                        tokens: Tokens::From(start as u64),
                        lasting: &[0, 0],
                    },
                )
            }
            .unwrap();
        }
        // Driver 0 Phase 2: push a run-heavy batch (repeats of 8) so `should_use_arg_rows` routes
        // it into state `buffers` alongside the compacted `tables`!
        let mut d0_p2_aux = Vec::with_capacity(2_048);
        let mut d0_p2_val = Vec::with_capacity(2_048);
        for r in 0..2_048usize {
            let k = 2_000 + (r / 8);
            d0_p2_aux.push(entries[k]);
            let v = 2.0f64;
            d0_p2_val.push(v);
            expected_sum += v;
        }
        {
            let cols = [
                ColumnDesc {
                    layout: layout::VARCHAR_SLICE,
                    ty: SqlType::VARCHAR.code(),
                    aux: d0_p2_aux.as_ptr() as u64,
                    aux_size: (d0_p2_aux.len() * 16) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                fixed_col(&d0_p2_val, SqlType::DOUBLE),
            ];
            unsafe {
                d0.push(
                    &grouping,
                    &GroupInput {
                        columns: &cols,
                        rows: d0_p2_aux.len(),
                        tokens: Tokens::From(16_384),
                        lasting: &[0, 0],
                    },
                )
            }
            .unwrap();
        }

        // Driver 1: push all 140,000 unique keys -> spills into `arg_buffers` (>64K per partition).
        let d1_vals: Vec<f64> = (0..total_keys).map(|r| ((r % 7) + 1) as f64).collect();
        expected_sum += d1_vals.iter().sum::<f64>();
        for start in (0..total_keys).step_by(BATCH_ROWS) {
            let len = BATCH_ROWS.min(total_keys - start);
            let cols = [
                ColumnDesc {
                    layout: layout::VARCHAR_SLICE,
                    ty: SqlType::VARCHAR.code(),
                    aux: entries[start..].as_ptr() as u64,
                    aux_size: (len * 16) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                fixed_col(&d1_vals[start..start + len], SqlType::DOUBLE),
            ];
            unsafe {
                d1.push(
                    &grouping,
                    &GroupInput {
                        columns: &cols,
                        rows: len,
                        tokens: Tokens::From(start as u64),
                        lasting: &[0, 0],
                    },
                )
            }
            .unwrap();
        }
        assert!(d1.is_skipping());
        // Drop source backing texts before finish/resplit/read to prove non-lasting arena safety!
        drop((d0_p1_aux, d0_p2_aux, entries, texts));

        grouping.finish(&mut d0).unwrap();
        grouping.finish(&mut d1).unwrap();
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                grouping.merge(&mut d0, task).unwrap();
            }
        }
        let parts = grouping.parts().unwrap();
        assert!(
            parts > 2,
            "3-source partition (>64K groups) must trigger Wave 4A radix re-split (>2 sub-partitions), got {parts}"
        );
        assert_eq!(grouping.count().unwrap(), total_keys);

        let mut reader = GroupReader::new(Arc::clone(&spec), None, alloc).unwrap();
        let mut batch = RowBatch::new(alloc);
        let mut got_groups = 0usize;
        let mut got_sum = 0.0f64;
        for part in 0..parts {
            reader.begin(part);
            loop {
                let p = unsafe { reader.next(&grouping, &mut batch) }.unwrap();
                if batch.rows() > 0 {
                    for row in read(batch.columns(), batch.rows()) {
                        got_groups += 1;
                        got_sum += f64::from_le_bytes(
                            row[1].as_ref().unwrap().as_slice().try_into().unwrap(),
                        );
                    }
                }
                if p == Progress::NeedsInput {
                    break;
                }
            }
            unsafe { grouping.free_part(part) }.unwrap();
        }
        assert_eq!(got_groups, total_keys);
        assert!((got_sum - expected_sum).abs() < 1e-6);
        drop((batch, reader, d0, d1, grouping, spec));
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

/// Proves adaptive pre-aggregation bypass:
/// 1) Low-cardinality keys stay in the local hash table (`bypassed_rows == 0`).
/// 2) High-cardinality keys (>= 80% new, including 15% hot repeats) trigger `Pass::Skip`
///    and stay in bypass across multiple `skipped_rows` windows without rebuilding local tables.
/// 3) Distribution shift from unique prefix to repeating suffix recaptures via re-armed `Sample`.
#[test]
fn adaptive_bypass_low_vs_high_card_and_distribution_shift() {
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();
    {
        let key_cols = [(0u32, SqlType::LONG)];
        let val_arg = [(1u32, SqlType::LONG)];
        let calls = [
            call(Function::CountStar, &[], SqlType::LONG, None, 0),
            call(Function::Sum, &val_arg, SqlType::LONG, None, 1),
        ];
        let spec = shared_spec(GroupSpec::new(&key_cols, &calls, alloc).unwrap(), alloc);

        // 1. Low-cardinality (128 distinct keys across 16,384 rows, 2 drivers): zero bypass.
        {
            let rows = 16_384usize;
            let keys: Vec<i64> = (0..rows).map(|r| (r % 128) as i64 * 17).collect();
            let vals: Vec<i64> = (0..rows).map(|r| (r % 11) as i64 - 3).collect();
            let mut oracle: HashMap<i64, (i64, i64)> = HashMap::new();
            for i in 0..rows {
                let e = oracle.entry(keys[i]).or_insert((0, 0));
                e.0 += 1;
                e.1 += vals[i];
            }
            let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, alloc).unwrap();
            grouping.limits = Limits {
                run_groups: 64,
                watched_groups: 256,
                max_groups: 256,
                watched_rows: 256,
                skipped_rows: 2_048,
                compacted_rows: 1 << 20,
            };
            let mut d0 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
            let mut d1 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
            for (d, driver) in [&mut d0, &mut d1].into_iter().enumerate() {
                let lo = d * (rows / 2);
                let hi = (d + 1) * (rows / 2);
                for start in (lo..hi).step_by(512) {
                    let len = 512.min(hi - start);
                    let cols = [
                        fixed_col(&keys[start..start + len], SqlType::LONG),
                        fixed_col(&vals[start..start + len], SqlType::LONG),
                    ];
                    unsafe {
                        driver.push(
                            &grouping,
                            &GroupInput {
                                columns: &cols,
                                rows: len,
                                tokens: Tokens::From(start as u64),
                                lasting: &[],
                            },
                        )
                    }
                    .unwrap();
                }
                assert!(!driver.is_skipping(), "low-card driver must not enter skip");
                assert_eq!(
                    driver.bypassed_rows(),
                    0,
                    "low-card driver must bypass 0 rows"
                );
            }
            let out = finish_and_read_all(&grouping, &spec, &mut [d0, d1], alloc);
            assert_eq!(grouping.bypassed_rows(), 0);
            assert_eq!(out.len(), oracle.len());
            for row in out {
                let k = i64::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
                let c = i64::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
                let s = i64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
                assert_eq!(oracle[&k], (c, s));
            }
        }

        // 2. 85% unique + 15% hot keys (above 80% threshold, below old 90% threshold) across
        //    multiple `skipped_rows` windows: triggers bypass and stays in `Pass::Skip`.
        {
            let rows = 24_576usize;
            let mut keys = Vec::with_capacity(rows);
            let mut vals = Vec::with_capacity(rows);
            let mut next_u = 10_000i64;
            for r in 0..rows {
                let k = if r % 20 < 3 {
                    // 15% hot keys (0..16)
                    (r % 16) as i64
                } else {
                    next_u += 1;
                    next_u
                };
                keys.push(k);
                vals.push((r % 7) as i64 + 1);
            }
            let mut oracle: HashMap<i64, (i64, i64)> = HashMap::new();
            for i in 0..rows {
                let e = oracle.entry(keys[i]).or_insert((0, 0));
                e.0 += 1;
                e.1 += vals[i];
            }
            let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, alloc).unwrap();
            grouping.limits = Limits {
                run_groups: 64,
                watched_groups: 128,
                max_groups: 128,
                watched_rows: 256,
                skipped_rows: 2_048,
                compacted_rows: 1 << 20,
            };
            let mut d0 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
            let mut d1 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
            for (d, driver) in [&mut d0, &mut d1].into_iter().enumerate() {
                let lo = d * (rows / 2);
                let hi = (d + 1) * (rows / 2);
                let mut skip_exits = 0usize;
                let mut was_skipping = false;
                for start in (lo..hi).step_by(512) {
                    let len = 512.min(hi - start);
                    let cols = [
                        fixed_col(&keys[start..start + len], SqlType::LONG),
                        fixed_col(&vals[start..start + len], SqlType::LONG),
                    ];
                    unsafe {
                        driver.push(
                            &grouping,
                            &GroupInput {
                                columns: &cols,
                                rows: len,
                                tokens: Tokens::From(start as u64),
                                lasting: &[],
                            },
                        )
                    }
                    .unwrap();
                    if was_skipping && !driver.is_skipping() {
                        skip_exits += 1;
                    }
                    was_skipping = driver.is_skipping();
                }
                assert!(
                    driver.is_skipping(),
                    "85%-new stream must stay in Pass::Skip"
                );
                assert_eq!(
                    skip_exits, 0,
                    "re-armed Sample must keep high-card stream in Pass::Skip across windows"
                );
                assert!(
                    driver.bypassed_rows() > 8_000,
                    "expected >8000 bypassed rows, got {}",
                    driver.bypassed_rows()
                );
            }
            let out = finish_and_read_all(&grouping, &spec, &mut [d0, d1], alloc);
            assert!(grouping.bypassed_rows() > 16_000);
            assert_eq!(out.len(), oracle.len());
            for row in out {
                let k = i64::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
                let c = i64::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
                let s = i64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
                assert_eq!(oracle[&k], (c, s));
            }
        }

        // 3. Distribution shift: unique prefix triggers bypass, repeating suffix recaptures via Sample.
        {
            let prefix = 6_144usize;
            let suffix = 12_288usize;
            let rows = prefix + suffix;
            let mut keys = Vec::with_capacity(rows);
            let mut vals = Vec::with_capacity(rows);
            for r in 0..prefix {
                keys.push(100_000 + r as i64);
                vals.push(1);
            }
            for r in 0..suffix {
                keys.push((r % 32) as i64);
                vals.push(2);
            }
            let mut oracle: HashMap<i64, (i64, i64)> = HashMap::new();
            for i in 0..rows {
                let e = oracle.entry(keys[i]).or_insert((0, 0));
                e.0 += 1;
                e.1 += vals[i];
            }
            let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, alloc).unwrap();
            grouping.limits = Limits {
                run_groups: 64,
                watched_groups: 128,
                max_groups: 128,
                watched_rows: 256,
                skipped_rows: 1_024,
                compacted_rows: 1 << 20,
            };
            let mut d0 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
            let mut saw_skip = false;
            for start in (0..rows).step_by(256) {
                let len = 256.min(rows - start);
                let cols = [
                    fixed_col(&keys[start..start + len], SqlType::LONG),
                    fixed_col(&vals[start..start + len], SqlType::LONG),
                ];
                unsafe {
                    d0.push(
                        &grouping,
                        &GroupInput {
                            columns: &cols,
                            rows: len,
                            tokens: Tokens::From(start as u64),
                            lasting: &[],
                        },
                    )
                }
                .unwrap();
                if start < prefix && d0.is_skipping() {
                    saw_skip = true;
                }
            }
            assert!(saw_skip, "unique prefix must trigger Pass::Skip");
            assert!(
                !d0.is_skipping(),
                "repeating suffix must recapture out of Pass::Skip via re-armed Sample"
            );
            assert!(d0.bypassed_rows() > 0 && d0.bypassed_rows() < rows);
            let out = finish_and_read_all(&grouping, &spec, &mut [d0], alloc);
            assert_eq!(out.len(), oracle.len());
            for row in out {
                let k = i64::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
                let c = i64::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
                let s = i64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
                assert_eq!(oracle[&k], (c, s));
            }
        }
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Verifies ClickBench Q33 (`Pair` 32B packed8 arg rows), Q31 (`Word64` 16B packed8 arg rows),
/// Q36 (`Word32` 8B sole `COUNT(*)`), and Q05 (`Word64` 0-agg `add_keys_only`) sizing and exact
/// oracle parity across NULL keys, collisions, and `Pass::Skip`.
#[test]
fn clickbench_fixed_width_fast_paths_sizing_and_parity() {
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();
    {
        // Q33 shape: (LONG, IPv4) -> Pair key + COUNT(*), SUM(SHORT), AVG(SHORT) => 32B arg row!
        let q33_keys = [(0u32, SqlType::LONG), (1u32, SqlType::IPV4)];
        let q33_a_ref = [(2u32, SqlType::SHORT)];
        let q33_a_short = [(3u32, SqlType::SHORT)];
        let q33_calls = [
            call(Function::CountStar, &[], SqlType::LONG, None, 0),
            call(Function::Sum, &q33_a_ref, SqlType::LONG, None, 1),
            call(Function::Avg, &q33_a_short, SqlType::DOUBLE, None, 2),
        ];
        let q33_spec = shared_spec(GroupSpec::new(&q33_keys, &q33_calls, alloc).unwrap(), alloc);
        assert_eq!(q33_spec.arg_row_size(), Some(32));
        assert!(q33_spec.row_size() >= 64);

        let rows = 8_192usize;
        let mut watch_id = Vec::with_capacity(rows);
        let mut client_ip = Vec::with_capacity(rows);
        let mut is_refresh = Vec::with_capacity(rows);
        let mut res_width = Vec::with_capacity(rows);
        // Include NULL LONG (i64::MIN), NULL IPv4 (0), unique pairs, and repeated pairs.
        let mut oracle_q33: HashMap<(i64, i32), (i64, i64, i64)> = HashMap::new();
        for r in 0..rows {
            let (w, ip) = match r % 19 {
                0 => (i64::MIN, 0i32),
                1 => (i64::MIN, (r / 19 % 50 + 1) as i32),
                2 => ((r / 19 % 50) as i64, 0i32),
                _ => {
                    let g = if r < 6_000 {
                        r as i64
                    } else {
                        (r - 6_000) as i64
                    };
                    (mix(g as u64) as i64, ((g * 31 + 7) as i32).max(1))
                }
            };
            let b = (r % 5) as i16;
            let s = ((r % 300) as i16) - 100;
            watch_id.push(w);
            client_ip.push(ip);
            is_refresh.push(b);
            res_width.push(s);
            let e = oracle_q33.entry((w, ip)).or_insert((0, 0, 0));
            e.0 += 1;
            e.1 += b as i64;
            e.2 += s as i64;
        }
        let mut grouping = Grouping::new(Arc::clone(&q33_spec), 2, 0, 0, alloc).unwrap();
        grouping.limits = aggressive_skip_limits(1 << 20);
        let mut d0 = GroupDriver::new(Arc::clone(&q33_spec), alloc).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&q33_spec), alloc).unwrap();
        for (d, driver) in [&mut d0, &mut d1].into_iter().enumerate() {
            let lo = d * (rows / 2);
            let hi = (d + 1) * (rows / 2);
            for start in (lo..hi).step_by(512) {
                let len = 512.min(hi - start);
                let cols = [
                    fixed_col(&watch_id[start..start + len], SqlType::LONG),
                    fixed_col(&client_ip[start..start + len], SqlType::IPV4),
                    fixed_col(&is_refresh[start..start + len], SqlType::SHORT),
                    fixed_col(&res_width[start..start + len], SqlType::SHORT),
                ];
                unsafe {
                    driver.push(
                        &grouping,
                        &GroupInput {
                            columns: &cols,
                            rows: len,
                            tokens: Tokens::From(start as u64),
                            lasting: &[],
                        },
                    )
                }
                .unwrap();
            }
        }
        let out = finish_and_read_all(&grouping, &q33_spec, &mut [d0, d1], alloc);
        assert!(grouping.bypassed_rows() > 4_000);
        assert_eq!(out.len(), oracle_q33.len());
        for row in out {
            let w = row[0].as_ref().map_or(i64::MIN, |b| {
                i64::from_le_bytes(b.as_slice().try_into().unwrap())
            });
            let ip = row[1].as_ref().map_or(0i32, |b| {
                i32::from_le_bytes(b.as_slice().try_into().unwrap())
            });
            let c = i64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
            let sb = i64::from_le_bytes(row[3].as_ref().unwrap().as_slice().try_into().unwrap());
            let avg = f64::from_le_bytes(row[4].as_ref().unwrap().as_slice().try_into().unwrap());
            let (ec, esb, ess) = oracle_q33[&(w, ip)];
            assert_eq!((c, sb), (ec, esb));
            assert!((avg - (ess as f64 / ec as f64)).abs() < 1e-9);
        }

        // Q31 shape: (SHORT, IPv4) -> Word64 key + COUNT(*), SUM(BYTE), AVG(SHORT) => 16B arg row!
        let q31_keys = [(0u32, SqlType::SHORT), (1u32, SqlType::IPV4)];
        let q31_spec = shared_spec(GroupSpec::new(&q31_keys, &q33_calls, alloc).unwrap(), alloc);
        assert_eq!(q31_spec.arg_row_size(), Some(16));
        let engine_id: Vec<i16> = (0..rows).map(|r| (r % 257) as i16).collect();
        let mut oracle_q31: HashMap<(i16, i32), (i64, i64, i64)> = HashMap::new();
        for r in 0..rows {
            let e = oracle_q31
                .entry((engine_id[r], client_ip[r]))
                .or_insert((0, 0, 0));
            e.0 += 1;
            e.1 += is_refresh[r] as i64;
            e.2 += res_width[r] as i64;
        }
        let mut grouping = Grouping::new(Arc::clone(&q31_spec), 2, 0, 0, alloc).unwrap();
        grouping.limits = aggressive_skip_limits(1 << 20);
        let mut d0 = GroupDriver::new(Arc::clone(&q31_spec), alloc).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&q31_spec), alloc).unwrap();
        for (d, driver) in [&mut d0, &mut d1].into_iter().enumerate() {
            let lo = d * (rows / 2);
            let hi = (d + 1) * (rows / 2);
            for start in (lo..hi).step_by(512) {
                let len = 512.min(hi - start);
                let cols = [
                    fixed_col(&engine_id[start..start + len], SqlType::SHORT),
                    fixed_col(&client_ip[start..start + len], SqlType::IPV4),
                    fixed_col(&is_refresh[start..start + len], SqlType::SHORT),
                    fixed_col(&res_width[start..start + len], SqlType::SHORT),
                ];
                unsafe {
                    driver.push(
                        &grouping,
                        &GroupInput {
                            columns: &cols,
                            rows: len,
                            tokens: Tokens::From(start as u64),
                            lasting: &[],
                        },
                    )
                }
                .unwrap();
            }
        }
        let out = finish_and_read_all(&grouping, &q31_spec, &mut [d0, d1], alloc);
        assert!(grouping.bypassed_rows() > 4_000);
        assert_eq!(out.len(), oracle_q31.len());
        for row in out {
            let se = i16::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
            let ip = row[1].as_ref().map_or(0i32, |b| {
                i32::from_le_bytes(b.as_slice().try_into().unwrap())
            });
            let c = i64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
            let sb = i64::from_le_bytes(row[3].as_ref().unwrap().as_slice().try_into().unwrap());
            let avg = f64::from_le_bytes(row[4].as_ref().unwrap().as_slice().try_into().unwrap());
            let (ec, esb, ess) = oracle_q31[&(se, ip)];
            assert_eq!((c, sb), (ec, esb));
            assert!((avg - (ess as f64 / ec as f64)).abs() < 1e-9);
        }

        // Q36 shape: IPv4 -> Word32 key + sole COUNT(*) => 8B arg row + is_sole_count_star fast merge!
        let q36_keys = [(0u32, SqlType::IPV4)];
        let q36_calls = [call(Function::CountStar, &[], SqlType::LONG, None, 0)];
        let q36_spec = shared_spec(GroupSpec::new(&q36_keys, &q36_calls, alloc).unwrap(), alloc);
        assert_eq!(q36_spec.arg_row_size(), Some(8));
        let mut oracle_q36: HashMap<i32, i64> = HashMap::new();
        for &ip in &client_ip {
            *oracle_q36.entry(ip).or_insert(0) += 1;
        }
        let mut grouping = Grouping::new(Arc::clone(&q36_spec), 2, 0, 0, alloc).unwrap();
        grouping.limits = aggressive_skip_limits(1 << 20);
        let mut d0 = GroupDriver::new(Arc::clone(&q36_spec), alloc).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&q36_spec), alloc).unwrap();
        for (d, driver) in [&mut d0, &mut d1].into_iter().enumerate() {
            let lo = d * (rows / 2);
            let hi = (d + 1) * (rows / 2);
            for start in (lo..hi).step_by(512) {
                let len = 512.min(hi - start);
                let cols = [fixed_col(&client_ip[start..start + len], SqlType::IPV4)];
                unsafe {
                    driver.push(
                        &grouping,
                        &GroupInput {
                            columns: &cols,
                            rows: len,
                            tokens: Tokens::From(start as u64),
                            lasting: &[],
                        },
                    )
                }
                .unwrap();
            }
        }
        let out = finish_and_read_all(&grouping, &q36_spec, &mut [d0, d1], alloc);
        assert!(grouping.bypassed_rows() > 4_000);
        assert_eq!(out.len(), oracle_q36.len());
        for row in out {
            let ip = row[0].as_ref().map_or(0i32, |b| {
                i32::from_le_bytes(b.as_slice().try_into().unwrap())
            });
            let c = i64::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
            assert_eq!(c, oracle_q36[&ip]);
        }

        // Q05 shape: LONG key + 0 aggs (count_only) => exercises `Apart::add_keys_only`!
        let q05_keys = [(0u32, SqlType::LONG)];
        let q05_spec = shared_spec(GroupSpec::new(&q05_keys, &[], alloc).unwrap(), alloc);
        assert_eq!(q05_spec.arg_row_size(), None);
        let mut oracle_q05: std::collections::HashSet<i64> = std::collections::HashSet::new();
        for &w in &watch_id {
            oracle_q05.insert(w);
        }
        let mut grouping = Grouping::new_count_only(Arc::clone(&q05_spec), 2, 0, 0, alloc).unwrap();
        grouping.limits = aggressive_skip_limits(1 << 20);
        let mut d0 = GroupDriver::new(Arc::clone(&q05_spec), alloc).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&q05_spec), alloc).unwrap();
        for (d, driver) in [&mut d0, &mut d1].into_iter().enumerate() {
            let lo = d * (rows / 2);
            let hi = (d + 1) * (rows / 2);
            for start in (lo..hi).step_by(512) {
                let len = 512.min(hi - start);
                let cols = [fixed_col(&watch_id[start..start + len], SqlType::LONG)];
                unsafe {
                    driver.push(
                        &grouping,
                        &GroupInput {
                            columns: &cols,
                            rows: len,
                            tokens: Tokens::From(start as u64),
                            lasting: &[],
                        },
                    )
                }
                .unwrap();
            }
        }
        grouping.finish(&mut d0).unwrap();
        grouping.finish(&mut d1).unwrap();
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                grouping.merge(&mut d0, task).unwrap();
            }
        }
        assert!(grouping.bypassed_rows() > 4_000);
        assert_eq!(grouping.count().unwrap(), oracle_q05.len());
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Verifies `FusedTopN` direct SIMD `i64x8` count scanner across:
/// - `state_stride == 8` (sole `COUNT(*)`) and `state_stride > 8` (`Pair` + 3 aggs)
/// - `DESC` and `ASC`, `LIMIT 1`, `LIMIT 10`, `OFFSET + LIMIT`, ties, and `renew_topn` switching order.
#[test]
fn fused_topn_direct_i64_count_scan_parity_and_renew() {
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();
    {
        // Case A: Q33 shape (Pair key, state_stride > 8, COUNT(*) at col 2) + renew DESC -> ASC.
        let q33_keys = [(0u32, SqlType::LONG), (1u32, SqlType::IPV4)];
        let q33_a_ref = [(2u32, SqlType::SHORT)];
        let q33_a_short = [(3u32, SqlType::SHORT)];
        let q33_calls = [
            call(Function::CountStar, &[], SqlType::LONG, None, 0),
            call(Function::Sum, &q33_a_ref, SqlType::LONG, None, 1),
            call(Function::Avg, &q33_a_short, SqlType::DOUBLE, None, 2),
        ];
        let spec = shared_spec(GroupSpec::new(&q33_keys, &q33_calls, alloc).unwrap(), alloc);

        // Build ~4,000 groups with distinct top-15 and bottom-15 counts plus many middle ties.
        let mut w_col = Vec::new();
        let mut ip_col = Vec::new();
        let mut b_col = Vec::new();
        let mut s_col = Vec::new();
        let mut oracle: HashMap<(i64, i32), (i64, i64, i64)> = HashMap::new();
        let mut push_group = |w: i64, ip: i32, copies: usize| {
            for c in 0..copies {
                let b = ((c % 3) + 1) as i16;
                let s = ((c % 20) + 10) as i16;
                w_col.push(w);
                ip_col.push(ip);
                b_col.push(b);
                s_col.push(s);
                let e = oracle.entry((w, ip)).or_insert((0, 0, 0));
                e.0 += 1;
                e.1 += b as i64;
                e.2 += s as i64;
            }
        };
        for g in 0..4_000i64 {
            let copies = if g < 15 {
                // Distinct high counts: 40..54
                (40 + g) as usize
            } else if g < 30 {
                // Distinct low counts: 1..15 (except avoid tie with 3..5 middle)
                if g == 15 {
                    1
                } else if g == 16 {
                    2
                } else {
                    3
                }
            } else {
                // Middle ties: count = 5..8
                (5 + (g % 4)) as usize
            };
            push_group(mix(g as u64) as i64, (g as i32) + 1, copies);
        }

        let out_cols = [
            TypedColumn { column: 0, ty: SqlType::LONG.code() },
            TypedColumn { column: 1, ty: SqlType::IPV4.code() },
            TypedColumn { column: 2, ty: SqlType::LONG.code() },
            TypedColumn { column: 3, ty: SqlType::LONG.code() },
            TypedColumn { column: 4, ty: SqlType::DOUBLE.code() },
        ];
        let desc_key = [KeyDesc {
            column: 2,
            ty: SqlType::LONG.code(),
            flags: key_flags::DESC,
            symbol_count: 0,
        }];
        let desc_spec = order_by::Spec {
            keys: &desc_key,
            dictionaries: &[],
            columns: &out_cols,
            locator: None,
            has_ids: false,
            tie_mask: 0,
            is_reversed: false,
            limit: Limit { rows: 12, is_first: true, is_presorted: false },
            skip_first: 2,
            skip_last: 0,
            drivers: 2,
            expected_rows: 4_000,
        };
        let mut grouping =
            unsafe { Grouping::new_topn(Arc::clone(&spec), &desc_spec, &[], 2, 0, 0, alloc) }
                .unwrap();
        grouping.limits = aggressive_skip_limits(1 << 20);
        let mut d0 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();

        let run_exec = |grouping: &Grouping, d0: &mut GroupDriver, d1: &mut GroupDriver| {
            let n = w_col.len();
            let mid = n / 2;
            for (lo, hi, driver) in [(0, mid, &mut *d0), (mid, n, &mut *d1)] {
                for start in (lo..hi).step_by(512) {
                    let len = 512.min(hi - start);
                    let cols = [
                        fixed_col(&w_col[start..start + len], SqlType::LONG),
                        fixed_col(&ip_col[start..start + len], SqlType::IPV4),
                        fixed_col(&b_col[start..start + len], SqlType::SHORT),
                        fixed_col(&s_col[start..start + len], SqlType::SHORT),
                    ];
                    unsafe {
                        driver.push(
                            grouping,
                            &GroupInput {
                                columns: &cols,
                                rows: len,
                                tokens: Tokens::From(start as u64),
                                lasting: &[],
                            },
                        )
                    }
                    .unwrap();
                }
            }
            grouping.finish(d0).unwrap();
            grouping.finish(d1).unwrap();
            loop {
                match grouping.next_round_step().unwrap() {
                    RoundStep::NotDone => {}
                    RoundStep::Tasks(0) => break,
                    RoundStep::Tasks(tasks) => {
                        for task in 0..tasks {
                            let worker = task % 2;
                            let drv = if worker == 0 { &mut *d0 } else { &mut *d1 };
                            assert!(grouping.merge_worker(drv, task, worker).unwrap());
                        }
                    }
                    RoundStep::CellFailed => panic!("unexpected cell failure"),
                }
            }
            let got_rows = grouping.topn_rows().unwrap();
            let mut batch = RowBatch::new(alloc);
            grouping.topn_read(0, got_rows, &mut batch).unwrap();
            read(batch.columns(), batch.rows())
        };

        // Run 1: DESC LIMIT 12 OFFSET 2 => counts 52, 51, ..., 43.
        let got_desc = run_exec(&grouping, &mut d0, &mut d1);
        assert_eq!(got_desc.len(), 10);
        let mut expected_counts: Vec<i64> = oracle.values().map(|v| v.0).collect();
        expected_counts.sort_unstable_by(|a, b| b.cmp(a));
        for (i, row) in got_desc.iter().enumerate() {
            let w = i64::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
            let ip = i32::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
            let c = i64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
            let sb = i64::from_le_bytes(row[3].as_ref().unwrap().as_slice().try_into().unwrap());
            let avg = f64::from_le_bytes(row[4].as_ref().unwrap().as_slice().try_into().unwrap());
            assert_eq!(c, expected_counts[i + 2]);
            let (ec, esb, ess) = oracle[&(w, ip)];
            assert_eq!((c, sb), (ec, esb));
            assert!((avg - (ess as f64 / ec as f64)).abs() < 1e-9);
        }

        // Run 2: renew_topn to ASC LIMIT 2 => counts 1, 2.
        let asc_key = [KeyDesc {
            column: 2,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        }];
        let asc_spec = order_by::Spec {
            keys: &asc_key,
            limit: Limit { rows: 2, is_first: true, is_presorted: false },
            skip_first: 0,
            ..desc_spec
        };
        let mut excess = Excess::new(0);
        unsafe { grouping.renew_topn(2, &mut excess, &asc_spec, &[]) }.unwrap();
        d0.renew(&mut grouping, &mut excess);
        d1.renew(&mut grouping, &mut excess);
        grouping.limits = aggressive_skip_limits(1 << 20);
        let got_asc = run_exec(&grouping, &mut d0, &mut d1);
        assert_eq!(got_asc.len(), 2);
        let c0 = i64::from_le_bytes(
            got_asc[0][2]
                .as_ref()
                .unwrap()
                .as_slice()
                .try_into()
                .unwrap(),
        );
        let c1 = i64::from_le_bytes(
            got_asc[1][2]
                .as_ref()
                .unwrap()
                .as_slice()
                .try_into()
                .unwrap(),
        );
        assert_eq!((c0, c1), (1, 2));

        // Case B: Q16 shape (Word64, state_stride == 8, sole COUNT(*)) with `LIMIT 10 DESC`.
        let q16_keys = [(0u32, SqlType::LONG)];
        let q16_calls = [call(Function::CountStar, &[], SqlType::LONG, None, 0)];
        let q16_spec = shared_spec(GroupSpec::new(&q16_keys, &q16_calls, alloc).unwrap(), alloc);
        let q16_out = [
            TypedColumn { column: 0, ty: SqlType::LONG.code() },
            TypedColumn { column: 1, ty: SqlType::LONG.code() },
        ];
        let q16_key = [KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            flags: key_flags::DESC,
            symbol_count: 0,
        }];
        let q16_order = order_by::Spec {
            keys: &q16_key,
            dictionaries: &[],
            columns: &q16_out,
            locator: None,
            has_ids: false,
            tie_mask: 0,
            is_reversed: false,
            limit: Limit { rows: 10, is_first: true, is_presorted: false },
            skip_first: 0,
            skip_last: 0,
            drivers: 2,
            expected_rows: 4_000,
        };
        let mut q16_grouping =
            unsafe { Grouping::new_topn(Arc::clone(&q16_spec), &q16_order, &[], 2, 0, 0, alloc) }
                .unwrap();
        q16_grouping.limits = aggressive_skip_limits(1 << 20);
        let mut qd0 = GroupDriver::new(Arc::clone(&q16_spec), alloc).unwrap();
        let mut qd1 = GroupDriver::new(Arc::clone(&q16_spec), alloc).unwrap();
        let n = w_col.len();
        let mid = n / 2;
        for (lo, hi, driver) in [(0, mid, &mut qd0), (mid, n, &mut qd1)] {
            for start in (lo..hi).step_by(512) {
                let len = 512.min(hi - start);
                let cols = [fixed_col(&w_col[start..start + len], SqlType::LONG)];
                unsafe {
                    driver.push(
                        &q16_grouping,
                        &GroupInput {
                            columns: &cols,
                            rows: len,
                            tokens: Tokens::From(start as u64),
                            lasting: &[],
                        },
                    )
                }
                .unwrap();
            }
        }
        q16_grouping.finish(&mut qd0).unwrap();
        q16_grouping.finish(&mut qd1).unwrap();
        loop {
            match q16_grouping.next_round_step().unwrap() {
                RoundStep::NotDone => {}
                RoundStep::Tasks(0) => break,
                RoundStep::Tasks(tasks) => {
                    for task in 0..tasks {
                        let worker = task % 2;
                        let drv = if worker == 0 { &mut qd0 } else { &mut qd1 };
                        assert!(q16_grouping.merge_worker(drv, task, worker).unwrap());
                    }
                }
                RoundStep::CellFailed => panic!("unexpected cell failure"),
            }
        }
        let q16_rows = q16_grouping.topn_rows().unwrap();
        assert_eq!(q16_rows, 10);
        let mut batch = RowBatch::new(alloc);
        q16_grouping.topn_read(0, q16_rows, &mut batch).unwrap();
        let got_q16 = read(batch.columns(), batch.rows());
        for (i, row) in got_q16.iter().enumerate() {
            let c = i64::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
            assert_eq!(c, expected_counts[i]);
        }
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Covers `scatter_pair_0` on both `Apart::add_keys_only` (Pair + 0 aggs, count-only & normal)
/// and `Apart::add_arg_rows` (Pair + sole `COUNT(*)`), exercising `fill_i64_ones` (`MaybeUninit`)
/// and `inc_count_star_by_numbers` across unique, repeated, and NULL Pair keys.
#[test]
fn scatter_pair_0_keys_only_and_sole_count_star_parity() {
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();
    {
        let pair_keys = [(0u32, SqlType::LONG), (1u32, SqlType::IPV4)];
        let rows = 8_192usize;
        let mut col0 = Vec::with_capacity(rows);
        let mut col1 = Vec::with_capacity(rows);
        let mut oracle: HashMap<(i64, i32), i64> = HashMap::new();
        for r in 0..rows {
            let (k0, k1) = match r % 23 {
                0 => (i64::MIN, 0i32),
                1 => (i64::MIN, ((r / 23) % 40 + 1) as i32),
                2 => (((r / 23) % 40) as i64, 0i32),
                _ => {
                    let g = if r < 6_000 {
                        r as i64
                    } else {
                        (r - 6_000) as i64
                    };
                    (mix(g as u64) as i64, ((g * 19 + 3) as i32).max(1))
                }
            };
            col0.push(k0);
            col1.push(k1);
            *oracle.entry((k0, k1)).or_insert(0) += 1;
        }

        // 1. Pair + 0 aggs (`Apart::add_keys_only` -> `scatter_pair_0`), both count-only and full read.
        let spec0 = shared_spec(GroupSpec::new(&pair_keys, &[], alloc).unwrap(), alloc);
        assert_eq!(spec0.arg_row_size(), None);
        assert_eq!(spec0.row_size(), 32);
        {
            let mut grouping =
                Grouping::new_count_only(Arc::clone(&spec0), 2, 0, 0, alloc).unwrap();
            grouping.limits = aggressive_skip_limits(1 << 20);
            let mut d0 = GroupDriver::new(Arc::clone(&spec0), alloc).unwrap();
            let mut d1 = GroupDriver::new(Arc::clone(&spec0), alloc).unwrap();
            for (d, driver) in [&mut d0, &mut d1].into_iter().enumerate() {
                let lo = d * (rows / 2);
                let hi = (d + 1) * (rows / 2);
                for start in (lo..hi).step_by(512) {
                    let len = 512.min(hi - start);
                    let cols = [
                        fixed_col(&col0[start..start + len], SqlType::LONG),
                        fixed_col(&col1[start..start + len], SqlType::IPV4),
                    ];
                    unsafe {
                        driver.push(
                            &grouping,
                            &GroupInput {
                                columns: &cols,
                                rows: len,
                                tokens: Tokens::From(start as u64),
                                lasting: &[],
                            },
                        )
                    }
                    .unwrap();
                }
            }
            grouping.finish(&mut d0).unwrap();
            grouping.finish(&mut d1).unwrap();
            loop {
                let tasks = grouping.next_round().unwrap();
                if tasks == 0 {
                    break;
                }
                for task in 0..tasks {
                    grouping.merge(&mut d0, task).unwrap();
                }
            }
            assert!(grouping.bypassed_rows() > 4_000);
            assert_eq!(grouping.count().unwrap(), oracle.len());
        }
        {
            let mut grouping = Grouping::new(Arc::clone(&spec0), 2, 0, 0, alloc).unwrap();
            grouping.limits = aggressive_skip_limits(1 << 20);
            let mut d0 = GroupDriver::new(Arc::clone(&spec0), alloc).unwrap();
            let mut d1 = GroupDriver::new(Arc::clone(&spec0), alloc).unwrap();
            for (d, driver) in [&mut d0, &mut d1].into_iter().enumerate() {
                let lo = d * (rows / 2);
                let hi = (d + 1) * (rows / 2);
                for start in (lo..hi).step_by(512) {
                    let len = 512.min(hi - start);
                    let cols = [
                        fixed_col(&col0[start..start + len], SqlType::LONG),
                        fixed_col(&col1[start..start + len], SqlType::IPV4),
                    ];
                    unsafe {
                        driver.push(
                            &grouping,
                            &GroupInput {
                                columns: &cols,
                                rows: len,
                                tokens: Tokens::From(start as u64),
                                lasting: &[],
                            },
                        )
                    }
                    .unwrap();
                }
            }
            let out = finish_and_read_all(&grouping, &spec0, &mut [d0, d1], alloc);
            assert!(grouping.bypassed_rows() > 4_000);
            assert_eq!(out.len(), oracle.len());
            for row in out {
                let k0 = row[0].as_ref().map_or(i64::MIN, |b| {
                    i64::from_le_bytes(b.as_slice().try_into().unwrap())
                });
                let k1 = row[1].as_ref().map_or(0i32, |b| {
                    i32::from_le_bytes(b.as_slice().try_into().unwrap())
                });
                assert!(oracle.contains_key(&(k0, k1)));
            }
        }

        // 2. Pair + sole `COUNT(*)` (`Apart::add_arg_rows` -> `scatter_pair_0` + `is_sole_count_star`).
        let calls_cnt = [call(Function::CountStar, &[], SqlType::LONG, None, 0)];
        let spec_cnt = shared_spec(
            GroupSpec::new(&pair_keys, &calls_cnt, alloc).unwrap(),
            alloc,
        );
        assert_eq!(spec_cnt.arg_row_size(), Some(32));
        let mut grouping = Grouping::new(Arc::clone(&spec_cnt), 2, 0, 0, alloc).unwrap();
        grouping.limits = aggressive_skip_limits(1 << 20);
        let mut d0 = GroupDriver::new(Arc::clone(&spec_cnt), alloc).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec_cnt), alloc).unwrap();
        for (d, driver) in [&mut d0, &mut d1].into_iter().enumerate() {
            let lo = d * (rows / 2);
            let hi = (d + 1) * (rows / 2);
            for start in (lo..hi).step_by(512) {
                let len = 512.min(hi - start);
                let cols = [
                    fixed_col(&col0[start..start + len], SqlType::LONG),
                    fixed_col(&col1[start..start + len], SqlType::IPV4),
                ];
                unsafe {
                    driver.push(
                        &grouping,
                        &GroupInput {
                            columns: &cols,
                            rows: len,
                            tokens: Tokens::From(start as u64),
                            lasting: &[],
                        },
                    )
                }
                .unwrap();
            }
        }
        let out = finish_and_read_all(&grouping, &spec_cnt, &mut [d0, d1], alloc);
        assert!(grouping.bypassed_rows() > 4_000);
        assert_eq!(out.len(), oracle.len());
        for row in out {
            let k0 = row[0].as_ref().map_or(i64::MIN, |b| {
                i64::from_le_bytes(b.as_slice().try_into().unwrap())
            });
            let k1 = row[1].as_ref().map_or(0i32, |b| {
                i32::from_le_bytes(b.as_slice().try_into().unwrap())
            });
            let c = i64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
            assert_eq!(c, oracle[&(k0, k1)]);
        }
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Covers `scatter_word64_packed8` and `scatter_pair_packed8` single-arg arms (`run1::<1/2/4/8>`),
/// 3-4 arg fallback arms (`_ =>`), and negative signed + NULL values (`BYTE = -1`, `SHORT = -1`,
/// `INT = i32::MIN`, `LONG = i64::MIN`) to prove zero bit-bleed across packed payload lanes.
#[test]
fn scatter_packed8_single_multi_arg_signed_and_null_parity() {
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();
    {
        let rows = 4_096usize;
        let mut k_long = Vec::with_capacity(rows);
        let mut k_ip = Vec::with_capacity(rows);
        let mut v_byte = Vec::with_capacity(rows);
        let mut v_short = Vec::with_capacity(rows);
        let mut v_int = Vec::with_capacity(rows);
        let mut v_long = Vec::with_capacity(rows);
        let mut v_bool = Vec::with_capacity(rows);
        for r in 0..rows {
            let g = if r < 3_000 {
                r as i64
            } else {
                (r - 3_000) as i64
            };
            k_long.push(mix(g as u64) as i64);
            k_ip.push(((g * 7 + 1) as i32).max(1));
            v_byte.push(match r % 5 {
                0 => -1i8,
                1 => i8::MIN,
                2 => i8::MAX,
                3 => 0i8,
                _ => -42i8,
            });
            v_short.push(match r % 5 {
                0 => -1i16,
                1 => i16::MIN,
                2 => i16::MAX,
                3 => 0i16,
                _ => -1234i16,
            });
            v_int.push(match r % 6 {
                0 => i32::MIN, // INT NULL
                1 => -1i32,
                2 => i32::MIN + 1,
                3 => i32::MAX,
                4 => 0i32,
                _ => -777i32,
            });
            v_long.push(match r % 6 {
                0 => i64::MIN, // LONG NULL
                1 => -1i64,
                2 => -1_000_000i64,
                3 => 1_000_000i64,
                4 => 0i64,
                _ => 42i64,
            });
            v_bool.push(u8::from(r % 3 != 0));
        }

        // Helper to push 2 drivers into Pass::Skip and return all merged rows.
        let run_spec = |spec: &Arc<GroupSpec, QdbAllocator>,
                        cols_for: &dyn Fn(usize, usize) -> Vec<ColumnDesc>| {
            let mut grouping = Grouping::new(Arc::clone(spec), 2, 0, 0, alloc).unwrap();
            grouping.limits = aggressive_skip_limits(1 << 20);
            let mut d0 = GroupDriver::new(Arc::clone(spec), alloc).unwrap();
            let mut d1 = GroupDriver::new(Arc::clone(spec), alloc).unwrap();
            for (d, driver) in [&mut d0, &mut d1].into_iter().enumerate() {
                let lo = d * (rows / 2);
                let hi = (d + 1) * (rows / 2);
                for start in (lo..hi).step_by(512) {
                    let len = 512.min(hi - start);
                    let cols = cols_for(start, len);
                    unsafe {
                        driver.push(
                            &grouping,
                            &GroupInput {
                                columns: &cols,
                                rows: len,
                                tokens: Tokens::From(start as u64),
                                lasting: &[],
                            },
                        )
                    }
                    .unwrap();
                }
            }
            let out = finish_and_read_all(&grouping, spec, &mut [d0, d1], alloc);
            assert!(grouping.bypassed_rows() > 2_000);
            out
        };

        // --- A. Word64 single-arg arms: run1::<1>, run1::<2>, run1::<4> ---
        let w64_key = [(0u32, SqlType::LONG)];
        // A1: width=1 (BYTE: BitOr + BitXor + CountStar -> 16B arg row)
        {
            let a_b = [(1u32, SqlType::BYTE)];
            let calls = [
                call(Function::BitOr, &a_b, SqlType::BYTE, None, 0),
                call(Function::BitXor, &a_b, SqlType::BYTE, None, 1),
                call(Function::CountStar, &[], SqlType::LONG, None, 2),
            ];
            let spec = shared_spec(GroupSpec::new(&w64_key, &calls, alloc).unwrap(), alloc);
            assert_eq!(spec.arg_row_size(), Some(16));
            let mut oracle: HashMap<i64, (i8, i8, i64)> = HashMap::new();
            for r in 0..rows {
                let e = oracle.entry(k_long[r]).or_insert((0, 0, 0));
                e.0 |= v_byte[r];
                e.1 ^= v_byte[r];
                e.2 += 1;
            }
            let out = run_spec(&spec, &|s, l| {
                vec![
                    fixed_col(&k_long[s..s + l], SqlType::LONG),
                    fixed_col(&v_byte[s..s + l], SqlType::BYTE),
                ]
            });
            assert_eq!(out.len(), oracle.len());
            for row in out {
                let k = i64::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
                let bo = row[1].as_ref().unwrap()[0] as i8;
                let bx = row[2].as_ref().unwrap()[0] as i8;
                let c = i64::from_le_bytes(row[3].as_ref().unwrap().as_slice().try_into().unwrap());
                assert_eq!((bo, bx, c), oracle[&k]);
            }
        }
        // A2: width=2 (SHORT: Sum + Avg -> 16B arg row)
        {
            let a_s = [(1u32, SqlType::SHORT)];
            let calls = [
                call(Function::Sum, &a_s, SqlType::LONG, None, 0),
                call(Function::Avg, &a_s, SqlType::DOUBLE, None, 1),
            ];
            let spec = shared_spec(GroupSpec::new(&w64_key, &calls, alloc).unwrap(), alloc);
            assert_eq!(spec.arg_row_size(), Some(16));
            let mut oracle: HashMap<i64, (i64, i64)> = HashMap::new();
            for r in 0..rows {
                let e = oracle.entry(k_long[r]).or_insert((0, 0));
                e.0 += v_short[r] as i64;
                e.1 += 1;
            }
            let out = run_spec(&spec, &|s, l| {
                vec![
                    fixed_col(&k_long[s..s + l], SqlType::LONG),
                    fixed_col(&v_short[s..s + l], SqlType::SHORT),
                ]
            });
            assert_eq!(out.len(), oracle.len());
            for row in out {
                let k = i64::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
                let sum =
                    i64::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
                let avg =
                    f64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
                let (esum, ecnt) = oracle[&k];
                assert_eq!(sum, esum);
                assert!((avg - esum as f64 / ecnt as f64).abs() < 1e-9);
            }
        }
        // A3: width=4 (INT with i32::MIN NULL and -1: Sum + Count(INT) + CountStar -> 16B arg row)
        {
            let a_i = [(1u32, SqlType::INT)];
            let calls = [
                call(Function::Sum, &a_i, SqlType::LONG, None, 0),
                call(Function::Count, &a_i, SqlType::LONG, None, 1),
                call(Function::CountStar, &[], SqlType::LONG, None, 2),
            ];
            let spec = shared_spec(GroupSpec::new(&w64_key, &calls, alloc).unwrap(), alloc);
            assert_eq!(spec.arg_row_size(), Some(16));
            let mut oracle: HashMap<i64, (Option<i64>, i64, i64)> = HashMap::new();
            for r in 0..rows {
                let e = oracle.entry(k_long[r]).or_insert((None, 0, 0));
                if v_int[r] != i32::MIN {
                    e.0 = Some(e.0.unwrap_or(0) + v_int[r] as i64);
                    e.1 += 1;
                }
                e.2 += 1;
            }
            let out = run_spec(&spec, &|s, l| {
                vec![
                    fixed_col(&k_long[s..s + l], SqlType::LONG),
                    fixed_col(&v_int[s..s + l], SqlType::INT),
                ]
            });
            assert_eq!(out.len(), oracle.len());
            for row in out {
                let k = i64::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
                let sum = row[1]
                    .as_ref()
                    .map(|b| i64::from_le_bytes(b.as_slice().try_into().unwrap()))
                    .filter(|&v| v != i64::MIN);
                let ci =
                    i64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
                let cs =
                    i64::from_le_bytes(row[3].as_ref().unwrap().as_slice().try_into().unwrap());
                assert_eq!((sum, ci, cs), oracle[&k]);
            }
        }

        // --- B. Pair single-arg arms: run1::<1>, run1::<2>, run1::<4>, run1::<8> (SUM(LONG) at offset 24) ---
        let pair_key = [(0u32, SqlType::LONG), (1u32, SqlType::IPV4)];
        // B1: width=8 (Pair + Sum(LONG) + CountStar -> 32B arg row, offset 24, width 8!)
        {
            let a_l = [(2u32, SqlType::LONG)];
            let calls = [
                call(Function::Sum, &a_l, SqlType::LONG, None, 0),
                call(Function::CountStar, &[], SqlType::LONG, None, 1),
            ];
            let spec = shared_spec(GroupSpec::new(&pair_key, &calls, alloc).unwrap(), alloc);
            assert_eq!(spec.arg_row_size(), Some(32));
            let mut oracle: HashMap<(i64, i32), (Option<i64>, i64)> = HashMap::new();
            for r in 0..rows {
                let e = oracle.entry((k_long[r], k_ip[r])).or_insert((None, 0));
                if v_long[r] != i64::MIN {
                    e.0 = Some(e.0.unwrap_or(0) + v_long[r]);
                }
                e.1 += 1;
            }
            let out = run_spec(&spec, &|s, l| {
                vec![
                    fixed_col(&k_long[s..s + l], SqlType::LONG),
                    fixed_col(&k_ip[s..s + l], SqlType::IPV4),
                    fixed_col(&v_long[s..s + l], SqlType::LONG),
                ]
            });
            assert_eq!(out.len(), oracle.len());
            for row in out {
                let k0 =
                    i64::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
                let k1 =
                    i32::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
                let sum = row[2]
                    .as_ref()
                    .map(|b| i64::from_le_bytes(b.as_slice().try_into().unwrap()))
                    .filter(|&v| v != i64::MIN);
                let cs =
                    i64::from_le_bytes(row[3].as_ref().unwrap().as_slice().try_into().unwrap());
                assert_eq!((sum, cs), oracle[&(k0, k1)]);
            }
        }
        // B2: width=4 (Pair + Sum(INT) + Count(INT) -> 32B arg row, run1::<4>)
        {
            let a_i = [(2u32, SqlType::INT)];
            let calls = [
                call(Function::Sum, &a_i, SqlType::LONG, None, 0),
                call(Function::Count, &a_i, SqlType::LONG, None, 1),
            ];
            let spec = shared_spec(GroupSpec::new(&pair_key, &calls, alloc).unwrap(), alloc);
            assert_eq!(spec.arg_row_size(), Some(32));
            let mut oracle: HashMap<(i64, i32), (Option<i64>, i64)> = HashMap::new();
            for r in 0..rows {
                let e = oracle.entry((k_long[r], k_ip[r])).or_insert((None, 0));
                if v_int[r] != i32::MIN {
                    e.0 = Some(e.0.unwrap_or(0) + v_int[r] as i64);
                    e.1 += 1;
                }
            }
            let out = run_spec(&spec, &|s, l| {
                vec![
                    fixed_col(&k_long[s..s + l], SqlType::LONG),
                    fixed_col(&k_ip[s..s + l], SqlType::IPV4),
                    fixed_col(&v_int[s..s + l], SqlType::INT),
                ]
            });
            assert_eq!(out.len(), oracle.len());
            for row in out {
                let k0 =
                    i64::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
                let k1 =
                    i32::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
                let sum = row[2]
                    .as_ref()
                    .map(|b| i64::from_le_bytes(b.as_slice().try_into().unwrap()))
                    .filter(|&v| v != i64::MIN);
                let ci =
                    i64::from_le_bytes(row[3].as_ref().unwrap().as_slice().try_into().unwrap());
                assert_eq!((sum, ci), oracle[&(k0, k1)]);
            }
        }
        // B3: width=1 (Pair + BitOr(BYTE) + BitXor(BYTE) + CountStar -> 32B arg row, run1::<1>)
        {
            let a_b = [(2u32, SqlType::BYTE)];
            let calls = [
                call(Function::BitOr, &a_b, SqlType::BYTE, None, 0),
                call(Function::BitXor, &a_b, SqlType::BYTE, None, 1),
                call(Function::CountStar, &[], SqlType::LONG, None, 2),
            ];
            let spec = shared_spec(GroupSpec::new(&pair_key, &calls, alloc).unwrap(), alloc);
            assert_eq!(spec.arg_row_size(), Some(32));
            let mut oracle: HashMap<(i64, i32), (i8, i8, i64)> = HashMap::new();
            for r in 0..rows {
                let e = oracle.entry((k_long[r], k_ip[r])).or_insert((0, 0, 0));
                e.0 |= v_byte[r];
                e.1 ^= v_byte[r];
                e.2 += 1;
            }
            let out = run_spec(&spec, &|s, l| {
                vec![
                    fixed_col(&k_long[s..s + l], SqlType::LONG),
                    fixed_col(&k_ip[s..s + l], SqlType::IPV4),
                    fixed_col(&v_byte[s..s + l], SqlType::BYTE),
                ]
            });
            assert_eq!(out.len(), oracle.len());
            for row in out {
                let k0 =
                    i64::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
                let k1 =
                    i32::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
                let bo = row[2].as_ref().unwrap()[0] as i8;
                let bx = row[3].as_ref().unwrap()[0] as i8;
                let c = i64::from_le_bytes(row[4].as_ref().unwrap().as_slice().try_into().unwrap());
                assert_eq!((bo, bx, c), oracle[&(k0, k1)]);
            }
        }

        // --- C. 4-arg fallback arm (`_ =>`) on BOTH `scatter_word64_packed8` (16B) and `scatter_pair_packed8` (32B) ---
        // 4 narrow args: INT (4B) + SHORT (2B) + BYTE (1B) + BOOLEAN (1B) = 8B exact!
        // Includes negative BYTE=-1, SHORT=-1, INT=i32::MIN (NULL) and -1!
        {
            let a_i = [(1u32, SqlType::INT)];
            let a_s = [(2u32, SqlType::SHORT)];
            let a_b = [(3u32, SqlType::BYTE)];
            let a_bool = [(4u32, SqlType::BOOLEAN)];
            let calls_w64 = [
                call(Function::Sum, &a_i, SqlType::LONG, None, 0),
                call(Function::Sum, &a_s, SqlType::LONG, None, 1),
                call(Function::BitOr, &a_b, SqlType::BYTE, None, 2),
                call(Function::BoolAnd, &a_bool, SqlType::BOOLEAN, None, 3),
                call(Function::CountStar, &[], SqlType::LONG, None, 4),
            ];
            let spec_w64 = shared_spec(GroupSpec::new(&w64_key, &calls_w64, alloc).unwrap(), alloc);
            assert_eq!(spec_w64.arg_row_size(), Some(16));

            let p_i = [(2u32, SqlType::INT)];
            let p_s = [(3u32, SqlType::SHORT)];
            let p_b = [(4u32, SqlType::BYTE)];
            let p_bool = [(5u32, SqlType::BOOLEAN)];
            let calls_pair = [
                call(Function::Sum, &p_i, SqlType::LONG, None, 0),
                call(Function::Sum, &p_s, SqlType::LONG, None, 1),
                call(Function::BitOr, &p_b, SqlType::BYTE, None, 2),
                call(Function::BoolAnd, &p_bool, SqlType::BOOLEAN, None, 3),
                call(Function::CountStar, &[], SqlType::LONG, None, 4),
            ];
            let spec_pair = shared_spec(
                GroupSpec::new(&pair_key, &calls_pair, alloc).unwrap(),
                alloc,
            );
            assert_eq!(spec_pair.arg_row_size(), Some(32));

            type FourArgAgg = (Option<i64>, i64, i8, u8, i64);
            let mut oracle_w64: HashMap<i64, FourArgAgg> = HashMap::new();
            let mut oracle_pair: HashMap<(i64, i32), FourArgAgg> = HashMap::new();
            for r in 0..rows {
                let ew = oracle_w64.entry(k_long[r]).or_insert((None, 0, 0, 1, 0));
                if v_int[r] != i32::MIN {
                    ew.0 = Some(ew.0.unwrap_or(0) + v_int[r] as i64);
                }
                ew.1 += v_short[r] as i64;
                ew.2 |= v_byte[r];
                ew.3 &= v_bool[r];
                ew.4 += 1;

                let ep = oracle_pair
                    .entry((k_long[r], k_ip[r]))
                    .or_insert((None, 0, 0, 1, 0));
                if v_int[r] != i32::MIN {
                    ep.0 = Some(ep.0.unwrap_or(0) + v_int[r] as i64);
                }
                ep.1 += v_short[r] as i64;
                ep.2 |= v_byte[r];
                ep.3 &= v_bool[r];
                ep.4 += 1;
            }

            let out_w64 = run_spec(&spec_w64, &|s, l| {
                vec![
                    fixed_col(&k_long[s..s + l], SqlType::LONG),
                    fixed_col(&v_int[s..s + l], SqlType::INT),
                    fixed_col(&v_short[s..s + l], SqlType::SHORT),
                    fixed_col(&v_byte[s..s + l], SqlType::BYTE),
                    fixed_col(&v_bool[s..s + l], SqlType::BOOLEAN),
                ]
            });
            assert_eq!(out_w64.len(), oracle_w64.len());
            for row in out_w64 {
                let k = i64::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
                let si = row[1]
                    .as_ref()
                    .map(|b| i64::from_le_bytes(b.as_slice().try_into().unwrap()))
                    .filter(|&v| v != i64::MIN);
                let ss =
                    i64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
                let bo = row[3].as_ref().unwrap()[0] as i8;
                let ba = row[4].as_ref().unwrap()[0];
                let cs =
                    i64::from_le_bytes(row[5].as_ref().unwrap().as_slice().try_into().unwrap());
                assert_eq!((si, ss, bo, ba, cs), oracle_w64[&k]);
            }

            let out_pair = run_spec(&spec_pair, &|s, l| {
                vec![
                    fixed_col(&k_long[s..s + l], SqlType::LONG),
                    fixed_col(&k_ip[s..s + l], SqlType::IPV4),
                    fixed_col(&v_int[s..s + l], SqlType::INT),
                    fixed_col(&v_short[s..s + l], SqlType::SHORT),
                    fixed_col(&v_byte[s..s + l], SqlType::BYTE),
                    fixed_col(&v_bool[s..s + l], SqlType::BOOLEAN),
                ]
            });
            assert_eq!(out_pair.len(), oracle_pair.len());
            for row in out_pair {
                let k0 =
                    i64::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
                let k1 =
                    i32::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
                let si = row[2]
                    .as_ref()
                    .map(|b| i64::from_le_bytes(b.as_slice().try_into().unwrap()))
                    .filter(|&v| v != i64::MIN);
                let ss =
                    i64::from_le_bytes(row[3].as_ref().unwrap().as_slice().try_into().unwrap());
                let bo = row[4].as_ref().unwrap()[0] as i8;
                let ba = row[5].as_ref().unwrap()[0];
                let cs =
                    i64::from_le_bytes(row[6].as_ref().unwrap().as_slice().try_into().unwrap());
                assert_eq!((si, ss, bo, ba, cs), oracle_pair[&(k0, k1)]);
            }
        }
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Covers `KeyMap` degrading `IndexKind::Pair` -> `IndexKind::Hash` (`Held::Tag`) mid-merge on
/// 32-byte packed `Pair` arg rows under a tight memory limit, confirming `StoredKeys` contiguous
/// fallback (`compare` + `write` at `stride == 32`) produces exact results with zero memory leaks.
#[test]
fn pair_32b_arg_row_keymap_degrades_to_held_tag_under_tight_memory() {
    use crate::kernel::group::table::{Groups, Merging};
    use crate::kernel::simd::Tier;

    let tas = TestAllocatorState::new().with_memory_tracker();
    let alloc = &tas.allocator();
    {
        let pair_keys = [(0u32, SqlType::LONG), (1u32, SqlType::IPV4)];
        let a_ref = [(2u32, SqlType::SHORT)];
        let a_width = [(3u32, SqlType::SHORT)];
        let calls = [
            call(Function::CountStar, &[], SqlType::LONG, None, 0),
            call(Function::Sum, &a_ref, SqlType::LONG, None, 1),
            call(Function::Avg, &a_width, SqlType::DOUBLE, None, 2),
        ];
        let spec = GroupSpec::new(&pair_keys, &calls, alloc).unwrap();
        let arg_row = spec.arg_row.as_ref().unwrap();
        assert_eq!(arg_row.row_size, 32);

        // Build 4,096 packed 32B arg rows (`[hash: u64, w: i64, ip_pad: u64, packed_args: u64]`)
        // with repeats across chunks so `StoredKeys::compare` and `StoredKeys::write` both run
        // after `KeyMap::make_room` degrades `IndexKind::Pair` -> `IndexKind::Hash` (`Held::Tag`).
        let n_unique = 16_384usize;
        let total_rows = n_unique * 2;
        let mut raw_rows: Vec<[u64; 4]> = Vec::with_capacity(total_rows);
        let mut oracle: HashMap<(i64, i32), (i64, i64, i64)> = HashMap::new();
        let off0 = arg_row.fields[0].offset - 24;
        let off1 = arg_row.fields[1].offset - 24;
        for r in 0..total_rows {
            let g = (r % n_unique) as i64;
            let w = mix(g as u64 + 1) as i64;
            let ip = ((g * 17 + 5) as i32).max(1);
            let h = mix((w as u64) ^ (ip as u32 as u64));
            let s0 = ((r % 7) as i16) - 3;
            let s1 = ((r % 100) as i16) - 50;
            let packed = ((s0 as u16 as u64) << (off0 * 8)) | ((s1 as u16 as u64) << (off1 * 8));
            raw_rows.push([h, w as u64, ip as u32 as u64, packed]);
            let e = oracle.entry((w, ip)).or_insert((0, 0, 0));
            e.0 += 1;
            e.1 += s0 as i64;
            e.2 += s1 as i64;
        }

        // Start with unlimited budget for initial allocation, then tighten limit so `make_room`
        // sees `is_scarce == true` during growth (`lines.size_for(keys) * 2 > headroom`) and
        // degrades `IndexKind::Pair` -> `IndexKind::Hash` (`Held::Tag`) while still having room
        // to complete all chunks!
        let tier = Tier::detect();
        let mut groups = Groups::of_partition(&spec, tier, alloc).unwrap();
        let mut work = Merging::new(&spec, alloc);
        let mut heaps =
            crate::kernel::group::hash::new_heaps(spec.aggregations.len(), alloc).unwrap();
        assert!(
            groups.is_pair_index(),
            "Pair Groups must start in IndexKind::Pair"
        );

        let mut degraded = false;
        let chunk = 256usize;
        for start in (0..total_rows).step_by(chunk) {
            let take = chunk.min(total_rows - start);
            // Keep headroom at 384 KiB so Pair lines growth (`size_for(keys) * 2 >= 1 MiB`) sees
            // `is_scarce == true` and degrades `IndexKind::Pair` -> `IndexKind::Hash` (`Held::Tag`),
            // while compact tag lines + keys/states fit comfortably within 384 KiB!
            let cur = tas.rss_mem_used();
            tas.set_tracker_limit(cur + 384 * 1024);
            unsafe {
                groups.merge_arg_chunk(
                    &spec,
                    arg_row,
                    raw_rows[start..].as_ptr() as u64,
                    take,
                    false,
                    &mut work,
                    &mut heaps,
                )
            }
            .unwrap();
            if !groups.is_pair_index() {
                degraded = true;
            }
        }
        assert!(
            degraded,
            "tight memory limit must degrade Pair KeyMap to Held::Tag (IndexKind::Hash) mid-merge"
        );
        assert_eq!(groups.len(), oracle.len());

        // Read every merged group via `GroupColumns` and verify bit-for-bit parity with oracle.
        tas.set_tracker_limit(usize::MAX);
        let run = groups.run();
        let mut key_addrs = Vec::with_capacity(run.rows);
        let mut state_addrs = Vec::with_capacity(run.rows);
        for g in 0..run.rows {
            key_addrs.push(run.key(g));
            state_addrs.push(run.state(g));
        }
        let mut cols = crate::kernel::group::read::GroupColumns::new(&spec, None, alloc).unwrap();
        let mut batch = RowBatch::new(alloc);
        unsafe {
            cols.write(&spec, &key_addrs, &state_addrs, false, &mut batch)
                .unwrap();
        }
        batch.end(run.rows, None).unwrap();
        for row in read(batch.columns(), batch.rows()) {
            let w = i64::from_le_bytes(row[0].as_ref().unwrap().as_slice().try_into().unwrap());
            let ip = i32::from_le_bytes(row[1].as_ref().unwrap().as_slice().try_into().unwrap());
            let c = i64::from_le_bytes(row[2].as_ref().unwrap().as_slice().try_into().unwrap());
            let sb = i64::from_le_bytes(row[3].as_ref().unwrap().as_slice().try_into().unwrap());
            let avg = f64::from_le_bytes(row[4].as_ref().unwrap().as_slice().try_into().unwrap());
            let (ec, es0, es1) = oracle[&(w, ip)];
            assert_eq!((c, sb), (ec, es0));
            assert!((avg - es1 as f64 / ec as f64).abs() < 1e-9);
        }
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Covers `DirectCountTopK` edge cases:
/// - `COUNT(expr)` with all-NULL groups returning count `0` (ASC & DESC)
/// - `LIMIT 1` and `LIMIT 0`
/// - `COUNT(x)` shared with `AVG(x)` (confirming `direct_i64_count_offset` returns `None`)
/// - `park()` + `renew_topn()` after mid-execution abandonment/cancellation with zero memory leaks.
#[test]
fn fused_topn_direct_count_expr_nulls_limits_shared_avg_and_park_renew() {
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();
    {
        let key_cols = [(0u32, SqlType::LONG)];
        let arg_i = [(1u32, SqlType::INT)];

        // 1. `COUNT(x)` shared with `AVG(x)`: `direct_i64_count_offset` MUST be `None`!
        {
            let shared_calls = [
                call(Function::Count, &arg_i, SqlType::LONG, None, 0),
                call(Function::Avg, &arg_i, SqlType::DOUBLE, None, 1),
            ];
            let shared_spec_val = GroupSpec::new(&key_cols, &shared_calls, alloc).unwrap();
            assert_eq!(shared_spec_val.direct_i64_count_offset(1), None);

            // Still produces exact Top-N parity via the standard OrderBy path!
            let spec = shared_spec(shared_spec_val, alloc);
            let out_cols = [
                TypedColumn { column: 0, ty: SqlType::LONG.code() },
                TypedColumn { column: 1, ty: SqlType::LONG.code() },
                TypedColumn { column: 2, ty: SqlType::DOUBLE.code() },
            ];
            let desc_key = [KeyDesc {
                column: 1,
                ty: SqlType::LONG.code(),
                flags: key_flags::DESC,
                symbol_count: 0,
            }];
            let order_spec = order_by::Spec {
                keys: &desc_key,
                dictionaries: &[],
                columns: &out_cols,
                locator: None,
                has_ids: false,
                tie_mask: 0,
                is_reversed: false,
                limit: Limit { rows: 3, is_first: true, is_presorted: false },
                skip_first: 0,
                skip_last: 0,
                drivers: 2,
                expected_rows: 100,
            };
            let grouping =
                unsafe { Grouping::new_topn(Arc::clone(&spec), &order_spec, &[], 2, 0, 0, alloc) }
                    .unwrap();
            let mut d0 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
            let mut ks = Vec::new();
            let mut vs = Vec::new();
            for g in 1..=20i64 {
                for _ in 0..g {
                    ks.push(g);
                    vs.push(if g == 1 { i32::MIN } else { (g * 10) as i32 });
                }
            }
            let cols = [fixed_col(&ks, SqlType::LONG), fixed_col(&vs, SqlType::INT)];
            unsafe {
                d0.push(
                    &grouping,
                    &GroupInput {
                        columns: &cols,
                        rows: ks.len(),
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )
            }
            .unwrap();
            grouping.finish(&mut d0).unwrap();
            loop {
                match grouping.next_round_step().unwrap() {
                    RoundStep::NotDone => {}
                    RoundStep::Tasks(0) => break,
                    RoundStep::Tasks(tasks) => {
                        for task in 0..tasks {
                            assert!(grouping.merge_worker(&mut d0, task, 0).unwrap());
                        }
                    }
                    RoundStep::CellFailed => panic!("unexpected cell failure"),
                }
            }
            assert_eq!(grouping.topn_rows().unwrap(), 3);
            let mut batch = RowBatch::new(alloc);
            grouping.topn_read(0, 3, &mut batch).unwrap();
            let got = read(batch.columns(), batch.rows());
            let counts: Vec<i64> = got
                .iter()
                .map(|r| i64::from_le_bytes(r[1].as_ref().unwrap().as_slice().try_into().unwrap()))
                .collect();
            assert_eq!(counts, vec![20, 19, 18]);
        }

        // 2. Standalone `COUNT(expr)` (`direct_i64_count_offset == Some(0)`):
        //    - groups 1, 2, 3 have ALL-NULL values -> count = 0
        //    - group 4 has count 1, group 5 has count 2
        //    - groups 100..2100 have counts 5..10, except group 9999 has count 50 (unique max)
        let count_calls = [call(Function::Count, &arg_i, SqlType::LONG, None, 0)];
        let spec_val = GroupSpec::new(&key_cols, &count_calls, alloc).unwrap();
        assert_eq!(spec_val.direct_i64_count_offset(1), Some(0));
        let spec = shared_spec(spec_val, alloc);

        let mut ks = Vec::new();
        let mut vs = Vec::new();
        for g in 1..=3i64 {
            for _ in 0..4 {
                ks.push(g);
                vs.push(i32::MIN); // all-NULL -> COUNT(x) == 0
            }
        }
        ks.push(4);
        vs.push(10); // count == 1
        for _ in 0..2 {
            ks.push(5);
            vs.push(20); // count == 2
        }
        for g in 100..2_100i64 {
            let n = 5 + (g % 6);
            for j in 0..n {
                ks.push(g);
                vs.push(if j == 0 { i32::MIN } else { j as i32 });
            }
        }
        for j in 0..50i32 {
            ks.push(9_999);
            vs.push(j + 1); // unique max count == 50
        }

        let out_cols = [
            TypedColumn { column: 0, ty: SqlType::LONG.code() },
            TypedColumn { column: 1, ty: SqlType::LONG.code() },
        ];
        let asc_key = [KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            flags: 0,
            symbol_count: 0,
        }];
        let desc_key = [KeyDesc {
            column: 1,
            ty: SqlType::LONG.code(),
            flags: key_flags::DESC,
            symbol_count: 0,
        }];
        let base_order = order_by::Spec {
            keys: &asc_key,
            dictionaries: &[],
            columns: &out_cols,
            locator: None,
            has_ids: false,
            tie_mask: 0,
            is_reversed: false,
            limit: Limit { rows: 5, is_first: true, is_presorted: false },
            skip_first: 0,
            skip_last: 0,
            drivers: 2,
            expected_rows: 2_100,
        };

        let mut grouping =
            unsafe { Grouping::new_topn(Arc::clone(&spec), &base_order, &[], 2, 0, 0, alloc) }
                .unwrap();
        grouping.limits = aggressive_skip_limits(1 << 20);
        let mut d0 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();

        let run_topn = |grouping: &Grouping, d0: &mut GroupDriver, d1: &mut GroupDriver| {
            let mid = ks.len() / 2;
            for (lo, hi, driver) in [(0, mid, &mut *d0), (mid, ks.len(), &mut *d1)] {
                for start in (lo..hi).step_by(512) {
                    let len = 512.min(hi - start);
                    let cols = [
                        fixed_col(&ks[start..start + len], SqlType::LONG),
                        fixed_col(&vs[start..start + len], SqlType::INT),
                    ];
                    unsafe {
                        driver.push(
                            grouping,
                            &GroupInput {
                                columns: &cols,
                                rows: len,
                                tokens: Tokens::From(start as u64),
                                lasting: &[],
                            },
                        )
                    }
                    .unwrap();
                }
            }
            grouping.finish(d0).unwrap();
            grouping.finish(d1).unwrap();
            loop {
                match grouping.next_round_step().unwrap() {
                    RoundStep::NotDone => {}
                    RoundStep::Tasks(0) => break,
                    RoundStep::Tasks(tasks) => {
                        for task in 0..tasks {
                            let worker = task % 2;
                            let drv = if worker == 0 { &mut *d0 } else { &mut *d1 };
                            assert!(grouping.merge_worker(drv, task, worker).unwrap());
                        }
                    }
                    RoundStep::CellFailed => panic!("unexpected cell failure"),
                }
            }
            let n = grouping.topn_rows().unwrap();
            let mut batch = RowBatch::new(alloc);
            if n > 0 {
                grouping.topn_read(0, n, &mut batch).unwrap();
            }
            read(batch.columns(), batch.rows())
        };

        // 2a. ASC LIMIT 5: must surface the 3 all-NULL groups (count 0, 0, 0) plus counts 1, 2!
        let got_asc = run_topn(&grouping, &mut d0, &mut d1);
        let asc_counts: Vec<i64> = got_asc
            .iter()
            .map(|r| i64::from_le_bytes(r[1].as_ref().unwrap().as_slice().try_into().unwrap()))
            .collect();
        assert_eq!(asc_counts, vec![0, 0, 0, 1, 2]);

        // 2b. Simulate mid-execution abandonment/cancellation: push partial input, run half of
        //     merge tasks, then abandon -> call `grouping.renew` (`park()`) -> `renew_topn` to
        //     DESC LIMIT 1!
        let mut excess = Excess::new(0);
        let desc_limit1 = order_by::Spec {
            keys: &desc_key,
            limit: Limit { rows: 1, is_first: true, is_presorted: false },
            ..base_order
        };
        unsafe { grouping.renew_topn(2, &mut excess, &desc_limit1, &[]) }.unwrap();
        d0.renew(&mut grouping, &mut excess);
        d1.renew(&mut grouping, &mut excess);
        grouping.limits = aggressive_skip_limits(1 << 20);
        // Push and start merging only task 0, then cancel/abandon!
        {
            let cols = [
                fixed_col(&ks[..512], SqlType::LONG),
                fixed_col(&vs[..512], SqlType::INT),
            ];
            unsafe {
                d0.push(
                    &grouping,
                    &GroupInput {
                        columns: &cols,
                        rows: 512,
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )
            }
            .unwrap();
            let cols2 = [
                fixed_col(&ks[512..1024], SqlType::LONG),
                fixed_col(&vs[512..1024], SqlType::INT),
            ];
            unsafe {
                d1.push(
                    &grouping,
                    &GroupInput {
                        columns: &cols2,
                        rows: 512,
                        tokens: Tokens::From(512),
                        lasting: &[],
                    },
                )
            }
            .unwrap();
            grouping.finish(&mut d0).unwrap();
            grouping.finish(&mut d1).unwrap();
            if let RoundStep::Tasks(tasks) = grouping.next_round_step().unwrap() {
                if tasks > 0 {
                    assert!(grouping.merge_worker(&mut d0, 0, 0).unwrap());
                }
            }
        }
        // Park the abandoned execution via `Grouping::renew`, then re-arm with `renew_topn`!
        let mut park_excess = Excess::new(usize::MAX);
        grouping.renew(2, &mut park_excess);
        d0.renew(&mut grouping, &mut park_excess);
        d1.renew(&mut grouping, &mut park_excess);
        let mut excess = Excess::new(0);
        unsafe { grouping.renew_topn(2, &mut excess, &desc_limit1, &[]) }.unwrap();
        d0.renew(&mut grouping, &mut excess);
        d1.renew(&mut grouping, &mut excess);
        grouping.limits = aggressive_skip_limits(1 << 20);

        let got_limit1 = run_topn(&grouping, &mut d0, &mut d1);
        assert_eq!(got_limit1.len(), 1);
        let k_win = i64::from_le_bytes(
            got_limit1[0][0]
                .as_ref()
                .unwrap()
                .as_slice()
                .try_into()
                .unwrap(),
        );
        let c_win = i64::from_le_bytes(
            got_limit1[0][1]
                .as_ref()
                .unwrap()
                .as_slice()
                .try_into()
                .unwrap(),
        );
        assert_eq!((k_win, c_win), (9_999, 50));

        // 2c. `LIMIT 0` via `renew_topn`: must return 0 rows cleanly!
        let limit0 = order_by::Spec {
            keys: &desc_key,
            limit: Limit { rows: 0, is_first: true, is_presorted: false },
            ..base_order
        };
        let mut excess = Excess::new(0);
        unsafe { grouping.renew_topn(2, &mut excess, &limit0, &[]) }.unwrap();
        d0.renew(&mut grouping, &mut excess);
        d1.renew(&mut grouping, &mut excess);
        grouping.limits = aggressive_skip_limits(1 << 20);
        let got_limit0 = run_topn(&grouping, &mut d0, &mut d1);
        assert!(got_limit0.is_empty());
    }
    assert_eq!(tas.rss_mem_used(), 0);
}
