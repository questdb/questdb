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

//! A comparison of a column with a value every row shares selects the rows that
//! the general one selects, which reads the same value from a second column.

use super::{evaluate, fixed, parse, shared, SlottedState, Writer};
use crate::allocator::TestAllocatorState;
use crate::kernel::expr::program::flags;
use crate::kernel::expr::state::State;
use crate::kernel::expr::tests::decimal::tiers;
use crate::kernel::expr::types::SqlType;
use crate::kernel::simd::Tier;
use std::fmt::Debug;

/// Where a program has the shared value.
#[derive(Copy, Clone, PartialEq, Debug)]
enum Source {
    Constant,
    Bind,
    /// A call of a bind variable, which returns its value.
    Execution(&'static str),
    /// A column, for the general comparison.
    Rows,
}

/// Bytes a program and a column hold.
pub(super) trait Bytes: Copy + Debug {
    const ZERO: Self;
    fn bytes(self) -> Vec<u8>;
}

macro_rules! bytes {
    ($($ty:ty),*) => {$(
        impl Bytes for $ty {
            const ZERO: Self = 0 as $ty;
            fn bytes(self) -> Vec<u8> {
                self.to_le_bytes().to_vec()
            }
        }
    )*};
}

bytes!(i8, i16, i32, i64, i128, f32, f64);

/// The rows of `column` for which `name` holds in each of its six forms, once over all
/// rows and once over a few of them.
fn compare<T: Bytes, C: Bytes>(
    name: &str,
    (column_type, column): (SqlType, &[T]),
    (value_type, value): (SqlType, C),
    source: Source,
    tier: Tier,
) -> (Vec<Vec<u8>>, usize) {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    for is_selected in [false, true] {
        for is_less in [false, true] {
            for flags in [0, flags::NEGATED] {
                for is_first in [true, false] {
                    let x = w.column(0, column_type);
                    let value = match source {
                        Source::Constant => w.constant(value_type, &value.bytes()),
                        Source::Bind => w.bind(0, value_type),
                        Source::Execution(add) => {
                            let bind = w.bind(0, value_type);
                            let zero = w.constant(value_type, &C::ZERO.bytes());
                            w.call(add, value_type, &[bind, zero])
                        }
                        Source::Rows => w.column(1, value_type),
                    };
                    let args = if is_first { [x, value] } else { [value, x] };
                    let name = format!("{}{name}", if is_less { "LT_" } else { "EQ_" });
                    let mut root = w.call_flags(&name, flags, SqlType::BOOLEAN, &args);
                    if is_selected {
                        let selected = w.column(2, SqlType::BOOLEAN);
                        root = w.call("AND", SqlType::BOOLEAN, &[selected, root]);
                    }
                    w.root(root);
                }
            }
        }
    }
    let program = parse(&w, &tas).unwrap_or_else(|e| panic!("{e}"));
    let instrs = program.instrs().len();
    let state = State::new(shared(program, &tas), tier, tas.allocator()).unwrap();
    let mut s = SlottedState::new(state);
    if matches!(source, Source::Bind | Source::Execution(_)) {
        s.bind_value(0, Some(&value.bytes()));
    }
    let rows = column.len();
    let selected: Vec<u8> = (0..rows).map(|row| (row % 9 == 4) as u8).collect();
    let values = vec![value; rows];
    let columns = [
        fixed(column_type, column),
        fixed(value_type, &values),
        fixed(SqlType::BOOLEAN, &selected),
    ];
    (evaluate::<u8>(&mut s, &columns, rows), instrs)
}

/// Compares `column`, repeated to more rows than a loop takes at a step, with each of
/// `values` from every source, on every tier.
fn check<T: Bytes, C: Bytes>(
    name: &str,
    column_type: SqlType,
    column: &[T],
    value_type: SqlType,
    values: &[C],
    sources: &[Source],
) {
    let rows = 2 * column.len().next_multiple_of(32) + 5;
    let column: Vec<T> = column.iter().copied().cycle().take(rows).collect();
    for tier in tiers() {
        for &value in values {
            let run = |source| {
                compare(
                    name,
                    (column_type, &column),
                    (value_type, value),
                    source,
                    tier,
                )
            };
            let (expected, _) = run(Source::Rows);
            for &source in sources {
                let (actual, instrs) = run(source);
                let context = || format!("{column_type} {name} {value:?} {source:?} {tier:?}");
                for (at, (actual, expected)) in actual.iter().zip(&expected).enumerate() {
                    for row in 0..rows {
                        assert_eq!(
                            actual[row],
                            expected[row],
                            "{:?}, form {at}, {}",
                            column[row],
                            context()
                        );
                    }
                }
                if source == Source::Constant {
                    // no form converts the column, which costs more than the comparison:
                    // two reads and the comparison, and the selection and the AND
                    let own = 8 * 3 + 8 * 5;
                    // an equality of the same types is general, and needs no conversion
                    assert_eq!(instrs, own, "{}", context());
                }
            }
        }
    }
}

const ALL: [Source; 3] = [
    Source::Constant,
    Source::Bind,
    Source::Execution("ADD_DOUBLE"),
];

fn longs(add: &'static str) -> [Source; 3] {
    [Source::Constant, Source::Bind, Source::Execution(add)]
}

const BYTES: [i8; 9] = [i8::MIN, i8::MIN + 1, -2, -1, 0, 1, 5, i8::MAX - 1, i8::MAX];
const SHORTS: [i16; 11] = [
    i16::MIN,
    i16::MIN + 1,
    -129,
    -1,
    0,
    1,
    5,
    128,
    300,
    i16::MAX - 1,
    i16::MAX,
];
const INTS: [i32; 13] = [
    i32::MIN,
    i32::MIN + 1,
    -32_769,
    -129,
    -1,
    0,
    1,
    5,
    128,
    32_768,
    16_777_217,
    i32::MAX - 1,
    i32::MAX,
];
const LONGS: [i64; 15] = [
    i64::MIN,
    i64::MIN + 1,
    i32::MIN as i64 - 1,
    i32::MIN as i64,
    i32::MIN as i64 + 1,
    -1,
    0,
    1,
    5,
    300,
    i32::MAX as i64,
    i32::MAX as i64 + 1,
    9_007_199_254_740_993,
    i64::MAX - 1,
    i64::MAX,
];

fn doubles() -> Vec<f64> {
    let tolerance = 1e-10f64;
    let mut doubles = vec![
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
        -0.0,
        0.0,
        5e-324,
        -5e-324,
        f64::MIN_POSITIVE,
        0.1,
        0.1f32 as f64,
        127.0,
        128.0,
        -32_768.0,
        i32::MAX as f64,
        i64::MAX as f64,
        i64::MIN as f64,
        f32::MAX as f64,
        f64::MAX,
        f64::MIN,
    ];
    for x in [0.0, 1.0, -1.0, 5.0, 0.05, 1e7] {
        for end in [x - tolerance, x + tolerance, x] {
            doubles.extend([end, end.next_up(), end.next_down()]);
        }
    }
    doubles
}

#[test]
fn a_shared_double_selects_what_one_per_row_does() {
    let doubles = doubles();
    let floats: Vec<f32> = doubles.iter().map(|&x| x as f32).collect();
    check(
        "DOUBLE",
        SqlType::DOUBLE,
        &doubles,
        SqlType::DOUBLE,
        &doubles,
        &ALL,
    );
    check(
        "DOUBLE",
        SqlType::FLOAT,
        &floats,
        SqlType::DOUBLE,
        &doubles,
        &ALL,
    );
    check(
        "DOUBLE",
        SqlType::BYTE,
        &BYTES,
        SqlType::DOUBLE,
        &doubles,
        &ALL,
    );
    check(
        "DOUBLE",
        SqlType::SHORT,
        &SHORTS,
        SqlType::DOUBLE,
        &doubles,
        &ALL,
    );
    check(
        "DOUBLE",
        SqlType::INT,
        &INTS,
        SqlType::DOUBLE,
        &doubles,
        &ALL,
    );
    check(
        "DOUBLE",
        SqlType::LONG,
        &LONGS,
        SqlType::DOUBLE,
        &doubles,
        &ALL,
    );
}

#[test]
fn a_shared_integer_selects_what_one_per_row_does() {
    let ints = longs("ADD_INT");
    check("INT", SqlType::BYTE, &BYTES, SqlType::INT, &INTS, &ints);
    check("INT", SqlType::SHORT, &SHORTS, SqlType::INT, &INTS, &ints);
    check("INT", SqlType::INT, &INTS, SqlType::INT, &INTS, &ints);
    let sources = longs("ADD_LONG");
    check(
        "LONG",
        SqlType::BYTE,
        &BYTES,
        SqlType::LONG,
        &LONGS,
        &sources,
    );
    check(
        "LONG",
        SqlType::SHORT,
        &SHORTS,
        SqlType::LONG,
        &LONGS,
        &sources,
    );
    check("LONG", SqlType::INT, &INTS, SqlType::LONG, &LONGS, &sources);
    check(
        "LONG",
        SqlType::LONG,
        &LONGS,
        SqlType::LONG,
        &LONGS,
        &sources,
    );
}

#[test]
fn a_shared_address_or_instant_selects_what_one_per_row_does() {
    let addresses: Vec<i32> = INTS.iter().copied().chain([-2]).collect();
    let sources = [Source::Constant, Source::Bind];
    check(
        "IPV4",
        SqlType::IPV4,
        &addresses,
        SqlType::IPV4,
        &addresses,
        &sources,
    );
    for (name, ty) in [
        ("DATE", SqlType::DATE),
        ("TIMESTAMP", SqlType::TIMESTAMP_MICRO),
        ("TIMESTAMP", SqlType::TIMESTAMP_NANO),
    ] {
        check(name, ty, &LONGS, ty, &LONGS, &sources);
    }
}

#[test]
fn a_shared_decimal_selects_what_one_per_row_does() {
    let sources = [Source::Constant, Source::Bind];
    // each at the scale of the column, one below it, and one above it
    let longs = [
        i64::MIN,
        -999_999_999_999_999_999,
        -1_000,
        -999,
        -99,
        -10,
        -1,
        0,
        5,
        9,
        10,
        99,
        100,
        9_999,
        999_999_999,
        1_000_000_000,
        999_999_999_999_999_999,
    ];
    let wide = [
        i128::MIN,
        -(10i128.pow(38) - 1),
        -(1 << 64),
        -99,
        0,
        99,
        1 << 63,
        10i128.pow(38) - 1,
    ];
    let bytes = [i8::MIN, -99, -10, -1, 0, 1, 5, 10, 99];
    let shorts = [i16::MIN, -9_999, -100, -99, -1, 0, 5, 99, 100, 9_999];
    let ints = [i32::MIN, -999_999_999, -1_000, -1, 0, 5, 100, 999_999_999];
    for scale in [1, 2, 3] {
        let ty = SqlType::decimal(18, scale);
        let beyond = SqlType::decimal(38, scale);
        macro_rules! check {
            ($($column_type:expr, $column:expr;)*) => {$(
                check("DECIMAL", $column_type, &$column, ty, &longs, &sources);
                check("DECIMAL", $column_type, &$column, beyond, &wide, &sources);
            )*};
        }
        check!(
            SqlType::decimal(2, 2), bytes;
            SqlType::decimal(4, 2), shorts;
            SqlType::decimal(9, 2), ints;
            SqlType::decimal(18, 2), longs;
            // integers are decimals without digits after the point
            SqlType::BYTE, BYTES;
            SqlType::SHORT, SHORTS;
            SqlType::INT, INTS;
            SqlType::LONG, LONGS;
        );
    }
}

/// Covers M3 AVX-512 `WIDE = 16` parity sweep: tail lengths `0..=33` and sparse `Sel::Rows`
/// across all available SIMD tiers for 32-bit `INT` and `FLOAT` arithmetic, comparisons, ranges,
/// and `IN` membership.
#[test]
fn wide_32bit_kernels_match_across_tails_and_sparse_selections() {
    use super::{state_on, values};
    use crate::kernel::expr::types::nulls;
    let tas = TestAllocatorState::new();
    let max_n = 33usize;
    let int_pool: [i32; 11] = [
        nulls::INT,
        nulls::INT + 1,
        -100,
        -1,
        0,
        1,
        2,
        5,
        10,
        1000,
        i32::MAX,
    ];
    let flt_pool: [f32; 9] = [
        f32::NAN,
        -0.0,
        0.0,
        -1.5,
        1.5,
        2.5,
        f32::INFINITY,
        f32::NEG_INFINITY,
        1e10,
    ];
    let a_int: Vec<i32> = (0..max_n).map(|i| int_pool[i % int_pool.len()]).collect();
    let b_int: Vec<i32> = (0..max_n)
        .map(|i| int_pool[(i * 3 + 2) % int_pool.len()])
        .collect();
    let a_flt: Vec<f32> = (0..max_n).map(|i| flt_pool[i % flt_pool.len()]).collect();
    let b_flt: Vec<f32> = (0..max_n)
        .map(|i| flt_pool[(i * 5 + 1) % flt_pool.len()])
        .collect();
    let flags: Vec<u8> = (0..max_n)
        .map(|i| (i % 3 == 1 || i % 7 == 0) as u8)
        .collect();

    let mut w = Writer::default();
    let add_i = {
        let a = w.column(0, SqlType::INT);
        let b = w.column(1, SqlType::INT);
        w.call("ADD_INT", SqlType::INT, &[a, b])
    };
    let mul_i = {
        let a = w.column(0, SqlType::INT);
        let b = w.column(1, SqlType::INT);
        w.call("MUL_INT", SqlType::INT, &[a, b])
    };
    let lt_i = {
        let a = w.column(0, SqlType::INT);
        let b = w.column(1, SqlType::INT);
        w.call("LT_INT", SqlType::BOOLEAN, &[a, b])
    };
    let eq_i = {
        let a = w.column(0, SqlType::INT);
        let b = w.column(1, SqlType::INT);
        w.call("EQ_INT", SqlType::BOOLEAN, &[a, b])
    };
    let range_i = {
        let a1 = w.column(0, SqlType::INT);
        let lo_i = w.constant(SqlType::INT, &(-1i32).to_le_bytes());
        let lt_lo = w.call("LT_INT", SqlType::BOOLEAN, &[a1, lo_i]);
        let not_lt = w.call("NOT", SqlType::BOOLEAN, &[lt_lo]);
        let a2 = w.column(0, SqlType::INT);
        let hi_i = w.constant(SqlType::INT, &10i32.to_le_bytes());
        let lt_hi = w.call("LT_INT", SqlType::BOOLEAN, &[a2, hi_i]);
        w.call("AND", SqlType::BOOLEAN, &[not_lt, lt_hi])
    };
    let in_bytes: Vec<u8> = [-100i64, 0, 2, 10]
        .into_iter()
        .flat_map(i64::to_le_bytes)
        .collect();
    let in_i = {
        let a = w.column(0, SqlType::INT);
        let list = w.constant_list(SqlType::LONG, &in_bytes, 4);
        w.call("IN_LONG", SqlType::BOOLEAN, &[a, list])
    };
    let add_f = {
        let a = w.column(2, SqlType::FLOAT);
        let b = w.column(3, SqlType::FLOAT);
        w.call("ADD_FLOAT", SqlType::FLOAT, &[a, b])
    };
    let mul_f = {
        let a = w.column(2, SqlType::FLOAT);
        let b = w.column(3, SqlType::FLOAT);
        w.call("MUL_FLOAT", SqlType::FLOAT, &[a, b])
    };
    // Sparse Sel::Rows via CASE on 32-bit ADD_INT, IN, and ADD_FLOAT
    let sp_add_i = {
        let fl = w.column(4, SqlType::BOOLEAN);
        let a = w.column(0, SqlType::INT);
        let b = w.column(1, SqlType::INT);
        let sum = w.call("ADD_INT", SqlType::INT, &[a, b]);
        let zero = w.constant(SqlType::INT, &0i32.to_le_bytes());
        w.call("CASE", SqlType::INT, &[fl, sum, zero])
    };
    let sp_in_i = {
        let fl = w.column(4, SqlType::BOOLEAN);
        let a = w.column(0, SqlType::INT);
        let list = w.constant_list(SqlType::LONG, &in_bytes, 4);
        let hit = w.call("IN_LONG", SqlType::BOOLEAN, &[a, list]);
        let zero = w.constant(SqlType::BOOLEAN, &[0]);
        w.call("CASE", SqlType::BOOLEAN, &[fl, hit, zero])
    };
    let sp_add_f = {
        let fl = w.column(4, SqlType::BOOLEAN);
        let a = w.column(2, SqlType::FLOAT);
        let b = w.column(3, SqlType::FLOAT);
        let sum = w.call("ADD_FLOAT", SqlType::FLOAT, &[a, b]);
        let zero = w.constant(SqlType::FLOAT, &0.0f32.to_le_bytes());
        w.call("CASE", SqlType::FLOAT, &[fl, sum, zero])
    };

    for r in [
        add_i, mul_i, lt_i, eq_i, range_i, in_i, add_f, mul_f, sp_add_i, sp_in_i, sp_add_f,
    ] {
        w.root(r);
    }

    let mut states: Vec<_> = tiers().into_iter().map(|t| state_on(&w, t, &tas)).collect();
    for st in &mut states {
        st.open().unwrap();
    }
    for len in 0..=max_n {
        let descs = [
            fixed(SqlType::INT, &a_int[..len]),
            fixed(SqlType::INT, &b_int[..len]),
            fixed(SqlType::FLOAT, &a_flt[..len]),
            fixed(SqlType::FLOAT, &b_flt[..len]),
            fixed(SqlType::BOOLEAN, &flags[..len]),
        ];
        // SAFETY: columns outlive evaluation.
        unsafe { states[0].evaluate(&descs, len) }.unwrap();
        let ref_i0 = values::<i32>(&states[0].outputs()[0], len);
        let ref_i1 = values::<i32>(&states[0].outputs()[1], len);
        let ref_b2 = values::<u8>(&states[0].outputs()[2], len);
        let ref_b3 = values::<u8>(&states[0].outputs()[3], len);
        let ref_b4 = values::<u8>(&states[0].outputs()[4], len);
        let ref_b5 = values::<u8>(&states[0].outputs()[5], len);
        let ref_f6: Vec<u32> = values::<f32>(&states[0].outputs()[6], len)
            .into_iter()
            .map(|v| {
                if v.is_nan() {
                    f32::NAN.to_bits()
                } else {
                    v.to_bits()
                }
            })
            .collect();
        let ref_f7: Vec<u32> = values::<f32>(&states[0].outputs()[7], len)
            .into_iter()
            .map(|v| {
                if v.is_nan() {
                    f32::NAN.to_bits()
                } else {
                    v.to_bits()
                }
            })
            .collect();
        let ref_i8 = values::<i32>(&states[0].outputs()[8], len);
        let ref_b9 = values::<u8>(&states[0].outputs()[9], len);
        let ref_f10: Vec<u32> = values::<f32>(&states[0].outputs()[10], len)
            .into_iter()
            .map(|v| {
                if v.is_nan() {
                    f32::NAN.to_bits()
                } else {
                    v.to_bits()
                }
            })
            .collect();

        for st in &mut states[1..] {
            // SAFETY: columns outlive evaluation.
            unsafe { st.evaluate(&descs, len) }.unwrap();
            assert_eq!(
                values::<i32>(&st.outputs()[0], len),
                ref_i0,
                "add_i len={len}"
            );
            assert_eq!(
                values::<i32>(&st.outputs()[1], len),
                ref_i1,
                "mul_i len={len}"
            );
            assert_eq!(
                values::<u8>(&st.outputs()[2], len),
                ref_b2,
                "lt_i len={len}"
            );
            assert_eq!(
                values::<u8>(&st.outputs()[3], len),
                ref_b3,
                "eq_i len={len}"
            );
            assert_eq!(
                values::<u8>(&st.outputs()[4], len),
                ref_b4,
                "range_i len={len}"
            );
            assert_eq!(
                values::<u8>(&st.outputs()[5], len),
                ref_b5,
                "in_i len={len}"
            );
            let got_f6: Vec<u32> = values::<f32>(&st.outputs()[6], len)
                .into_iter()
                .map(|v| {
                    if v.is_nan() {
                        f32::NAN.to_bits()
                    } else {
                        v.to_bits()
                    }
                })
                .collect();
            assert_eq!(got_f6, ref_f6, "add_f len={len}");
            let got_f7: Vec<u32> = values::<f32>(&st.outputs()[7], len)
                .into_iter()
                .map(|v| {
                    if v.is_nan() {
                        f32::NAN.to_bits()
                    } else {
                        v.to_bits()
                    }
                })
                .collect();
            assert_eq!(got_f7, ref_f7, "mul_f len={len}");
            assert_eq!(
                values::<i32>(&st.outputs()[8], len),
                ref_i8,
                "sp_add_i len={len}"
            );
            assert_eq!(
                values::<u8>(&st.outputs()[9], len),
                ref_b9,
                "sp_in_i len={len}"
            );
            let got_f10: Vec<u32> = values::<f32>(&st.outputs()[10], len)
                .into_iter()
                .map(|v| {
                    if v.is_nan() {
                        f32::NAN.to_bits()
                    } else {
                        v.to_bits()
                    }
                })
                .collect();
            assert_eq!(got_f10, ref_f10, "sp_add_f len={len}");
        }
    }
}

/// Exhaustive check for 64-bit mask paths (`LT_LONG`, `GE_LONG`, `EQ_DOUBLE`, `NE_DOUBLE`,
/// `LT_DOUBLE`, `GE_DOUBLE`, `DOUBLE` two-bound range/negated range, and `IN_LONG` for list
/// sizes 1..=16) across all SIMD tiers and non-multiple-of-32/64 tail lengths.
#[test]
fn wide_64bit_masks_match_scalar_across_tails_and_tiers() {
    use super::values;
    use SqlType as T;

    const DOUBLE_TOLERANCE: f64 = 0.000_000_000_1;
    let double_equals =
        |l: f64, r: f64| (!l.is_finite() && !r.is_finite()) || (l - r).abs() <= DOUBLE_TOLERANCE;
    let less_than_double = |a: f64, b: f64, is_negated: bool| {
        let is_eq = double_equals(a, b);
        if is_negated {
            is_eq || a > b
        } else {
            !is_eq && a < b
        }
    };
    let less_than_long = |a: i64, b: i64, is_negated: bool| {
        let is_eq = a == b;
        (is_eq || (a != i64::MIN && b != i64::MIN))
            && if is_negated {
                is_eq || a > b
            } else {
                !is_eq && a < b
            }
    };

    let tas = TestAllocatorState::new();
    let long_edges: [i64; 10] = [
        i64::MIN,
        i64::MIN + 1,
        -1_000_000,
        -2,
        -1,
        0,
        1,
        2,
        i64::MAX - 1,
        i64::MAX,
    ];
    let double_edges: [f64; 18] = [
        f64::NAN,
        -f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
        -0.0,
        0.0,
        5e-324,
        -5e-324,
        f64::MIN_POSITIVE,
        DOUBLE_TOLERANCE,
        DOUBLE_TOLERANCE.next_up(),
        DOUBLE_TOLERANCE.next_down(),
        -1.0,
        1.0,
        1.0 + DOUBLE_TOLERANCE,
        1.0 + 2.0 * DOUBLE_TOLERANCE,
        f64::MIN,
        f64::MAX,
    ];

    let in_lists: [&[i64]; 7] = [
        &[0],
        &[i64::MIN, i64::MAX],
        &[i64::MIN + 1, 0, i64::MAX],
        &[-2, -1, 1, 2],
        &[i64::MIN, i64::MIN + 1, -2, -1, 0, 1, 2, i64::MAX],
        &[10, 20, 30, 40, 50, 60, 70, 80, 90, 100],
        &[
            i64::MIN,
            i64::MIN + 1,
            -1_000_000,
            -2,
            -1,
            0,
            1,
            2,
            3,
            4,
            5,
            6,
            7,
            8,
            i64::MAX - 1,
            i64::MAX,
        ],
    ];

    let mut w = Writer::default();
    let (a, b) = (w.column(0, T::LONG), w.column(1, T::LONG));
    let r_lt_l = w.call("LT_LONG", T::BOOLEAN, &[a, b]);
    let (a, b) = (w.column(0, T::LONG), w.column(1, T::LONG));
    let r_ge_l = w.call_flags("LT_LONG", flags::NEGATED, T::BOOLEAN, &[a, b]);
    let (a, b) = (w.column(2, T::DOUBLE), w.column(3, T::DOUBLE));
    let r_eq_d = w.call("EQ_DOUBLE", T::BOOLEAN, &[a, b]);
    let (a, b) = (w.column(2, T::DOUBLE), w.column(3, T::DOUBLE));
    let r_ne_d = w.call_flags("EQ_DOUBLE", flags::NEGATED, T::BOOLEAN, &[a, b]);
    let (a, b) = (w.column(2, T::DOUBLE), w.column(3, T::DOUBLE));
    let r_lt_d = w.call("LT_DOUBLE", T::BOOLEAN, &[a, b]);
    let (a, b) = (w.column(2, T::DOUBLE), w.column(3, T::DOUBLE));
    let r_ge_d = w.call_flags("LT_DOUBLE", flags::NEGATED, T::BOOLEAN, &[a, b]);
    let a = w.column(2, T::DOUBLE);
    let c_one = w.constant(T::DOUBLE, &1.0f64.to_le_bytes());
    let r_eq_d1 = w.call("EQ_DOUBLE", T::BOOLEAN, &[a, c_one]);
    let a = w.column(2, T::DOUBLE);
    let c_one2 = w.constant(T::DOUBLE, &1.0f64.to_le_bytes());
    let r_ne_d1 = w.call_flags("EQ_DOUBLE", flags::NEGATED, T::BOOLEAN, &[a, c_one2]);
    w.root(r_lt_l);
    w.root(r_ge_l);
    w.root(r_eq_d);
    w.root(r_ne_d);
    w.root(r_lt_d);
    w.root(r_ge_d);
    w.root(r_eq_d1);
    w.root(r_ne_d1);

    let in_base = w.roots.len();
    for &list in &in_lists {
        let mut args = Vec::with_capacity(1 + list.len());
        args.push(w.column(0, T::LONG));
        for &val in list {
            args.push(w.long(val));
        }
        let r = w.call("IN_LONG", T::BOOLEAN, &args);
        w.root(r);
    }

    let program = shared(parse(&w, &tas).unwrap(), &tas);
    for tier in tiers() {
        let mut s = State::new(program.clone(), tier, tas.allocator()).unwrap();
        for len in [
            0usize, 1, 3, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 67, 100,
        ] {
            let la: Vec<i64> = (0..len).map(|i| long_edges[i % long_edges.len()]).collect();
            let lb: Vec<i64> = (0..len)
                .map(|i| long_edges[(i * 3 + 1) % long_edges.len()])
                .collect();
            let da: Vec<f64> = (0..len)
                .map(|i| double_edges[i % double_edges.len()])
                .collect();
            let db: Vec<f64> = (0..len)
                .map(|i| double_edges[(i * 5 + 2) % double_edges.len()])
                .collect();
            let columns = [
                fixed(T::LONG, &la),
                fixed(T::LONG, &lb),
                fixed(T::DOUBLE, &da),
                fixed(T::DOUBLE, &db),
            ];
            // SAFETY: columns outlive evaluation.
            unsafe { s.evaluate(&columns, len) }.unwrap();
            let out = s.outputs();
            let exp_lt_l: Vec<u8> = la
                .iter()
                .zip(&lb)
                .map(|(&x, &y)| less_than_long(x, y, false) as u8)
                .collect();
            let exp_ge_l: Vec<u8> = la
                .iter()
                .zip(&lb)
                .map(|(&x, &y)| less_than_long(x, y, true) as u8)
                .collect();
            let exp_eq_d: Vec<u8> = da
                .iter()
                .zip(&db)
                .map(|(&x, &y)| double_equals(x, y) as u8)
                .collect();
            let exp_ne_d: Vec<u8> = exp_eq_d.iter().map(|&v| 1 - v).collect();
            let exp_lt_d: Vec<u8> = da
                .iter()
                .zip(&db)
                .map(|(&x, &y)| less_than_double(x, y, false) as u8)
                .collect();
            let exp_ge_d: Vec<u8> = da
                .iter()
                .zip(&db)
                .map(|(&x, &y)| less_than_double(x, y, true) as u8)
                .collect();
            let exp_eq_d1: Vec<u8> = da.iter().map(|&x| double_equals(x, 1.0) as u8).collect();
            let exp_ne_d1: Vec<u8> = exp_eq_d1.iter().map(|&v| 1 - v).collect();
            assert_eq!(
                values::<u8>(&out[0], len),
                exp_lt_l,
                "LT_LONG {tier:?} {len}"
            );
            assert_eq!(
                values::<u8>(&out[1], len),
                exp_ge_l,
                "GE_LONG {tier:?} {len}"
            );
            assert_eq!(
                values::<u8>(&out[2], len),
                exp_eq_d,
                "EQ_DOUBLE {tier:?} {len}"
            );
            assert_eq!(
                values::<u8>(&out[3], len),
                exp_ne_d,
                "NE_DOUBLE {tier:?} {len}"
            );
            assert_eq!(
                values::<u8>(&out[4], len),
                exp_lt_d,
                "LT_DOUBLE {tier:?} {len}"
            );
            assert_eq!(
                values::<u8>(&out[5], len),
                exp_ge_d,
                "GE_DOUBLE {tier:?} {len}"
            );
            assert_eq!(
                values::<u8>(&out[6], len),
                exp_eq_d1,
                "EQ_D1 {tier:?} {len}"
            );
            assert_eq!(
                values::<u8>(&out[7], len),
                exp_ne_d1,
                "NE_D1 {tier:?} {len}"
            );
            for (k, &list) in in_lists.iter().enumerate() {
                let exp: Vec<u8> = la.iter().map(|v| list.contains(v) as u8).collect();
                assert_eq!(
                    values::<u8>(&out[in_base + k], len),
                    exp,
                    "IN_LONG({}) {tier:?} len={len}",
                    list.len()
                );
            }
        }
    }
}

#[test]
fn shared_int_div_and_rem_match_sql_semantics_across_tiers_and_tails() {
    use super::values;
    use crate::kernel::expr::types::nulls::INT as INT_NULL;
    use SqlType as T;

    let dividends: [i32; 24] = [
        INT_NULL,
        i32::MIN + 1,
        i32::MIN + 2,
        -(1 << 30) - 1,
        -(1 << 30),
        -(1 << 30) + 1,
        -1_000,
        -100,
        -10,
        -7,
        -3,
        -2,
        -1,
        0,
        1,
        2,
        3,
        7,
        10,
        100,
        (1 << 30) - 1,
        1 << 30,
        i32::MAX - 1,
        i32::MAX,
    ];
    let divisors: [i32; 28] = [
        0,
        INT_NULL,
        1,
        -1,
        2,
        -2,
        3,
        -3,
        4,
        -4,
        7,
        -7,
        8,
        -8,
        10,
        -10,
        16,
        -16,
        100,
        -100,
        1 << 29,
        -(1 << 29),
        1 << 30,
        -(1 << 30),
        i32::MAX - 1,
        -(i32::MAX - 1),
        i32::MAX,
        i32::MIN + 1,
    ];

    let tas = TestAllocatorState::new();
    let tiers = tiers();

    // 1. Constant divisors (dense) + scalar dividends across all tails and tiers.
    let mut w = Writer::default();
    for &d in &divisors {
        let a0 = w.column(0, T::INT);
        let b0 = w.int(d);
        let q = w.call("DIV_INT", T::INT, &[a0, b0]);
        w.root(q);
        let a1 = w.column(0, T::INT);
        let b1 = w.int(d);
        let r = w.call("REM_INT", T::INT, &[a1, b1]);
        w.root(r);
    }
    let scalar_base = w.roots.len();
    let scalar_cases = [
        (INT_NULL, 3),
        (INT_NULL, -1),
        (INT_NULL, 1),
        (i32::MIN + 1, -1),
        (-7, 3),
        (-7, -3),
        (7, -3),
        (42, 0),
        (42, INT_NULL),
    ];
    for &(a, b) in &scalar_cases {
        let ca = w.int(a);
        let cb = w.int(b);
        let q = w.call("DIV_INT", T::INT, &[ca, cb]);
        w.root(q);
        let ca2 = w.int(a);
        let cb2 = w.int(b);
        let r = w.call("REM_INT", T::INT, &[ca2, cb2]);
        w.root(r);
    }
    let program = shared(parse(&w, &tas).unwrap(), &tas);

    let expected_div = |a: i32, b: i32| {
        if a == INT_NULL || b == INT_NULL || b == 0 {
            INT_NULL
        } else {
            a / b
        }
    };
    let expected_rem = |a: i32, b: i32| {
        if a == INT_NULL || b == INT_NULL || b == 0 {
            INT_NULL
        } else {
            a % b
        }
    };

    for &tier in &tiers {
        let mut s = State::new(program.clone(), tier, tas.allocator()).unwrap();
        for len in [0usize, 1, 7, 8, 9, 15, 16, 17, 31, 32, 33, 65] {
            let col: Vec<i32> = dividends.iter().copied().cycle().take(len).collect();
            let columns = [fixed(T::INT, &col)];
            // SAFETY: columns outlive evaluation.
            unsafe { s.evaluate(&columns, len) }.unwrap();
            let out = s.outputs();
            for (i, &d) in divisors.iter().enumerate() {
                let exp_q: Vec<i32> = col.iter().map(|&a| expected_div(a, d)).collect();
                let exp_r: Vec<i32> = col.iter().map(|&a| expected_rem(a, d)).collect();
                assert_eq!(
                    values::<i32>(&out[2 * i], len),
                    exp_q,
                    "DIV_INT tier={tier:?} d={d} len={len}"
                );
                assert_eq!(
                    values::<i32>(&out[2 * i + 1], len),
                    exp_r,
                    "REM_INT tier={tier:?} d={d} len={len}"
                );
            }
            for (k, &(a, b)) in scalar_cases.iter().enumerate() {
                assert_eq!(
                    values::<i32>(&out[scalar_base + 2 * k], len),
                    vec![expected_div(a, b); len],
                    "scalar DIV_INT {a} / {b}"
                );
                assert_eq!(
                    values::<i32>(&out[scalar_base + 2 * k + 1], len),
                    vec![expected_rem(a, b); len],
                    "scalar REM_INT {a} % {b}"
                );
            }
        }
    }

    // 2. Bind-variable divisor mutated across executions on the same State + sparse CASE.
    let mut wb = Writer::default();
    let flag = wb.column(1, T::BOOLEAN);
    let a0 = wb.column(0, T::INT);
    let bd0 = wb.bind(0, T::INT);
    let q = wb.call("DIV_INT", T::INT, &[a0, bd0]);
    let zero = wb.int(0);
    let cq = wb.call("CASE", T::INT, &[flag, q, zero]);
    wb.root(cq);
    let flag2 = wb.column(1, T::BOOLEAN);
    let a1 = wb.column(0, T::INT);
    let bd1 = wb.bind(0, T::INT);
    let r = wb.call("REM_INT", T::INT, &[a1, bd1]);
    let zero2 = wb.int(0);
    let cr = wb.call("CASE", T::INT, &[flag2, r, zero2]);
    wb.root(cr);
    let pb = shared(parse(&wb, &tas).unwrap(), &tas);
    let len = 37usize;
    let col: Vec<i32> = dividends.iter().copied().cycle().take(len).collect();
    let mask: Vec<u8> = (0..len).map(|i| (i % 3 != 0) as u8).collect();
    let cols = [fixed(T::INT, &col), fixed(T::BOOLEAN, &mask)];
    for &tier in &tiers {
        let mut st = SlottedState::new(State::new(pb.clone(), tier, tas.allocator()).unwrap());
        for &d in &divisors {
            st.bind_value(0, Some(&d.to_le_bytes()));
            // SAFETY: cols outlive evaluation.
            unsafe { st.evaluate(&cols, len) }.unwrap();
            let exp_q: Vec<i32> = col
                .iter()
                .zip(&mask)
                .map(|(&a, &m)| if m == 1 { expected_div(a, d) } else { 0 })
                .collect();
            let exp_r: Vec<i32> = col
                .iter()
                .zip(&mask)
                .map(|(&a, &m)| if m == 1 { expected_rem(a, d) } else { 0 })
                .collect();
            assert_eq!(values::<i32>(&st.outputs()[0], len), exp_q, "bind DIV {d}");
            assert_eq!(values::<i32>(&st.outputs()[1], len), exp_r, "bind REM {d}");
        }
    }
}
