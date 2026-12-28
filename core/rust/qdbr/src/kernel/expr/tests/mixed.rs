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

//! Arithmetic of a LONG or a DOUBLE with a narrower operand gives what Java computes
//! of the operand's value, and converts it in no instruction of its own.

use super::ranges::Bytes;
use super::{evaluate, fixed, parse, shared, state_on, tiers, Writer, INT_NULL, LONG_NULL};
use crate::allocator::TestAllocatorState;
use crate::kernel::expr::state::State;
use crate::kernel::expr::types::SqlType;

const INTS: [i32; 7] = [INT_NULL, INT_NULL + 1, -7, 0, 1, 1_000_003, i32::MAX];
const LONGS: [i64; 11] = [
    LONG_NULL,
    LONG_NULL + 1,
    // the bits of the INT NULL are a LONG as any other
    INT_NULL as i64,
    -4_503_599_627_370_497,
    -3,
    0,
    1,
    10_000,
    9_007_199_254_740_993,
    i64::MAX - 1,
    i64::MAX,
];
const FLOATS: [f32; 9] = [
    f32::NAN,
    f32::MIN,
    -1.5,
    -0.0,
    0.0,
    1e-45,
    0.1,
    16_777_216.0,
    f32::MAX,
];
const DOUBLES: [f64; 10] = [
    f64::NAN,
    f64::MIN,
    -2_147_483_648.0,
    -0.0,
    0.0,
    5e-324,
    0.1,
    3.5,
    1e300,
    f64::MAX,
];

/// A value of the wider type, where NULL is `None`.
trait Wide: Bytes {
    const TYPE: SqlType;
    const OPERATIONS: [&'static str; 4];

    /// Java's value of operation `index` over operands neither of which is NULL.
    fn compute(index: usize, a: Self, b: Self) -> Option<Self>;

    fn of(value: Option<Self>) -> Self;

    /// The value's bits, one NaN for all of them.
    fn bits(self) -> u64;
}

impl Wide for i64 {
    const TYPE: SqlType = SqlType::LONG;
    const OPERATIONS: [&'static str; 4] = ["ADD_LONG", "SUB_LONG", "MUL_LONG", "DIV_LONG"];

    fn compute(index: usize, a: i64, b: i64) -> Option<i64> {
        match index {
            0 => Some(a.wrapping_add(b)),
            1 => Some(a.wrapping_sub(b)),
            2 => Some(a.wrapping_mul(b)),
            _ => (b != 0).then(|| a.wrapping_div(b)),
        }
    }

    fn of(value: Option<i64>) -> i64 {
        value.unwrap_or(LONG_NULL)
    }

    fn bits(self) -> u64 {
        self as u64
    }
}

impl Wide for f64 {
    const TYPE: SqlType = SqlType::DOUBLE;
    const OPERATIONS: [&'static str; 4] = ["ADD_DOUBLE", "SUB_DOUBLE", "MUL_DOUBLE", "DIV_DOUBLE"];

    fn compute(index: usize, a: f64, b: f64) -> Option<f64> {
        match index {
            0 => Some(a + b),
            1 => Some(a - b),
            2 => Some(a * b),
            _ => Some(a / b).filter(|quotient| quotient.is_finite()),
        }
    }

    fn of(value: Option<f64>) -> f64 {
        value.unwrap_or(f64::NAN)
    }

    fn bits(self) -> u64 {
        if self.is_nan() {
            f64::NAN.to_bits()
        } else {
            self.to_bits()
        }
    }
}

/// Computes every operation over each pair of a value of `wide` and one of `narrow`,
/// which `widen` reads, on either side, with a column of both and with each value of the
/// wide type as a constant, on every tier.
fn check<W: Wide, N: Bytes>(
    narrow_type: SqlType,
    narrow: &[N],
    wide: &[W],
    widen: impl Fn(N) -> Option<W>,
) {
    // more pairs than a loop takes at a step, and a tail
    let pairs: Vec<(N, W)> = narrow
        .iter()
        .flat_map(|&x| wide.iter().map(move |&y| (x, y)))
        .cycle()
        .take(2 * narrow.len() * wide.len() + 5)
        .collect();
    let rows = pairs.len();
    let (xs, ys): (Vec<N>, Vec<W>) = pairs.iter().copied().unzip();
    let present = |y: W| Some(y).filter(|y| y.bits() != W::of(None).bits());
    let expected = |index: usize, is_first: bool, x: N, y: W| {
        let (x, y) = (widen(x), present(y));
        let (a, b) = if is_first { (x, y) } else { (y, x) };
        W::of(a.zip(b).and_then(|(a, b)| W::compute(index, a, b)))
    };
    for tier in tiers() {
        for (index, name) in W::OPERATIONS.into_iter().enumerate() {
            for is_first in [true, false] {
                let run = |constant: Option<W>| {
                    let tas = TestAllocatorState::new();
                    let mut w = Writer::default();
                    let x = w.column(0, narrow_type);
                    let y = match constant {
                        Some(value) => w.constant(W::TYPE, &value.bytes()),
                        None => w.column(1, W::TYPE),
                    };
                    let args = if is_first { [x, y] } else { [y, x] };
                    let result = w.call(name, W::TYPE, &args);
                    w.root(result);
                    let program = parse(&w, &tas).unwrap_or_else(|e| panic!("{e}"));
                    // the operands and the operation
                    let count = program.instrs().len();
                    let mut s = State::new(shared(program, &tas), tier, tas.allocator()).unwrap();
                    let columns = [fixed(narrow_type, &xs), fixed(W::TYPE, &ys)];
                    (evaluate::<W>(&mut s, &columns, rows).remove(0), count)
                };
                let (results, count) = run(None);
                assert_eq!(count, 3, "{name}");
                for (row, &(x, y)) in pairs.iter().enumerate() {
                    assert_eq!(
                        results[row].bits(),
                        expected(index, is_first, x, y).bits(),
                        "{name} of {x:?} and {y:?}, {is_first}, {tier:?}, row {row}"
                    );
                }
                for &constant in wide {
                    let (results, _) = run(Some(constant));
                    for (row, &x) in xs.iter().enumerate() {
                        assert_eq!(
                            results[row].bits(),
                            expected(index, is_first, x, constant).bits(),
                            "{name} of {x:?} and the constant {constant:?}, {is_first}, {tier:?}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn a_long_and_an_int() {
    check::<i64, i32>(SqlType::INT, &INTS, &LONGS, |x| {
        (x != INT_NULL).then_some(x as i64)
    });
}

#[test]
fn a_double_and_an_int() {
    check::<f64, i32>(SqlType::INT, &INTS, &DOUBLES, |x| {
        (x != INT_NULL).then_some(x as f64)
    });
}

#[test]
fn a_double_and_a_long() {
    check::<f64, i64>(SqlType::LONG, &LONGS, &DOUBLES, |x| {
        (x != LONG_NULL).then_some(x as f64)
    });
}

#[test]
fn a_double_and_a_float() {
    check::<f64, f32>(SqlType::FLOAT, &FLOATS, &DOUBLES, |x| {
        (!x.is_nan()).then_some(x as f64)
    });
}

#[test]
fn an_operand_all_rows_share_is_converted_once() {
    // the LONG a column has, the INT a constant: one conversion a batch, which leaves
    // the operation of two LONGs, with its division by one value
    let tas = TestAllocatorState::new();
    for tier in tiers() {
        let mut w = Writer::default();
        for (name, constant) in [("ADD_LONG", 2), ("DIV_LONG", -3), ("DIV_LONG", 0)] {
            let a = w.column(0, SqlType::LONG);
            let b = w.int(constant);
            let result = w.call(name, SqlType::LONG, &[a, b]);
            w.root(result);
        }
        let mut s = state_on(&w, tier, &tas);
        let column = [7, LONG_NULL, -9, i64::MAX];
        let out = evaluate::<i64>(&mut s, &[fixed(SqlType::LONG, &column)], 4);
        assert_eq!(
            out,
            [
                [9, LONG_NULL, -7, LONG_NULL + 1],
                [-2, LONG_NULL, 3, -(i64::MAX / 3)],
                [LONG_NULL; 4],
            ]
        );
    }
}
