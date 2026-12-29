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

//! Values an execution fixes or changes from row to row: the sets of IN, the
//! choices of SWITCH, clocks and sequences, the random functions and the calls
//! Java's comparison tests check every operation against the
//! kernel it ports; these pin what evaluates, on which rows and in which
//! order.

use super::layouts::{read, utf16, Bytes, Column};
use super::*;
use crate::kernel::expr::output::{Lifetime, Values};
use crate::kernel::expr::random::{Rnd, Sequence};
use crate::kernel::expr::state::Options;
use crate::kernel::expr::types::{null_bytes, tag};
use crate::kernel::simd::Isa;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::array::from_fn;

/// The texts of a STRING output.
fn strings(s: &State, root: usize, rows: usize) -> Vec<Option<String>> {
    let output = &s.outputs()[root];
    let text = |units: Vec<u8>| {
        let units: Vec<u16> = units
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&unit| u16::from_le_bytes(unit))
            .collect();
        String::from_utf16(&units).unwrap()
    };
    read(output, rows)
        .into_iter()
        .map(|units| units.map(text))
        .collect()
}

/// A CHAR cast to a digit, which fails for any other CHAR.
fn digit(w: &mut Writer, column: u32) -> u16 {
    let text = w.column(column, SqlType::CHAR);
    w.call("CAST", SqlType::INT, &[text])
}

fn rows_failed(s: &State) -> Vec<(u16, u32)> {
    s.errors().iter().map(|e| (e.root, e.row)).collect()
}

/// Evaluates what may fail.
fn attempt(s: &mut State, columns: &[ColumnDesc], rows: usize) {
    // SAFETY: the columns outlive the evaluation.
    unsafe { s.evaluate(columns, rows) }.unwrap();
}

#[test]
fn a_let_evaluates_its_value_once() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    // LET(digit(c), r + r * 10)
    let value = digit(&mut w, 0);
    let first = w.instr("REF", 0, SqlType::INT, &[value], &[]);
    let second = w.instr("REF", 0, SqlType::INT, &[value], &[]);
    let ten = w.int(10);
    let product = w.call("MUL_INT", SqlType::INT, &[second, ten]);
    let sum = w.call("ADD_INT", SqlType::INT, &[first, product]);
    let root = w.instr("LET", 0, SqlType::INT, &[value, sum], &[]);
    w.root(root);
    let mut s = state(&w, &tas);
    let chars: Vec<u16> = "12x4".encode_utf16().collect();
    let columns = [fixed(SqlType::CHAR, &chars)];
    attempt(&mut s, &columns, 4);
    assert_eq!(values::<i32>(&s.outputs()[0], 4), [11, 22, INT_NULL, 44]);
    // one failure, of the one evaluation
    assert_eq!(rows_failed(&s), [(0, 2)]);
}

#[test]
fn a_let_must_enclose_its_references() {
    let tas = TestAllocatorState::new();
    let int = SqlType::INT;
    // a REF outside the body of a LET
    let mut w = Writer::default();
    let value = w.column(0, int);
    let reference = w.instr("REF", 0, int, &[value], &[]);
    w.root(reference);
    parse_error(&w, &tas);
    // a value with a REF that something but its LET reads
    let mut w = Writer::default();
    let value = w.column(0, int);
    let reference = w.instr("REF", 0, int, &[value], &[]);
    let sum = w.call("ADD_INT", int, &[value, reference]);
    w.root(sum);
    parse_error(&w, &tas);
    // a REF of another type
    let mut w = Writer::default();
    let value = w.column(0, int);
    let reference = w.instr("REF", 0, SqlType::LONG, &[value], &[]);
    let root = w.instr("LET", 0, SqlType::LONG, &[value, reference], &[]);
    w.root(root);
    parse_error(&w, &tas);
    // the body reads an instruction before the value
    let mut w = Writer::default();
    let other = w.column(1, int);
    let value = w.column(0, int);
    let reference = w.instr("REF", 0, int, &[value], &[]);
    let sum = w.call("ADD_INT", int, &[other, reference]);
    let root = w.instr("LET", 0, int, &[value, sum], &[]);
    w.root(root);
    parse_error(&w, &tas);
}

/// CASE k WHEN .. of three arms that fail on the rows they do not serve.
#[test]
fn a_choice_evaluates_the_chosen_arm_alone() {
    let tas = TestAllocatorState::new();
    for has_else in [true, false] {
        let mut w = Writer::default();
        let index = w.column(0, SqlType::INT);
        let mut args = vec![index];
        args.extend((1..4).map(|column| digit(&mut w, column)));
        let root = w.instr("CHOOSE", 0, SqlType::INT, &args, &[has_else as i64]);
        w.root(root);
        let mut s = state(&w, &tas);
        let index = [0, 1, 2, -1, 1, 0, INT_NULL, 7];
        let first: Vec<u16> = "1xxxx6xx".encode_utf16().collect();
        let second: Vec<u16> = "x2xx5xxx".encode_utf16().collect();
        let third: Vec<u16> = "xx34xx78".encode_utf16().collect();
        let columns = [
            fixed(SqlType::INT, &index),
            fixed(SqlType::CHAR, &first),
            fixed(SqlType::CHAR, &second),
            fixed(SqlType::CHAR, &third),
        ];
        let out = evaluate::<i32>(&mut s, &columns, 8);
        let null = INT_NULL;
        if has_else {
            assert_eq!(out, [[1, 2, 3, 4, 5, 6, 7, 8]]);
        } else {
            assert_eq!(out, [[1, 2, 3, null, 5, 6, null, null]]);
        }
        assert!(s.errors().is_empty());
    }
}

/// The narrower type that a decimal is computed in stays inside the program.
#[test]
fn a_root_has_the_type_its_reader_asked_for() {
    let tas = TestAllocatorState::new();
    let (narrow, wide) = (SqlType::decimal(1, 0), SqlType::decimal(2, 0));
    let mut w = Writer::default();
    let nine = w.constant(narrow, &[9]);
    let read = w.instr("READ", 0, wide, &[nine], &[]);
    w.root(read);
    let column = w.column(0, narrow);
    let read = w.instr("READ", 0, wide, &[column], &[]);
    w.root(read);
    let mut s = state(&w, &tas);
    let out = evaluate::<i8>(&mut s, &[fixed(narrow, &[7i8])], 1);
    assert_eq!(out, [[9], [7]]);
    assert_eq!(s.root_type(0), Some(wide));
    assert_eq!(s.root_type(1), Some(wide));
}

/// CASE WHEN .. THEN NULL END has type NULL. Its rows can still fail.
#[test]
fn a_choice_between_untyped_nulls_is_a_column_that_is_not_there() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let digit = digit(&mut w, 0);
    let one = w.constant(SqlType::INT, &1i32.to_le_bytes());
    let is_one = w.call("EQ_INT", SqlType::BOOLEAN, &[digit, one]);
    let null = w.constant(SqlType::NULL, &[0]);
    let root = w.call("CASE", SqlType::NULL, &[is_one, null]);
    w.root(root);
    let mut s = state(&w, &tas);
    for (digits, failed) in [("123", 0), ("1x3", 1)] {
        let digits: Vec<u16> = digits.encode_utf16().collect();
        let columns = [fixed(SqlType::CHAR, &digits)];
        // SAFETY: the column lives, and holds the rows.
        unsafe { s.evaluate(&columns, 3) }.unwrap();
        assert_eq!(s.outputs()[0].layout, layout::ABSENT);
        assert_eq!(s.outputs()[0].error_count, failed);
    }
}

/// CASE k WHEN .. of cheap arms, which are all computed, and of so many that
/// the rows of each are.
#[test]
fn a_choice_of_cheap_arms_blends_them() {
    let tas = TestAllocatorState::new();
    const NULL: [i64; 4] = [i64::MIN; 4];
    // more rows than a vector has lanes, and a rest
    let index: Vec<i32> = (0..100)
        .map(|row| [2, -1, 0, INT_NULL, 1, 25][row % 6])
        .collect();
    let values: Vec<i64> = (0..100).map(|row| row * 10).collect();
    let longs: Vec<[i64; 4]> = (0..100).map(|row| [row, 1, 2, 3]).collect();
    for arms in [3, 26] {
        for has_else in [true, false] {
            let mut w = Writer::default();
            // an instruction has one reader
            let mut narrow = vec![w.column(0, SqlType::INT)];
            let mut wide = vec![w.column(0, SqlType::INT)];
            for arm in 0..arms {
                narrow.push(if arm == 1 {
                    w.column(1, SqlType::LONG)
                } else {
                    w.constant(SqlType::LONG, &(arm as i64).to_le_bytes())
                });
                wide.push(w.column(2, SqlType::LONG256));
            }
            if has_else {
                narrow.push(w.constant(SqlType::LONG, &(-7i64).to_le_bytes()));
                wide.push(w.column(2, SqlType::LONG256));
            }
            let imms = [has_else as i64];
            let narrow = w.instr("CHOOSE", 0, SqlType::LONG, &narrow, &imms);
            let wide = w.instr("CHOOSE", 0, SqlType::LONG256, &wide, &imms);
            w.root(narrow);
            w.root(wide);
            let mut s = state(&w, &tas);
            let columns = [
                fixed(SqlType::INT, &index),
                fixed(SqlType::LONG, &values),
                fixed(SqlType::LONG256, &longs),
            ];
            attempt(&mut s, &columns, 100);
            let chosen = values_of_rows(&index, arms, has_else, &values);
            assert_eq!(super::values::<i64>(&s.outputs()[0], 100), chosen);
            let expected: Vec<[i64; 4]> = (0..100)
                .map(|row| match has_else || (0..arms).contains(&index[row]) {
                    true => longs[row],
                    false => NULL,
                })
                .collect();
            assert_eq!(super::values::<[i64; 4]>(&s.outputs()[1], 100), expected);
        }
    }
}

/// What the arms of `a_choice_of_cheap_arms_blends_them` give each row: arm 1
/// the value of the row, any other its number.
fn values_of_rows(index: &[i32], arms: i32, has_else: bool, values: &[i64]) -> Vec<i64> {
    index
        .iter()
        .zip(values)
        .map(|(&index, &value)| match index {
            1 => value,
            _ if (0..arms).contains(&index) => index as i64,
            _ if has_else => -7,
            _ => i64::MIN,
        })
        .collect()
}

#[test]
fn a_switch_key_is_the_first_equal_value() {
    let tas = TestAllocatorState::new();
    let keys = |ty: SqlType, whens: &[Vec<u8>], column: ColumnDesc, rows: usize| {
        let mut w = Writer::default();
        let key = w.column(0, ty);
        let mut args = vec![key];
        args.extend(whens.iter().map(|when| w.constant(ty, when)));
        let root = w.call("SWITCH_KEY", SqlType::INT, &args);
        w.root(root);
        let mut s = state(&w, &tas);
        s.open().unwrap();
        evaluate::<i32>(&mut s, &[column], rows).remove(0)
    };
    let longs = |values: &[i64]| -> Vec<Vec<u8>> {
        values.iter().map(|v| v.to_le_bytes().to_vec()).collect()
    };
    let column = [3, LONG_NULL, 5, 0, 7];
    assert_eq!(
        keys(
            SqlType::LONG,
            &longs(&[5, 3, 5, LONG_NULL]),
            fixed(SqlType::LONG, &column),
            5
        ),
        [1, 3, 0, -1, -1]
    );
    // both zeros, nearby values, and every value that is not finite are one key each
    let doubles: Vec<Vec<u8>> = [0.0f64, f64::NAN, 0.1]
        .iter()
        .map(|v| v.to_le_bytes().to_vec())
        .collect();
    let column = [
        -0.0,
        f64::from_bits(0xFFF8_0000_0000_0001),
        0.1,
        0.1 + 1e-12,
        f64::INFINITY,
    ];
    assert_eq!(
        keys(
            SqlType::DOUBLE,
            &doubles,
            fixed(SqlType::DOUBLE, &column),
            5
        ),
        [0, 1, 2, 2, 1]
    );
    let texts: Vec<Vec<u8>> = ["", "a long text", "ab", "a long texT", "ab"]
        .iter()
        .map(|text| utf16(text))
        .collect();
    let rows = [Some("ab"), Some("a long texT"), None, Some(""), Some("a")];
    let column = Column::strings(&rows.map(|row| row.map(utf16)));
    assert_eq!(
        keys(SqlType::STRING, &texts, column.desc(), 5),
        [2, 3, -1, 0, -1]
    );
}

/// The key and the values of a decimal switch have as many digits as they need.
#[test]
fn a_switch_key_is_a_decimal_of_any_digits() {
    let tas = TestAllocatorState::new();
    for arms in [3, 40] {
        let ty = SqlType::decimal(9, 2);
        let mut w = Writer::default();
        let column = w.column(0, SqlType::decimal_in(tag::DECIMAL32, 5, 2));
        let key = w.instr("READ", 0, ty, &[column], &[]);
        let mut args = vec![key];
        args.extend((0..arms).map(|arm| w.constant(ty, &(arm * 100 + 5i32).to_le_bytes())));
        args.push(w.constant(ty, &i32::MIN.to_le_bytes()));
        let root = w.call("SWITCH_KEY", SqlType::INT, &args);
        w.root(root);
        let mut s = state(&w, &tas);
        s.open().unwrap();
        let columns = [fixed(
            SqlType::decimal_in(tag::DECIMAL32, 5, 2),
            &[205, i32::MIN, 5, 206],
        )];
        assert_eq!(evaluate::<i32>(&mut s, &columns, 4), [[2, arms, 0, -1]]);
    }
}

/// A key takes the storage of the digits its values have, and the constants keep that of
/// the type SQL gives the key: the two compare in one that holds both.
#[test]
fn a_switch_key_compares_in_a_storage_that_holds_every_value() {
    let tas = TestAllocatorState::new();
    let wide = SqlType::decimal(76, 4);
    let of = |value: i128| -> Vec<u8> {
        let high = ((value >> 127) as i64).to_le_bytes();
        let words = [(value >> 64) as i64, value as i64].map(i64::to_le_bytes);
        [high, high, words[0], words[1]].concat()
    };
    let null = [i64::MIN, 0, 0, 0].map(i64::to_le_bytes).concat();
    // 1.5, -1.0, 99.9 and NULL, at one digit after the point
    let rows = [15i16, -10, 999, i16::MIN];
    let small = [of(-10_000), of(999_000), null.clone()];
    let above_64_bits = of(10i128.pow(30));
    // the constants, and what each row finds
    let cases: [(Vec<Vec<u8>>, [i32; 4]); 4] = [
        (small.to_vec(), [-1, 0, 1, 2]),
        // no key has the digits of the first value, whose low 64 bits are those of the next
        (
            vec![
                of((1i128 << 64) + 15_000),
                of(15_000),
                above_64_bits.clone(),
            ],
            [1, -1, -1, -1],
        ),
        // many values look the key up in a map
        (
            (0..40)
                .map(|arm| of(15_000 - 25_000 * arm))
                .chain([null])
                .collect(),
            [0, 1, -1, 40],
        ),
        (
            (0..40)
                .map(|arm| of(10i128.pow(30) + arm))
                .chain([of(999_000)])
                .collect(),
            [-1, -1, 40, -1],
        ),
    ];
    for (whens, expected) in cases {
        let mut w = Writer::default();
        let column = w.column(0, SqlType::decimal(3, 1));
        let mut args = vec![w.call("CAST", wide, &[column])];
        args.extend(whens.iter().map(|when| w.constant(wide, when)));
        let root = w.call("SWITCH_KEY", SqlType::INT, &args);
        w.root(root);
        let mut s = state(&w, &tas);
        s.open().unwrap();
        let columns = [fixed(SqlType::decimal(3, 1), &rows)];
        assert_eq!(evaluate::<i32>(&mut s, &columns, 4), [expected]);
    }
}

/// Keys of several words, which differ in one of them alone, and which a hash
/// that folds the words into one would take for equal.
#[test]
fn a_switch_key_of_many_words_is_the_first_equal_value() {
    const NULL: u64 = LONG_NULL as u64;
    fn check<const N: usize>(ty: SqlType, whens: &[[u64; N]], keys: &[[u64; N]]) {
        let tas = TestAllocatorState::new();
        let mut w = Writer::default();
        let mut args = vec![w.column(0, ty)];
        for when in whens {
            let bytes: Vec<u8> = when.iter().flat_map(|word| word.to_le_bytes()).collect();
            args.push(w.constant(ty, &bytes));
        }
        let root = w.call("SWITCH_KEY", SqlType::INT, &args);
        w.root(root);
        let mut s = state(&w, &tas);
        s.open().unwrap();
        let expected: Vec<i32> = keys
            .iter()
            .map(|key| {
                whens
                    .iter()
                    .position(|when| when == key)
                    .map_or(-1, |at| at as i32)
            })
            .collect();
        assert!(expected.contains(&-1) && expected.contains(&0));
        let out = evaluate::<i32>(&mut s, &[fixed(ty, keys)], keys.len());
        assert_eq!(out, [expected], "{ty} {whens:?}");
    }
    let words = [0, 1, 2, NULL, u64::MAX, 0x8000_0000_0000_0001];
    let mut pairs = vec![];
    let mut fours = vec![];
    for a in words {
        for b in words {
            pairs.push([a, b]);
            fours.extend([
                [a, b, 0, 0],
                [0, a, b, 0],
                [0, 0, a, b],
                [b, 0, 0, a],
                [a, a, b, b],
            ]);
        }
    }
    for ty in [SqlType::UUID, SqlType::LONG128] {
        check(ty, &[[0, 1]], &pairs);
        check(ty, &[[0, 1], [NULL, NULL], [1, 0], [0, 1]], &pairs);
        let some: Vec<[u64; 2]> = pairs.iter().copied().step_by(2).collect();
        check(ty, &some, &pairs);
    }
    check(SqlType::LONG256, &[[0, 0, 0, 1]], &fours);
    check(
        SqlType::LONG256,
        &[[NULL; 4], [0, 0, 0, 1], [1, 0, 0, 0]],
        &[&fours[..], &[[NULL; 4]]].concat(),
    );
    let some: Vec<[u64; 4]> = fours.iter().copied().step_by(3).collect();
    check(SqlType::LONG256, &some, &fours);
}

/// The sets of UUIDs and of LONG256s, small enough to compare every value and
/// larger ones, over all the rows and over the few that a CASE selects.
#[test]
fn sets_of_wide_values_hold_their_elements() {
    fn check<const N: usize>(name: &str, ty: SqlType, rng: &mut StdRng) {
        let tas = TestAllocatorState::new();
        let null = null_bytes(ty).unwrap();
        let null: [u64; N] =
            from_fn(|at| u64::from_le_bytes(null[at * 8..at * 8 + 8].try_into().unwrap()));
        for count in [1, 2, 4, 5, 8, 9, 16, 17, 40] {
            // the values share most of their words
            let mut elements: Vec<[u64; N]> = (0..count)
                .map(|_| from_fn(|_| rng.random_range(0..3) << 62 | rng.random_range(0..3)))
                .collect();
            if count % 2 == 0 {
                elements[count / 2] = null;
            }
            let keys: Vec<[u64; N]> = (0..203)
                .map(|row| {
                    let mut key = elements[rng.random_range(0..count)];
                    match row % 5 {
                        0 | 1 => key[rng.random_range(0..N)] ^= 1 << rng.random_range(0..64),
                        2 if row % 3 == 0 => key = null,
                        _ => {}
                    }
                    key
                })
                .collect();
            let flags: Vec<u8> = (0..keys.len()).map(|row| (row % 7 == 3) as u8).collect();
            let mut w = Writer::default();
            for is_arm in [false, true] {
                let mut args = vec![w.column(0, ty)];
                for element in &elements {
                    let bytes: Vec<u8> = element.iter().flat_map(|w| w.to_le_bytes()).collect();
                    args.push(w.constant(ty, &bytes));
                }
                let mut root = w.call(name, SqlType::BOOLEAN, &args);
                if is_arm {
                    let when = w.column(1, SqlType::BOOLEAN);
                    root = w.call("CASE", SqlType::BOOLEAN, &[when, root]);
                }
                w.root(root);
            }
            let all: Vec<u8> = keys
                .iter()
                .map(|key| elements.contains(key) as u8)
                .collect();
            let some: Vec<u8> = all.iter().zip(&flags).map(|(x, flag)| x & flag).collect();
            let expected = [all, some];
            for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                let program = parse(&w, &tas).unwrap_or_else(|e| panic!("{e}"));
                let mut s = State::new(shared(program, &tas), tier, tas.allocator()).unwrap();
                s.open().unwrap();
                let columns = [fixed(ty, &keys), fixed(SqlType::BOOLEAN, &flags)];
                let found = evaluate::<u8>(&mut s, &columns, keys.len());
                assert_eq!(found, expected, "{name} {:?} {elements:?}", tier.isa());
            }
        }
    }
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    check::<2>("IN_UUID", SqlType::UUID, &mut rng);
    check::<4>("IN_LONG256", SqlType::LONG256, &mut rng);
}

#[test]
fn sets_of_every_type_hold_their_elements() {
    let tas = TestAllocatorState::new();
    let uuid = SqlType::of(tag::UUID as i32);
    let is_in = |name: &str, ty: SqlType, elements: &[Vec<u8>], column: ColumnDesc, rows| {
        let mut w = Writer::default();
        let key = w.column(0, ty);
        let mut args = vec![key];
        args.extend(elements.iter().map(|element| w.constant(ty, element)));
        let root = w.call(name, SqlType::BOOLEAN, &args);
        w.root(root);
        let mut s = state(&w, &tas);
        s.open().unwrap();
        evaluate::<u8>(&mut s, &[column], rows).remove(0)
    };
    let bytes = |words: &[u64]| -> Vec<u8> { words.iter().flat_map(|w| w.to_le_bytes()).collect() };
    let column: [[u64; 2]; 3] = [[1, 2], [2, 1], [1, 1]];
    assert_eq!(
        is_in(
            "IN_UUID",
            uuid,
            &[bytes(&[1, 1]), bytes(&[1, 2])],
            fixed(uuid, &column),
            3
        ),
        [1, 0, 1]
    );
    let column = [1.0f64, 1.0 + 1e-11, f64::NAN, f64::NEG_INFINITY, 1.1];
    let one = bytes(&[1.0f64.to_bits()]);
    let null = bytes(&[f64::INFINITY.to_bits()]);
    let double = SqlType::DOUBLE;
    assert_eq!(
        is_in(
            "IN_DOUBLE",
            double,
            std::slice::from_ref(&one),
            fixed(double, &column),
            5
        ),
        [1, 1, 0, 0, 0]
    );
    // every value that is not finite is NULL
    assert_eq!(
        is_in("IN_DOUBLE", double, &[one, null], fixed(double, &column), 5),
        [1, 1, 1, 1, 0]
    );
    let column: Vec<u16> = "xy\0".encode_utf16().collect();
    let x = (b'x' as u16).to_le_bytes().to_vec();
    assert_eq!(
        is_in(
            "IN_CHAR",
            SqlType::CHAR,
            &[x],
            fixed(SqlType::CHAR, &column),
            3
        ),
        [1, 0, 0]
    );
}

#[test]
fn not_equal_to_all_of_an_array() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let key = w.column(0, SqlType::VARCHAR);
    let list = w.bind_list(0, SqlType::VARCHAR);
    let root = w.call("NOT_EQ_ALL", SqlType::BOOLEAN, &[key, list]);
    w.root(root);
    // the array of no element, which reads no key
    let key = w.column(0, SqlType::VARCHAR);
    let root = w.call("NOT_EQ_ALL", SqlType::BOOLEAN, &[key]);
    w.root(root);
    let mut s = slotted(&w, &tas);
    let bytes = |texts: &[Option<&str>]| -> Vec<Bytes> {
        texts
            .iter()
            .map(|text| text.map(|text| text.as_bytes().to_vec()))
            .collect()
    };
    let column = Column::varchar(&bytes(&[Some("a"), None, Some("a longer text"), Some("b")]));
    for (elements, expected) in [
        (vec![], [1, 1, 1, 1]),
        (vec![Some("a")], [0, 0, 1, 1]),
        (vec![Some("a longer text"), Some("b")], [1, 0, 0, 0]),
    ] {
        let list = Column::varchar(&bytes(&elements));
        s.bind_list(0, list.desc(), elements.len());
        s.open().unwrap();
        let out = evaluate::<u8>(&mut s, &[column.desc()], 4);
        assert_eq!(out, [expected.to_vec(), vec![1; 4]]);
    }
}

#[test]
fn a_sequence_counts_the_rows_that_evaluate_it() {
    let tas = TestAllocatorState::new();
    let ty = SqlType::TIMESTAMP_MICRO;
    let mut w = Writer::default();
    let condition = w.column(0, SqlType::BOOLEAN);
    let (start, step) = (w.long(100), w.column(1, SqlType::LONG));
    let sequence = w.call("TIMESTAMP_SEQUENCE", ty, &[start, step]);
    let root = w.call("CASE", ty, &[condition, sequence]);
    w.root(root);
    let mut s = state(&w, &tas);
    s.open().unwrap();
    let conditions = [1u8, 0, 1, 1];
    let steps = [1i64, 1_000, 2, 3];
    let columns = [
        fixed(SqlType::BOOLEAN, &conditions),
        fixed(SqlType::LONG, &steps),
    ];
    let run = |s: &mut State| evaluate::<i64>(s, &columns, 4).remove(0);
    assert_eq!(run(&mut s), [100, LONG_NULL, 101, 103]);
    assert_eq!(run(&mut s), [106, LONG_NULL, 107, 109]);
    s.to_top().unwrap();
    assert_eq!(run(&mut s), [100, LONG_NULL, 101, 103]);
    s.open().unwrap();
    assert_eq!(run(&mut s), [100, LONG_NULL, 101, 103]);
}

#[test]
fn a_clock_reads_the_time_or_the_one_the_host_set() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let ty = SqlType::TIMESTAMP_MICRO;
    let fixed_time = w.bind(0, SqlType::LONG);
    let declared = SqlType::LONG.code() as i64;
    let root = w.instr("SYSTEM_CLOCK", 0, ty, &[fixed_time], &[declared, 1_000]);
    w.root(root);
    let mut s = slotted(&w, &tas);
    s.bind_value(0, Some(&77i64.to_le_bytes()));
    s.open().unwrap();
    assert_eq!(evaluate::<i64>(&mut s, &[], 2), [[77, 77]]);
    s.bind_value(0, None);
    s.open().unwrap();
    let now = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros() as i64
    };
    let before = now();
    let read = evaluate::<i64>(&mut s, &[], 1)[0][0];
    assert!((before..=now()).contains(&read));
}

#[test]
fn a_lateral_limit_reads_its_default_for_null_alone() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let limit = w.column(0, SqlType::LONG);
    let text = w.column(1, SqlType::CHAR);
    let otherwise = w.call("CAST", SqlType::LONG, &[text]);
    let root = w.call("LATERAL_LIMIT", SqlType::LONG, &[limit, otherwise]);
    w.root(root);
    let mut s = state(&w, &tas);
    let limits = [5, LONG_NULL, -3, 0];
    let defaults: Vec<u16> = "x7xx".encode_utf16().collect();
    let columns = [
        fixed(SqlType::LONG, &limits),
        fixed(SqlType::CHAR, &defaults),
    ];
    attempt(&mut s, &columns, 4);
    assert_eq!(values::<i64>(&s.outputs()[0], 4), [5, 7, LONG_NULL, 0]);
    let [error] = s.errors() else {
        panic!("{:?}", s.errors())
    };
    assert_eq!(
        (error.row, error.kind, error.a),
        (2, ErrorKind::NegativeLimit as u16, -3)
    );
    // one limit for all rows
    let mut w = Writer::default();
    let limit = w.long(-1);
    let otherwise = w.long(4);
    let root = w.call("LATERAL_LIMIT", SqlType::LONG, &[limit, otherwise]);
    w.root(root);
    let mut s = state(&w, &tas);
    attempt(&mut s, &[], 2);
    assert_eq!(values::<i64>(&s.outputs()[0], 2), [LONG_NULL; 2]);
    assert_eq!(rows_failed(&s), [(0, 0), (0, 1)]);
}

#[test]
fn a_pivot_key_snaps_to_the_value_it_equals() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    for ty in [SqlType::DOUBLE, SqlType::FLOAT] {
        let key = w.column((ty == SqlType::FLOAT) as u32, ty);
        let mut args = vec![key];
        for value in [0.5f64, f64::NAN, 2.0] {
            args.push(w.constant(SqlType::DOUBLE, &value.to_le_bytes()));
        }
        let root = w.call("PIVOT_SNAP", ty, &args);
        w.root(root);
    }
    let mut s = state(&w, &tas);
    let doubles = [0.5 + 1e-11, 2.0 - 1e-11, 3.0, f64::INFINITY];
    let floats = [0.5f32, 2.0, 0.1, f32::NEG_INFINITY];
    attempt(
        &mut s,
        &[
            fixed(SqlType::DOUBLE, &doubles),
            fixed(SqlType::FLOAT, &floats),
        ],
        4,
    );
    assert_eq!(
        values::<f64>(&s.outputs()[0], 4),
        [0.5, 2.0, 3.0, f64::INFINITY]
    );
    assert_eq!(values::<f32>(&s.outputs()[1], 4), floats);
}

#[test]
fn extremes_skip_null_and_narrow() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    for name in ["GREATEST", "LEAST"] {
        let args = [
            w.column(0, SqlType::INT),
            w.column(1, SqlType::INT),
            w.int(3),
        ];
        let root = w.call(name, SqlType::INT, &args);
        w.root(root);
        let args = [w.column(0, SqlType::INT), w.column(1, SqlType::INT)];
        let root = w.call(name, SqlType::INT, &args);
        w.root(root);
    }
    let mut s = state(&w, &tas);
    // more than one block of the loop
    let rows = 700;
    let a: Vec<i32> = (0..rows)
        .map(|i| if i % 5 == 0 { INT_NULL } else { i % 11 - 5 })
        .collect();
    let b: Vec<i32> = (0..rows)
        .map(|i| if i % 3 == 0 { INT_NULL } else { i % 7 - 3 })
        .collect();
    let columns = [fixed(SqlType::INT, &a), fixed(SqlType::INT, &b)];
    let out = evaluate::<i32>(&mut s, &columns, rows as usize);
    for row in 0..rows as usize {
        let two = [a[row], b[row]];
        let present = || two.into_iter().filter(|&value| value != INT_NULL);
        assert_eq!(out[0][row], present().max().unwrap_or(3).max(3));
        assert_eq!(out[1][row], present().max().unwrap_or(INT_NULL));
        assert_eq!(out[2][row], present().min().unwrap_or(3).min(3));
        assert_eq!(out[3][row], present().min().unwrap_or(INT_NULL));
    }
    let mut w = Writer::default();
    for (name, ty) in [
        ("GREATEST", SqlType::DOUBLE),
        ("LEAST", SqlType::DOUBLE),
        ("GREATEST", SqlType::FLOAT),
    ] {
        let args = [w.column(0, SqlType::DOUBLE), w.column(1, SqlType::DOUBLE)];
        let root = w.call(name, ty, &args);
        w.root(root);
    }
    let mut s = state(&w, &tas);
    let a = [0.0, f64::NAN, f64::INFINITY, 1e300];
    let b = [-0.0, f64::NAN, 2.0, 1.0];
    let columns = [fixed(SqlType::DOUBLE, &a), fixed(SqlType::DOUBLE, &b)];
    attempt(&mut s, &columns, 4);
    let bits = |root: usize| values::<f64>(&s.outputs()[root], 4).map_bits();
    assert_eq!(
        bits(0),
        [0.0, f64::NEG_INFINITY, 2.0, 1e300].map(f64::to_bits)
    );
    assert_eq!(bits(1), [-0.0, f64::INFINITY, 2.0, 1.0].map(f64::to_bits));
    let floats = values::<f32>(&s.outputs()[2], 4);
    assert_eq!((floats[0], floats[2]), (0.0, 2.0));
    assert!(floats[1].is_nan() && floats[3].is_nan());
}

/// A FLOAT without a value is NaN, and never the infinity the comparison starts
/// from: one column, two and three, a whole block and a tail, and a constant.
#[test]
fn an_extreme_of_floats_without_a_value_is_null() {
    let tas = TestAllocatorState::new();
    let inputs = [f32::NAN, f32::INFINITY, f32::NEG_INFINITY, 1.5, -0.0];
    let rows = inputs.len().pow(3);
    let column = |digit: u32| -> Vec<f32> {
        let value = |row: usize| inputs[row / inputs.len().pow(digit) % inputs.len()];
        (0..rows).map(value).collect()
    };
    let held = [column(0), column(1), column(2)];
    let columns = [0, 1, 2].map(|at: usize| fixed(SqlType::FLOAT, &held[at]));
    for (name, is_greatest) in [("GREATEST", true), ("LEAST", false)] {
        for count in 1..=3 {
            for constant in [None, Some(f32::NAN), Some(0.5)] {
                let mut w = Writer::default();
                let mut args: Vec<_> = (0..count)
                    .map(|slot| w.column(slot, SqlType::FLOAT))
                    .collect();
                args.extend(
                    constant.map(|value: f32| w.constant(SqlType::FLOAT, &value.to_le_bytes())),
                );
                let root = w.call(name, SqlType::FLOAT, &args);
                w.root(root);
                let mut s = state(&w, &tas);
                let out = evaluate::<f32>(&mut s, &columns[..count as usize], rows);
                for row in 0..rows {
                    let values = held.iter().take(count as usize).map(|held| held[row]);
                    let present = values.chain(constant).filter(|value| value.is_finite());
                    // no row holds both zeros
                    let expected = present
                        .reduce(|a, b| if (a > b) == is_greatest { a } else { b })
                        .unwrap_or(f32::NAN);
                    let actual = out[0][row];
                    assert!(
                        actual == expected || actual.is_nan() && expected.is_nan(),
                        "{name} of {count} and {constant:?}, row {row}: {actual} for {expected}"
                    );
                }
            }
        }
    }
}

/// Every statement that computes something parses a program, so a parse allocates few lists: the
/// eight that the program keeps, which are the instructions, their arguments, immediates and
/// constants, the bytes of these, the roots, their types and their outputs; eight that it reads the
/// bytes with, which are the names, what it knows of each instruction, the arguments of one, their
/// positions, its immediates, the conversions, the converted arguments and which instructions fail;
/// and three to assign registers, which are the rooms, the open instructions and the free columns.
#[test]
fn a_program_of_numbers_takes_few_lists() {
    for count in [1, 2, 4] {
        let tas = TestAllocatorState::new();
        let mut w = Writer::default();
        for column in 0..count {
            let args = [w.column(column, SqlType::LONG), w.long(7)];
            let sum = w.call("ADD_LONG", SqlType::LONG, &args);
            w.root(sum);
        }
        let mut s = state(&w, &tas);
        assert_eq!(s.program().root_types().len(), count as usize);
        let tas = TestAllocatorState::new();
        let program = parse(&w, &tas).unwrap();
        assert_eq!((tas.malloc_count(), tas.realloc_count()), (8 + 8 + 3, 0));
        drop(program);
        // no batch without a dictionary looks for what one could answer
        s.open().unwrap();
        let longs = [1i64, -5, LONG_NULL];
        let columns = vec![fixed(SqlType::LONG, &longs); count as usize];
        attempt(&mut s, &columns, 3);
        let last = &s.outputs()[count as usize - 1];
        assert_eq!(values::<i64>(last, 3), [8, 2, LONG_NULL]);
        assert!(s.program().found_dict_sites().is_none());
    }
}

/// A constant that a function reads as another type is a constant as well: no execution
/// converts it.
#[test]
fn a_program_converts_its_constants() {
    let tas = TestAllocatorState::new();
    for value in [0, 7, -3, i32::MAX, INT_NULL] {
        let mut w = Writer::default();
        let args = [w.column(0, SqlType::LONG), w.int(value)];
        let sum = w.call("ADD_LONG", SqlType::LONG, &args);
        w.root(sum);
        let args = [w.column(1, SqlType::DOUBLE), w.int(value)];
        let sum = w.call("ADD_DOUBLE", SqlType::DOUBLE, &args);
        w.root(sum);
        assert_eq!(parse(&w, &tas).unwrap().layout().held(), [0u16; 0]);
        let mut s = state(&w, &tas);
        s.open().unwrap();
        let (longs, doubles) = ([1i64, -5, LONG_NULL], [1.5, -5.0, f64::NAN]);
        let columns = [
            fixed(SqlType::LONG, &longs),
            fixed(SqlType::DOUBLE, &doubles),
        ];
        attempt(&mut s, &columns, 3);
        let is_null = value == INT_NULL;
        let expected = [1, -5].map(|a| if is_null { LONG_NULL } else { a + value as i64 });
        let actual = values::<i64>(&s.outputs()[0], 3);
        assert_eq!(actual, [expected[0], expected[1], LONG_NULL]);
        let expected = [1.5, -5.0].map(|a| if is_null { f64::NAN } else { a + value as f64 });
        let actual = values::<f64>(&s.outputs()[1], 3);
        assert_eq!(
            format!("{actual:?}"),
            format!("{:?}", [expected[0], expected[1], f64::NAN])
        );
    }
}

trait MapBits {
    fn map_bits(self) -> Vec<u64>;
}

impl MapBits for Vec<f64> {
    fn map_bits(self) -> Vec<u64> {
        self.into_iter().map(f64::to_bits).collect()
    }
}

/// Appends a root of a random INT.
fn random_int(w: &mut Writer) -> u16 {
    w.call("RND_NUMBER", SqlType::INT, &[])
}

/// Two columns of random numbers draw for one row after another, as Java
/// projects them, whether every row draws or a condition decides.
#[test]
fn random_calls_draw_row_by_row() {
    let tas = TestAllocatorState::new();
    let rows = 5;
    let mut reference = Rnd::new(42, -7);
    let mut w = Writer::default();
    let a = random_int(&mut w);
    w.root(a);
    let (b, one) = (random_int(&mut w), w.int(1));
    let b = w.call("ADD_INT", SqlType::INT, &[b, one]);
    w.root(b);
    let mut s = state(&w, &tas);
    s.set_random(Rnd::new(42, -7));
    s.open().unwrap();
    for _ in 0..2 {
        let out = evaluate::<i32>(&mut s, &[], rows);
        for row in 0..rows {
            assert_eq!(out[0][row], reference.next_int());
            assert_eq!(out[1][row], reference.next_int().wrapping_add(1));
        }
    }
    // SAFETY: the state lives.
    assert_eq!(unsafe { *s.random_ptr() }, reference);

    let mut w = Writer::default();
    let (condition, a, b) = (w.column(0, SqlType::BOOLEAN), random_int(&mut w), w.int(0));
    let root = w.call("CASE", SqlType::INT, &[condition, a, b]);
    w.root(root);
    // a root without a call, and one that fails
    let root = digit(&mut w, 1);
    w.root(root);
    let b = random_int(&mut w);
    w.root(b);
    let mut s = state(&w, &tas);
    s.set_random(Rnd::new(42, -7));
    let mut reference = Rnd::new(42, -7);
    let conditions = [1u8, 0, 0, 1, 1];
    let chars: Vec<u16> = "1x3x5".encode_utf16().collect();
    let columns = [
        fixed(SqlType::BOOLEAN, &conditions),
        fixed(SqlType::CHAR, &chars),
    ];
    attempt(&mut s, &columns, rows);
    let [a, digits, b] = [0, 1, 2].map(|root| values::<i32>(&s.outputs()[root], rows));
    for row in 0..rows {
        let expected = if conditions[row] == 1 {
            reference.next_int()
        } else {
            0
        };
        assert_eq!(a[row], expected);
        assert_eq!(b[row], reference.next_int());
    }
    assert_eq!(digits, [1, INT_NULL, 3, INT_NULL, 5]);
    assert_eq!(rows_failed(&s), [(1, 1), (1, 3)]);
}

/// A row makes the second of two random calls when the first passes. Where that depends on
/// more than the call, the rows evaluate one after another, so what lies between the calls
/// and the rows kept takes the memory of a row.
#[test]
fn a_condition_between_random_calls_evaluates_row_by_row() {
    let tas = TestAllocatorState::new();
    let zeros = [0; 4096];
    let columns = [fixed(SqlType::INT, &zeros)];
    for has_column in [false, true] {
        let mut w = Writer::default();
        let is_negative = |w: &mut Writer, zero: u16| {
            let args = [random_int(w), zero];
            w.call("LT_INT", SqlType::BOOLEAN, &args)
        };
        let zero = if has_column {
            w.column(0, SqlType::INT)
        } else {
            w.int(0)
        };
        let first = is_negative(&mut w, zero);
        let zero = w.int(0);
        let second = is_negative(&mut w, zero);
        let root = w.call("AND", SqlType::BOOLEAN, &[first, second]);
        w.root(root);
        let mut s = state(&w, &tas);
        s.set_random(Rnd::new(42, -7));
        s.open().unwrap();
        assert_eq!(s.program().order().walk().is_none(), has_column);
        let mut reference = Rnd::new(42, -7);
        let before = tas.rss_mem_used();
        let mut kept = vec![0; zeros.len()];
        for _ in 0..2 {
            // SAFETY: the column outlives the evaluation.
            let count = unsafe { s.filter(&columns, kept.len(), 0, 0, None, &mut kept) }.unwrap();
            let passes = |_: &u32| reference.next_int() < 0 && reference.next_int() < 0;
            let expected: Vec<u32> = (0..kept.len() as u32).filter(passes).collect();
            assert_eq!(kept[..count], expected);
        }
        assert!(!has_column || tas.rss_mem_used() - before < kept.len());
    }
}

#[test]
fn a_random_call_fails_as_java_divides() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    // a range of no size, and a rate that makes one value in two NULL
    let args = [w.long(5), w.long(4), w.int(1)];
    let root = w.call("RND_RANGE", SqlType::INT, &args);
    w.root(root);
    let mut s = state(&w, &tas);
    let rows = 12;
    s.set_random(Rnd::new(42, -7));
    attempt(&mut s, &[], rows);
    let mut reference = Rnd::new(42, -7);
    let mut expected = vec![];
    for row in 0..rows as u32 {
        if reference.next_int() % 2 != 1 {
            reference.next_int();
            expected.push((0, row));
        }
    }
    assert_eq!(rows_failed(&s), expected);
    assert_eq!(s.errors()[0].kind, ErrorKind::DivisionByZero as u16);
    // no error of a value: the batch ends before the first row that fails
    let first = expected[0].1 as usize;
    assert_eq!(s.values().completed_rows(rows), first);
    assert_eq!(s.values().desc().failure, s.errors().as_ptr() as u64);
}

/// The size of a range wraps in its type, and Java's remainder takes any size but 0.
#[test]
fn a_range_of_any_size_leaves_the_remainder_of_java() {
    let tas = TestAllocatorState::new();
    let (int, long) = (i32::MAX as i64, i64::MAX);
    for (lo, hi) in [
        (7, 7),
        (0, 1),
        (-9, 10),
        (0, int),
        (-int, int),
        (0, long),
        (-long, long),
    ] {
        for (is_long, rate) in [(false, 0), (true, 0), (false, 2), (true, 2)] {
            let size = hi.wrapping_sub(lo).wrapping_add(1);
            if !is_long && size as i32 == 0 {
                continue;
            }
            let ty = if is_long { SqlType::LONG } else { SqlType::INT };
            let mut w = Writer::default();
            let args = [w.long(lo), w.long(hi), w.int(rate)];
            let root = w.call("RND_RANGE", ty, &args);
            w.root(root);
            let mut s = state(&w, &tas);
            s.set_random(Rnd::new(42, -7));
            s.open().unwrap();
            let mut rnd = Rnd::new(42, -7);
            let expected = (0..1_000).map(|_| {
                if rnd.next_int() % (rate + 1) == 1 {
                    if is_long {
                        LONG_NULL
                    } else {
                        INT_NULL as i64
                    }
                } else if is_long {
                    lo.wrapping_add(rnd.next_positive_long().wrapping_rem(size))
                } else {
                    let offset = rnd.next_positive_int().wrapping_rem(size as i32);
                    (lo as i32).wrapping_add(offset) as i64
                }
            });
            let expected: Vec<i64> = expected.collect();
            let actual = if is_long {
                evaluate::<i64>(&mut s, &[], 1_000).remove(0)
            } else {
                let values = evaluate::<i32>(&mut s, &[], 1_000).remove(0);
                values.into_iter().map(i64::from).collect()
            };
            assert_eq!(
                actual, expected,
                "{lo}..={hi}, 1 in {rate} NULL, long {is_long}"
            );
        }
    }
}

#[test]
fn random_symbols_share_a_dictionary() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let texts = ["b", "a", "b", "a longer symbol"];
    let mut args: Vec<u16> = texts
        .iter()
        .map(|text| w.constant(SqlType::STRING, &utf16(text)))
        .collect();
    args.push(w.null(SqlType::STRING));
    let symbol = w.call("LIST", SqlType::SYMBOL, &args);
    let root = w.call("CAST", SqlType::STRING, &[symbol]);
    w.root(root);
    let mut s = state(&w, &tas);
    for _ in 0..2 {
        s.open().unwrap();
        attempt(&mut s, &[], 7);
        let expected = ["b", "a", "b", "a longer symbol"].map(|text| Some(text.to_string()));
        let mut turns = expected.to_vec();
        turns.push(None);
        turns.extend_from_slice(&expected[..2]);
        assert_eq!(strings(&s, 0, 7), turns);
        // the next batch goes on
        attempt(&mut s, &[], 1);
        assert_eq!(strings(&s, 0, 1), [Some("b".to_string())]);
    }
}

/// The JVM has the names of the characters, so a pattern that uses one opens
/// once Java told it.
#[test]
fn a_pattern_opens_once_java_named_its_characters() {
    let tas = TestAllocatorState::new();
    let units =
        |text: &str| -> Vec<[u8; 2]> { text.encode_utf16().map(u16::to_le_bytes).collect() };
    for (name, character) in [("DIGIT ONE", Some('1' as u32)), ("A \u{1f600}", None)] {
        let mut w = Writer::default();
        let text = w.column(0, SqlType::STRING);
        let pattern = w.bind(0, SqlType::STRING);
        let root = w.instr(
            "MATCH",
            0,
            SqlType::BOOLEAN,
            &[text, pattern],
            &[
                SqlType::STRING.code() as i64,
                SqlType::STRING.code() as i64,
                7,
            ],
        );
        w.root(root);
        let mut s = slotted(&w, &tas);
        s.bind_value(0, Some(&utf16(&format!(r"\N{{DIGIT TWO}}|\N{{{name}}}"))));
        for (asked, answer) in [("DIGIT TWO", Some('2' as u32)), (name, character)] {
            s.open().unwrap();
            let error = s.errors()[0];
            assert_eq!(error.kind, ErrorKind::RegexName as u16);
            // SAFETY: the data lasts until the state opens again.
            let told = unsafe { error.data() };
            assert_eq!(told, utf16(asked));
            s.name_character(&units(asked), answer);
        }
        s.open().unwrap();
        if character.is_none() {
            assert_eq!(s.errors()[0].kind, ErrorKind::RegexSyntax as u16);
            continue;
        }
        let texts = ["1", "2", "3"].map(|text| Some(utf16(text)));
        let texts = Column::strings(&texts);
        attempt(&mut s, &[texts.desc()], 3);
        assert!(s.errors().is_empty());
        assert_eq!(values::<u8>(&s.outputs()[0], 3), [1, 1, 0]);
    }
}

/// A random array of more elements than the server allows fails, and none does
/// for the lengths of an empty one.
#[test]
fn random_arrays_fail_past_the_limit() {
    let tas = TestAllocatorState::new();
    // DOUBLE[][], as `ColumnType.encodeArrayType` makes it
    let ty = SqlType::of(1 << 14 | (tag::DOUBLE as i32) << 8 | tag::ARRAY as i32);
    for (lengths, is_large) in [([4, 3], true), ([3, 3], false), ([i32::MAX, 0], false)] {
        let mut w = Writer::default();
        let mut args = vec![w.int(0), w.int(0), w.int(11), w.int(7)];
        args.extend(lengths.map(|length| w.int(length)));
        let root = w.call("RND_ARRAY", ty, &args);
        w.root(root);
        let mut s = state(&w, &tas);
        attempt(&mut s, &[], 1);
        if !is_large {
            assert!(s.errors().is_empty());
            continue;
        }
        let error = s.errors()[0];
        assert_eq!(error.kind, ErrorKind::RandomArraySize as u16);
        assert_eq!((error.a, error.b), (7, 11));
        // SAFETY: the data lasts until the next evaluation.
        let shape = unsafe { error.data() };
        assert_eq!(shape, lengths.map(i32::to_le_bytes).as_flattened());
    }
}

/// A factory holds its programs from the plan on, whatever their number.
#[test]
fn a_program_takes_the_memory_of_its_instructions() {
    use SqlType as T;
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let mut sum = w.column(0, T::LONG);
    let terms = 32;
    for _ in 0..terms {
        let one = w.long(1);
        sum = w.call("ADD_LONG", T::LONG, &[sum, one]);
    }
    w.root(sum);
    let program = Program::parse(&w.bytes(), tas.allocator()).unwrap();
    // the column, then a constant and a sum of two arguments for each term, and the program itself
    let most = 80 + terms * (2 * 80 + 32 + 2 * 2) + 512;
    let used = tas.rss_mem_used();
    assert!(used <= most, "{used} > {most}");
    drop(program);
    assert_eq!(0, tas.rss_mem_used());
}

/// Every kernel with state, over batches of one size: the first ones make the
/// room the later ones use.
#[test]
fn batches_after_the_first_allocate_nothing() {
    use SqlType as T;
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    // sets, and the choice of a key read twice
    let (key, five, null) = (w.column(0, T::LONG), w.long(5), w.long(LONG_NULL));
    let root = w.call("IN_LONG", T::BOOLEAN, &[key, five, null]);
    w.root(root);
    let text = w.column(1, T::STRING);
    let (a, b) = (
        w.constant(T::STRING, &utf16("a")),
        w.constant(T::STRING, &utf16("a longer text")),
    );
    let root = w.call("IN_STR", T::BOOLEAN, &[text, a, b]);
    w.root(root);
    let (key, five) = (w.column(0, T::LONG), w.long(5));
    let index = w.call("SWITCH_KEY", T::INT, &[key, five]);
    let value = w.column(0, T::LONG);
    let first = w.instr("REF", 0, T::LONG, &[value], &[]);
    let second = w.instr("REF", 0, T::LONG, &[value], &[]);
    let sum = w.call("ADD_LONG", T::LONG, &[first, second]);
    let sum = w.instr("LET", 0, T::LONG, &[value, sum], &[]);
    let one = w.long(1);
    let root = w.instr("CHOOSE", 0, T::LONG, &[index, sum, one], &[1]);
    w.root(root);
    // symbols of the state, and those a condition draws row by row
    let text = w.column(1, T::STRING);
    let root = w.call("CAST", T::SYMBOL, &[text]);
    w.root(root);
    let args = ["b", "a longer symbol"].map(|text| w.constant(T::STRING, &utf16(text)));
    let symbol = w.call("RND_LIST", T::SYMBOL, &args);
    let (key, five) = (w.column(0, T::LONG), w.long(5));
    let is_five = w.call("EQ_LONG", T::BOOLEAN, &[key, five]);
    let root = w.call("CASE", T::SYMBOL, &[is_five, symbol]);
    w.root(root);
    // texts of one length, a sequence and a clock
    let args = [w.int(20), w.int(20), w.int(0)];
    let root = w.call("RND_TEXT", T::STRING, &args);
    w.root(root);
    let args = [w.long(0), w.long(10)];
    let root = w.call("TIMESTAMP_SEQUENCE", T::TIMESTAMP_NANO, &args);
    w.root(root);
    let null = w.long(LONG_NULL);
    let declared = T::LONG.code() as i64;
    let root = w.instr(
        "SYSTEM_CLOCK",
        0,
        T::TIMESTAMP_NANO,
        &[null],
        &[declared, 1_000],
    );
    w.root(root);
    let mut s = state(&w, &tas);
    s.set_random(Rnd::new(42, -7));
    s.open().unwrap();
    let rows = 100;
    let keys: Vec<i64> = (0..rows as i64).map(|row| row % 7).collect();
    let texts = ["a", "", "a longer text", "b"].map(utf16);
    let texts: Vec<Bytes> = (0..rows).map(|row| texts.get(row % 5).cloned()).collect();
    let texts = Column::strings(&texts);
    let columns = [fixed(T::LONG, &keys), texts.desc()];
    let run = |s: &mut State| {
        // SAFETY: the columns outlive the evaluation.
        unsafe { s.evaluate(&columns, rows) }.unwrap();
        assert!(s.errors().is_empty());
    };
    run(&mut s);
    run(&mut s);
    let allocated = (tas.malloc_count(), tas.realloc_count());
    for _ in 0..5 {
        run(&mut s);
    }
    assert_eq!(allocated, (tas.malloc_count(), tas.realloc_count()));
}

/// Between two executions a state holds no value, and the next computes as the first did.
#[test]
fn a_renewed_state_holds_no_value() {
    use SqlType as T;
    let tas = TestAllocatorState::new().with_memory_tracker();
    let mut w = Writer::default();
    // a set and a pattern of the execution, a table by the keys of a dictionary, and a failure
    let args = [w.column(0, T::LONG), w.bind(0, T::LONG)];
    let root = w.call("IN_LONG", T::BOOLEAN, &args);
    w.root(root);
    let args = [w.column(1, T::STRING), w.bind(1, T::STRING)];
    let root = w.call("CONCAT", T::STRING, &args);
    w.root(root);
    let root = digit(&mut w, 2);
    w.root(root);
    let keys = [1i64, 2, LONG_NULL];
    let texts = Column::strings(&["a", "", "a text longer than a view"].map(|t| Some(utf16(t))));
    let chars: Vec<u16> = "1x3".encode_utf16().collect();
    let columns = [fixed(T::LONG, &keys), texts.desc(), fixed(T::CHAR, &chars)];
    let mut s = slotted(&w, &tas);
    let mut values_of_execution = [(1i64, "-one"), (2, "-another, longer than a view")]
        .into_iter()
        .cycle();
    assert_keeps_memory(&tas, false, |excess| {
        // no value of the execution before stays
        assert!(s.open().is_err());
        let (key, suffix) = values_of_execution.next().unwrap();
        s.bind_value(0, Some(&key.to_le_bytes()));
        s.bind_value(1, Some(&utf16(suffix)));
        s.open().unwrap();
        attempt(&mut s, &columns, 3);
        let expected = keys.map(|k| (k == key) as u8);
        assert_eq!(values::<u8>(&s.outputs()[0], 3), expected);
        let expected =
            ["a", "", "a text longer than a view"].map(|text| Some(format!("{text}{suffix}")));
        assert_eq!(strings(&s, 1, 3), expected);
        assert_eq!(values::<i32>(&s.outputs()[2], 3), [1, INT_NULL, 3]);
        assert_eq!(rows_failed(&s), [(2, 1)]);
        s.renew(&mut Excess::new(excess));
    });
    drop(s);
    assert_eq!((0, 0), (tas.tracker_used(), tas.rss_mem_used()));
}

/// The errors of an evaluation belong to its values: each output tells its own,
/// also when the batch evaluates in pieces, and they and their texts last until
/// another evaluation writes the values.
#[test]
fn errors_last_as_long_as_the_values() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    for column in 0..2 {
        let text = w.column(column, SqlType::STRING);
        let number = w.call("READ", SqlType::LONG, &[text]);
        w.root(number);
    }
    let rows = 40;
    let batch = |name: &str| -> [Vec<Option<Vec<u8>>>; 2] {
        [3, 4].map(|step| {
            (0..rows)
                .map(|row| match row % step {
                    0 => Some(utf16(&format!("{name} {step} {row}"))),
                    _ => Some(utf16("17")),
                })
                .collect()
        })
    };
    for share in [0, 1] {
        let options = Options { share, lifetime: Lifetime::Values, first: 0 };
        let mut s = state(&w, &tas);
        s.open().unwrap();
        let mut values = [Values::new(&tas.allocator()), Values::new(&tas.allocator())];
        let names = ["first", "second"];
        for (values, name) in values.iter_mut().zip(names) {
            let columns = batch(name).map(|texts| Column::strings(&texts));
            let descs = [columns[0].desc(), columns[1].desc()];
            // SAFETY: the columns outlive the evaluation.
            unsafe { s.evaluate_into(values, &descs, rows, options) }.unwrap();
        }
        for (values, name) in values.iter().zip(names) {
            assert_eq!(values.completed_rows(rows), rows);
            for (root, (output, step)) in values.outputs().iter().zip([3, 4]).enumerate() {
                // SAFETY: the values have the errors of their outputs.
                let errors = unsafe {
                    std::slice::from_raw_parts(
                        output.errors as *const CellError,
                        output.error_count as usize,
                    )
                };
                let told: Vec<_> = errors
                    .iter()
                    .map(|error| {
                        assert_eq!(error.root as usize, root);
                        // SAFETY: as for the errors.
                        (error.row as usize, unsafe { error.data() }.to_vec())
                    })
                    .collect();
                let expected: Vec<_> = (0..rows)
                    .step_by(step)
                    .map(|row| (row, utf16(&format!("{name} {step} {row}"))))
                    .collect();
                assert_eq!(told, expected, "{share}");
            }
        }
    }
}

/// FFI entry points `qdb_expr_evaluate` and `qdb_expr_filter` (and their Rust methods)
/// reject out-of-bounds progress/cursor parameters and misaligned `values` pointers.
#[test]
fn ffi_evaluate_and_filter_validate_bounds_and_alignment() {
    use crate::kernel::boundary::{failure_message, FAILED};
    use crate::kernel::expr::ffi::{
        qdb_expr_create_program, qdb_expr_create_state, qdb_expr_create_values,
        qdb_expr_destroy_program, qdb_expr_destroy_state, qdb_expr_destroy_values,
        qdb_expr_evaluate, qdb_expr_filter, qdb_expr_open, ProgramHandle,
    };
    use crate::kernel::expr::filter::Candidates;
    use crate::kernel::expr::state::{Filtered, Known};

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();

    // Evaluation program: `col0 + 1`.
    let mut eval_w = Writer::default();
    let col = eval_w.column(0, SqlType::LONG);
    let one = eval_w.long(1);
    let sum = eval_w.call("ADD_LONG", SqlType::LONG, &[col, one]);
    eval_w.root(sum);
    let eval_bytes = eval_w.bytes();

    // Filter program: `col0 > 0` (`!(col0 < 1)`).
    let mut filt_w = Writer::default();
    let col = filt_w.column(0, SqlType::LONG);
    let one = filt_w.long(1);
    let pred = filt_w.call_flags("LT_LONG", flags::NEGATED, SqlType::BOOLEAN, &[col, one]);
    filt_w.root(pred);
    let filt_bytes = filt_w.bytes();

    let eval_prog =
        qdb_expr_create_program(&allocator, eval_bytes.as_ptr(), eval_bytes.len() as i32)
            as *mut ProgramHandle;
    assert_ne!(eval_prog as i64, FAILED);
    let eval_state = qdb_expr_create_state(eval_prog, &allocator) as *mut State;
    assert_ne!(eval_state as i64, FAILED);
    assert_eq!(qdb_expr_open(eval_state), 0);
    let ext_values = qdb_expr_create_values(&allocator) as *mut Values;
    assert_ne!(ext_values as i64, FAILED);

    let longs = [0i64, 1, 2, 3];
    let columns = [fixed(SqlType::LONG, &longs)];

    // 1. `qdb_expr_evaluate`: `first > rows` rejected for both own and external values.
    assert_eq!(
        qdb_expr_evaluate(
            eval_state,
            std::ptr::null_mut(),
            columns.as_ptr(),
            1,
            4,
            5,
            0,
            0
        ),
        FAILED
    );
    assert!(
        failure_message().contains("first row 5 is past the batch [rows=4]"),
        "{}",
        failure_message()
    );
    assert_eq!(
        qdb_expr_evaluate(eval_state, ext_values, columns.as_ptr(), 1, 4, 5, 0, 0),
        FAILED
    );

    // 2. `qdb_expr_evaluate`: misaligned non-null `values` rejected cleanly without UB.
    let misaligned = (ext_values as usize + 1) as *mut Values;
    assert_eq!(
        qdb_expr_evaluate(eval_state, misaligned, columns.as_ptr(), 1, 4, 0, 0, 0),
        FAILED
    );
    assert!(
        failure_message().contains("misaligned values pointer"),
        "{}",
        failure_message()
    );

    // 3. `qdb_expr_evaluate`: valid `first == rows` and `first == 0` succeed.
    assert_eq!(
        qdb_expr_evaluate(eval_state, ext_values, columns.as_ptr(), 1, 4, 0, 0, 0),
        4
    );
    assert_eq!(
        qdb_expr_evaluate(eval_state, ext_values, columns.as_ptr(), 1, 4, 4, 0, 0),
        4
    );

    // Direct Rust API `State::evaluate_into` also validates `first <= rows`.
    {
        let mut s = state(&eval_w, &tas);
        let mut vals = Values::new(&allocator);
        let err = unsafe {
            s.evaluate_into(
                &mut vals,
                &columns,
                4,
                Options { first: 5, ..Options::default() },
            )
        }
        .unwrap_err();
        assert!(
            err.message().contains("first row 5 is past the batch"),
            "{err:?}"
        );
    }

    // Filter handle setup.
    let filt_prog =
        qdb_expr_create_program(&allocator, filt_bytes.as_ptr(), filt_bytes.len() as i32)
            as *mut ProgramHandle;
    assert_ne!(filt_prog as i64, FAILED);
    let filt_state = qdb_expr_create_state(filt_prog, &allocator) as *mut State;
    assert_ne!(filt_state as i64, FAILED);
    assert_eq!(qdb_expr_open(filt_state), 0);

    let mut target = [0u32; 4];
    let bits = [u64::MAX];

    // 4. `qdb_expr_filter`: `tested > rows` rejected.
    assert_eq!(
        qdb_expr_filter(
            filt_state,
            columns.as_ptr(),
            1,
            4,
            0,
            0,
            std::ptr::null(),
            0,
            0,
            0,
            5,
            0,
            target.as_mut_ptr(),
        ),
        FAILED
    );
    assert!(
        failure_message().contains("invalid filter progress"),
        "{}",
        failure_message()
    );

    // 5. `qdb_expr_filter`: `passed > tested` rejected.
    assert_eq!(
        qdb_expr_filter(
            filt_state,
            columns.as_ptr(),
            1,
            4,
            0,
            0,
            std::ptr::null(),
            0,
            0,
            0,
            2,
            3,
            target.as_mut_ptr(),
        ),
        FAILED
    );
    assert!(
        failure_message().contains("invalid filter progress"),
        "{}",
        failure_message()
    );

    // 6. `qdb_expr_filter`: `is_backward != 0` with `rows > 0 && first + 1 < rows` rejected.
    assert_eq!(
        qdb_expr_filter(
            filt_state,
            columns.as_ptr(),
            1,
            4,
            0,
            0,
            bits.as_ptr(),
            2,
            1,
            0,
            0,
            0,
            target.as_mut_ptr(),
        ),
        FAILED
    );
    assert!(
        failure_message().contains("before a backward batch"),
        "{}",
        failure_message()
    );

    // 7. Valid backward boundary cases: `rows == 0` and `first + 1 == rows` succeed.
    assert_eq!(
        qdb_expr_filter(
            filt_state,
            columns.as_ptr(),
            1,
            0,
            0,
            0,
            bits.as_ptr(),
            0,
            1,
            0,
            0,
            0,
            target.as_mut_ptr(),
        ),
        0
    );
    let packed = qdb_expr_filter(
        filt_state,
        columns.as_ptr(),
        1,
        4,
        0,
        0,
        bits.as_ptr(),
        3,
        1,
        0,
        0,
        0,
        target.as_mut_ptr(),
    );
    assert_eq!(packed, (4i64 << 32) | 3i64);
    assert_eq!(&target[..3], &[1, 2, 3]);

    // Direct Rust API `State::filter_next` also validates progress and backward candidates.
    {
        let mut s = state(&filt_w, &tas);
        let err = unsafe {
            s.filter_next::<false>(
                &columns,
                4,
                0,
                Known::default(),
                Filtered { tested: 5, passed: 0 },
                &mut target,
            )
        }
        .unwrap_err();
        assert!(err.message().contains("invalid filter progress"), "{err:?}");
        let err = unsafe {
            s.filter_next::<false>(
                &columns,
                4,
                0,
                Known::default(),
                Filtered { tested: 1, passed: 2 },
                &mut target,
            )
        }
        .unwrap_err();
        assert!(err.message().contains("invalid filter progress"), "{err:?}");
        let bad = Known {
            proven: 0,
            candidates: Some(Candidates::new(&bits, 2, true)),
            first: 0,
        };
        let err = unsafe {
            s.filter_next::<false>(&columns, 4, 0, bad, Filtered::default(), &mut target)
        }
        .unwrap_err();
        assert!(err.message().contains("before a backward batch"), "{err:?}");
        // four rows from the last but two that a number tells
        let far = Known { first: u32::MAX - 3, ..Known::default() };
        let err = unsafe {
            s.filter_next::<false>(&columns, 4, 0, far, Filtered::default(), &mut target)
        }
        .unwrap_err();
        assert_eq!(
            err.message(),
            "too many rows in a batch [first=4294967292, rows=4]"
        );
    }

    qdb_expr_destroy_values(ext_values);
    qdb_expr_destroy_state(eval_state);
    qdb_expr_destroy_program(eval_prog);
    qdb_expr_destroy_state(filt_state);
    qdb_expr_destroy_program(filt_prog);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// A constant conversion folded in `Builder::append_conversion` must be a leaf (`arg_count == 0`,
/// `imm_count == 0`) so downstream resolution (`Context::constant`) recognizes it, and `SYMBOL`
/// constants are never folded without a dictionary.
#[test]
fn folded_conversion_constant_is_a_leaf_recognized_by_context_constant() {
    use crate::kernel::expr::registry::Scope;

    let tas = TestAllocatorState::new();
    // `ADD_DECIMAL(DECIMAL(10, 2), CAST(5i32 AS LONG))`:
    // - `CAST(5i32 AS LONG)` folds via `append_conversion` into `Op::Constant` of `LONG`.
    // - Because it is a leaf (`arg_count == 0`), `digits::constant_type` reads `cx.constant(...)`
    //   and narrows the constant from 19-digit LONG (DECIMAL128) to 1-digit DECIMAL64(1, 0),
    //   keeping the `ADD_DECIMAL` computation in 64-bit DECIMAL64!
    let mut w = Writer::default();
    let dec_in = SqlType::decimal(10, 2);
    let dec_out = SqlType::decimal(21, 2);
    let col = w.column(0, dec_in);
    let five_int = w.int(5);
    let five_long = w.call("CAST", SqlType::LONG, &[five_int]);
    let sum = w.call("ADD_DECIMAL", dec_out, &[col, five_long]);
    w.root(sum);

    let program = parse(&w, &tas).unwrap();
    // Find the folded conversion instruction (a non-initial Op::Constant of DECIMAL64 or LONG).
    let folded_const = program
        .instrs()
        .iter()
        .enumerate()
        .find(|&(idx, instr)| {
            idx > 0 && matches!(instr.op, Op::Constant { .. }) && instr.declared == SqlType::LONG
        })
        .map(|(_, instr)| instr)
        .expect("expected folded conversion Op::Constant");
    assert!(folded_const.is_leaf());
    assert!(program.args(folded_const).is_empty());
    assert!(program.imms(folded_const).is_empty());
    assert!(!folded_const.can_fail);
    assert_eq!(folded_const.work, 0);
    assert_eq!(folded_const.scope, Scope::Program);
    // `digits::constant_type` narrowed it to DECIMAL64(1, 0) via `Context::constant`!
    assert_eq!(folded_const.ty, SqlType::decimal_in(tag::DECIMAL64, 1, 0));

    // Also verify `ROUND_DOUBLE(col, CAST(2i16 AS INT))` folds `2i16 -> 2i32` as a leaf
    // and evaluates accurately.
    let mut w = Writer::default();
    let col = w.column(0, SqlType::DOUBLE);
    let two_short = w.constant(SqlType::SHORT, &2i16.to_le_bytes());
    let two_int = w.call("CAST", SqlType::INT, &[two_short]);
    let rounded = w.call("ROUND_DOUBLE", SqlType::DOUBLE, &[col, two_int]);
    w.root(rounded);

    let program = parse(&w, &tas).unwrap();
    let folded_scale = program
        .instrs()
        .iter()
        .find(|instr| matches!(instr.op, Op::Constant { .. }) && instr.ty == SqlType::INT)
        .expect("expected folded INT constant");
    assert!(folded_scale.is_leaf());
    assert!(program.args(folded_scale).is_empty());
    assert!(program.imms(folded_scale).is_empty());

    let mut s = state(&w, &tas);
    let xs = [1.234f64, -9.876, 0.0];
    let out = evaluate::<f64>(&mut s, &[fixed(SqlType::DOUBLE, &xs)], 3);
    assert_eq!(out, [[1.23, -9.88, 0.0]]);
}

/// P1-5 (`PIVOT_SNAP` over `FLOAT` with >16 values + `NULL`/`NaN`/`-0.0`/`+/-Inf`) and
/// P3 (`CONCAT` marked `can_fail = true`).
#[test]
fn round2_pivot_snap_float_over_16_and_concat_can_fail() {
    let tas = TestAllocatorState::new();

    // 1. P1-5: 18 distinct FLOAT pivot targets (>16 triggers DoubleSet hash table path).
    //    `NaN` (NULL), `-0.0`, `+Inf`, `-Inf`, and unseen values must NOT corrupt another cell!
    let mut w = Writer::default();
    let col = w.column(0, SqlType::FLOAT);
    let mut args = vec![col];
    for v in 1..=18 {
        args.push(w.constant(SqlType::FLOAT, &(v as f32).to_le_bytes()));
    }
    args.push(w.constant(SqlType::FLOAT, &0.0f32.to_le_bytes()));
    args.push(w.constant(SqlType::FLOAT, &f32::INFINITY.to_le_bytes()));
    let snap = w.call("PIVOT_SNAP", SqlType::FLOAT, &args);
    w.root(snap);

    let input = [
        1.0f32,
        2.0,
        f32::NAN,
        -0.0,
        0.0,
        f32::INFINITY,
        f32::NEG_INFINITY,
        17.0,
        18.0,
        999.0,
    ];
    for tier in tiers() {
        let mut s = state_on(&w, tier, &tas);
        let out = evaluate::<f32>(&mut s, &[fixed(SqlType::FLOAT, &input)], input.len());
        let got = &out[0];
        assert_eq!(got[0], 1.0, "tier={tier:?}");
        assert_eq!(got[1], 2.0, "tier={tier:?}");
        assert!(
            got[2].is_nan(),
            "P1-5: NaN must stay NaN (not snap to cell 2), got {} on {tier:?}",
            got[2]
        );
        // `-0.0` snaps to `0.0` (+0.0 canonical target).
        assert_eq!(got[3].to_bits(), 0.0f32.to_bits(), "tier={tier:?}");
        assert_eq!(got[4].to_bits(), 0.0f32.to_bits(), "tier={tier:?}");
        assert_eq!(got[5], f32::INFINITY, "tier={tier:?}");
        assert_eq!(got[6], f32::NEG_INFINITY, "tier={tier:?}");
        assert_eq!(got[7], 17.0, "tier={tier:?}");
        assert_eq!(got[8], 18.0, "tier={tier:?}");
        assert_eq!(
            got[9], 999.0,
            "unseen float must pass through unchanged on {tier:?}"
        );
    }

    // 2. P3: `CONCAT` declares `can_fail = true` so filters do not hoist it past guards.
    let mut wc = Writer::default();
    let a = wc.column(0, SqlType::VARCHAR);
    let b = wc.column(1, SqlType::VARCHAR);
    let concat = wc.call("CONCAT", SqlType::STRING, &[a, b]);
    wc.root(concat);
    let prog = parse(&wc, &tas).unwrap();
    let concat_instr = prog
        .instrs()
        .iter()
        .find(|i| i.ty == SqlType::STRING && !i.is_leaf())
        .expect("expected CONCAT instruction");
    assert!(concat_instr.can_fail, "CONCAT must declare can_fail = true");
}
