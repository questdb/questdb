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
use crate::kernel::expr::random::Rnd;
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
    let mut s = state(&w, &tas);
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
        // SAFETY: the list outlives the call.
        unsafe { s.set_bind_list(0, &list.desc(), elements.len()) }.unwrap();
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
    let mut s = state(&w, &tas);
    s.set_bind(0, Some(&77i64.to_le_bytes())).unwrap();
    s.open().unwrap();
    assert_eq!(evaluate::<i64>(&mut s, &[], 2), [[77, 77]]);
    s.set_bind(0, None).unwrap();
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
        let mut s = state(&w, &tas);
        s.set_bind(0, Some(&utf16(&format!(r"\N{{DIGIT TWO}}|\N{{{name}}}"))))
            .unwrap();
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
    // 96 bytes for an instruction, and its indexes, types and constants
    assert!(tas.rss_mem_used() <= (2 * terms + 1) * 120);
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

/// A plan keeps its states: between two executions one holds no value and none
/// of the memory of a query, and the next computes as the first did.
#[test]
fn a_renewed_state_holds_no_memory_of_the_query() {
    use SqlType as T;
    let plan = TestAllocatorState::new();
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
    let program = shared(parse(&w, &plan).unwrap(), &plan);
    let keys = [1i64, 2, LONG_NULL];
    let texts = Column::strings(&["a", "", "a text longer than a view"].map(|t| Some(utf16(t))));
    let chars: Vec<u16> = "1x3".encode_utf16().collect();
    let columns = [fixed(T::LONG, &keys), texts.desc(), fixed(T::CHAR, &chars)];
    let first = TestAllocatorState::new().with_memory_tracker();
    let mut s = State::new(Arc::clone(&program), Tier::detect(), first.allocator()).unwrap();
    let mut idle = None;
    for (key, suffix) in [(1i64, "-one"), (2, "-another, longer than a view")] {
        let query = TestAllocatorState::new().with_memory_tracker();
        s.renew(query.allocator());
        s.set_bind(0, Some(&key.to_le_bytes())).unwrap();
        s.set_bind(1, Some(&utf16(suffix))).unwrap();
        s.open().unwrap();
        attempt(&mut s, &columns, 3);
        let expected = keys.map(|k| (k == key) as u8);
        assert_eq!(values::<u8>(&s.outputs()[0], 3), expected);
        let expected =
            ["a", "", "a text longer than a view"].map(|text| Some(format!("{text}{suffix}")));
        assert_eq!(strings(&s, 1, 3), expected);
        assert_eq!(values::<i32>(&s.outputs()[2], 3), [1, INT_NULL, 3]);
        assert_eq!(rows_failed(&s), [(2, 1)]);
        assert!(query.tracker_used() > 0);
        s.renew(plan.allocator());
        assert_eq!((0, 0), (query.tracker_used(), query.rss_mem_used()));
        // the second execution leaves what the first did
        assert_eq!(
            *idle.get_or_insert(plan.rss_mem_used()),
            plan.rss_mem_used()
        );
        // no value of the execution stays
        assert!(s.open().is_err());
    }
    assert_eq!(0, first.rss_mem_used());
    drop((s, program));
    assert_eq!(0, plan.rss_mem_used());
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
        let options = Options { share, lifetime: Lifetime::Values };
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
