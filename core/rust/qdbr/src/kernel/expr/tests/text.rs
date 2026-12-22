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

//! The text operations against definitions in plain Rust, over texts that
//! reach every path of the vector code: every pair of them, in every shape of
//! operand, on every tier.

use super::layouts::{read, utf16, Bytes, Column};
use super::*;
use crate::kernel::simd::Isa;
use std::cmp::Ordering;

pub(super) fn tiers() -> Vec<Tier> {
    Isa::ALL
        .iter()
        .filter_map(|&isa| Tier::new(isa).ok())
        .collect()
}

pub(super) fn state_on(writer: &Writer, tier: Tier, tas: &TestAllocatorState) -> State {
    let program = parse(writer, tas).unwrap_or_else(|e| panic!("{e}"));
    State::new(shared(program, tas), tier, tas.allocator()).unwrap()
}

/// Texts whose pairs take every path of a comparison: those that fit in a
/// prefix and those that do not, equal ones, ones that differ in each part,
/// zero bytes, and characters whose order differs between the encodings.
fn samples() -> Vec<Option<String>> {
    let mut out: Vec<Option<String>> = vec![None];
    let parts = [
        "",
        "a",
        "b",
        "\0",
        "\u{e9}",
        "\u{ffff}",
        "\u{1f600}",
        "\u{10ffff}",
    ];
    for prefix in [
        "",
        "a",
        "ab",
        "abc",
        "abcdefg",
        "abcdefghijklmnopqrstuvwxyz0123456789",
    ] {
        for x in parts {
            for y in ["", "a", "\u{e000}", "\u{1f601}"] {
                out.push(Some(format!("{prefix}{x}{y}")));
            }
        }
    }
    out.dedup();
    out
}

fn encode(text: &Option<String>, ty: SqlType) -> Bytes {
    text.as_ref().map(|text| match ty {
        SqlType::VARCHAR => text.as_bytes().to_vec(),
        _ => utf16(text),
    })
}

fn column(values: &[Bytes], ty: SqlType) -> Column {
    match ty {
        SqlType::VARCHAR => Column::varchar(values),
        _ => Column::strings(values),
    }
}

/// The result of a comparison of `order`, or of NULLs, and of its negation.
fn holds(name: &str, a: &Option<String>, b: &Option<String>, is_negated: bool) -> bool {
    // text of both encodings orders by code point
    let order = match (a, b) {
        (Some(a), Some(b)) => Some(a.cmp(b)),
        _ => None,
    };
    if name.starts_with("EQ") {
        (a == b) != is_negated
    } else {
        match order {
            Some(order) => (order == Ordering::Less) != is_negated,
            None => is_negated && a == b,
        }
    }
}

#[test]
fn comparisons_agree_with_the_order_of_code_points() {
    use SqlType as T;
    let tas = TestAllocatorState::new();
    let samples = samples();
    let n = samples.len();
    let [varchars, strings] = [T::VARCHAR, T::STRING].map(|ty| {
        let encoded: Vec<Bytes> = samples.iter().map(|text| encode(text, ty)).collect();
        column(&encoded, ty)
    });
    let of = |ty: SqlType| {
        if ty == T::VARCHAR {
            varchars.desc()
        } else {
            strings.desc()
        }
    };
    let left: Vec<i32> = (0..n * n).map(|row| (row / n) as i32).collect();
    let right: Vec<i32> = (0..n * n).map(|row| (row % n) as i32).collect();
    for (name, a, b) in [
        ("EQ_VARCHAR", T::VARCHAR, T::VARCHAR),
        ("EQ_STR", T::STRING, T::STRING),
        ("EQ_VARCHAR_STR", T::VARCHAR, T::STRING),
        ("LT_VARCHAR", T::VARCHAR, T::VARCHAR),
        ("LT_STR", T::STRING, T::STRING),
        ("LT_VARCHAR_STR", T::VARCHAR, T::STRING),
        ("LT_STR_VARCHAR", T::STRING, T::VARCHAR),
    ] {
        for (is_negated, tier) in tiers().into_iter().flat_map(|t| [(false, t), (true, t)]) {
            let flags = if is_negated { flags::NEGATED } else { 0 };
            let mut w = Writer::default();
            let args = [w.column(0, a), w.column(1, b)];
            let compare = w.call_flags(name, flags, T::BOOLEAN, &args);
            w.root(compare);
            let mut s = state_on(&w, tier, &tas);
            let case = format!("{name} {is_negated} {tier:?}");
            let expected =
                |a: usize, b: usize| holds(name, &samples[a], &samples[b], is_negated) as u8;
            let columns = [
                ColumnDesc { index: left.as_ptr() as u64, ..of(a) },
                ColumnDesc { index: right.as_ptr() as u64, ..of(b) },
            ];
            let out = evaluate::<u8>(&mut s, &columns, n * n);
            for (row, &holds) in out[0].iter().enumerate() {
                let (a, b) = (row / n, row % n);
                let texts = (&samples[a], &samples[b]);
                assert_eq!(holds, expected(a, b), "{case} {texts:?}");
            }
            // one side shared by all rows, and both
            for (at, text) in samples.iter().enumerate() {
                let shared = |ty| ColumnDesc {
                    identity_start: at as i32,
                    identity_step: 0,
                    ..of(ty)
                };
                let rows: Vec<u8> = (0..n).map(|row| expected(row, at)).collect();
                assert_eq!(
                    evaluate::<u8>(&mut s, &[of(a), shared(b)], n),
                    [rows],
                    "{case} {text:?}"
                );
                let rows: Vec<u8> = (0..n).map(|row| expected(at, row)).collect();
                assert_eq!(
                    evaluate::<u8>(&mut s, &[shared(a), of(b)], n),
                    [rows],
                    "{case} {text:?}"
                );
                let out = evaluate::<u8>(&mut s, &[shared(a), shared(b)], 2);
                assert_eq!(out, [[expected(at, at); 2]], "{case} {text:?}");
            }
        }
    }
}

#[test]
fn a_comparison_reads_the_selected_rows_alone() {
    // where the condition fails, the vector of the cast holds views of an
    // earlier batch, whose texts are gone
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let condition = w.column(0, SqlType::BOOLEAN);
    let a = w.column(1, SqlType::VARCHAR);
    let a = w.call("CAST", SqlType::STRING, &[a]);
    let b = w.constant(SqlType::STRING, &utf16("a text past the prefix 7"));
    let less = w.call("LT_STR", SqlType::BOOLEAN, &[a, b]);
    let case = w.call("CASE", SqlType::BOOLEAN, &[condition, less]);
    w.root(case);
    let mut s = state(&w, &tas);
    for (batch, step) in [1, 2, 7, 64, 3].into_iter().enumerate() {
        let rows = 200;
        let texts: Vec<Bytes> = (0..rows)
            .map(|row| Some(format!("a text past the prefix {}", (row + batch) % 10).into_bytes()))
            .collect();
        let column = Column::varchar(&texts);
        let flags: Vec<u8> = (0..rows).map(|row| (row % step == 0) as u8).collect();
        let columns = [fixed(SqlType::BOOLEAN, &flags), column.desc()];
        let expected: Vec<u8> = (0..rows)
            .map(|row| (row % step == 0 && (row + batch) % 10 < 7) as u8)
            .collect();
        assert_eq!(evaluate::<u8>(&mut s, &columns, rows), [expected]);
    }
}

#[test]
fn a_null_test_of_a_column_reads_no_text() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let invalid: Vec<Bytes> = vec![Some(vec![0xFF; 3]), None, Some(vec![])];
    let column = Column::varchar(&invalid);
    // EQ_STR reads the column's length, but the STRING of any other operand
    for is_swapped in [false, true] {
        let a = w.column(0, SqlType::VARCHAR);
        let null = w.constant(SqlType::NULL, &[0]);
        let args = if is_swapped { [null, a] } else { [a, null] };
        let is_null = w.call("EQ_STR", SqlType::BOOLEAN, &args);
        w.root(is_null);
    }
    let a = w.column(0, SqlType::VARCHAR);
    let a = w.call("CAST", SqlType::STRING, &[a]);
    let null = w.constant(SqlType::NULL, &[0]);
    let is_null = w.call("EQ_STR", SqlType::BOOLEAN, &[a, null]);
    w.root(is_null);
    // nor does LT_VARCHAR read the text beside a constant NULL
    let a = w.column(0, SqlType::VARCHAR);
    let null = w.null(SqlType::VARCHAR);
    let not_less = w.call_flags("LT_VARCHAR", flags::NEGATED, SqlType::BOOLEAN, &[a, null]);
    w.root(not_less);
    let mut s = state(&w, &tas);
    assert_eq!(
        evaluate::<u8>(&mut s, &[column.desc()], 3),
        [[0, 1, 0], [0, 1, 0], [1, 1, 0], [0, 1, 0]]
    );
}

#[test]
fn lengths_count_units_characters_and_bytes() {
    let tas = TestAllocatorState::new();
    let mut texts = samples();
    texts.push(Some("\u{20ac}".repeat(50)));
    let n = texts.len();
    let utf8: Vec<Bytes> = texts.iter().map(|t| encode(t, SqlType::VARCHAR)).collect();
    let varchars = Column::varchar(&utf8);
    let strings: Vec<Bytes> = texts.iter().map(|t| encode(t, SqlType::STRING)).collect();
    let strings = Column::strings(&strings);
    let binaries = Column::binary(&utf8);
    let mut w = Writer::default();
    for (name, ty) in [
        ("LENGTH_STR", SqlType::INT),
        ("LENGTH_VARCHAR", SqlType::INT),
        ("LENGTH_BYTES", SqlType::INT),
        ("LENGTH_BYTES", SqlType::LONG),
    ] {
        for source in [SqlType::VARCHAR, SqlType::STRING] {
            let a = w.column((source == SqlType::STRING) as u32, source);
            let length = w.call(name, ty, &[a]);
            w.root(length);
        }
    }
    let a = w.column(2, SqlType::BINARY);
    let length = w.call("LENGTH_BINARY", SqlType::LONG, &[a]);
    w.root(length);
    let mut s = state(&w, &tas);
    // SAFETY: the columns outlive the evaluation.
    unsafe { s.evaluate(&[varchars.desc(), strings.desc(), binaries.desc()], n) }.unwrap();
    let expected = |length: fn(&String) -> usize| -> Vec<i64> {
        texts
            .iter()
            .map(|text| text.as_ref().map_or(-1, |text| length(text) as i64))
            .collect()
    };
    let units = expected(|text| text.encode_utf16().count());
    let chars = expected(|text| text.chars().count());
    let bytes = expected(|text| text.len());
    let ints = |values: &[i64]| values.iter().map(|&x| x as i32).collect::<Vec<_>>();
    let outputs = s.outputs();
    for (root, expected) in [&units, &units, &chars, &chars, &bytes, &bytes]
        .into_iter()
        .enumerate()
    {
        assert_eq!(values::<i32>(&outputs[root], n), ints(expected), "{root}");
    }
    for output in &outputs[6..] {
        assert_eq!(values::<i64>(output, n), bytes);
    }
}

#[test]
fn slices_take_the_characters_of_their_range() {
    let tas = TestAllocatorState::new();
    let texts = [
        None,
        Some(""),
        Some("a"),
        Some("abcdefghijkl"),
        Some("\u{e9}\u{20ac}b\u{e9}d"),
    ];
    let numbers = [INT_NULL, i32::MIN + 1, -3, -1, 0, 1, 2, 4, 5, 6, i32::MAX];
    // every text with every number, and for the lengths the numbers again
    let mut rows = Vec::new();
    for text in texts {
        for a in numbers {
            for b in numbers {
                rows.push((text, a, b));
            }
        }
    }
    let n = rows.len();
    let utf8: Vec<Bytes> = rows
        .iter()
        .map(|(text, ..)| text.map(|text| text.as_bytes().to_vec()))
        .collect();
    let varchars = Column::varchar(&utf8);
    let strings: Vec<Bytes> = rows.iter().map(|(text, ..)| text.map(utf16)).collect();
    let strings = Column::strings(&strings);
    let starts: Vec<i32> = rows.iter().map(|&(_, a, _)| a).collect();
    let lengths: Vec<i32> = rows.iter().map(|&(_, _, b)| b).collect();
    let mut w = Writer::default();
    for ty in [SqlType::VARCHAR, SqlType::STRING] {
        for name in ["LEFT", "RIGHT"] {
            let a = w.column((ty == SqlType::STRING) as u32, ty);
            let count = w.column(2, SqlType::INT);
            let slice = w.call(name, ty, &[a, count]);
            w.root(slice);
        }
    }
    let args = [w.column(1, SqlType::STRING), w.column(2, SqlType::INT)];
    let from = w.call("SUBSTRING", SqlType::STRING, &args);
    w.root(from);
    let args = [
        w.column(1, SqlType::STRING),
        w.column(2, SqlType::INT),
        w.column(3, SqlType::INT),
    ];
    let substring = w.call("SUBSTRING", SqlType::STRING, &args);
    w.root(substring);
    let mut s = state(&w, &tas);
    let columns = [
        varchars.desc(),
        strings.desc(),
        fixed(SqlType::INT, &starts),
        fixed(SqlType::INT, &lengths),
    ];
    // SAFETY: the columns outlive the evaluation.
    unsafe { s.evaluate(&columns, n) }.unwrap();
    let out: Vec<Vec<Bytes>> = s.outputs().iter().map(|o| read(o, n)).collect();
    let mut failed = Vec::new();
    for (row, &(text, a, b)) in rows.iter().enumerate() {
        let chars: Option<Vec<char>> = text.map(|text| text.chars().collect());
        let slice = |from: i64, to: i64| -> Option<String> {
            let chars = chars.as_ref()?;
            let to = to.clamp(0, chars.len() as i64);
            let from = from.clamp(0, to);
            Some(chars[from as usize..to as usize].iter().collect())
        };
        let len = chars.as_ref().map_or(0, |chars| chars.len() as i64);
        let known = |value: Option<String>| value.filter(|_| a != INT_NULL);
        let taken = if a >= 0 {
            a as i64
        } else {
            (len + a as i64).max(0)
        };
        let left = known(slice(0, taken));
        let right = known(slice(len - taken.min(len), len));
        assert_eq!(out[0][row], encode(&left, SqlType::VARCHAR), "{text:?} {a}");
        assert_eq!(
            out[1][row],
            encode(&right, SqlType::VARCHAR),
            "{text:?} {a}"
        );
        assert_eq!(out[2][row], encode(&left, SqlType::STRING), "{text:?} {a}");
        assert_eq!(out[3][row], encode(&right, SqlType::STRING), "{text:?} {a}");
        let from = known(slice(a as i64 - 1, len));
        assert_eq!(out[4][row], encode(&from, SqlType::STRING), "{text:?} {a}");
        let has_all = text.is_some() && a != INT_NULL && b != INT_NULL;
        if has_all && b < 0 {
            failed.push(row as u32);
        }
        // Java adds the start and the length as ints, which wrap
        let end = a.wrapping_add(b).wrapping_sub(1) as i64;
        let expected = if has_all && b >= 0 {
            if b == 0 {
                Some(String::new())
            } else {
                slice((a as i64 - 1).max(0), end)
            }
        } else {
            None
        };
        assert_eq!(
            out[5][row],
            encode(&expected, SqlType::STRING),
            "{text:?} {a} {b}"
        );
    }
    let errors: Vec<u32> = s.errors().iter().map(|error| error.row).collect();
    assert_eq!(errors, failed);
    assert!(s
        .errors()
        .iter()
        .all(|e| e.kind == ErrorKind::NegativeSubstringLength as u16 && e.root == 5));
}

#[test]
fn a_constant_slice_before_the_text_is_null() {
    let tas = TestAllocatorState::new();
    for (start, length, expected) in [
        (-5, 3, None),
        (0, 0, None),
        (1, -5, None),
        (0, 1, Some("")),
        (0, 2, Some("a")),
        (1, 0, Some("")),
        (2, 2, Some("bc")),
    ] {
        let mut w = Writer::default();
        let args = [w.column(0, SqlType::STRING), w.int(start), w.int(length)];
        let substring = w.call("SUBSTRING", SqlType::STRING, &args);
        w.root(substring);
        let mut s = state(&w, &tas);
        let column = Column::strings(&[Some(utf16("abcd")), None]);
        // SAFETY: the column outlives the evaluation.
        unsafe { s.evaluate(&[column.desc()], 2) }.unwrap();
        assert_eq!(
            read(&s.outputs()[0], 2),
            [expected.map(utf16), None],
            "{start} {length}"
        );
        assert!(s.errors().is_empty());
    }
}

#[test]
fn a_substring_of_null_reads_no_start() {
    // the CHAR x is no digit: it fails the rows that read it as a start or a
    // length, which those of a NULL text do not
    let tas = TestAllocatorState::new();
    for arg in [1, 2] {
        let mut w = Writer::default();
        let text = w.column(0, SqlType::STRING);
        let c = w.column(1, SqlType::CHAR);
        let digit = w.call("CAST", SqlType::INT, &[c]);
        let one = w.int(1);
        let args = if arg == 1 {
            [text, digit, one]
        } else {
            [text, one, digit]
        };
        let substring = w.call("SUBSTRING", SqlType::STRING, &args);
        w.root(substring);
        let mut s = state(&w, &tas);
        let texts = Column::strings(&[None, Some(utf16("abc")), Some(utf16("abc"))]);
        let chars = [b'x' as u16, b'x' as u16, b'1' as u16];
        // SAFETY: the columns outlive the evaluation.
        unsafe { s.evaluate(&[texts.desc(), fixed(SqlType::CHAR, &chars)], 3) }.unwrap();
        assert_eq!(read(&s.outputs()[0], 3), [None, None, Some(utf16("a"))]);
        let rows: Vec<u32> = s.errors().iter().map(|error| error.row).collect();
        assert_eq!(rows, [1]);
        assert_eq!(s.errors()[0].kind, ErrorKind::InconvertibleChar as u16);
    }
}

#[test]
fn a_shared_negative_length_fails_every_row() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let args = [
        w.bind(0, SqlType::STRING),
        w.bind(1, SqlType::INT),
        w.bind(2, SqlType::INT),
    ];
    let substring = w.call("SUBSTRING", SqlType::STRING, &args);
    let length = w.call("LENGTH_STR", SqlType::INT, &[substring]);
    w.root(length);
    let mut s = state(&w, &tas);
    s.set_bind(0, Some(&utf16("abcdef"))).unwrap();
    s.set_bind(1, Some(&2i32.to_le_bytes())).unwrap();
    s.set_bind(2, Some(&(-1i32).to_le_bytes())).unwrap();
    assert_eq!(evaluate::<i32>(&mut s, &[], 3), [[INT_NULL; 3]]);
    assert_eq!(s.errors().len(), 3);
    s.set_bind(2, Some(&3i32.to_le_bytes())).unwrap();
    assert_eq!(evaluate::<i32>(&mut s, &[], 3), [[3; 3]]);
    // one value stays one
    assert_eq!(s.outputs()[0].rows, 1);
}

#[test]
fn malformed_utf8_reads_as_null_where_characters_count() {
    let tas = TestAllocatorState::new();
    let texts: Vec<Bytes> = vec![
        Some(b"ab\xFF".to_vec()),
        Some(b"\xE2\x82".to_vec()),
        Some("\u{20ac}a".as_bytes().to_vec()),
        Some(b"plain".to_vec()),
    ];
    for column in [Column::varchar(&texts), Column::slices(&texts)] {
        let mut w = Writer::default();
        let args = [w.column(0, SqlType::VARCHAR), w.int(1)];
        let left = w.call("LEFT", SqlType::VARCHAR, &args);
        w.root(left);
        let a = w.column(0, SqlType::VARCHAR);
        let cast = w.call("CAST", SqlType::STRING, &[a]);
        w.root(cast);
        let mut s = state(&w, &tas);
        // SAFETY: the column outlives the evaluation.
        unsafe { s.evaluate(&[column.desc()], 4) }.unwrap();
        assert_eq!(
            read(&s.outputs()[0], 4),
            [
                None,
                None,
                Some("\u{20ac}".as_bytes().to_vec()),
                Some(b"p".to_vec())
            ]
        );
        assert_eq!(
            read(&s.outputs()[1], 4),
            [None, None, Some(utf16("\u{20ac}a")), Some(utf16("plain"))]
        );
        assert!(s.errors().is_empty());
    }
}

#[test]
fn chars_read_as_texts() {
    let tas = TestAllocatorState::new();
    let chars = [0u16, b'a' as u16, 0xE9, 0x20AC, 0xD83D, 0xDE00];
    let mut w = Writer::default();
    for ty in [SqlType::VARCHAR, SqlType::STRING] {
        let c = w.column(0, SqlType::CHAR);
        let cast = w.call("CAST", ty, &[c]);
        w.root(cast);
    }
    let mut s = state(&w, &tas);
    // SAFETY: the column outlives the evaluation.
    unsafe { s.evaluate(&[fixed(SqlType::CHAR, &chars)], 6) }.unwrap();
    let utf8 = ["a", "\u{e9}", "\u{20ac}", "?", "?"];
    let mut expected: Vec<Bytes> = vec![None];
    expected.extend(utf8.map(|text| Some(text.as_bytes().to_vec())));
    assert_eq!(read(&s.outputs()[0], 6), expected);
    let mut expected: Vec<Bytes> = vec![None];
    expected.extend(chars[1..].iter().map(|c| Some(c.to_le_bytes().to_vec())));
    assert_eq!(read(&s.outputs()[1], 6), expected);
}

#[test]
fn an_order_with_a_constant_null_tests_the_other_operand() {
    // a VARCHAR that is no UTF-8 is NULL where the call reads it as a STRING, whatever the NULL's type
    let tas = TestAllocatorState::new();
    let column = Column::varchar(&[Some(vec![b'a', 0x80]), None, Some(vec![])]);
    for name in ["LT_VARCHAR", "LT_VARCHAR_STR", "LT_STR_VARCHAR", "LT_STR"] {
        let mut w = Writer::default();
        for is_swapped in [false, true] {
            for ty in [
                SqlType::NULL,
                SqlType::CHAR,
                SqlType::VARCHAR,
                SqlType::STRING,
            ] {
                for flags in [flags::NEGATED, 0] {
                    let a = w.column(0, SqlType::VARCHAR);
                    let null = match ty {
                        SqlType::NULL => w.constant(ty, &[0]),
                        SqlType::CHAR => w.constant(ty, &[0, 0]),
                        _ => w.null(ty),
                    };
                    let args = if is_swapped { [null, a] } else { [a, null] };
                    let less = w.call_flags(name, flags, SqlType::BOOLEAN, &args);
                    w.root(less);
                }
            }
        }
        let mut s = state(&w, &tas);
        for (index, out) in evaluate::<u8>(&mut s, &[column.desc()], 3)
            .chunks(2)
            .enumerate()
        {
            let is_string = match (name, index < 4) {
                ("LT_STR", _) | ("LT_STR_VARCHAR", true) | ("LT_VARCHAR_STR", false) => 1,
                _ => 0,
            };
            assert_eq!(out, [[is_string, 1, 0], [0; 3]], "{name}, {index}");
        }
    }
}

#[test]
fn a_cast_to_char_reads_the_first_character_alone() {
    let tas = TestAllocatorState::new();
    let texts: Vec<Bytes> = vec![
        None,
        Some(vec![]),
        Some(b"a\xFF".to_vec()),
        Some("\u{20ac}\u{e9}".as_bytes().to_vec()),
        Some(b"\xE2\x82\xAC\xE2".to_vec()),
        Some(b"\xE2\x82".to_vec()),
        Some(b"\xFFa".to_vec()),
        // the first half of a pair
        Some("\u{1f601}a".as_bytes().to_vec()),
    ];
    let column = Column::varchar(&texts);
    let mut w = Writer::default();
    let a = w.column(0, SqlType::VARCHAR);
    let cast = w.call("CAST", SqlType::CHAR, &[a]);
    w.root(cast);
    let mut s = state(&w, &tas);
    let out = evaluate::<u16>(&mut s, &[column.desc()], 8);
    assert_eq!(out, [[0, 0, 97, 0x20AC, 0x20AC, 0, 0, 0xD83D]]);
}
