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
use std::cmp::Ordering;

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

/// Every way in which the rows of a batch read a column of `n` rows, and the physical row
/// of each row.
fn mappings(n: usize, index: &[i32]) -> Vec<(ColumnDesc, Vec<usize>)> {
    let last = n as i32 - 1;
    let of = |identity_start, identity_step| ColumnDesc {
        identity_start,
        identity_step,
        ..ColumnDesc::default()
    };
    vec![
        (of(0, 1), (0..n).collect()),
        (of(3, 1), (3..n).collect()),
        (of(last, -1), (0..n).rev().collect()),
        (of(last, 0), vec![n - 1; 11]),
        (
            ColumnDesc { index: index.as_ptr() as u64, ..of(0, 1) },
            index.iter().map(|&row| row as usize).collect(),
        ),
        (of(last, 1), vec![n - 1]),
        (of(0, 1), vec![]),
    ]
}

/// The columns of `values` in every layout of texts.
fn columns_of(values: &[Option<String>]) -> [Column; 3] {
    let [utf8, utf16] = [SqlType::VARCHAR, SqlType::STRING].map(|ty| {
        let encoded = values.iter().map(|text| encode(text, ty));
        encoded.collect::<Vec<_>>()
    });
    [
        Column::varchar(&utf8),
        Column::slices(&utf8),
        Column::strings(&utf16),
    ]
}

#[test]
fn a_text_that_no_row_changes_equals_the_same_rows_in_every_layout() {
    use SqlType as T;
    let tas = TestAllocatorState::new();
    // the last texts of a column are short ones: their first word is that of its last bytes
    let mut texts = samples();
    for text in ["ab", "a", ""] {
        let n = texts.len();
        texts[n - 1] = Some(text.to_string());
        let columns = columns_of(&texts);
        let index: Vec<i32> = (0..2 * n).map(|row| (row * 7 % n) as i32).collect();
        // a sparse selection, and one of most rows
        let keeps = [5, 8, 1].map(|step| {
            let keep = |row: usize| (step == 1 || row % step == 1) as u8;
            (0..2 * n).map(keep).collect::<Vec<u8>>()
        });
        let of = |ty| [T::VARCHAR, T::STRING].map(|other| (ty, other));
        for (column, (ty, other)) in [of(T::VARCHAR), of(T::VARCHAR), of(T::STRING)]
            .into_iter()
            .zip(&columns)
            .flat_map(|(types, column)| types.map(|types| (column, types)))
        {
            for tier in tiers() {
                let mut w = Writer::default();
                for (is_negated, is_swapped, is_selected) in
                    (0..8).map(|bits| (bits & 1 != 0, bits & 2 != 0, bits & 4 != 0))
                {
                    let is_mixed = ty != other;
                    if is_mixed && is_swapped != (ty == T::STRING) {
                        // EQ_VARCHAR_STR has the VARCHAR first
                        continue;
                    }
                    let name = match (is_mixed, ty) {
                        (true, _) => "EQ_VARCHAR_STR",
                        (_, T::VARCHAR) => "EQ_VARCHAR",
                        _ => "EQ_STR",
                    };
                    let text = w.column(0, ty);
                    let shared = w.bind(0, other);
                    let args = if is_swapped {
                        [shared, text]
                    } else {
                        [text, shared]
                    };
                    let flags = if is_negated { flags::NEGATED } else { 0 };
                    let mut root = w.call_flags(name, flags, T::BOOLEAN, &args);
                    if is_selected {
                        let keep = w.column(1, T::BOOLEAN);
                        root = w.call("AND", T::BOOLEAN, &[keep, root]);
                    }
                    w.root(root);
                }
                let mut s = slotted_on(&w, tier, &tas);
                for shared in texts.iter().step_by(3).chain(texts.last()) {
                    s.bind_value(0, encode(shared, other).as_deref());
                    s.open().unwrap();
                    for (at, (mapping, rows)) in mappings(n, &index).into_iter().enumerate() {
                        let keep = &keeps[at % keeps.len()];
                        let desc = ColumnDesc {
                            index: mapping.index,
                            identity_start: mapping.identity_start,
                            identity_step: mapping.identity_step,
                            ..column.desc()
                        };
                        let out = evaluate::<u8>(
                            &mut s,
                            &[desc, fixed(T::BOOLEAN, &keep[..rows.len()])],
                            rows.len(),
                        );
                        let mut roots = out.iter();
                        for bits in 0..8 {
                            let (is_negated, is_swapped) = (bits & 1 != 0, bits & 2 != 0);
                            if ty != other && is_swapped != (ty == T::STRING) {
                                continue;
                            }
                            let is_selected = bits & 4 != 0;
                            let expected: Vec<u8> = rows
                                .iter()
                                .zip(keep)
                                .map(|(&row, &keep)| {
                                    let holds = (texts[row] == *shared) != is_negated;
                                    (holds && (keep == 1 || !is_selected)) as u8
                                })
                                .collect();
                            assert_eq!(
                                roots.next(),
                                Some(&expected),
                                "{ty} {other} {} {tier:?} {bits} {at} {shared:?}",
                                column.desc().layout
                            );
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn a_list_of_any_length_holds_the_same_rows_in_every_layout() {
    use SqlType as T;
    let tas = TestAllocatorState::new();
    let texts = samples();
    let n = texts.len();
    let columns = columns_of(&texts);
    let of_value = |text: &Option<String>, ty| {
        let bytes = encode(text, ty);
        let units = if ty == T::VARCHAR { 1 } else { 2 };
        let len = bytes
            .as_ref()
            .map_or(-1, |bytes| (bytes.len() / units) as i32);
        let mut value = len.to_le_bytes().to_vec();
        value.extend(bytes.unwrap_or_default());
        value
    };
    for count in [0, 1, 2, 3, 4, 5, 17, 60] {
        for from in [0, 1, 40] {
            // with NULL, and without
            let list: Vec<_> = (0..count).map(|at| &texts[(from + at * 5) % n]).collect();
            for (column, ty) in columns.iter().zip([T::VARCHAR, T::VARCHAR, T::STRING]) {
                let mut w = Writer::default();
                for name in ["IN", "NOT_EQ_ALL"] {
                    let text = w.column(0, ty);
                    let values: Vec<u8> = list.iter().flat_map(|text| of_value(text, ty)).collect();
                    let values = w.constant_list(ty, &values, count);
                    let name = match (name, ty) {
                        ("IN", T::VARCHAR) => "IN_VARCHAR",
                        ("IN", _) => "IN_STR",
                        _ => name,
                    };
                    let root = w.call(name, T::BOOLEAN, &[text, values]);
                    w.root(root);
                }
                let mut s = state(&w, &tas);
                let out = evaluate::<u8>(&mut s, &[column.desc()], n);
                let is_in = |text: &Option<String>| list.contains(&text);
                let expected = [
                    texts.iter().map(|text| is_in(text) as u8).collect(),
                    texts
                        .iter()
                        .map(|text| (count == 0 || text.is_some() && !is_in(text)) as u8)
                        .collect::<Vec<_>>(),
                ];
                assert_eq!(out, expected, "{count} {from} {}", column.desc().layout);
            }
        }
    }
}

#[test]
fn a_text_that_another_encoding_does_not_spell_equals_no_row() {
    use SqlType as T;
    let tas = TestAllocatorState::new();
    // a VARCHAR whose bytes are no UTF-8 equals no constant, as the one that Java makes of it has
    // other bytes, not even one that its bits spell; and it is not NULL. Java encodes a constant
    // STRING with `new Utf8String(CharSequence)`, replacing unpaired surrogates with `?`, whereas a
    // bound STRING compares characters directly with `Utf8s.equalsUtf16`.
    let malformed: Vec<Bytes> = [&[0xC1, 0x81][..], b"\xED\xA0\x80", b"?", b"A", b"\xFF"]
        .into_iter()
        .map(|bytes| Some(bytes.to_vec()))
        .chain([None])
        .collect();
    let half = 0xD800u16.to_le_bytes();
    let strings = [
        Some(half.to_vec()),
        Some(utf16("?")),
        Some(utf16("A")),
        None,
    ];
    let (varchars, strings) = (Column::varchar(&malformed), Column::strings(&strings));
    let mut w = Writer::default();
    for is_constant in [false, true] {
        for (slot, units) in [(0, &half[..]), (1, &utf16("A"))] {
            let text = w.column(0, T::VARCHAR);
            let shared = if is_constant {
                w.constant(T::STRING, units)
            } else {
                w.bind(slot, T::STRING)
            };
            let root = w.call("EQ_VARCHAR_STR", T::BOOLEAN, &[text, shared]);
            w.root(root);
        }
    }
    let mut s = slotted(&w, &tas);
    s.bind_value(0, Some(&half));
    s.bind_value(1, Some(&utf16("A")));
    s.open().unwrap();
    assert_eq!(
        evaluate::<u8>(&mut s, &[varchars.desc()], 6),
        [
            [0, 1, 0, 0, 0, 0],
            [1, 0, 0, 1, 0, 0],
            [0, 0, 1, 0, 0, 0],
            [0, 0, 0, 1, 0, 0]
        ]
    );
    let mut w = Writer::default();
    let args = [w.bind(0, T::VARCHAR), w.column(0, T::STRING)];
    let root = w.call("EQ_VARCHAR_STR", T::BOOLEAN, &args);
    w.root(root);
    let mut s = slotted(&w, &tas);
    for (bytes, expected) in [
        (Some(&b"\xED\xA0\x80"[..]), [1, 0, 0, 0]),
        (Some(b"\xC1\x81"), [0, 0, 1, 0]),
        (Some(b"\xFF"), [0, 0, 0, 0]),
        (Some(b"?"), [0, 1, 0, 0]),
        (None, [0, 0, 0, 1]),
    ] {
        s.bind_value(0, bytes);
        s.open().unwrap();
        assert_eq!(evaluate::<u8>(&mut s, &[strings.desc()], 4), [expected]);
    }
}

/// A STRING of the execution equals the VARCHARs whose bytes spell its characters, UTF-8 or not,
/// and a VARCHAR of the execution the STRINGs of the characters that its bytes spell.
#[test]
fn a_text_of_the_execution_equals_the_rows_of_its_characters() {
    use SqlType as T;
    /// Every sequence of up to `most` of `pieces`.
    fn sequences<T: Clone>(pieces: &[T], most: usize) -> Vec<Vec<T>> {
        let (mut all, mut last) = (vec![vec![]], vec![vec![]]);
        for _ in 0..most {
            let longer = |start: &Vec<T>| {
                let start = start.clone();
                let next = pieces.iter().cloned();
                next.map(move |piece| [&start[..], &[piece]].concat())
            };
            last = last.iter().flat_map(longer).collect();
            all.extend(last.iter().cloned());
        }
        all
    }
    let long: Vec<u16> = "a text past the prefix".encode_utf16().collect();
    // the bytes, and the units that they spell, if any
    let pieces: [(&[u8], Option<&[u16]>); 8] = [
        (b"A", Some(&[0x41])),
        (&[0xC1, 0x81], Some(&[0x41])),
        ("\u{e9}".as_bytes(), Some(&[0xE9])),
        (&[0xED, 0xA0, 0xBD], Some(&[0xD83D])),
        (&[0xED, 0xB8, 0x80], Some(&[0xDE00])),
        ("\u{1f600}".as_bytes(), Some(&[0xD83D, 0xDE00])),
        (b"a text past the prefix", Some(&long)),
        (&[0xFF], None),
    ];
    let mut varchars = vec![(None, None)];
    for sequence in sequences(&pieces, 3) {
        let bytes: Vec<u8> = sequence.iter().flat_map(|piece| piece.0).copied().collect();
        let units: Option<Vec<&[u16]>> = sequence.iter().map(|piece| piece.1).collect();
        varchars.push((Some(bytes), units.map(|units| units.concat())));
    }
    let units: [&[u16]; 5] = [&[0x41], &[0xE9], &[0xD83D], &[0xDE00], &long];
    let strings = sequences(&units, 2);
    let strings: Vec<Option<Vec<u16>>> = strings
        .iter()
        .map(|units| Some(units.concat()))
        .chain([None])
        .collect();
    let le_bytes = |units: &Vec<u16>| units.iter().flat_map(|unit| unit.to_le_bytes()).collect();
    let string_bytes: Vec<Bytes> = strings
        .iter()
        .map(|units| units.as_ref().map(le_bytes))
        .collect();
    let varchar_bytes: Vec<Bytes> = varchars.iter().map(|(bytes, _)| bytes.clone()).collect();
    let holds = |(bytes, spelled): &(Bytes, Option<Vec<u16>>), string: &Option<Vec<u16>>| match (
        bytes, string,
    ) {
        (None, None) => true,
        (Some(_), Some(string)) => spelled.as_ref() == Some(string),
        _ => false,
    };
    let tas = TestAllocatorState::new();
    // the operand of the column: read from its entries, and as the text of a CASE
    let program = |is_string: bool| {
        let (row, shared) = if is_string {
            (T::STRING, T::VARCHAR)
        } else {
            (T::VARCHAR, T::STRING)
        };
        let mut w = Writer::default();
        for bits in 0..4 {
            let mut text = w.column(0, row);
            if bits & 2 != 0 {
                let condition = w.column(1, T::BOOLEAN);
                let other = w.column(0, row);
                text = w.call("CASE", row, &[condition, text, other]);
            }
            let mut args = [text, w.bind(0, shared)];
            if is_string {
                args.reverse();
            }
            let negated = if bits & 1 != 0 { flags::NEGATED } else { 0 };
            let root = w.call_flags("EQ_VARCHAR_STR", negated, T::BOOLEAN, &args);
            w.root(root);
        }
        w
    };
    let check = |s: &mut SlottedState, column: &Column, expected: Vec<bool>, what: String| {
        let condition = vec![1u8; expected.len()];
        let columns = [column.desc(), fixed(T::BOOLEAN, &condition)];
        for (bits, actual) in evaluate::<u8>(s, &columns, expected.len())
            .iter()
            .enumerate()
        {
            let expected = expected
                .iter()
                .map(|&holds| (holds != (bits & 1 != 0)) as u8);
            assert_eq!(*actual, expected.collect::<Vec<_>>(), "{what}, {bits}");
        }
    };
    let w = program(false);
    let mut s = slotted(&w, &tas);
    for (string, bytes) in strings.iter().zip(&string_bytes) {
        s.bind_value(0, bytes.as_deref());
        s.open().unwrap();
        for column in [
            Column::varchar(&varchar_bytes),
            Column::slices(&varchar_bytes),
        ] {
            let expected = varchars.iter().map(|varchar| holds(varchar, string));
            check(&mut s, &column, expected.collect(), format!("{string:x?}"));
        }
    }
    let w = program(true);
    let mut s = slotted(&w, &tas);
    let column = Column::strings(&string_bytes);
    for varchar in &varchars {
        s.bind_value(0, varchar.0.as_deref());
        s.open().unwrap();
        let expected = strings.iter().map(|string| holds(varchar, string));
        check(&mut s, &column, expected.collect(), format!("{varchar:x?}"));
    }
}

#[test]
fn a_test_of_a_column_fails_where_a_cell_or_an_entry_does() {
    use SqlType as T;
    let tas = TestAllocatorState::new();
    let texts = [
        "a text past the prefix",
        "another text",
        "a text past the prefix",
    ]
    .map(|text| Some(text.to_string()));
    for (at, mut column) in columns_of(&texts).into_iter().enumerate() {
        let ty = if at < 2 { T::VARCHAR } else { T::STRING };
        let mut w = Writer::default();
        let text = w.column(0, ty);
        let shared = w.constant(ty, &encode(&texts[0], ty).unwrap());
        let name = if at < 2 { "EQ_VARCHAR" } else { "EQ_STR" };
        let root = w.call(name, T::BOOLEAN, &[text, shared]);
        w.root(root);
        let mut s = state(&w, &tas);
        let errors = cell_errors(&[1]);
        let desc = ColumnDesc {
            errors: errors.as_ptr() as u64,
            error_count: 1,
            ..column.desc()
        };
        assert_eq!(evaluate::<u8>(&mut s, &[desc], 3)[0][0], 1);
        let failed: Vec<u32> = s.errors().iter().map(|error| error.row).collect();
        assert_eq!(failed, [1]);
        let absent = ColumnDesc { layout: layout::ABSENT, ..ColumnDesc::default() };
        assert_eq!(evaluate::<u8>(&mut s, &[absent], 3), [[0; 3]]);
        // a column of another type or layout, and an entry that points outside the column
        for desc in [
            ColumnDesc { ty: T::BINARY.code(), ..column.desc() },
            ColumnDesc { layout: layout::BINARY, ..column.desc() },
            ColumnDesc { aux_size: 16, ..column.desc() },
        ] {
            // SAFETY: the column outlives the evaluation, which reads none of it.
            assert!(unsafe { s.evaluate(&[desc], 3) }.is_err());
        }
        let entry = if at < 2 { 5 } else { 2 };
        column.aux[entry] = if at == 1 { 0 } else { u64::MAX };
        // SAFETY: the column outlives the evaluation.
        let error = unsafe { s.evaluate(&[column.desc()], 3) }.unwrap_err();
        assert!(error.to_string().contains("malformed"), "{error}");
        // no row reads it
        let first = column.desc();
        assert_eq!(evaluate::<u8>(&mut s, &[first], 2), [[1, 0]]);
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
    let mut s = slotted(&w, &tas);
    s.bind_value(0, Some(&utf16("abcdef")));
    s.bind_value(1, Some(&2i32.to_le_bytes()));
    s.bind_value(2, Some(&(-1i32).to_le_bytes()));
    assert_eq!(evaluate::<i32>(&mut s, &[], 3), [[INT_NULL; 3]]);
    assert_eq!(s.errors().len(), 3);
    s.bind_value(2, Some(&3i32.to_le_bytes()));
    assert_eq!(evaluate::<i32>(&mut s, &[], 3), [[3; 3]]);
    // one value stays one
    assert_eq!(s.outputs()[0].rows, 1);
}

/// A STRING or a SYMBOL that a VARCHAR decodes to equals a constant where the VARCHAR spells
/// it, which decodes no row. One that is no UTF-8 is NULL, and equals NULL alone.
#[test]
fn a_decoded_text_compares_as_its_varchar() {
    let tas = TestAllocatorState::new();
    let mut values: Vec<Bytes> = samples()
        .iter()
        .map(|text| encode(text, SqlType::VARCHAR))
        .collect();
    // the first three spell a unit, had they been UTF-8
    values.extend(
        [
            &[0xC0, 0x80][..],
            &[0xE0, 0x81, 0x81],
            &[0xED, 0xA0, 0x80],
            b"ab\xFF",
            b"?",
        ]
        .map(|bytes| Some(bytes.to_vec())),
    );
    const LONG: usize = 100_000;
    values.push(Some(vec![b'x'; LONG]));
    let rows = values.len();
    let column = Column::varchar(&values);
    let half = |unit: u16| Some(unit.to_le_bytes().to_vec());
    let constants = [
        "",
        "?",
        "\0",
        "A",
        "\u{e9}a",
        "\u{1f600}",
        "abcdefg\u{ffff}\u{1f601}",
    ]
    .map(|text| Some(utf16(text)))
    .into_iter()
    .chain([half(0xD800), half(0xDC00), None]);
    for constant in constants {
        let mut w = Writer::default();
        let mut expected = vec![];
        for (name, ty) in [
            ("EQ_STR", SqlType::STRING),
            ("EQ_SYMBOL_STR", SqlType::SYMBOL),
        ] {
            for (is_swapped, is_negated) in [(false, false), (false, true), (true, false)] {
                let text = w.column(0, SqlType::VARCHAR);
                let text = w.call("CAST", ty, &[text]);
                let other = match &constant {
                    Some(units) => w.constant(SqlType::STRING, units),
                    None => w.null(SqlType::STRING),
                };
                let args = if is_swapped {
                    [other, text]
                } else {
                    [text, other]
                };
                let flags = if is_negated { flags::NEGATED } else { 0 };
                let root = w.call_flags(name, flags, SqlType::BOOLEAN, &args);
                w.root(root);
                expected.push(Vec::from_iter(values.iter().map(|value| {
                    let text = value
                        .clone()
                        .and_then(|bytes| String::from_utf8(bytes).ok());
                    let is_equal = text.map(|text| utf16(&text)) == constant;
                    (is_equal != is_negated) as u8
                })));
            }
        }
        let mut s = state(&w, &tas);
        assert_eq!(
            evaluate::<u8>(&mut s, &[column.desc()], rows),
            expected,
            "{constant:x?}"
        );
        // the longest value takes twice its bytes as a STRING; only a NULL needs it, which a
        // VARCHAR that is no UTF-8 equals
        let is_decoded = s.variable_bytes() > 2 * LONG;
        assert_eq!(is_decoded, constant.is_none(), "{constant:x?}");
    }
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

/// An expiry policy reads a text that spells no decimal of the type as NULL, where any
/// other cast fails, and every other text as the cast does.
#[test]
fn a_policy_reads_a_text_of_no_decimal_as_null() {
    let tas = TestAllocatorState::new();
    let texts = ["1.25", "abc", "-7", "1.255", "", "123456789.5"];
    for ty in [SqlType::STRING, SqlType::VARCHAR] {
        let mut values: Vec<Bytes> = texts
            .iter()
            .map(|text| encode(&Some(text.to_string()), ty))
            .collect();
        values.push(None);
        let rows = values.len();
        let column = if ty == SqlType::STRING {
            Column::strings(&values)
        } else {
            Column::varchar(&values)
        };
        let columns = [column.desc()];
        // the last text has more digits than the first type
        for (precision, spells_last) in [(10, false), (30, true), (60, true)] {
            let decimal = SqlType::decimal(precision, 2);
            let run = |name: &str| {
                let mut w = Writer::default();
                let text = w.column(0, ty);
                let value = w.call(name, decimal, &[text]);
                let root = w.call("CAST", SqlType::STRING, &[value]);
                w.root(root);
                let mut s = state(&w, &tas);
                // SAFETY: the column outlives the evaluation.
                unsafe { s.evaluate(&columns, rows) }.unwrap();
                let shown: Vec<_> = read(&s.outputs()[0], rows)
                    .into_iter()
                    .map(|text| {
                        text.map(|text| {
                            String::from_utf8(text.into_iter().step_by(2).collect()).unwrap()
                        })
                    })
                    .collect();
                let failed: Vec<u32> = s.errors().iter().map(|error| error.row).collect();
                (shown, failed)
            };
            let last = spells_last.then_some("123456789.50");
            let expected = [Some("1.25"), None, Some("-7.00"), None, None, last, None]
                .map(|text| text.map(str::to_string));
            let mut failing = vec![1, 3, 4];
            if !spells_last {
                failing.push(5);
            }
            assert_eq!(
                run("POLICY_TEXT"),
                (expected.to_vec(), vec![]),
                "{ty} {decimal}"
            );
            assert_eq!(run("CAST"), (expected.to_vec(), failing), "{ty} {decimal}");
        }
    }
}

/// Verifies direct-column `LENGTH_*` and `STARTS_WITH` across VARCHAR (inlined + out-of-line),
/// VARCHAR_SLICE, STRING, BINARY, ABSENT, shared/indexed/sparse selections, multi-byte and
/// invalid UTF-8, NULL constant/bind prefixes, cell errors, and malformed inputs.
#[test]
fn direct_column_length_and_starts_with_match_computed_across_layouts() {
    use crate::kernel::expr::errors::{CellError, ErrorKind};
    use SqlType as T;
    let tas = TestAllocatorState::new();

    let utf8_samples: Vec<Bytes> = vec![
        None,
        Some(b"".to_vec()),
        Some(b"a".to_vec()),
        Some(b"ab".to_vec()),
        Some(b"abc".to_vec()),
        Some(b"abcd".to_vec()),
        Some(b"abcde".to_vec()),
        Some(b"abcdef".to_vec()),
        Some(b"abcdefghi".to_vec()),  // 9 bytes (max inlined)
        Some(b"abcdefghij".to_vec()), // 10 bytes (out-of-line)
        Some(b"text 99999".to_vec()), // 10 bytes, 6-byte prefix match
        Some(b"text 9".to_vec()),     // 6 bytes inlined
        Some(b"text 89999".to_vec()), // 10 bytes, 5-byte match, 6th differs
        Some("caf\u{00E9}".as_bytes().to_vec()),
        Some("\u{1F600}\u{1F680}text 9".as_bytes().to_vec()), // 4-byte UTF-8
        Some("text 9\u{00E9}longer_out_of_line".as_bytes().to_vec()),
        Some(b"text 9\xFF\xFEbad_utf8_long".to_vec()), // invalid UTF-8 out-of-line
        Some(b"ab\xFF".to_vec()),                      // invalid UTF-8 inlined
    ];
    let rows = utf8_samples.len();
    let v_col = Column::varchar(&utf8_samples);
    let s_col = Column::slices(&utf8_samples);
    let idx: Vec<i32> = (0..rows as i32).rev().collect();

    // 1. Direct-column LENGTH_VARCHAR / LENGTH_BYTES (INT and LONG) across layouts & mappings.
    for (op, is_chars) in [("LENGTH_VARCHAR", true), ("LENGTH_BYTES", false)] {
        let expected_i64: Vec<i64> = utf8_samples
            .iter()
            .map(|cell| match cell {
                None => -1,
                Some(bytes) if !is_chars => bytes.len() as i64,
                Some(bytes) => bytes.iter().filter(|&&b| b & 0xC0 != 0x80).count() as i64,
            })
            .collect();
        for out_ty in [T::INT, T::LONG] {
            let mut w = Writer::default();
            let col = w.column(0, T::VARCHAR);
            let root = w.call(op, out_ty, &[col]);
            w.root(root);
            for tier in tiers() {
                let mut st = state_on(&w, tier, &tas);
                st.open().unwrap();
                for col_desc in [
                    v_col.desc(),
                    s_col.desc(),
                    ColumnDesc { index: idx.as_ptr() as u64, ..v_col.desc() },
                    ColumnDesc {
                        identity_start: 10,
                        identity_step: 0,
                        ..v_col.desc()
                    },
                ] {
                    let want: Vec<i64> = if col_desc.index != 0 {
                        idx.iter().map(|&r| expected_i64[r as usize]).collect()
                    } else if col_desc.identity_step == 0 {
                        vec![expected_i64[10]; rows]
                    } else {
                        expected_i64.clone()
                    };
                    if out_ty == T::LONG {
                        assert_eq!(evaluate::<i64>(&mut st, &[col_desc], rows), [want]);
                    } else {
                        let want_i32: Vec<i32> = want.iter().map(|&v| v as i32).collect();
                        assert_eq!(evaluate::<i32>(&mut st, &[col_desc], rows), [want_i32]);
                    }
                }
                // ABSENT layout returns -1 for every row.
                let absent = ColumnDesc {
                    layout: layout::ABSENT,
                    ty: T::VARCHAR.code(),
                    ..ColumnDesc::default()
                };
                if out_ty == T::LONG {
                    assert_eq!(
                        evaluate::<i64>(&mut st, &[absent], rows),
                        [vec![-1i64; rows]]
                    );
                } else {
                    assert_eq!(
                        evaluate::<i32>(&mut st, &[absent], rows),
                        [vec![-1i32; rows]]
                    );
                }
            }
        }
    }

    // 2. LENGTH_STR and LENGTH_BINARY across dense, indexed, shared, ABSENT, and truncated data.
    let str_samples: Vec<Bytes> = vec![
        None,
        Some(vec![]),
        Some(utf16("a")),
        Some(utf16("text 999")),
        Some(utf16("\u{1F600}ok")),
    ];
    let str_col = Column::strings(&str_samples);
    let bin_samples: Vec<Bytes> = vec![None, Some(vec![]), Some(vec![1, 2, 3]), Some(vec![0; 25])];
    let bin_col = Column::binary(&bin_samples);
    for (op, col_ty, desc, expected) in [
        (
            "LENGTH_STR",
            T::STRING,
            str_col.desc(),
            vec![-1i64, 0, 1, 8, 4],
        ),
        (
            "LENGTH_BINARY",
            T::BINARY,
            bin_col.desc(),
            vec![-1i64, 0, 3, 25],
        ),
    ] {
        let mut w = Writer::default();
        let col = w.column(0, col_ty);
        let root = w.call(op, T::LONG, &[col]);
        w.root(root);
        let mut st = state(&w, &tas);
        st.open().unwrap();
        assert_eq!(
            evaluate::<i64>(&mut st, &[desc], expected.len()),
            std::slice::from_ref(&expected)
        );
        let truncated = ColumnDesc {
            data_size: desc.data_size.saturating_sub(2),
            ..desc
        };
        // SAFETY: `truncated` shrinks `data_size` within the valid backing buffer.
        assert!(unsafe { st.evaluate(&[truncated], expected.len()) }.is_err());
    }

    // 3. STARTS_WITH over prefix lengths 0, 1, 3, 4, 5, 6, 7, 9, 10, 20 across VARCHAR, SLICE,
    //    STRING, ABSENT, bind NULL, and cell error propagation.
    let prefixes = [
        "",
        "a",
        "abc",
        "text",
        "text ",
        "text 9",
        "text 99",
        "abcdefghi",
        "abcdefghij",
        "text 9\u{00E9}longer_out_of_line",
    ];
    for prefix in prefixes {
        let mut w = Writer::default();
        let col = w.column(0, T::VARCHAR);
        let lit = w.constant(T::VARCHAR, prefix.as_bytes());
        let direct = w.call("STARTS_WITH", T::BOOLEAN, &[col, lit]);
        // Computed arg 0 via COALESCE forces `StartsWithConst::run()` for direct vs computed parity.
        let col2 = w.column(0, T::VARCHAR);
        let col3 = w.column(0, T::VARCHAR);
        let computed = w.call("COALESCE", T::VARCHAR, &[col2, col3]);
        let lit2 = w.constant(T::VARCHAR, prefix.as_bytes());
        let via_run = w.call("STARTS_WITH", T::BOOLEAN, &[computed, lit2]);
        w.root(direct);
        w.root(via_run);
        let expected: Vec<u8> = utf8_samples
            .iter()
            .map(|c| {
                c.as_deref()
                    .is_some_and(|b| b.starts_with(prefix.as_bytes())) as u8
            })
            .collect();
        for tier in tiers() {
            let mut st = state_on(&w, tier, &tas);
            st.open().unwrap();
            for desc in [v_col.desc(), s_col.desc()] {
                let out = evaluate::<u8>(&mut st, &[desc], rows);
                assert_eq!(
                    out[0], expected,
                    "direct prefix={prefix:?} layout={}",
                    desc.layout
                );
                assert_eq!(
                    out[1], expected,
                    "computed prefix={prefix:?} layout={}",
                    desc.layout
                );
            }
        }
    }

    // 4. STARTS_WITH with runtime bind variable (NULL -> non-NULL -> empty) and cell error propagation.
    let mut w = Writer::default();
    let col = w.column(0, T::VARCHAR);
    let bind = w.bind(0, T::VARCHAR);
    let root = w.call("STARTS_WITH", T::BOOLEAN, &[col, bind]);
    w.root(root);
    let mut st = slotted(&w, &tas);
    let err = CellError {
        row: 2,
        kind: ErrorKind::InconvertibleLong as u16,
        ..CellError::default()
    };
    let desc_with_err = ColumnDesc {
        errors: &raw const err as u64,
        error_count: 1,
        ..v_col.desc()
    };
    st.bind_value(0, None);
    st.open().unwrap();
    // SAFETY: `err` and `v_col` outlive the call.
    unsafe { st.evaluate(&[desc_with_err], rows) }.unwrap();
    assert_eq!(values::<u8>(&st.outputs()[0], rows), vec![0u8; rows]);
    assert_eq!(st.errors().len(), 1);
    assert_eq!(st.errors()[0].row, 2);
    st.bind_value(0, Some(b"text 9"));
    st.open().unwrap();
    // SAFETY: as above.
    unsafe { st.evaluate(&[desc_with_err], rows) }.unwrap();
    assert_eq!(st.errors().len(), 1);
    assert_eq!(st.errors()[0].row, 2);
}

/// Covers M3 edge cases for `text/search.rs` (H1 fallible arg 1, `AS_STRING = true` with invalid
/// UTF-8 across prefix boundaries, `VARCHAR_SLICE`/`STRING` direct-column mappings and sparse
/// `Sel::Rows`) and `text/length.rs` (`Mapping::Run(step=-1)`, `Sel::Rows`, malformed `STRING`/
/// `BINARY` and out-of-bounds non-ASCII `VARCHAR`, 2/3/4-byte and invalid UTF-8 parity).
#[test]
fn direct_column_search_and_length_edge_cases() {
    use crate::kernel::expr::errors::{CellError, ErrorKind};
    use SqlType as T;
    let tas = TestAllocatorState::new();

    // 1. H1: fallible non-row-scoped arg 1 in STARTS_WITH must fall back to Op::Kernel so empty
    //    batches, dead CASE branches, and arg-0-vs-arg-1 error precedence match LEGACY.
    for col_ty in [T::VARCHAR, T::STRING] {
        let mut w_empty = Writer::default();
        let col = w_empty.column(0, col_ty);
        // 'bad'::INT fails at runtime; casting that INT to VARCHAR/STRING is execution-scoped and fallible.
        let bad_txt = w_empty.constant(T::VARCHAR, b"bad");
        let bad_int = w_empty.call("CAST", T::INT, &[bad_txt]);
        let bad_prefix = w_empty.call("CAST", col_ty, &[bad_int]);
        let sw = w_empty.call("STARTS_WITH", T::BOOLEAN, &[col, bad_prefix]);
        w_empty.root(sw);
        let mut st = state(&w_empty, &tas);
        // Must NOT fail at open()!
        st.open().unwrap();
        let empty_desc = if col_ty == T::VARCHAR {
            Column::varchar(&[]).desc()
        } else {
            Column::strings(&[]).desc()
        };
        // Empty batch must NOT fail!
        // SAFETY: empty column has 0 rows.
        unsafe { st.evaluate(&[empty_desc], 0) }.unwrap();
        assert!(st.errors().is_empty());

        // Dead branch: CASE WHEN false THEN STARTS_WITH(col, fallible_arg1) ELSE false END.
        let mut w_dead = Writer::default();
        let flag = w_dead.column(1, T::BOOLEAN);
        let col = w_dead.column(0, col_ty);
        let bad_txt = w_dead.constant(T::VARCHAR, b"bad");
        let bad_int = w_dead.call("CAST", T::INT, &[bad_txt]);
        let bad_prefix = w_dead.call("CAST", col_ty, &[bad_int]);
        let sw = w_dead.call("STARTS_WITH", T::BOOLEAN, &[col, bad_prefix]);
        let f_lit = w_dead.constant(T::BOOLEAN, &[0]);
        let chosen = w_dead.call("CASE", T::BOOLEAN, &[flag, sw, f_lit]);
        w_dead.root(chosen);
        let mut st_dead = state(&w_dead, &tas);
        st_dead.open().unwrap();
        let v_data = Column::varchar(&[Some(b"abc".to_vec()), Some(b"def".to_vec())]);
        let s_data = Column::strings(&[Some(utf16("abc")), Some(utf16("def"))]);
        let d0 = if col_ty == T::VARCHAR {
            v_data.desc()
        } else {
            s_data.desc()
        };
        let flags = [0u8, 0u8];
        // SAFETY: columns outlive evaluation.
        unsafe { st_dead.evaluate(&[d0, fixed(T::BOOLEAN, &flags)], 2) }.unwrap();
        assert!(st_dead.errors().is_empty());
        assert_eq!(values::<u8>(&st_dead.outputs()[0], 2), vec![0, 0]);

        // Arg-0-vs-arg-1 precedence: row 0 carries an arg-0 CellError (e.g. InconvertibleLong);
        // must report arg-0's error kind rather than failing eagerly on arg 1 in open().
        let mut st_prec = state(&w_empty, &tas);
        st_prec.open().unwrap();
        let err0 = CellError {
            row: 0,
            kind: ErrorKind::InconvertibleLong as u16,
            ..CellError::default()
        };
        let d0_err = ColumnDesc {
            errors: &raw const err0 as u64,
            error_count: 1,
            ..d0
        };
        // SAFETY: `err0` and `d0` outlive evaluation.
        unsafe { st_prec.evaluate(&[d0_err], 2) }.unwrap();
        assert!(st_prec.errors().iter().any(|e| e.row == 0));
        assert_eq!(
            st_prec.errors().iter().find(|e| e.row == 0).unwrap().kind,
            ErrorKind::InconvertibleLong as u16
        );
    }

    // 2. STARTS_WITH AS_STRING = true (VARCHAR input declared as STRING) across 0, 1..4, 5..6,
    //    >6-byte prefixes and invalid UTF-8 (both inlined & out-of-line must return false).
    let v_samples: Vec<Bytes> = vec![
        None,
        Some(b"".to_vec()),
        Some(b"a".to_vec()),
        Some(b"text".to_vec()),
        Some(b"text 9".to_vec()),
        Some(b"text 99999".to_vec()),
        Some(b"a\xFF".to_vec()),
        Some(b"text\xFF".to_vec()),
        Some(b"text 9\xFFbad_out_of_line".to_vec()),
        Some("text 9\u{00E9}\u{20AC}\u{1F600}tail".as_bytes().to_vec()),
        Some("\u{00E9}\u{20AC}\u{1F600}".as_bytes().to_vec()),
        Some(b"\x80\x81\xC2".to_vec()),
    ];
    let n = v_samples.len();
    let v_col = Column::varchar(&v_samples);
    let sl_col = Column::slices(&v_samples);
    let sparse_flags: Vec<u8> = (0..n).map(|i| (i % 2 == 0) as u8).collect();
    for prefix in [
        "",
        "a",
        "text",
        "text ",
        "text 9",
        "text 999",
        "text 9\u{00E9}",
    ] {
        let mut w = Writer::default();
        let col = w.column(0, T::VARCHAR);
        let pat = w.constant(T::STRING, &utf16(prefix));
        // Declared arg 0 as STRING forces AS_STRING = true with UTF-8 constant pat.
        let direct = w.instr(
            "STARTS_WITH",
            0,
            T::BOOLEAN,
            &[col, pat],
            &[T::STRING.code() as i64, T::STRING.code() as i64],
        );
        let col_c = w.column(0, T::VARCHAR);
        let col_c2 = w.column(0, T::VARCHAR);
        let computed = w.call("COALESCE", T::VARCHAR, &[col_c, col_c2]);
        let pat2 = w.constant(T::STRING, &utf16(prefix));
        let via_run = w.instr(
            "STARTS_WITH",
            0,
            T::BOOLEAN,
            &[computed, pat2],
            &[T::STRING.code() as i64, T::STRING.code() as i64],
        );
        // Sparse Sel::Rows via CASE WHEN flag THEN STARTS_WITH(...) ELSE false END.
        let fl = w.column(1, T::BOOLEAN);
        let col_s = w.column(0, T::VARCHAR);
        let pat3 = w.constant(T::STRING, &utf16(prefix));
        let sw_s = w.instr(
            "STARTS_WITH",
            0,
            T::BOOLEAN,
            &[col_s, pat3],
            &[T::STRING.code() as i64, T::STRING.code() as i64],
        );
        let zero = w.constant(T::BOOLEAN, &[0]);
        let sparse = w.call("CASE", T::BOOLEAN, &[fl, sw_s, zero]);
        w.root(direct);
        w.root(via_run);
        w.root(sparse);
        for tier in tiers() {
            let mut st = state_on(&w, tier, &tas);
            st.open().unwrap();
            for desc in [v_col.desc(), sl_col.desc()] {
                let out = evaluate::<u8>(&mut st, &[desc, fixed(T::BOOLEAN, &sparse_flags)], n);
                assert_eq!(out[0], out[1], "AS_STRING prefix={prefix:?}");
                for r in 0..n {
                    let want = if sparse_flags[r] != 0 { out[0][r] } else { 0 };
                    assert_eq!(
                        out[2][r], want,
                        "sparse AS_STRING prefix={prefix:?} row={r}"
                    );
                    // Invalid UTF-8 rows must NEVER match in AS_STRING mode.
                    if let Some(bytes) = &v_samples[r] {
                        if std::str::from_utf8(bytes).is_err() {
                            assert_eq!(out[0][r], 0, "invalid UTF-8 matched prefix={prefix:?}");
                        }
                    }
                }
            }
        }
    }

    // 3. Direct-column STARTS_WITH on STRING across shared/indexed/backward/sparse mappings.
    let s_samples: Vec<Bytes> = vec![
        None,
        Some(vec![]),
        Some(utf16("a")),
        Some(utf16("ab")),
        Some(utf16("text 9")),
        Some(utf16("text 999")),
        Some(utf16("other")),
        Some(utf16("\u{1F600}hi")),
        Some(utf16("text 8")),
    ];
    let sn = s_samples.len();
    let s_col = Column::strings(&s_samples);
    let s_idx: Vec<i32> = (0..sn as i32).rev().collect();
    let s_flags: Vec<u8> = (0..sn).map(|i| (i % 3 != 0) as u8).collect();
    for prefix in ["", "a", "ab", "text", "text 9", "\u{1F600}"] {
        let mut w = Writer::default();
        let col = w.column(0, T::STRING);
        let p = w.constant(T::STRING, &utf16(prefix));
        let direct = w.call("STARTS_WITH", T::BOOLEAN, &[col, p]);
        let col2 = w.column(0, T::STRING);
        let col3 = w.column(0, T::STRING);
        let comp = w.call("COALESCE", T::STRING, &[col2, col3]);
        let p2 = w.constant(T::STRING, &utf16(prefix));
        let via_run = w.call("STARTS_WITH", T::BOOLEAN, &[comp, p2]);
        let fl = w.column(1, T::BOOLEAN);
        let col_sp = w.column(0, T::STRING);
        let p3 = w.constant(T::STRING, &utf16(prefix));
        let sw_sp = w.call("STARTS_WITH", T::BOOLEAN, &[col_sp, p3]);
        let z = w.constant(T::BOOLEAN, &[0]);
        let sparse = w.call("CASE", T::BOOLEAN, &[fl, sw_sp, z]);
        w.root(direct);
        w.root(via_run);
        w.root(sparse);
        let mut st = state(&w, &tas);
        st.open().unwrap();
        for desc in [
            s_col.desc(),
            ColumnDesc { index: s_idx.as_ptr() as u64, ..s_col.desc() },
            ColumnDesc {
                identity_start: (sn - 1) as i32,
                identity_step: -1,
                ..s_col.desc()
            },
            ColumnDesc {
                identity_start: 4,
                identity_step: 0,
                ..s_col.desc()
            },
        ] {
            let out = evaluate::<u8>(&mut st, &[desc, fixed(T::BOOLEAN, &s_flags)], sn);
            assert_eq!(out[0], out[1], "STRING STARTS_WITH prefix={prefix:?}");
            for r in 0..sn {
                assert_eq!(out[2][r], if s_flags[r] != 0 { out[0][r] } else { 0 });
            }
        }
    }

    // 4. LENGTH_VARCHAR / LENGTH_BYTES / LENGTH_STR / LENGTH_BINARY: backward step=-1, Sel::Rows,
    //    2/3/4-byte & invalid UTF-8 parity with computed path, malformed negative len != -1, and
    //    out-of-bounds non-ASCII VARCHAR.
    let mut w_len = Writer::default();
    let vc = w_len.column(0, T::VARCHAR);
    let direct_len = w_len.call("LENGTH_VARCHAR", T::INT, &[vc]);
    let vc2 = w_len.column(0, T::VARCHAR);
    let vc3 = w_len.column(0, T::VARCHAR);
    let comp_v = w_len.call("COALESCE", T::VARCHAR, &[vc2, vc3]);
    let comp_len = w_len.call("LENGTH_VARCHAR", T::INT, &[comp_v]);
    let fl = w_len.column(1, T::BOOLEAN);
    let vc4 = w_len.column(0, T::VARCHAR);
    let direct_sp = w_len.call("LENGTH_VARCHAR", T::INT, &[vc4]);
    let minus_one = w_len.constant(T::INT, &(-1i32).to_le_bytes());
    let sparse_len = w_len.call("CASE", T::INT, &[fl, direct_sp, minus_one]);
    w_len.root(direct_len);
    w_len.root(comp_len);
    w_len.root(sparse_len);
    for tier in tiers() {
        let mut st = state_on(&w_len, tier, &tas);
        st.open().unwrap();
        for desc in [
            v_col.desc(),
            sl_col.desc(),
            ColumnDesc {
                identity_start: (n - 1) as i32,
                identity_step: -1,
                ..v_col.desc()
            },
        ] {
            let out = evaluate::<i32>(&mut st, &[desc, fixed(T::BOOLEAN, &sparse_flags)], n);
            assert_eq!(out[0], out[1], "LENGTH_VARCHAR parity");
            for r in 0..n {
                assert_eq!(out[2][r], if sparse_flags[r] != 0 { out[0][r] } else { -1 });
            }
        }
    }

    // Out-of-bounds non-ASCII out-of-line VARCHAR returns Err (never panics).
    let mut w_oob = Writer::default();
    let vc = w_oob.column(0, T::VARCHAR);
    let lv = w_oob.call("LENGTH_VARCHAR", T::INT, &[vc]);
    w_oob.root(lv);
    let mut st_oob = state(&w_oob, &tas);
    st_oob.open().unwrap();
    let oob_varchar = ColumnDesc { data_size: 4, ..v_col.desc() };
    // SAFETY: shrinks `data_size` within backing buffer; non-ASCII out-of-line entry fails bounds check.
    assert!(unsafe { st_oob.evaluate(&[oob_varchar], n) }.is_err());

    // Malformed STRING (len = -2) and malformed BINARY (len = -2) return Err (never panic).
    let mut bad_str_data = (-2i32).to_le_bytes().to_vec();
    bad_str_data.extend_from_slice(&[0u8; 8]);
    let bad_str_aux = [0i64];
    let bad_str_desc = ColumnDesc {
        layout: layout::STRING,
        ty: T::STRING.code(),
        data: bad_str_data.as_ptr() as u64,
        data_size: bad_str_data.len() as u64,
        aux: bad_str_aux.as_ptr() as u64,
        aux_size: 8,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    let mut w_bs = Writer::default();
    let sc = w_bs.column(0, T::STRING);
    let ls = w_bs.call("LENGTH_STR", T::INT, &[sc]);
    w_bs.root(ls);
    let mut st_bs = state(&w_bs, &tas);
    st_bs.open().unwrap();
    // SAFETY: buffers outlive evaluation.
    assert!(unsafe { st_bs.evaluate(&[bad_str_desc], 1) }.is_err());

    let bad_bin_data = (-2i64).to_le_bytes().to_vec();
    let bad_bin_aux = [0i64];
    let bad_bin_desc = ColumnDesc {
        layout: layout::BINARY,
        ty: T::BINARY.code(),
        data: bad_bin_data.as_ptr() as u64,
        data_size: bad_bin_data.len() as u64,
        aux: bad_bin_aux.as_ptr() as u64,
        aux_size: 8,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    let mut w_bb = Writer::default();
    let bc = w_bb.column(0, T::BINARY);
    let lb = w_bb.call("LENGTH_BINARY", T::LONG, &[bc]);
    w_bb.root(lb);
    let mut st_bb = state(&w_bb, &tas);
    st_bb.open().unwrap();
    // SAFETY: buffers outlive evaluation.
    assert!(unsafe { st_bb.evaluate(&[bad_bin_desc], 1) }.is_err());
}

#[test]
fn vectorized_ascii_slices_trim_and_nullif_edge_cases() {
    type T = SqlType;
    use crate::kernel::expr::types::nulls;
    let tas = TestAllocatorState::new();
    // 29 rows (not a multiple of 8) covering NULL, empty, 1..4B prefix boundaries,
    // ASCII, 2/3/4-byte UTF-8, invalid UTF-8, leading/trailing/all spaces, and non-U+0020 whitespace.
    let raw_varchars: Vec<Option<&[u8]>> = vec![
        None,
        Some(b""),
        Some(b"a"),
        Some(b"ab"),
        Some(b"abc"),
        Some(b"abcd"),
        Some(b"abcde"),
        Some(b"  leading"),
        Some(b"trailing  "),
        Some(b"  both  "),
        Some(b"     "),
        Some(b"\tnot_trimmed\n"),
        Some("\u{00A0}nbsp\u{00A0}".as_bytes()),
        Some("caf\u{00E9}s".as_bytes()),
        Some("  \u{1F600}emoji\u{1F600}  ".as_bytes()),
        Some(&[0xFF, 0xFE]),       // invalid UTF-8 (2B)
        Some(&[0x61, 0x80, 0x62]), // invalid UTF-8 (3B)
        Some(b"0123456789abcdef0123456789"),
        Some(b"0123456789abcdef012345678X"),
        Some(b"same_short"),
        Some(b"same_very_long_string_value"),
        Some(b"diff_very_long_string_value"),
        None,
        Some(b" x "),
        Some(b"  "),
        Some(b"xyz"),
        Some("a\u{4E2D}b\u{1F680}c".as_bytes()),
        Some(b"1234567890"),
        Some(b"Z"),
    ];
    let other_varchars: Vec<Option<&[u8]>> = vec![
        Some(b"unused_when_a_null"),
        Some(b""),
        Some(b"a"),
        Some(b"aB"),
        Some(b"abc"),
        Some(b"abcd"),
        Some(b"abcde"),
        Some(b"  leading"),
        Some(b"trailing "),
        Some(b"  both  "),
        Some(b"     "),
        Some(b"\tnot_trimmed\n"),
        None,
        Some("caf\u{00E9}s".as_bytes()),
        Some("  \u{1F600}emoji\u{1F600}  ".as_bytes()),
        Some(&[0xFF, 0xFE]),
        Some(&[0x61, 0x80, 0x63]),
        Some(b"0123456789abcdef0123456789"),
        Some(b"0123456789abcdef0123456789"),
        Some(b"same_short"),
        Some(b"same_very_long_string_value"),
        Some(b"diff_very_long_string_valuX"),
        None,
        Some(b" x "),
        Some(b"  "),
        Some(b"xyz"),
        Some("a\u{4E2D}b\u{1F680}c".as_bytes()),
        Some(b"1234567890"),
        Some(b"Z"),
    ];
    let n = raw_varchars.len();
    let v_bytes: Vec<Bytes> = raw_varchars.iter().map(|b| b.map(|s| s.to_vec())).collect();
    let v_other_bytes: Vec<Bytes> = other_varchars
        .iter()
        .map(|b| b.map(|s| s.to_vec()))
        .collect();
    let v_col = Column::varchar(&v_bytes);
    let v_other = Column::varchar(&v_other_bytes);
    let flags: Vec<u8> = (0..n).map(|i| u8::from(i % 2 == 1)).collect();
    let fl_col = fixed(T::BOOLEAN, &flags);

    // 1. VARCHAR LEFT/RIGHT with constant counts (0, 2, 4, 100, -1, -5, INT_NULL) vs
    //    per-row count column (which runs the scalar fallback path) for 100% parity!
    for op in ["LEFT", "RIGHT"] {
        for count in [0i32, 1, 2, 3, 4, 7, 100, -1, -3, -50, nulls::INT] {
            let counts = vec![count; n];
            let mut w = Writer::default();
            let c0 = w.column(0, T::VARCHAR);
            let k = w.constant(T::INT, &count.to_le_bytes());
            let fast = w.call(op, T::VARCHAR, &[c0, k]);
            let c1 = w.column(0, T::VARCHAR);
            let k_col = w.column(1, T::INT);
            let slow = w.call(op, T::VARCHAR, &[c1, k_col]);
            // Sparse Sel::Rows check
            let fl = w.column(2, T::BOOLEAN);
            let c2 = w.column(0, T::VARCHAR);
            let k2 = w.constant(T::INT, &count.to_le_bytes());
            let fast_sp = w.call(op, T::VARCHAR, &[c2, k2]);
            let empty = w.constant(T::VARCHAR, b"");
            let sp = w.call("CASE", T::VARCHAR, &[fl, fast_sp, empty]);
            w.root(fast);
            w.root(slow);
            w.root(sp);
            for tier in tiers() {
                let mut st = state_on(&w, tier, &tas);
                st.open().unwrap();
                let descs = [v_col.desc(), fixed(T::INT, &counts), fl_col];
                // SAFETY: buffers outlive evaluation.
                unsafe { st.evaluate(&descs, n) }.unwrap();
                let r_fast = read(&st.outputs()[0], n);
                let r_slow = read(&st.outputs()[1], n);
                let r_sp = read(&st.outputs()[2], n);
                assert_eq!(r_fast, r_slow, "VARCHAR {op} count={count}");
                for i in 0..n {
                    let exp = if flags[i] != 0 {
                        r_fast[i].clone()
                    } else {
                        Some(Vec::new())
                    };
                    assert_eq!(r_sp[i], exp, "VARCHAR {op} sparse count={count} row={i}");
                }
            }
        }
    }

    // 2. STRING LEFT/RIGHT + SUBSTRING (2-arg & 3-arg constant & non-constant) parity
    let str_rows: Vec<Option<&str>> = vec![
        None,
        Some(""),
        Some("a"),
        Some("ab"),
        Some("abc"),
        Some("abcd"),
        Some("  hello  "),
        Some("   "),
        Some("  lead"),
        Some("trail  "),
        Some("\ttab\n"),
        Some("caf\u{00E9}"),
        Some("\u{1F600}abc\u{1F680}"),
        Some("0123456789"),
        Some("0123456789"),
        Some("012345678X"),
        None,
        Some("x"),
        Some("xy"),
    ];
    let str_other: Vec<Option<&str>> = vec![
        Some("unused"),
        Some(""),
        Some("a"),
        Some("aB"),
        Some("abc"),
        Some("abcd"),
        Some("  hello  "),
        Some("   "),
        Some("  lead"),
        Some("trail "),
        Some("\ttab\n"),
        Some("caf\u{00E9}"),
        Some("\u{1F600}abc\u{1F680}"),
        Some("0123456789"),
        None,
        Some("0123456789"),
        None,
        Some("x"),
        Some("xy"),
    ];
    let sn = str_rows.len();
    let s_bytes: Vec<Bytes> = str_rows.iter().map(|s| s.map(utf16)).collect();
    let s_other_bytes: Vec<Bytes> = str_other.iter().map(|s| s.map(utf16)).collect();
    let s_col = Column::strings(&s_bytes);
    let s_other = Column::strings(&s_other_bytes);

    for (start, len) in [
        (1i32, 0i32),
        (1, 1),
        (1, 2),
        (1, 4),
        (1, 50),
        (2, 3),
        (3, 1),
        (5, 10),
        (0, 3),
        (-2, 5),
        (-5, 2),
        (100, 5),
        (nulls::INT, 3),
        (2, nulls::INT),
    ] {
        let starts = vec![start; sn];
        let lens = vec![len; sn];
        let mut w = Writer::default();
        // 3-arg SUBSTRING constant fast path vs column args (CONSTANT=false) when start+len >= 1
        let c0 = w.column(0, T::STRING);
        let s0 = w.constant(T::INT, &start.to_le_bytes());
        let l0 = w.constant(T::INT, &len.to_le_bytes());
        let sub3_const = w.call("SUBSTRING", T::STRING, &[c0, s0, l0]);
        // 2-arg SUBSTRING constant vs column
        let c1 = w.column(0, T::STRING);
        let s1 = w.constant(T::INT, &start.to_le_bytes());
        let sub2_fast = w.call("SUBSTRING", T::STRING, &[c1, s1]);
        let c2 = w.column(0, T::STRING);
        let s2 = w.column(1, T::INT);
        let sub2_slow = w.call("SUBSTRING", T::STRING, &[c2, s2]);
        w.root(sub3_const);
        w.root(sub2_fast);
        w.root(sub2_slow);
        let mut st = state(&w, &tas);
        st.open().unwrap();
        let descs = [s_col.desc(), fixed(T::INT, &starts), fixed(T::INT, &lens)];
        // SAFETY: buffers outlive evaluation.
        unsafe { st.evaluate(&descs, sn) }.unwrap();
        assert!(st.errors().is_empty(), "SUBSTRING({start}, {len})");
        assert_eq!(
            read(&st.outputs()[1], sn),
            read(&st.outputs()[2], sn),
            "SUBSTRING 2-arg start={start}"
        );
        let actual3 = read(&st.outputs()[0], sn);
        for (i, row_str) in str_rows.iter().enumerate() {
            let expected = match row_str {
                None => None,
                Some(_)
                    if start == nulls::INT || len == nulls::INT || start.wrapping_add(len) < 1 =>
                {
                    None
                }
                Some(s) => {
                    let units: Vec<u16> = s.encode_utf16().collect();
                    let lo = start.wrapping_sub(1).max(0) as usize;
                    let hi = if len > 0 {
                        units
                            .len()
                            .min(start.wrapping_add(len).wrapping_sub(1).max(0) as usize)
                    } else {
                        0
                    };
                    let slice = units.get(lo..hi).unwrap_or_default();
                    Some(
                        slice
                            .iter()
                            .flat_map(|u| u.to_le_bytes())
                            .collect::<Vec<u8>>(),
                    )
                }
            };
            assert_eq!(
                actual3[i], expected,
                "SUBSTRING 3-arg ({start}, {len}) row {i}"
            );
        }
    }

    // Negative length fails ONLY on non-NULL rows, never on NULL rows.
    {
        let mut w = Writer::default();
        let c = w.column(0, T::STRING);
        let s = w.constant(T::INT, &2i32.to_le_bytes());
        let l = w.constant(T::INT, &(-1i32).to_le_bytes());
        let sub = w.call("SUBSTRING", T::STRING, &[c, s, l]);
        w.root(sub);
        let mut st = state(&w, &tas);
        st.open().unwrap();
        // SAFETY: buffers outlive evaluation.
        unsafe { st.evaluate(&[s_col.desc()], sn) }.unwrap();
        let failed_rows: Vec<usize> = st.errors().iter().map(|e| e.row as usize).collect();
        let expected_failed: Vec<usize> = str_rows
            .iter()
            .enumerate()
            .filter_map(|(i, s)| s.map(|_| i))
            .collect();
        assert_eq!(failed_rows, expected_failed);
    }

    // 3. TRIM / LTRIM / RTRIM + NULLIF on VARCHAR (full n = 29 rows!) and STRING (full sn = 19 rows!)
    //    Evaluated separately so all 29 VARCHAR rows (19..28 included) are verified.
    for (op, trim_start, trim_end) in [
        ("TRIM", true, true),
        ("LTRIM", true, false),
        ("RTRIM", false, true),
    ] {
        // VARCHAR (n = 29)
        {
            let mut w = Writer::default();
            let vc = w.column(0, T::VARCHAR);
            let vr = w.call(op, T::VARCHAR, &[vc]);
            w.root(vr);
            let mut st = state(&w, &tas);
            st.open().unwrap();
            // SAFETY: buffers outlive evaluation.
            unsafe { st.evaluate(&[v_col.desc()], n) }.unwrap();
            let v_out = read(&st.outputs()[0], n);
            for (i, row_bytes) in raw_varchars.iter().enumerate() {
                let exp_v = row_bytes.map(|b| {
                    let mut slice = b;
                    if trim_end {
                        while let Some((&b' ', rest)) = slice.split_last() {
                            slice = rest;
                        }
                    }
                    if trim_start {
                        while let Some((&b' ', rest)) = slice.split_first() {
                            slice = rest;
                        }
                    }
                    slice.to_vec()
                });
                assert_eq!(v_out[i], exp_v, "VARCHAR {op} row {i}");
            }
        }
        // STRING (sn = 19)
        {
            let mut w = Writer::default();
            let sc = w.column(0, T::STRING);
            let sr = w.call(op, T::STRING, &[sc]);
            w.root(sr);
            let mut st = state(&w, &tas);
            st.open().unwrap();
            // SAFETY: buffers outlive evaluation.
            unsafe { st.evaluate(&[s_col.desc()], sn) }.unwrap();
            let s_out = read(&st.outputs()[0], sn);
            for (i, row_str) in str_rows.iter().enumerate() {
                let exp_s = row_str.map(|s| {
                    let mut units: Vec<u16> = s.encode_utf16().collect();
                    if trim_end {
                        while units.last() == Some(&(b' ' as u16)) {
                            units.pop();
                        }
                    }
                    let start = if trim_start {
                        units
                            .iter()
                            .position(|&u| u != b' ' as u16)
                            .unwrap_or(units.len())
                    } else {
                        0
                    };
                    units[start..]
                        .iter()
                        .flat_map(|u| u.to_le_bytes())
                        .collect::<Vec<u8>>()
                });
                assert_eq!(s_out[i], exp_s, "STRING {op} row {i}");
            }
        }
    }

    // NULLIF on VARCHAR (full n = 29 rows!) and STRING (full sn = 19 rows!) separately
    {
        let mut wv = Writer::default();
        let va = wv.column(0, T::VARCHAR);
        let vb = wv.column(1, T::VARCHAR);
        let v_res = wv.call("NULLIF", T::VARCHAR, &[va, vb]);
        wv.root(v_res);
        let mut st_v = state(&wv, &tas);
        st_v.open().unwrap();
        // SAFETY: buffers outlive evaluation.
        unsafe { st_v.evaluate(&[v_col.desc(), v_other.desc()], n) }.unwrap();
        let v_out = read(&st_v.outputs()[0], n);
        for i in 0..n {
            let exp_v = match (raw_varchars[i], other_varchars[i]) {
                (None, _) => None,
                (Some(a), Some(b)) if a == b => None,
                (Some(a), _) => Some(a.to_vec()),
            };
            assert_eq!(v_out[i], exp_v, "VARCHAR NULLIF row {i}");
        }

        let mut ws = Writer::default();
        let sa = ws.column(0, T::STRING);
        let sb = ws.column(1, T::STRING);
        let s_res = ws.call("NULLIF", T::STRING, &[sa, sb]);
        ws.root(s_res);
        let mut st_s = state(&ws, &tas);
        st_s.open().unwrap();
        // SAFETY: buffers outlive evaluation.
        unsafe { st_s.evaluate(&[s_col.desc(), s_other.desc()], sn) }.unwrap();
        let s_out = read(&st_s.outputs()[0], sn);
        for i in 0..sn {
            let exp_s = match (str_rows[i], str_other[i]) {
                (None, _) => None,
                (Some(a), Some(b)) if a == b => None,
                (Some(a), _) => Some(utf16(a)),
            };
            assert_eq!(s_out[i], exp_s, "STRING NULLIF row {i}");
        }
    }
}

/// Covers Review Round-1 Test Gaps #23 & #24 for vectorized text slices, trim, and NULLIF:
/// - #23: Direct unit test for STRING LEFT/RIGHT scalar fast path (`end_utf16` with `b.is_scalar()`)
/// - #24:
///   - `NULLIF` with differing `bit 30` (ASCII flag 0 vs 1) on equal short (<= 9B) & long (> 9B) strings
///   - ASCII VARCHAR with `ASCII_FLAG == 0` into `LEFT`/`RIGHT`
///   - 3-arg `SUBSTRING` with `CONSTANT = false` and scalar `b`/`c` (`start + len < 1`, negative len, `i32::MAX`/`i32::MIN+1`)
///   - Boundary scalar counts `i32::MIN + 1` and `i32::MAX` for `LEFT`/`RIGHT`
///   - Sparse `Sel::Rows` incl. `NULLIF` with fallible RHS under `Op::Guarded`
///   - Scalar text operands (`Operand::Shared`) for `LEFT`, `RIGHT`, `SUBSTRING`, `TRIM`, `NULLIF`
///   - Exact buffer-end 1/2/3-byte slices (verifying no over-read past buffer end)
#[test]
fn review_round1_text_simd_edge_cases() {
    type T = SqlType;
    use crate::kernel::expr::errors::ErrorKind;
    use crate::kernel::expr::types::nulls;

    let tas = TestAllocatorState::new();

    // Gap #23 + boundary counts (i32::MIN + 1, i32::MAX): STRING LEFT/RIGHT scalar fast path
    // (`end_utf16` with `b.is_scalar()`) vs per-row count column across all tiers.
    let s_rows: Vec<Option<&str>> = vec![
        None,
        Some(""),
        Some("a"),
        Some("ab"),
        Some("abc"),
        Some("abcd"),
        Some("abcdef"),
        Some("caf\u{00E9}"),
        Some("\u{1F600}ab\u{1F680}"),
        Some("0123456789xyz"),
        Some("x\u{1F600}y"),
    ];
    let sn = s_rows.len();
    let s_bytes: Vec<Bytes> = s_rows.iter().map(|s| s.map(utf16)).collect();
    let s_col = Column::strings(&s_bytes);
    let s_flags: Vec<u8> = (0..sn).map(|i| u8::from(i % 2 == 0)).collect();
    for op in ["LEFT", "RIGHT"] {
        for count in [
            0i32,
            1,
            2,
            4,
            100,
            -1,
            -3,
            i32::MIN + 1,
            i32::MAX,
            nulls::INT,
        ] {
            let counts = vec![count; sn];
            let mut w = Writer::default();
            let c0 = w.column(0, T::STRING);
            let k0 = w.constant(T::INT, &count.to_le_bytes());
            let fast = w.call(op, T::STRING, &[c0, k0]);
            let c1 = w.column(0, T::STRING);
            let k_col = w.column(1, T::INT);
            let slow = w.call(op, T::STRING, &[c1, k_col]);
            let fl = w.column(2, T::BOOLEAN);
            let c2 = w.column(0, T::STRING);
            let k2 = w.constant(T::INT, &count.to_le_bytes());
            let fast_sp = w.call(op, T::STRING, &[c2, k2]);
            let empty = w.constant(T::STRING, &[]);
            let sp = w.call("CASE", T::STRING, &[fl, fast_sp, empty]);
            w.root(fast);
            w.root(slow);
            w.root(sp);
            for tier in tiers() {
                let mut st = state_on(&w, tier, &tas);
                st.open().unwrap();
                let descs = [
                    s_col.desc(),
                    fixed(T::INT, &counts),
                    fixed(T::BOOLEAN, &s_flags),
                ];
                // SAFETY: buffers outlive evaluation.
                unsafe { st.evaluate(&descs, sn) }.unwrap();
                let r_fast = read(&st.outputs()[0], sn);
                let r_slow = read(&st.outputs()[1], sn);
                let r_sp = read(&st.outputs()[2], sn);
                assert_eq!(r_fast, r_slow, "Gap #23 STRING {op} count={count}");
                for i in 0..sn {
                    let exp = if s_flags[i] != 0 {
                        r_fast[i].clone()
                    } else {
                        Some(Vec::new())
                    };
                    assert_eq!(
                        r_sp[i], exp,
                        "Gap #23 STRING {op} sparse count={count} row={i}"
                    );
                }
            }
        }
    }

    // Gap #24a: VARCHAR with ASCII_FLAG == 0 on pure-ASCII short & long strings into NULLIF and LEFT/RIGHT
    {
        let rows_raw: Vec<Bytes> = vec![
            Some(b"short".to_vec()),                 // <= 9B inlined
            Some(b"0123456789abcdef_long".to_vec()), // > 9B OOL
            Some(b"ab".to_vec()),                    // 2B inlined
            Some(b"different_long_string".to_vec()),
            None,
        ];
        let v_ascii = Column::varchar(&rows_raw);
        let desc_ascii = v_ascii.desc();
        // Clone aux buffer and CLEAR bit 1 (VARCHAR_ASCII) on every non-NULL entry!
        let mut aux_no_ascii =
            unsafe { std::slice::from_raw_parts(desc_ascii.aux as *const u8, rows_raw.len() * 16) }
                .to_vec();
        for chunk in aux_no_ascii.as_chunks_mut::<16>().0 {
            chunk[0] &= !2u8; // clear VARCHAR_ASCII flag while keeping pure ASCII bytes!
        }
        let desc_no_ascii = ColumnDesc {
            aux: aux_no_ascii.as_ptr() as u64,
            aux_size: aux_no_ascii.len() as u64,
            ..desc_ascii
        };
        let mut w = Writer::default();
        let a = w.column(0, T::VARCHAR);
        let b = w.column(1, T::VARCHAR);
        let nif = w.call("NULLIF", T::VARCHAR, &[a, b]);
        let a2 = w.column(1, T::VARCHAR);
        let k2 = w.constant(T::INT, &3i32.to_le_bytes());
        let lf = w.call("LEFT", T::VARCHAR, &[a2, k2]);
        let a3 = w.column(1, T::VARCHAR);
        let k3 = w.constant(T::INT, &4i32.to_le_bytes());
        let rt = w.call("RIGHT", T::VARCHAR, &[a3, k3]);
        let a4 = w.column(1, T::VARCHAR);
        let k4 = w.constant(T::INT, &i32::MAX.to_le_bytes());
        let lf_max = w.call("LEFT", T::VARCHAR, &[a4, k4]);
        let a5 = w.column(1, T::VARCHAR);
        let k5 = w.constant(T::INT, &(i32::MIN + 1).to_le_bytes());
        let rt_min = w.call("RIGHT", T::VARCHAR, &[a5, k5]);
        w.root(nif);
        w.root(lf);
        w.root(rt);
        w.root(lf_max);
        w.root(rt_min);
        for tier in tiers() {
            let mut st = state_on(&w, tier, &tas);
            st.open().unwrap();
            // SAFETY: buffers outlive evaluation.
            unsafe { st.evaluate(&[desc_ascii, desc_no_ascii], rows_raw.len()) }.unwrap();
            // Every non-NULL row is equal despite differing ASCII_FLAG -> NULLIF must return all NULL!
            assert_eq!(
                read(&st.outputs()[0], rows_raw.len()),
                vec![None; rows_raw.len()]
            );
            assert_eq!(
                read(&st.outputs()[1], rows_raw.len()),
                vec![
                    Some(b"sho".to_vec()),
                    Some(b"012".to_vec()),
                    Some(b"ab".to_vec()),
                    Some(b"dif".to_vec()),
                    None,
                ]
            );
            assert_eq!(
                read(&st.outputs()[2], rows_raw.len()),
                vec![
                    Some(b"hort".to_vec()),
                    Some(b"long".to_vec()),
                    Some(b"ab".to_vec()),
                    Some(b"ring".to_vec()),
                    None,
                ]
            );
            assert_eq!(read(&st.outputs()[3], rows_raw.len()), rows_raw);
            assert_eq!(
                read(&st.outputs()[4], rows_raw.len()),
                vec![Some(vec![]), Some(vec![]), Some(vec![]), Some(vec![]), None]
            );
        }
    }

    // Gap #24b: 3-arg SUBSTRING with CONSTANT = false and scalar `b`/`c` (`identity_step: 0`),
    // covering `start + len < 1`, negative len error, `i32::MAX`, `i32::MIN + 1`.
    {
        for (start, len, expect_err) in [
            (-5i32, 2i32, false),     // start + len = -3 < 1
            (1, -1, true),            // negative len -> error on non-NULL rows
            (i32::MAX, 5, false),     // start overflow boundary
            (2, i32::MAX, false),     // Java 32-bit int wrap: 2 + MAX - 1 = MIN -> empty
            (2, i32::MAX - 2, false), // largest non-wrapping length from start=2 -> "bcdef"
            (i32::MIN + 1, 5, false), // min start boundary
            (2, 3, false),            // normal slice
        ] {
            let mut w = Writer::default();
            let c = w.column(0, T::STRING);
            let s = w.column(1, T::INT);
            let l = w.column(2, T::INT);
            let sub_fast = w.call("SUBSTRING", T::STRING, &[c, s, l]);
            // Compare scalar-column fast path against dense per-row column fallback path
            let c2 = w.column(0, T::STRING);
            let s2 = w.column(3, T::INT);
            let l2 = w.column(4, T::INT);
            let sub_slow = w.call("SUBSTRING", T::STRING, &[c2, s2, l2]);
            w.root(sub_fast);
            w.root(sub_slow);
            let s_val = [start];
            let l_val = [len];
            let s_dense = vec![start; sn];
            let l_dense = vec![len; sn];
            let s_desc = ColumnDesc { identity_step: 0, ..fixed(T::INT, &s_val) };
            let l_desc = ColumnDesc { identity_step: 0, ..fixed(T::INT, &l_val) };
            let mut st = state(&w, &tas);
            st.open().unwrap();
            // SAFETY: buffers outlive evaluation.
            unsafe {
                st.evaluate(
                    &[
                        s_col.desc(),
                        s_desc,
                        l_desc,
                        fixed(T::INT, &s_dense),
                        fixed(T::INT, &l_dense),
                    ],
                    sn,
                )
            }
            .unwrap();
            if expect_err {
                let err_rows: Vec<usize> = st
                    .errors()
                    .iter()
                    .filter(|e| e.root == 0)
                    .map(|e| e.row as usize)
                    .collect();
                let exp_rows: Vec<usize> = s_rows
                    .iter()
                    .enumerate()
                    .filter_map(|(i, r)| r.map(|_| i))
                    .collect();
                assert_eq!(err_rows, exp_rows, "Gap #24b negative len");
                assert!(st
                    .errors()
                    .iter()
                    .all(|e| e.kind == ErrorKind::NegativeSubstringLength as u16));
            } else {
                assert!(st.errors().is_empty(), "Gap #24b ({start}, {len})");
                let out = read(&st.outputs()[0], sn);
                let out_slow = read(&st.outputs()[1], sn);
                assert_eq!(out, out_slow, "Gap #24b scalar vs dense ({start}, {len})");
                if start == 2 && len == 3 {
                    assert_eq!(out[6], Some(utf16("bcd")));
                } else if start == 2 && len == i32::MAX - 2 {
                    assert_eq!(out[6], Some(utf16("bcdef")));
                } else {
                    // With CONSTANT = false, a slice ending before the text starts (`start + len < 1`)
                    // or wrapping past i32::MAX in 32-bit int arithmetic produces empty string rather than NULL.
                    for (i, r) in s_rows.iter().enumerate() {
                        let exp = r.map(|_| Vec::new());
                        assert_eq!(out[i], exp, "Gap #24b ({start}, {len}) row={i}");
                    }
                }
            }
        }
    }

    // Gap #24c: Sparse Sel::Rows + NULLIF with fallible RHS (`SUBSTRING(s, 2, -1)`) under Op::Guarded
    {
        let mut w = Writer::default();
        let fl = w.column(0, T::BOOLEAN);
        let a = w.column(1, T::STRING);
        let b_src = w.column(2, T::STRING);
        let two = w.constant(T::INT, &2i32.to_le_bytes());
        let neg = w.constant(T::INT, &(-1i32).to_le_bytes());
        let bad_rhs = w.call("SUBSTRING", T::STRING, &[b_src, two, neg]);
        let nif = w.call("NULLIF", T::STRING, &[a, bad_rhs]);
        let fallback = w.constant(T::STRING, &[]);
        let guarded = w.call("CASE", T::STRING, &[fl, nif, fallback]);
        w.root(guarded);
        // Row 0: fl=1, a=NULL -> NULLIF must NOT evaluate fallible RHS!
        // Row 1: fl=0, a="x" -> CASE must NOT evaluate NULLIF!
        // Row 2: fl=1, a="x", b_src="y" -> RHS fails with NegativeSubstringLength!
        let fl_vals = vec![1u8, 0, 1];
        let a_col = Column::strings(&[None, Some(utf16("x")), Some(utf16("x"))]);
        let b_col = Column::strings(&[Some(utf16("y")), Some(utf16("y")), Some(utf16("y"))]);
        let mut st = state(&w, &tas);
        st.open().unwrap();
        // SAFETY: buffers outlive evaluation.
        unsafe {
            st.evaluate(
                &[fixed(T::BOOLEAN, &fl_vals), a_col.desc(), b_col.desc()],
                3,
            )
        }
        .unwrap();
        assert_eq!(st.errors().len(), 1, "errors: {:?}", st.errors());
        assert_eq!(st.errors()[0].row, 2);
        assert_eq!(
            st.errors()[0].kind,
            ErrorKind::NegativeSubstringLength as u16
        );
    }

    // Gap #24d: Scalar text operands (`Operand::Shared`) for LEFT, RIGHT, SUBSTRING, TRIM, NULLIF
    // (also verifies Finding #11 scalar-scalar `map_views2`!)
    {
        let scalar_col = Column::varchar(&[Some(b"  hello_world  ".to_vec())]);
        let scalar_same = Column::varchar(&[Some(b"  hello_world  ".to_vec())]);
        let scalar_diff = Column::varchar(&[Some(b"  other_value  ".to_vec())]);
        let sc_desc = ColumnDesc { identity_step: 0, ..scalar_col.desc() };
        let same_desc = ColumnDesc { identity_step: 0, ..scalar_same.desc() };
        let diff_desc = ColumnDesc { identity_step: 0, ..scalar_diff.desc() };

        let mut w = Writer::default();
        let a = w.column(0, T::VARCHAR);
        let k5 = w.constant(T::INT, &5i32.to_le_bytes());
        let lf = w.call("LEFT", T::VARCHAR, &[a, k5]);
        let a2 = w.column(0, T::VARCHAR);
        let k5b = w.constant(T::INT, &5i32.to_le_bytes());
        let rt = w.call("RIGHT", T::VARCHAR, &[a2, k5b]);
        let a3 = w.column(0, T::VARCHAR);
        let tr = w.call("TRIM", T::VARCHAR, &[a3]);
        let a4 = w.column(0, T::VARCHAR);
        let b_same = w.column(1, T::VARCHAR);
        let n_eq = w.call("NULLIF", T::VARCHAR, &[a4, b_same]);
        let a5 = w.column(0, T::VARCHAR);
        let b_diff = w.column(2, T::VARCHAR);
        let n_ne = w.call("NULLIF", T::VARCHAR, &[a5, b_diff]);
        w.root(lf);
        w.root(rt);
        w.root(tr);
        w.root(n_eq);
        w.root(n_ne);
        let mut st = state(&w, &tas);
        st.open().unwrap();
        // SAFETY: buffers outlive evaluation.
        unsafe { st.evaluate(&[sc_desc, same_desc, diff_desc], 9) }.unwrap();
        assert_eq!(read(&st.outputs()[0], 9), vec![Some(b"  hel".to_vec()); 9]);
        assert_eq!(read(&st.outputs()[1], 9), vec![Some(b"rld  ".to_vec()); 9]);
        assert_eq!(
            read(&st.outputs()[2], 9),
            vec![Some(b"hello_world".to_vec()); 9]
        );
        assert_eq!(read(&st.outputs()[3], 9), vec![None; 9]);
        assert_eq!(
            read(&st.outputs()[4], 9),
            vec![Some(b"  hello_world  ".to_vec()); 9]
        );
    }

    // Gap #24e: Exact buffer-end 1/2/3-byte slices (verifying `prefix_of` never over-reads past end)
    {
        for tail_bytes in [&b"x"[..], &b"xy"[..], &b"xyz"[..]] {
            let mut padded = b"   ".to_vec();
            padded.extend_from_slice(tail_bytes);
            let entry: [u64; 2] = [((padded.len() as u64) << 4) | 2, padded.as_ptr() as u64];
            let sl_desc = ColumnDesc {
                layout: layout::VARCHAR_SLICE,
                ty: T::VARCHAR.code(),
                data: padded.as_ptr() as u64,
                data_size: padded.len() as u64,
                aux: (&entry as *const [u64; 2]) as u64,
                aux_size: 16,
                identity_step: 1,
                ..ColumnDesc::default()
            };
            let mut w = Writer::default();
            let c0 = w.column(0, T::VARCHAR);
            let tr = w.call("LTRIM", T::VARCHAR, &[c0]);
            let c1 = w.column(0, T::VARCHAR);
            let k = w.constant(T::INT, &(tail_bytes.len() as i32).to_le_bytes());
            let rt = w.call("RIGHT", T::VARCHAR, &[c1, k]);
            w.root(tr);
            w.root(rt);
            let mut st = state(&w, &tas);
            st.open().unwrap();
            // SAFETY: buffers outlive evaluation.
            unsafe { st.evaluate(&[sl_desc], 1) }.unwrap();
            assert_eq!(read(&st.outputs()[0], 1), vec![Some(tail_bytes.to_vec())]);
            assert_eq!(read(&st.outputs()[1], 1), vec![Some(tail_bytes.to_vec())]);
        }
    }
}

/// Tests `LENGTH` and `OCTET_LENGTH` on native `VARCHAR` aux entries stored without the
/// `VARCHAR_ASCII` flag bit (inlined lengths 0..=9, ASCII, 2/3/4-byte UTF-8, invalid UTF-8,
/// trailing non-zero unused bytes, out-of-line, NULLs, and non-multiple-of-8 batch tails).
#[test]
fn length_varchar_inlined_without_ascii_flag() {
    use SqlType as T;
    let tas = TestAllocatorState::new();

    // Build native VARCHAR aux + data buffers manually with ASCII bit = 0 for all entries.
    let cases: &[Option<(&[u8], bool)>] = &[
        None,                                                    // NULL
        Some((b"", false)),                                      // len 0
        Some((b"a", false)),                                     // len 1 ASCII
        Some((b"ab", false)),                                    // len 2 ASCII
        Some((b"AIR", false)),                                   // len 3 ASCII
        Some((b"MAIL", false)),                                  // len 4 ASCII
        Some((b"TRUCK", false)),                                 // len 5 ASCII
        Some((b"123456", false)),                                // len 6 ASCII
        Some((b"REG AIR", false)),                               // len 7 ASCII
        Some((b"12345678", false)),                              // len 8 ASCII
        Some((b"123456789", false)),                             // len 9 ASCII (max inline)
        Some((b"TRUCK", true)), // len 5 ASCII with 0x80 garbage in unused inline byte 8
        Some(("\u{00e9}".as_bytes(), false)), // 2-byte UTF-8 (1 char)
        Some(("a\u{00e9}b".as_bytes(), false)), // 4 bytes, 3 chars
        Some(("\u{2603}12345".as_bytes(), false)), // 8 bytes, 6 chars
        Some(("x\u{1f600}yz".as_bytes(), false)), // 7 bytes, 4 chars
        Some(("12345\u{1f600}".as_bytes(), false)), // 9 bytes, 6 chars (high bits in hi word)
        Some((b"ab\xFFcd", false)), // invalid UTF-8 inlined
        Some((b"0123456789abcdef", false)), // out-of-line ASCII (len 16)
        Some(("0123456789\u{00e9}\u{1f600}".as_bytes(), false)), // out-of-line UTF-8
    ];

    let mut aux: Vec<u8> = Vec::new();
    let mut data: Vec<u8> = Vec::new();
    let mut exp_chars: Vec<i32> = Vec::new();
    let mut exp_octets: Vec<i32> = Vec::new();

    // Repeat cases to test multiple SIMD chunks plus odd tail (37 rows).
    let rows = 37usize;
    for r in 0..rows {
        let case = cases[r % cases.len()];
        let mut entry = [0u8; 16];
        match case {
            None => {
                entry[0] = 4; // VARCHAR_NULL
                exp_chars.push(-1);
                exp_octets.push(-1);
            }
            Some((bytes, add_high_garbage)) => {
                let len = bytes.len();
                let chars = bytes.iter().filter(|&&b| (b as i8) >= -0x40).count() as i32;
                exp_chars.push(chars);
                exp_octets.push(len as i32);
                if len <= 9 {
                    // INLINED = 1, ASCII = 0
                    entry[0] = ((len as u8) << 4) | 1;
                    entry[1..1 + len].copy_from_slice(bytes);
                    if add_high_garbage && len < 9 {
                        // Put high-bit garbage in unused inline slot; must still compute exact count.
                        entry[1 + len] = 0x80;
                    }
                    let offset = data.len() as u64;
                    entry[10..16].copy_from_slice(&offset.to_le_bytes()[..6]);
                } else {
                    // Out-of-line, ASCII = 0
                    let head = (len as u32) << 4;
                    entry[0..4].copy_from_slice(&head.to_le_bytes());
                    entry[4..10].copy_from_slice(&bytes[..6]);
                    let offset = data.len() as u64;
                    entry[10..16].copy_from_slice(&offset.to_le_bytes()[..6]);
                    data.extend_from_slice(bytes);
                }
            }
        }
        aux.extend_from_slice(&entry);
    }

    let desc = ColumnDesc {
        layout: layout::VARCHAR,
        ty: T::VARCHAR.code(),
        data: data.as_ptr() as u64,
        data_size: data.len() as u64,
        aux: aux.as_ptr() as u64,
        aux_size: aux.len() as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };

    let mut w = Writer::default();
    let c0 = w.column(0, T::VARCHAR);
    let l_chars = w.call("LENGTH_VARCHAR", T::INT, &[c0]);
    let c1 = w.column(0, T::VARCHAR);
    let l_octets = w.call("LENGTH_BYTES", T::INT, &[c1]);
    // Also exercise `VarcharEntries::views` + `length_varchar` on computed `LEFT(c, 5)`.
    let c2 = w.column(0, T::VARCHAR);
    let k5 = w.constant(T::INT, &5i32.to_le_bytes());
    let lf = w.call("LEFT", T::VARCHAR, &[c2, k5]);
    let l_left = w.call("LENGTH_VARCHAR", T::INT, &[lf]);
    w.root(l_chars);
    w.root(l_octets);
    w.root(l_left);

    for tier in tiers() {
        for &n in &[1usize, 7, 8, 9, 17, rows] {
            let mut st = state_on(&w, tier, &tas);
            st.open().unwrap();
            // SAFETY: buffers outlive evaluation.
            unsafe { st.evaluate(&[desc], n) }.unwrap();
            assert_eq!(
                values::<i32>(&st.outputs()[0], n),
                &exp_chars[..n],
                "LENGTH_VARCHAR n={n} tier={tier:?}"
            );
            assert_eq!(
                values::<i32>(&st.outputs()[1], n),
                &exp_octets[..n],
                "OCTET_LENGTH n={n} tier={tier:?}"
            );
            let got_left = values::<i32>(&st.outputs()[2], n);
            for r in 0..n {
                let exp = match cases[r % cases.len()] {
                    None => -1,
                    Some((bytes, _)) => match std::str::from_utf8(bytes) {
                        Ok(s) => s.chars().count().min(5) as i32,
                        Err(_) => -1,
                    },
                };
                assert_eq!(
                    got_left[r], exp,
                    "LENGTH(LEFT(c,5)) row={r} n={n} tier={tier:?}"
                );
            }
        }
    }
}

/// Tests direct UTF-8 `SUBSTRING(varchar, ...)` against an independent UTF-16 code-unit oracle
/// across ASCII (prefix-2 fast path and general SIMD path), 2/3/4-byte UTF-8, split surrogates,
/// invalid UTF-8 inside/after the slice, negative lengths, fallible start/len suppression,
/// native VARCHAR, and Parquet VARCHAR_SLICE.
#[test]
fn substring_utf8_direct_matches_utf16_semantics() {
    use crate::kernel::expr::types::nulls;
    use SqlType as T;
    let tas = TestAllocatorState::new();

    // Independent UTF-16 code-unit reference oracle matching Java's VarcharFunction.getStrA +
    // SubStringFunctionFactory / SubStringFromFunctionFactory.
    let oracle_3 =
        |bytes: Option<&[u8]>, start: i32, len: i32, is_const: bool| -> Option<Vec<u8>> {
            let bytes = bytes?;
            let s = std::str::from_utf8(bytes).ok()?;
            if (is_const && start.wrapping_add(len) < 1) || start == nulls::INT || len == nulls::INT
            {
                return None;
            }
            let u16s: Vec<u16> = s.encode_utf16().collect();
            let s_idx = start.wrapping_sub(1).max(0) as usize;
            let e_raw = if len > 0 {
                start.wrapping_add(len).wrapping_sub(1).max(0) as usize
            } else {
                0
            };
            let end = u16s.len().min(e_raw);
            let slice = u16s.get(s_idx..end).unwrap_or_default();
            Some(slice.iter().flat_map(|u| u.to_le_bytes()).collect())
        };
    let oracle_2 = |bytes: Option<&[u8]>, start: i32| -> Option<Vec<u8>> {
        let bytes = bytes?;
        let s = std::str::from_utf8(bytes).ok()?;
        if start == nulls::INT {
            return None;
        }
        let u16s: Vec<u16> = s.encode_utf16().collect();
        let s_idx = start.wrapping_sub(1).max(0) as usize;
        let slice = u16s.get(s_idx..).unwrap_or_default();
        Some(slice.iter().flat_map(|u| u.to_le_bytes()).collect())
    };

    let raw_inputs: Vec<Option<Vec<u8>>> = vec![
        None,
        Some(b"".to_vec()),
        Some(b"a".to_vec()),
        Some(b"ab".to_vec()),
        Some(b"abc".to_vec()),
        Some(b"13-987-654-3210".to_vec()),
        Some(
            b"https://example.com/some/very/long/url/that/exceeds/sixty/four/bytes/easily".to_vec(),
        ),
        Some("caf\u{00e9}s".as_bytes().to_vec()),
        Some("\u{2603}\u{ffff}xyz".as_bytes().to_vec()),
        // Long non-ASCII strings (> 128 bytes) exercising SIMD UTF-8 -> UTF-16 offset scanning
        // with 4-byte emoji straddling 16/32/64-byte boundaries (offsets 15, 31, 61, 62, 63).
        Some(
            format!(
                "{}\u{1f600}{}\u{1f680}{}\u{00e9}{}\u{2603}{}\u{1f600}tail",
                "a".repeat(15),
                "b".repeat(12),
                "c".repeat(28),
                "d".repeat(10),
                "e".repeat(70),
            )
            .into_bytes(),
        ),
        Some(
            format!(
                "{}\u{1f600}{}\u{1f600}end",
                "\u{00e9}".repeat(32),
                "\u{2603}".repeat(24),
            )
            .into_bytes(),
        ),
        Some("A\u{1f600}B".as_bytes().to_vec()),
        Some("\u{1f600}\u{10ffff}".as_bytes().to_vec()),
        Some("pre\u{00e9}\u{1f600}\u{2603}post".as_bytes().to_vec()),
        Some(b"hello\xFFworld".to_vec()), // invalid UTF-8 AFTER [1..5]
        Some(b"\xFFhello".to_vec()),      // invalid UTF-8 BEFORE slice
        Some(b"ab\xC0\xAFcd".to_vec()),   // overlong UTF-8 inside slice
        Some(b"AIR".to_vec()),
        Some(b"MAIL".to_vec()),
        Some(b"RAIL".to_vec()),
        Some(b"SHIP".to_vec()),
    ];
    let n = raw_inputs.len();
    let native_col = Column::varchar(&raw_inputs);

    // Build Parquet VARCHAR_SLICE descriptor with mixed ASCII flags (some flagged, some unflagged).
    let mut slice_aux: Vec<[u64; 2]> = Vec::with_capacity(n);
    for (i, item) in raw_inputs.iter().enumerate() {
        match item {
            None => slice_aux.push([4, 0]),
            Some(b) => {
                // Deliberately leave ASCII bit clear on odd rows to exercise unflagged path too.
                let flag = if b.is_ascii() && i % 2 == 0 {
                    3u64
                } else {
                    1u64
                };
                slice_aux.push([((b.len() as u64) << 4) | flag, b.as_ptr() as u64]);
            }
        }
    }
    let slice_desc = ColumnDesc {
        layout: layout::VARCHAR_SLICE,
        ty: T::VARCHAR.code(),
        aux: slice_aux.as_ptr() as u64,
        aux_size: (slice_aux.len() * 16) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };

    // 1. Exhaustive constant (start, len) bounds including prefix-2, general, empty, negative,
    // split-surrogate, and overflow bounds.
    let bounds = [
        (1, 1),
        (1, 2),
        (1, 3),
        (1, 10),
        (1, 0),
        (2, 1),
        (2, 2),
        (2, 3),
        (3, 1),
        (3, 2),
        (4, 2),
        (5, 2),
        (16, 1),
        (16, 2),
        (17, 1),
        (17, 20),
        (30, 5),
        (31, 35),
        (32, 3),
        (33, 40),
        (58, 12),
        (60, 80),
        (1, 50),
        (1, 120),
        (0, 2),
        (-2, 5),
        (-5, 2),
        (100, 5),
        (1, i32::MAX),
        (i32::MAX, 5),
        (i32::MAX, i32::MAX),
        (i32::MIN + 1, 2),
        (1, i32::MIN + 1),
        (1, nulls::INT),
        (nulls::INT, 2),
    ];
    for &(start, len) in &bounds {
        let mut w = Writer::default();
        let c = w.column(0, T::VARCHAR);
        let s = w.constant(T::INT, &start.to_le_bytes());
        let l = w.constant(T::INT, &len.to_le_bytes());
        let sub = w.call("SUBSTRING", T::STRING, &[c, s, l]);
        w.root(sub);
        let expected: Vec<Option<Vec<u8>>> = raw_inputs
            .iter()
            .map(|b| oracle_3(b.as_deref(), start, len, true))
            .collect();
        for desc in [native_col.desc(), slice_desc] {
            for tier in tiers() {
                let mut st = state_on(&w, tier, &tas);
                st.open().unwrap();
                // SAFETY: buffers outlive evaluation.
                unsafe { st.evaluate(&[desc], n) }.unwrap();
                assert!(st.errors().is_empty(), "start={start} len={len}");
                assert_eq!(
                    read(&st.outputs()[0], n),
                    expected,
                    "SUBSTRING(col, {start}, {len}) layout={} tier={tier:?}",
                    desc.layout
                );
            }
        }
    }

    // 2. 2-arg SUBSTRING(varchar, start) with constant and column starts.
    for start in [
        i32::MIN + 1,
        -2,
        0,
        1,
        2,
        3,
        4,
        5,
        10,
        100,
        i32::MAX,
        nulls::INT,
    ] {
        let mut w = Writer::default();
        let c = w.column(0, T::VARCHAR);
        let s = w.constant(T::INT, &start.to_le_bytes());
        let sub = w.call("SUBSTRING", T::STRING, &[c, s]);
        w.root(sub);
        let expected: Vec<Option<Vec<u8>>> = raw_inputs
            .iter()
            .map(|b| oracle_2(b.as_deref(), start))
            .collect();
        for tier in tiers() {
            let mut st = state_on(&w, tier, &tas);
            st.open().unwrap();
            unsafe { st.evaluate(&[native_col.desc()], n) }.unwrap();
            assert_eq!(
                read(&st.outputs()[0], n),
                expected,
                "SUBSTRING(col, {start})"
            );
        }
    }

    // 3. Column start & column length + negative length ordering against invalid UTF-8:
    // invalid UTF-8 row with len=-1 MUST produce NULL without error, while valid row fails.
    {
        let invalid_and_valid = vec![
            None,
            Some(b"bad\xFFutf8".to_vec()),
            Some("A\u{1f600}B".as_bytes().to_vec()),
            Some(b"valid".to_vec()),
        ];
        let col = Column::varchar(&invalid_and_valid);
        let starts = [5i32, 5, 2, 5];
        let lens = [-1i32, -1, 2, -1];
        let mut w = Writer::default();
        let c0 = w.column(0, T::VARCHAR);
        let c1 = w.column(1, T::INT);
        let c2 = w.column(2, T::INT);
        let sub = w.call("SUBSTRING", T::STRING, &[c0, c1, c2]);
        w.root(sub);
        let mut st = state(&w, &tas);
        st.open().unwrap();
        let descs = [col.desc(), fixed(T::INT, &starts), fixed(T::INT, &lens)];
        unsafe { st.evaluate(&descs, 4) }.unwrap();
        // Rows 0 (NULL) and 1 (invalid UTF-8) must NOT error; row 3 ("valid", 5, -1) MUST error.
        assert_eq!(st.errors().len(), 1);
        assert_eq!(st.errors()[0].row, 3);
        let out = read(&st.outputs()[0], 4);
        assert_eq!(out[0], None);
        assert_eq!(out[1], None);
        assert_eq!(
            out[2],
            oracle_3(Some("A\u{1f600}B".as_bytes()), 2, 2, false)
        );
    }

    // 4. Sparse selection (`Sel::Rows` via CASE) and guard suppression of fallible start on invalid UTF-8.
    {
        let texts = vec![
            Some(b"bad\xFF".to_vec()),
            Some(b"13-abc".to_vec()),
            None,
            Some("X\u{1f600}Y".as_bytes().to_vec()),
        ];
        let col = Column::varchar(&texts);
        let cond = [1u8, 1, 1, 1];
        let denom = [0i32, 1, 0, 1]; // would divide by zero on rows 0 and 2 if guard failed!
        let mut w = Writer::default();
        let c0 = w.column(0, T::VARCHAR);
        let c1 = w.column(1, T::INT);
        let k1 = w.constant(T::INT, &1i32.to_le_bytes());
        let k2 = w.constant(T::INT, &2i32.to_le_bytes());
        let start = w.call("DIV_INT", T::INT, &[k1, c1]);
        let sub = w.call("SUBSTRING", T::STRING, &[c0, start, k2]);
        let b = w.column(2, T::BOOLEAN);
        let guarded = w.call("CASE", T::STRING, &[b, sub]);
        w.root(guarded);
        let mut st = state(&w, &tas);
        st.open().unwrap();
        let descs = [col.desc(), fixed(T::INT, &denom), fixed(T::BOOLEAN, &cond)];
        unsafe { st.evaluate(&descs, 4) }.unwrap();
        assert!(
            st.errors().is_empty(),
            "invalid UTF-8 and NULL must suppress fallible start arg: {:?}",
            st.errors()
        );
        let out = read(&st.outputs()[0], 4);
        assert_eq!(out[0], None);
        assert_eq!(out[1], oracle_3(Some(b"13-abc"), 1, 2, false));
        assert_eq!(out[2], None);
        assert_eq!(
            out[3],
            oracle_3(Some("X\u{1f600}Y".as_bytes()), 1, 2, false)
        );
    }

    // 5. Scalar VARCHAR input to 2-arg and 3-arg SUBSTRING with constant & column bounds.
    {
        let scalar_inputs: &[Option<&[u8]>] = &[
            None,
            Some(b""),
            Some(b"13-456-789"),
            Some("A\u{1f600}B\u{00e9}C".as_bytes()),
            Some(b"bad\xFFutf8"),
        ];
        let starts = [1i32, 2, 3, 0, -1, i32::MIN + 1, i32::MAX, nulls::INT];
        let lens = [2i32, 3, 0, 10, 5, 2, i32::MAX, 2];
        for &raw in scalar_inputs {
            for tier in tiers() {
                // Constant bounds
                for &(s_val, l_val) in &[(1, 2), (2, 3), (i32::MIN + 1, 2), (i32::MAX, i32::MAX)] {
                    let mut w = Writer::default();
                    let txt3 = match raw {
                        Some(bytes) => w.constant(T::VARCHAR, bytes),
                        None => w.null(T::VARCHAR),
                    };
                    let s3 = w.constant(T::INT, &s_val.to_le_bytes());
                    let l3 = w.constant(T::INT, &l_val.to_le_bytes());
                    let sub3 = w.call("SUBSTRING", T::STRING, &[txt3, s3, l3]);
                    let txt2 = match raw {
                        Some(bytes) => w.constant(T::VARCHAR, bytes),
                        None => w.null(T::VARCHAR),
                    };
                    let s2 = w.constant(T::INT, &s_val.to_le_bytes());
                    let sub2 = w.call("SUBSTRING", T::STRING, &[txt2, s2]);
                    w.root(sub3);
                    w.root(sub2);
                    let mut st = state_on(&w, tier, &tas);
                    st.open().unwrap();
                    unsafe { st.evaluate(&[], 4) }.unwrap();
                    assert!(st.errors().is_empty());
                    assert_eq!(
                        read(&st.outputs()[0], 4),
                        vec![oracle_3(raw, s_val, l_val, true); 4]
                    );
                    assert_eq!(read(&st.outputs()[1], 4), vec![oracle_2(raw, s_val); 4]);
                }
                // Column bounds on scalar VARCHAR
                let mut w = Writer::default();
                let c_s = w.column(0, T::INT);
                let c_l = w.column(1, T::INT);
                let txt = match raw {
                    Some(bytes) => w.constant(T::VARCHAR, bytes),
                    None => w.null(T::VARCHAR),
                };
                let sub = w.call("SUBSTRING", T::STRING, &[txt, c_s, c_l]);
                w.root(sub);
                let mut st = state_on(&w, tier, &tas);
                st.open().unwrap();
                let descs = [fixed(T::INT, &starts), fixed(T::INT, &lens)];
                unsafe { st.evaluate(&descs, starts.len()) }.unwrap();
                assert!(st.errors().is_empty());
                let exp: Vec<Option<Vec<u8>>> = starts
                    .iter()
                    .zip(lens.iter())
                    .map(|(&s, &l)| oracle_3(raw, s, l, false))
                    .collect();
                assert_eq!(read(&st.outputs()[0], starts.len()), exp);
            }
        }
    }

    // 6. H3 regression: 3-arg SUBSTRING with fallible implicit conversion of constant `start`/`len`
    //    (e.g. VARCHAR literal `'bad'` implicitly converted to INT via `parse_strictly`) MUST
    //    suppress errors on NULL & invalid UTF-8 rows via Op::Guarded, while failing only on valid
    //    UTF-8 rows.
    for is_bad_start in [true, false] {
        let mut w = Writer::default();
        let c0 = w.column(0, T::VARCHAR);
        let ok = w.constant(T::INT, &1i32.to_le_bytes());
        let bad = w.constant(T::VARCHAR, b"bad");
        let (s, l) = if is_bad_start { (bad, ok) } else { (ok, bad) };
        let sub = w.call("SUBSTRING", T::STRING, &[c0, s, l]);
        w.root(sub);

        // Batch with ONLY NULL and invalid UTF-8 rows -> zero errors!
        let only_bad = vec![
            None,
            Some(b"bad\xFF".to_vec()),
            None,
            Some(b"\x80\x81".to_vec()),
        ];
        let bad_col = Column::varchar(&only_bad);
        let mut st = state(&w, &tas);
        st.open().unwrap();
        unsafe { st.evaluate(&[bad_col.desc()], 4) }.unwrap();
        assert!(
            st.errors().is_empty(),
            "is_bad_start={is_bad_start}: NULL/invalid UTF-8 must suppress fallible constant conversion: {:?}",
            st.errors()
        );
        assert_eq!(read(&st.outputs()[0], 4), vec![None; 4]);

        // Batch mixing NULL, invalid UTF-8, and a valid UTF-8 row -> only valid row fails.
        let mixed = vec![None, Some(b"bad\xFF".to_vec()), Some(b"ok".to_vec())];
        let mixed_col = Column::varchar(&mixed);
        unsafe { st.evaluate(&[mixed_col.desc()], 3) }.unwrap();
        assert_eq!(st.errors().len(), 1, "is_bad_start={is_bad_start}");
        assert_eq!(st.errors()[0].row, 2, "is_bad_start={is_bad_start}");
        let out = read(&st.outputs()[0], 3);
        assert_eq!(out[0], None);
        assert_eq!(out[1], None);
    }
}
