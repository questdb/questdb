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

//! Rows that take long: a call ends before the end of its batch, and the next one goes on with
//! the rows behind it, as if one call had evaluated them all.

use super::layouts::{read, read_arrays, utf16, Bytes, Column};
use super::symbols::Dictionary;
use super::*;
use crate::kernel::expr::errors::ErrorKind;
use crate::kernel::expr::filter::{Candidates, Outcome};
use crate::kernel::expr::output::{Lifetime, Values};
use crate::kernel::expr::pieces::column_from;
use crate::kernel::expr::random::Rnd;
use crate::kernel::expr::state::{Filtered, Known, Options};

const ROWS: usize = 90;
const DOUBLE_ARRAY: SqlType = SqlType::double_array(1);
/// Looks for a b from each start of a text, to its end and back.
const PATTERN: &str = ".*b(?!c)";

/// Whether [`PATTERN`] matches somewhere in `text`.
fn holds(text: &str) -> bool {
    text.match_indices('b')
        .any(|(at, _)| !text[at + 1..].starts_with('c'))
}

/// The texts of a batch, of which those of `hostile` take more steps than a text may.
fn texts(hostile: &[usize]) -> Vec<Option<String>> {
    (0..ROWS)
        .map(|row| match row % 9 {
            _ if hostile.contains(&row) => Some("a".repeat(2_000)),
            0 => None,
            1 => Some("aab".to_string()),
            2 => Some("aabc\u{e9}".to_string()),
            3 => Some(format!("{}bcb", "a".repeat(row))),
            _ => Some("a".repeat(row)),
        })
        .collect()
}

fn encode(texts: &[Option<String>], ty: SqlType) -> Column {
    let bytes = |text: &String| match ty {
        SqlType::STRING => utf16(text),
        _ => text.as_bytes().to_vec(),
    };
    let texts: Vec<Bytes> = texts.iter().map(|text| text.as_ref().map(bytes)).collect();
    match ty {
        SqlType::STRING => Column::strings(&texts),
        SqlType::BINARY => Column::binary(&texts),
        _ => Column::varchar(&texts),
    }
}

/// `MATCH(value, PATTERN)`.
fn matches(w: &mut Writer, value: u16, ty: SqlType) -> u16 {
    let pattern = w.constant(SqlType::STRING, &utf16(PATTERN));
    let imms = [ty.code() as i64, SqlType::STRING.code() as i64, 1];
    w.instr("MATCH", 0, SqlType::BOOLEAN, &[value, pattern], &imms)
}

/// Each cell of `outputs`, by row.
fn cells(types: &[SqlType], outputs: &[OutputDesc], rows: usize) -> Vec<Vec<Bytes>> {
    let of = |(output, ty): (&OutputDesc, &SqlType)| -> Vec<Bytes> {
        let some = |bytes: &[u8]| Some(bytes.to_vec());
        match *ty {
            SqlType::BOOLEAN => values::<[u8; 1]>(output, rows)
                .iter()
                .map(|v| some(v))
                .collect(),
            SqlType::INT => values::<[u8; 4]>(output, rows)
                .iter()
                .map(|v| some(v))
                .collect(),
            SqlType::TIMESTAMP_MICRO => values::<[u8; 8]>(output, rows)
                .iter()
                .map(|v| some(v))
                .collect(),
            _ => read(output, rows),
        }
    };
    let columns: Vec<_> = outputs.iter().zip(types).map(of).collect();
    (0..rows)
        .map(|row| columns.iter().map(|column| column[row].clone()).collect())
        .collect()
}

#[test]
fn a_batch_of_several_calls_is_that_of_one_row_after_another() {
    let tas = TestAllocatorState::new();
    let texts = texts(&[]);
    let arrays: Vec<Option<Vec<f64>>> = (0..ROWS)
        .map(|row| (row % 5 > 0).then(|| vec![row as f64; row % 4]))
        .collect();
    let owned = [
        encode(&texts, SqlType::VARCHAR),
        encode(&texts, SqlType::STRING),
        encode(&texts, SqlType::BINARY),
        Column::arrays(&arrays, DOUBLE_ARRAY),
    ];
    let columns = owned.each_ref().map(Column::desc);
    let mut w = Writer::default();
    // what counts its rows runs before the texts, and behind them
    let first = w.call("RND_NUMBER", SqlType::INT, &[]);
    w.root(first);
    let step = w.long(3);
    let start = w.long(100);
    let sequence = w.call(
        "TIMESTAMP_SEQUENCE",
        SqlType::TIMESTAMP_MICRO,
        &[start, step],
    );
    w.root(sequence);
    let types = [
        SqlType::VARCHAR,
        SqlType::STRING,
        SqlType::BINARY,
        DOUBLE_ARRAY,
    ];
    for (at, ty) in (0..).zip(types) {
        let column = w.column(at, ty);
        w.root(column);
    }
    for (at, ty) in [(0, SqlType::VARCHAR), (1, SqlType::STRING)] {
        let value = w.column(at, ty);
        let is_match = matches(&mut w, value, ty);
        w.root(is_match);
        let value = w.column(at, ty);
        let pattern = w.constant(SqlType::STRING, &utf16(PATTERN));
        let with = w.constant(SqlType::STRING, &utf16("<$0>"));
        let string = SqlType::STRING.code() as i64;
        let imms = [ty.code() as i64, string, string, 1 << 20, 1, 2, 3];
        let replaced = w.instr(
            "REGEXP_REPLACE",
            0,
            SqlType::STRING,
            &[value, pattern, with],
            &imms,
        );
        w.root(replaced);
    }
    let last = w.call("RND_NUMBER", SqlType::INT, &[]);
    w.root(last);
    let open = || {
        let mut s = state(&w, &tas);
        s.set_random(Rnd::new(11, 12));
        s.open().unwrap();
        s
    };
    let mut s = open();
    let types = s.program().root_types().to_vec();
    // one row evaluates in one piece, whatever it takes; two batches of them
    let mut expected = vec![vec![], vec![]];
    for rows in expected.iter_mut() {
        for row in 0..ROWS {
            let row = columns.map(|column| column_from(&column, row).unwrap());
            // SAFETY: the columns outlive the evaluation, here and below.
            let next = unsafe { s.evaluate_own(&row, 1, Options::default()) }.unwrap();
            assert_eq!(next, 1);
            rows.extend(cells(&types, s.outputs(), 1));
        }
    }
    for (row, text) in texts.iter().enumerate() {
        let is_match = text.as_deref().is_some_and(holds) as u8;
        for expected in &expected {
            assert_eq!(expected[row][6], Some(vec![is_match]), "row {row}");
            assert_eq!(expected[row][8], Some(vec![is_match]), "row {row}");
        }
    }
    for lifetime in [Lifetime::Batch, Lifetime::Values] {
        for share in [0, 1, 2_000] {
            let mut s = open();
            let mut values = Values::new(&tas.allocator());
            for expected in &expected {
                let mut options = Options { share, lifetime, first: 0 };
                let mut calls = 0;
                while options.first < ROWS {
                    let next = unsafe { s.evaluate_into(&mut values, &columns, ROWS, options) };
                    let next = next.unwrap();
                    assert!(next > options.first && next <= ROWS);
                    options.first = next;
                    calls += 1;
                }
                assert!((5..=ROWS).contains(&calls), "{calls} calls");
                let actual = cells(&types, values.outputs(), ROWS);
                assert_eq!(&actual, expected, "{lifetime:?}, {share}");
                let shapes = read_arrays(&values.outputs()[5], ROWS, 1);
                for (shape, array) in shapes.iter().zip(&arrays) {
                    let expected = array.clone().map(|array| (vec![array.len() as i32], array));
                    assert_eq!(*shape, expected);
                }
            }
        }
    }
}

#[test]
fn a_batch_ends_with_the_first_text_that_takes_too_many_steps() {
    let tas = TestAllocatorState::new();
    for hostile in [&[0][..], &[37, 50], &[ROWS - 1]] {
        let texts = texts(hostile);
        for ty in [SqlType::VARCHAR, SqlType::STRING] {
            let column = encode(&texts, ty);
            let mut w = Writer::default();
            let value = w.column(0, ty);
            let root = matches(&mut w, value, ty);
            w.root(root);
            let mut s = state(&w, &tas);
            for _ in 0..2 {
                // SAFETY: the column outlives the evaluation.
                unsafe { s.evaluate(&[column.desc()], ROWS) }.unwrap();
                let done = s.values().completed_rows(ROWS);
                assert_eq!(done, hostile[0]);
                let failure = s.values().failure().unwrap();
                assert_eq!(failure.kind, ErrorKind::RegexSteps as u16);
                let actual = values::<u8>(&s.outputs()[0], ROWS);
                for (row, text) in texts[..done].iter().enumerate() {
                    let expected = text.as_deref().is_some_and(holds);
                    assert_eq!(actual[row] == 1, expected, "{ty}, row {row}");
                }
            }
        }
    }
}

#[test]
fn a_filter_of_several_calls_selects_the_rows_of_one() {
    let tas = TestAllocatorState::new();
    let longs: Vec<i64> = (0..ROWS as i64).collect();
    // rows 3 to 80 pass the first conjunct
    let bits = [0xFFFF_FFF0_FFFF_FFFFu64, u64::MAX];
    for hostile in [&[][..], &[1], &[40, 66], &[66, 85]] {
        let texts = texts(hostile);
        let column = encode(&texts, SqlType::VARCHAR);
        let columns = [column.desc(), fixed(SqlType::LONG, &longs)];
        let mut w = Writer::default();
        let long = w.column(1, SqlType::LONG);
        let (low, high) = (w.long(3), w.long(81));
        let above = w.call_flags("LT_LONG", flags::NEGATED, SqlType::BOOLEAN, &[long, low]);
        let long = w.column(1, SqlType::LONG);
        let below = w.call("LT_LONG", SqlType::BOOLEAN, &[long, high]);
        let value = w.column(0, SqlType::VARCHAR);
        let is_match = matches(&mut w, value, SqlType::VARCHAR);
        let both = w.call("AND", SqlType::BOOLEAN, &[above, below]);
        let root = w.call("AND", SqlType::BOOLEAN, &[both, is_match]);
        w.root(root);
        for has_candidates in [false, true] {
            let is_candidate =
                |row: usize| !has_candidates || bits[row / 64] >> (row % 64) & 1 != 0;
            let is_open = |row: &usize| (3..81).contains(row) && is_candidate(*row);
            let failing: Vec<usize> = hostile.iter().copied().filter(is_open).collect();
            let expected = |end: usize| -> Vec<u32> {
                let rows = (0..end).filter(is_open);
                let rows = rows.filter(|&row| texts[row].as_deref().is_some_and(holds));
                rows.map(|row| row as u32).collect()
            };
            let candidates = has_candidates.then(|| Candidates::new(&bits, 0, false));
            let mut s = state(&w, &tas);
            for (share, first) in [(0, 0), (1, 0), (0, 1_000), (1, 1_000)] {
                let known = Known { proven: 0, candidates, first };
                let mut target = vec![0; ROWS];
                let mut done = Filtered::default();
                let mut calls = 0;
                while done.tested < ROWS {
                    let before = done.tested;
                    // SAFETY: the columns outlive the evaluation, here and below.
                    done = unsafe {
                        s.filter_next::<false>(&columns, ROWS, share, known, done, &mut target)
                    }
                    .unwrap();
                    assert!(done.tested > before);
                    calls += 1;
                }
                assert!(calls > 1 || !failing.is_empty(), "{calls} calls");
                let end = failing.first().copied();
                let expected_rows = expected(end.unwrap_or(ROWS)).into_iter();
                let expected_rows: Vec<u32> = expected_rows.map(|row| first + row).collect();
                assert_eq!(target[..done.passed], expected_rows);
                let failed: Vec<usize> = s.errors().iter().map(|e| e.row as usize).collect();
                assert_eq!(failed, Vec::from_iter(end));

                let count = unsafe {
                    s.filter_from_tail(&columns, ROWS, share, 0, candidates, &mut target)
                }
                .unwrap();
                let last = failing.last().copied();
                let kept = if last.is_some() {
                    vec![]
                } else {
                    expected(ROWS)
                };
                assert_eq!(target[..count], kept);
                let failed: Vec<usize> = s.errors().iter().map(|e| e.row as usize).collect();
                assert_eq!(failed, Vec::from_iter(last));
            }
        }
    }
}

/// A test of the entries of a dictionary leaves those that it has no time for to the filter.
#[test]
fn a_conjunct_without_the_time_for_its_rows_may_fail_for_them() {
    let tas = TestAllocatorState::new();
    let texts = texts(&[]);
    let column = encode(&texts, SqlType::VARCHAR);
    let mut w = Writer::default();
    let value = w.column(0, SqlType::VARCHAR);
    let root = matches(&mut w, value, SqlType::VARCHAR);
    w.root(root);
    let mut s = state(&w, &tas);
    let mut outcomes = vec![Outcome::Drops; ROWS];
    let expected = |row: usize| match texts[row].as_deref().is_some_and(holds) {
        true => Outcome::Holds,
        false => Outcome::Drops,
    };
    // SAFETY: the column outlives the evaluation, here and below.
    let is_done = unsafe { s.test_conjunct(0, &[column.desc()], ROWS, 0, &mut outcomes) };
    assert!(!is_done.unwrap());
    let is_open = |outcome: &Outcome| *outcome == Outcome::Fails;
    let tested = outcomes.iter().position(is_open).unwrap();
    assert!(tested > 5 && outcomes[tested..].iter().all(is_open));
    assert!((0..tested).all(|row| outcomes[row] == expected(row)));
    let is_done = unsafe { s.test_conjunct(0, &[column.desc()], 5, 0, &mut outcomes) };
    assert!(is_done.unwrap());
    assert!((0..5).all(|row| outcomes[row] == expected(row)));
}

/// The table of the keys of a dictionary grows over several calls, before the first of which no
/// row is done, and starts over where a batch has another dictionary meanwhile.
#[test]
fn a_table_grows_over_several_calls() {
    let tas = TestAllocatorState::new();
    let texts = |last: &str| -> Vec<String> {
        (0..200)
            .map(|key| {
                format!(
                    "{}{}",
                    "a".repeat(key % 60),
                    if key % 3 == 0 { last } else { "" }
                )
            })
            .collect()
    };
    let all = [texts("b"), texts("bc")];
    let dictionaries = [Dictionary::new(&all[0], 1), Dictionary::new(&all[1], 2)];
    const LONG: usize = 1_000;
    let keys: Vec<i32> = (0..LONG as i32)
        .map(|row| if row % 7 == 0 { INT_NULL } else { row % 200 })
        .collect();
    let mut w = Writer::default();
    let symbol = w.column(0, SqlType::SYMBOL);
    let text = w.call("CAST", SqlType::STRING, &[symbol]);
    let root = matches(&mut w, text, SqlType::STRING);
    w.root(root);
    let mut s = state(&w, &tas);
    let mut run = |at: usize, most: usize| -> usize {
        let columns = [dictionaries[at].column(&keys)];
        let mut calls = 0;
        loop {
            // SAFETY: the column outlives the evaluation.
            let next = unsafe { s.evaluate_own(&columns, LONG, Options::default()) }.unwrap();
            calls += 1;
            if next == LONG {
                break;
            }
            assert_eq!(next, 0);
            if calls == most {
                return calls;
            }
        }
        for (row, is_match) in values::<u8>(&s.outputs()[0], LONG).into_iter().enumerate() {
            let expected = usize::try_from(keys[row]).is_ok_and(|key| holds(&all[at][key]));
            assert_eq!(is_match == 1, expected, "row {row}");
        }
        calls
    };
    let calls = run(0, usize::MAX);
    assert!((10..200).contains(&calls), "{calls} calls");
    // the table is complete
    assert_eq!(run(0, usize::MAX), 1);
    assert_eq!(run(1, 5), 5);
    assert_eq!(run(0, 3), 3);
    let calls = run(1, usize::MAX);
    assert!((10..200).contains(&calls), "{calls} calls");
}
