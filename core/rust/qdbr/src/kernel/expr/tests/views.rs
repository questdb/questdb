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

//! Values that vary in size, from the columns, constants and slots they come
//! from to the outputs they leave in.

use super::layouts::{read, utf16, Bytes, Column};
use super::*;
use crate::kernel::expr::types::tag;

/// DOUBLE[], as `ColumnType.encodeArrayType` codes it.
const DOUBLE_ARRAY: SqlType = SqlType::of(tag::ARRAY as i32 | 10 << 8);

fn texts(values: &[Option<&str>]) -> Vec<Bytes> {
    values
        .iter()
        .map(|value| value.map(|text| text.as_bytes().to_vec()))
        .collect()
}

fn utf16_of(values: &[Bytes]) -> Vec<Bytes> {
    values
        .iter()
        .map(|value| {
            value
                .as_ref()
                .map(|text| utf16(std::str::from_utf8(text).unwrap()))
        })
        .collect()
}

/// Texts around the sizes the layouts and the views treat apart: the prefix of
/// 4 bytes, the 9 inlined bytes, and the 6-byte prefix of a longer one.
fn samples() -> Vec<Bytes> {
    texts(&[
        Some("abcdefghij"),
        None,
        Some(""),
        Some("abc"),
        Some("abcd"),
        Some("abcde"),
        Some("abcdefghi"),
        Some("\u{e9}\u{20ac}\u{1f600}\u{1f600}"),
        Some("a much longer text, which no entry holds"),
        Some("\u{e9}"),
        None,
    ])
}

fn run(state: &mut State, columns: &[ColumnDesc], rows: usize) -> Vec<Vec<Bytes>> {
    // SAFETY: the columns outlive the evaluation.
    unsafe { state.evaluate(columns, rows) }.unwrap();
    state.outputs().iter().map(|o| read(o, rows)).collect()
}

fn run_error(state: &mut State, columns: &[ColumnDesc], rows: usize) -> String {
    // SAFETY: the columns outlive the evaluation.
    unsafe { state.evaluate(columns, rows) }
        .unwrap_err()
        .message()
        .to_string()
}

fn passthrough(ty: SqlType, tas: &TestAllocatorState) -> State {
    let mut w = Writer::default();
    let column = w.column(0, ty);
    w.root(column);
    state(&w, tas)
}

/// Every layout over the samples, and the values it holds.
fn columns() -> Vec<(Column, Vec<Bytes>)> {
    let utf8 = samples();
    let utf16 = utf16_of(&utf8);
    let arrays: Vec<Option<Vec<f64>>> = (0..utf8.len())
        .map(|row| (row % 4 != 1).then(|| (0..row).map(|i| i as f64 / 2.0).collect()))
        .collect();
    let elements = arrays
        .iter()
        .map(|array| {
            array
                .as_ref()
                .map(|a| a.iter().flat_map(|x| x.to_le_bytes()).collect())
        })
        .collect();
    vec![
        (Column::varchar(&utf8), utf8.clone()),
        (Column::slices(&utf8), utf8.clone()),
        (Column::strings(&utf16), utf16),
        (Column::binary(&utf8), utf8),
        (Column::arrays(&arrays, DOUBLE_ARRAY), elements),
    ]
}

#[test]
fn every_layout_reads_through_every_mapping() {
    let tas = TestAllocatorState::new();
    for (column, values) in columns() {
        let mut state = passthrough(column.ty, &tas);
        let n = values.len();
        assert_eq!(
            run(&mut state, &[column.desc()], n),
            std::slice::from_ref(&values)
        );
        // a run that starts inside, and one that goes backwards
        let desc = ColumnDesc { identity_start: 3, ..column.desc() };
        assert_eq!(run(&mut state, &[desc], n - 3), [values[3..].to_vec()]);
        let desc = ColumnDesc {
            identity_start: n as i32 - 1,
            identity_step: -1,
            ..column.desc()
        };
        let reversed: Vec<Bytes> = values.iter().rev().cloned().collect();
        assert_eq!(run(&mut state, &[desc], n), [reversed]);
        // one row for all, which stays one
        for (row, value) in values.iter().enumerate() {
            let desc = ColumnDesc {
                identity_start: row as i32,
                identity_step: 0,
                ..column.desc()
            };
            assert_eq!(run(&mut state, &[desc], 5), [vec![value.clone(); 5]]);
            assert_eq!(state.outputs()[0].rows, 1);
        }
        // past a whole vector of rows
        let index = [4i32, 0, 1, 4, 9, 2, 3, 8, 7, 5, 6, 9];
        let desc = ColumnDesc { index: index.as_ptr() as u64, ..column.desc() };
        let picked: Vec<Bytes> = index
            .iter()
            .map(|&at| values[at as usize].clone())
            .collect();
        assert_eq!(run(&mut state, &[desc], index.len()), [picked]);
        // a column with no memory is NULL, and an empty batch has no rows
        let absent = ColumnDesc { layout: layout::ABSENT, ..ColumnDesc::default() };
        assert_eq!(run(&mut state, &[absent], 3), [vec![None; 3]]);
        assert_eq!(run(&mut state, &[column.desc()], 0), [vec![]]);
    }
}

#[test]
fn arrays_keep_the_types_of_their_values() {
    let tas = TestAllocatorState::new();
    let arrays = [Some(vec![1.0]), Some(vec![2.0, 3.0]), None, Some(vec![])];
    let column = Column::arrays(&arrays, DOUBLE_ARRAY);
    let mut state = passthrough(DOUBLE_ARRAY, &tas);
    run(&mut state, &[column.desc()], 4);
    let output = state.outputs()[0];
    // SAFETY: the output holds an entry of 16 bytes per row.
    let entries = unsafe { std::slice::from_raw_parts(output.aux as *const [u32; 4], 4) };
    let types = entries
        .iter()
        .map(|entry| entry[3] as i32)
        .collect::<Vec<_>>();
    assert_eq!(types, [DOUBLE_ARRAY.code(), 0, 0, DOUBLE_ARRAY.code()]);
}

#[test]
fn malformed_columns_are_errors() {
    let tas = TestAllocatorState::new();
    for (column, values) in columns() {
        let mut state = passthrough(column.ty, &tas);
        let n = values.len();
        // physical rows the column does not hold
        for desc in [
            ColumnDesc { identity_start: 1, ..column.desc() },
            ColumnDesc { identity_start: -1, ..column.desc() },
            ColumnDesc { identity_step: -1, ..column.desc() },
            ColumnDesc { aux_size: 8, ..column.desc() },
        ] {
            let message = run_error(&mut state, &[desc], n + 1);
            assert!(message.contains("has no physical row"), "{message}");
        }
        let desc = ColumnDesc { aux: 0, ..column.desc() };
        assert!(run_error(&mut state, &[desc], n).contains("has no entries"));
        if column.layout == layout::VARCHAR_SLICE {
            continue;
        }
        // values the data does not hold
        for desc in [
            ColumnDesc { data_size: 3, ..column.desc() },
            ColumnDesc {
                data_size: column.desc().data_size - 1,
                ..column.desc()
            },
            ColumnDesc { data: 0, ..column.desc() },
        ] {
            let message = run_error(&mut state, &[desc], n);
            assert!(message.contains("outside its data"), "{message}");
        }
        // a layout of another type
        let desc = ColumnDesc { layout: layout::FIXED, ..column.desc() };
        assert!(run_error(&mut state, &[desc], n).contains("has layout"));
        assert_eq!(run(&mut state, &[column.desc()], n), [values]);
    }
    // lengths below that of NULL, and offsets past any memory
    let mut strings = Column::strings(&[Some(utf16("ab"))]);
    strings.data[..4].copy_from_slice(&(-2i32).to_le_bytes());
    let mut state = passthrough(SqlType::STRING, &tas);
    assert!(run_error(&mut state, &[strings.desc()], 1).contains("malformed"));
    strings.data[..4].copy_from_slice(&i32::MAX.to_le_bytes());
    assert!(run_error(&mut state, &[strings.desc()], 1).contains("malformed"));
    strings.aux[0] = u64::MAX;
    assert!(run_error(&mut state, &[strings.desc()], 1).contains("malformed"));
    let mut slices = Column::slices(&texts(&[Some("abc")]));
    slices.aux[1] = 0;
    let mut state = passthrough(SqlType::VARCHAR, &tas);
    assert!(run_error(&mut state, &[slices.desc()], 1).contains("malformed"));
}

#[test]
fn a_column_error_leaves_null_in_a_text_output() {
    let tas = TestAllocatorState::new();
    let values = samples();
    let column = Column::varchar(&values);
    let errors = cell_errors(&[0, 8]);
    let desc = ColumnDesc {
        errors: errors.as_ptr() as u64,
        error_count: 2,
        ..column.desc()
    };
    let mut state = passthrough(SqlType::VARCHAR, &tas);
    let mut expected = values.clone();
    expected[0] = None;
    expected[8] = None;
    assert_eq!(run(&mut state, &[desc], values.len()), [expected]);
    // the cells of the output have the errors of the column's
    let actual = state
        .errors()
        .iter()
        .map(|error| CellError { data: 0, ..*error });
    assert!(actual.eq(errors));
}

#[test]
fn constants_and_slots_tell_empty_from_null() {
    let tas = TestAllocatorState::new();
    for ty in [SqlType::VARCHAR, SqlType::STRING, SqlType::BINARY] {
        let long = utf16("a text longer than any prefix");
        let mut w = Writer::default();
        for value in [&b""[..], &long] {
            let constant = w.constant(ty, value);
            w.root(constant);
        }
        let null = w.null(ty);
        w.root(null);
        let bind = w.bind(0, ty);
        w.root(bind);
        let mut state = state(&w, &tas);
        for value in [None, Some(&b""[..]), Some(&long), Some(&b"ab"[..]), None] {
            // the state keeps a copy: the value goes before the evaluation
            state
                .set_bind(0, value.map(<[u8]>::to_vec).as_deref())
                .unwrap();
            assert_eq!(
                run(&mut state, &[], 2),
                [
                    vec![Some(vec![]); 2],
                    vec![Some(long.clone()); 2],
                    vec![None; 2],
                    vec![value.map(<[u8]>::to_vec); 2],
                ]
            );
        }
    }
}

#[test]
fn slots_reject_what_the_program_does_not_declare() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let bind = w.bind(1, SqlType::INT);
    w.root(bind);
    let mut s = state(&w, &tas);
    assert_eq!(run_error(&mut s, &[], 1), "slot 1 has received no value");
    let mut set = |slot, value: &[u8]| s.set_bind(slot, Some(value)).unwrap_err().to_string();
    assert_eq!(set(0, &[0; 4]), "the program reads no slot 0");
    assert_eq!(set(2, &[0; 4]), "the program reads no slot 2");
    assert_eq!(set(1, &[0; 8]), "slot 1 holds a INT of 4 bytes, not 8");
    let ints = [1i32];
    // SAFETY: the column outlives the call.
    let error = unsafe { s.set_bind_list(1, &fixed(SqlType::INT, &ints), 1) }.unwrap_err();
    assert_eq!(error.message(), "slot 1 holds one INT, not a list");
    s.set_bind(1, None).unwrap();
    assert_eq!(evaluate::<i32>(&mut s, &[], 1), [[INT_NULL]]);

    // two instructions that read one slot declare the same
    let mut w = Writer::default();
    for ty in [SqlType::INT, SqlType::LONG] {
        let bind = w.bind(0, ty);
        w.root(bind);
    }
    assert_eq!(parse_error(&w, &tas), "slot 0 holds both a INT and a LONG");
    let mut w = Writer::default();
    let bind = w.bind(u32::MAX, SqlType::INT);
    w.root(bind);
    assert!(parse_error(&w, &tas).contains("exceeds the 65535 slots"));
}

#[test]
fn malformed_text_constants_are_errors() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let odd = w.constant(SqlType::STRING, b"abc");
    w.root(odd);
    assert_eq!(
        parse_error(&w, &tas),
        "a STRING of 3 bytes, half a character over"
    );
    let mut w = Writer::default();
    let outside = w.instr("CONSTANT", 0, SqlType::VARCHAR, &[], &[0, 1]);
    w.root(outside);
    assert!(parse_error(&w, &tas).contains("constant out of the pool"));
    // -1 is the NULL of a type whose values vary in size alone
    let mut w = Writer::default();
    let null = w.instr("CONSTANT", 0, SqlType::INT, &[], &[0, -1]);
    w.root(null);
    assert!(parse_error(&w, &tas).contains("invalid constant length"));
}

#[test]
fn case_and_coalesce_merge_views() {
    let tas = TestAllocatorState::new();
    let values = samples();
    let n = values.len();
    let first = Column::varchar(&values);
    let others: Vec<Bytes> = (0..n)
        .map(|row| (row % 3 != 0).then(|| format!("other {row}").into_bytes()))
        .collect();
    let second = Column::slices(&others);
    let flags: Vec<u8> = (0..n).map(|row| (row % 2) as u8).collect();

    let mut w = Writer::default();
    let condition = w.column(2, SqlType::BOOLEAN);
    let a = w.column(0, SqlType::VARCHAR);
    let b = w.column(1, SqlType::VARCHAR);
    let case = w.call("CASE", SqlType::VARCHAR, &[condition, a, b]);
    w.root(case);
    let condition = w.column(2, SqlType::BOOLEAN);
    let a = w.column(0, SqlType::VARCHAR);
    let without_else = w.call("CASE", SqlType::VARCHAR, &[condition, a]);
    w.root(without_else);
    let a = w.column(0, SqlType::VARCHAR);
    let b = w.column(1, SqlType::VARCHAR);
    let last = w.constant(SqlType::VARCHAR, b"the last resort");
    let coalesce = w.call("COALESCE", SqlType::VARCHAR, &[a, b, last]);
    w.root(coalesce);
    let mut state = state(&w, &tas);
    let columns = [first.desc(), second.desc(), fixed(SqlType::BOOLEAN, &flags)];
    let out = run(&mut state, &columns, n);
    for row in 0..n {
        let (a, b) = (&values[row], &others[row]);
        assert_eq!(&out[0][row], if row % 2 == 1 { a } else { b });
        assert_eq!(&out[1][row], if row % 2 == 1 { a } else { &None });
        let last = Some(b"the last resort".to_vec());
        assert_eq!(out[2][row], a.clone().or(b.clone()).or(last));
    }
}

#[test]
fn a_wide_coalesce_reads_the_first_value_that_is_not_null() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let a = w.column(0, SqlType::of(tag::UUID as i32));
    let b = w.column(1, SqlType::of(tag::UUID as i32));
    let coalesce = w.call("COALESCE", SqlType::of(tag::UUID as i32), &[a, b]);
    w.root(coalesce);
    let mut s = state(&w, &tas);
    let left = [
        [1i64, 2],
        [LONG_NULL, LONG_NULL],
        [LONG_NULL, 3],
        [LONG_NULL; 2],
    ];
    let right = [[5i64, 6], [7, 8], [9, 10], [LONG_NULL; 2]];
    let ty = SqlType::of(tag::UUID as i32);
    let out = evaluate::<[i64; 2]>(&mut s, &[fixed(ty, &left), fixed(ty, &right)], 4);
    assert_eq!(out, [[[1, 2], [7, 8], [LONG_NULL, 3], [LONG_NULL; 2]]]);
}

#[test]
fn computed_texts_of_every_root_live_until_the_next_evaluation() {
    let tas = TestAllocatorState::new();
    let values: Vec<Bytes> = (0..1_000)
        .map(|row| Some("\u{e9}x".repeat(row % 40).into_bytes()))
        .collect();
    let column = Column::varchar(&values);
    let mut w = Writer::default();
    for _ in 0..3 {
        // there and back: two instructions with arenas of their own
        let a = w.column(0, SqlType::VARCHAR);
        let string = w.call("CAST", SqlType::STRING, &[a]);
        let varchar = w.call("CAST", SqlType::VARCHAR, &[string]);
        w.root(varchar);
    }
    let mut state = state(&w, &tas);
    for _ in 0..3 {
        let out = run(&mut state, &[column.desc()], values.len());
        assert_eq!(out, [values.clone(), values.clone(), values.clone()]);
    }
    // batches of the same size allocate nothing
    let allocated = (tas.malloc_count(), tas.realloc_count());
    for _ in 0..3 {
        // SAFETY: the column outlives the evaluation.
        unsafe { state.evaluate(&[column.desc()], values.len()) }.unwrap();
    }
    assert_eq!(allocated, (tas.malloc_count(), tas.realloc_count()));
}

#[test]
fn a_refused_arena_fails_the_evaluation_and_leaves_the_state_usable() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    let values = vec![Some(b"0123456789".repeat(100)); 1_000];
    let column = Column::varchar(&values);
    let mut w = Writer::default();
    let a = w.column(0, SqlType::VARCHAR);
    let cast = w.call("CAST", SqlType::STRING, &[a]);
    let length = w.call("LENGTH_STR", SqlType::INT, &[cast]);
    w.root(length);
    let mut state = state(&w, &tas);
    tas.set_tracker_limit(tas.tracker_used() + 100_000);
    // SAFETY: the column outlives the evaluation.
    let error = unsafe { state.evaluate(&[column.desc()], 1_000) }.unwrap_err();
    assert!(error.is_out_of_memory());
    tas.set_tracker_limit(usize::MAX);
    let out = evaluate::<i32>(&mut state, &[column.desc()], 1_000);
    assert_eq!(out, [vec![1_000; 1_000]]);
}
