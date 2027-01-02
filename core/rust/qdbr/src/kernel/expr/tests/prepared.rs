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

//! Prepared kernels: what builds them when, who shares them, and the sets of
//! IN, their first client.

use super::layouts::{utf16, Bytes, Column};
use super::*;

/// `PROBE(column, divisor)`, see `ops/probe.rs`.
fn probe(divisor: impl FnOnce(&mut Writer) -> u16) -> Writer {
    let mut w = Writer::default();
    let value = w.column(0, SqlType::INT);
    let divisor = divisor(&mut w);
    let probe = w.call("PROBE", SqlType::INT, &[value, divisor]);
    w.root(probe);
    w
}

fn is_prepared(program: &Program) -> Vec<bool> {
    program
        .preparations()
        .iter()
        .map(|preparation| preparation.kernel.is_some())
        .collect()
}

#[test]
fn a_constant_setup_prepares_with_the_program() {
    let tas = TestAllocatorState::new();
    // the setup is an expression, which only the preparation evaluates
    let w = probe(|w| {
        let (a, b) = (w.int(2), w.int(3));
        w.call("ADD_INT", SqlType::INT, &[a, b])
    });
    let program = shared(parse(&w, &tas).unwrap(), &tas);
    assert_eq!(is_prepared(&program), [true]);
    let ints = [10, 20, 35];
    // drivers share the kernel, and each counts its own runs
    std::thread::scope(|scope| {
        for runs in 1..5 {
            let (program, tas) = (Arc::clone(&program), &tas);
            scope.spawn(move || {
                let mut s = State::new(program, Tier::detect(), tas.allocator()).unwrap();
                for run in 1..=runs {
                    let out = evaluate::<i32>(&mut s, &[fixed(SqlType::INT, &ints)], 3);
                    assert_eq!(out, [[2_000 + run, 4_000 + run, 7_000 + run]]);
                }
            });
        }
    });
}

#[test]
fn a_bind_variable_prepares_when_the_state_opens() {
    let tas = TestAllocatorState::new();
    let w = probe(|w| {
        let (a, b) = (w.bind(0, SqlType::INT), w.int(1));
        w.call("ADD_INT", SqlType::INT, &[a, b])
    });
    let mut s = slotted(&w, &tas);
    assert_eq!(is_prepared(s.program()), [false]);
    let ints = [12];
    let columns = [fixed(SqlType::INT, &ints)];
    let not_open = |s: &mut State| {
        // SAFETY: the column outlives the evaluation.
        let error = unsafe { s.evaluate(&columns, 1) }.unwrap_err();
        assert!(error.message().contains("the state is not open"));
    };
    not_open(&mut s);
    // opening needs the value
    assert_eq!(
        s.open().unwrap_err().message(),
        "slot 0 has received no value"
    );
    s.bind_value(0, Some(&2i32.to_le_bytes()));
    s.open().unwrap();
    assert_eq!(evaluate::<i32>(&mut s, &columns, 1), [[4_001]]);
    // opening again without a new value keeps the kernel and its scratch
    s.open().unwrap();
    assert_eq!(evaluate::<i32>(&mut s, &columns, 1), [[4_002]]);
    // a new value needs a new kernel, whose scratch starts over
    s.bind_value(0, Some(&5i32.to_le_bytes()));
    not_open(&mut s);
    s.open().unwrap();
    assert_eq!(evaluate::<i32>(&mut s, &columns, 1), [[2_001]]);
}

#[test]
fn an_invalid_setup_is_an_error_of_the_open_state() {
    let tas = TestAllocatorState::new();
    let failure = CellError {
        row: 0,
        root: 0,
        kind: ErrorKind::InconvertibleLong as u16,
        b: 1,
        c: 2,
        ..CellError::default()
    };
    // of a constant too: parsing the program raises no error of the query
    let mut s = slotted(&probe(|w| w.int(0)), &tas);
    for _ in 0..2 {
        s.open().unwrap();
        assert_eq!(s.errors(), [failure]);
    }
    let mut s = slotted(&probe(|w| w.bind(0, SqlType::INT)), &tas);
    s.bind_value(0, Some(&0i32.to_le_bytes()));
    s.open().unwrap();
    assert_eq!(s.errors(), [failure]);
    // another value of the slot opens the state
    s.bind_value(0, Some(&1i32.to_le_bytes()));
    s.open().unwrap();
    assert!(s.errors().is_empty());
    let ints = [3];
    let out = evaluate::<i32>(&mut s, &[fixed(SqlType::INT, &ints)], 1);
    assert_eq!(out, [[3_001]]);

    // an error of an instruction the setup evaluates
    let w = probe(|w| {
        let c = w.constant(SqlType::CHAR, &[b'x', 0]);
        w.call("CAST", SqlType::INT, &[c])
    });
    let mut s = slotted(&w, &tas);
    s.open().unwrap();
    assert_eq!(s.errors().len(), 1);
    assert_eq!(s.errors()[0].kind, ErrorKind::InconvertibleChar as u16);
    assert_eq!(s.errors()[0].a, b'x' as i64);
}

#[test]
fn a_setup_does_not_change_from_row_to_row() {
    let tas = TestAllocatorState::new();
    let message = "PROBE prepares from a value that changes from row to row";
    assert_eq!(
        parse_error(&probe(|w| w.column(1, SqlType::INT)), &tas),
        message
    );
    // a volatile call without arguments that do
    for flags in [flags::RANDOM, flags::NON_DETERMINISTIC] {
        let w = probe(|w| {
            let (a, b) = (w.int(1), w.int(2));
            w.call_flags("ADD_INT", flags, SqlType::INT, &[a, b])
        });
        assert_eq!(parse_error(&w, &tas), message);
    }
    // one that holds for the execution prepares when the state opens
    let w = probe(|w| {
        let (a, b) = (w.int(1), w.int(2));
        let flags = flags::NON_DETERMINISTIC | flags::STABLE_WITHIN_EXECUTION;
        w.call_flags("ADD_INT", flags, SqlType::INT, &[a, b])
    });
    let mut s = state(&w, &tas);
    assert_eq!(is_prepared(s.program()), [false]);
    s.open().unwrap();
    let ints = [6];
    let out = evaluate::<i32>(&mut s, &[fixed(SqlType::INT, &ints)], 1);
    assert_eq!(out, [[2_001]]);
}

#[test]
fn a_list_is_read_by_a_setup_alone() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let list = w.bind_list(0, SqlType::INT);
    let one = w.int(1);
    let sum = w.call("ADD_INT", SqlType::INT, &[list, one]);
    w.root(sum);
    assert_eq!(
        parse_error(&w, &tas),
        "ADD_INT reads a list of values as its argument 0"
    );
    // nor does a list convert
    let mut w = Writer::default();
    let key = w.column(0, SqlType::LONG);
    let list = w.bind_list(0, SqlType::INT);
    let is_in = w.call("IN_LONG", SqlType::BOOLEAN, &[key, list]);
    w.root(is_in);
    assert_eq!(parse_error(&w, &tas), "a list of INT converts to no LONG");
}

#[test]
fn in_finds_the_constants_and_the_values_of_the_execution() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    // constants of the types the operation reads as LONG
    let key = w.column(0, SqlType::LONG);
    let elements = [
        w.int(-7),
        w.constant(SqlType::SHORT, &300i16.to_le_bytes()),
        w.constant(SqlType::BYTE, &[5]),
        w.long(1 << 40),
        w.constant(SqlType::NULL, &[0]),
    ];
    let mut args = vec![key];
    args.extend(elements);
    let constants = w.call("IN_LONG", SqlType::BOOLEAN, &args);
    w.root(constants);
    // a value and a list of the execution
    let key = w.column(0, SqlType::LONG);
    let args = [key, w.bind(0, SqlType::INT), w.bind_list(1, SqlType::LONG)];
    let binds = w.call("IN_LONG", SqlType::BOOLEAN, &args);
    w.root(binds);
    // an empty list holds nothing, and nothing evaluates its key
    let key = w.column(0, SqlType::LONG);
    let nothing = w.call("IN_LONG", SqlType::BOOLEAN, &[key]);
    w.root(nothing);
    let mut s = slotted(&w, &tas);
    assert_eq!(is_prepared(s.program()), [true, false]);

    let keys = [-7i64, 300, 5, 1 << 40, LONG_NULL, 0, 42, 43, 44];
    let columns = [fixed(SqlType::LONG, &keys)];
    let mut check = |bind: Option<i32>, list: &[i64], expected: [u8; 9]| {
        let bind = bind.map(i32::to_le_bytes);
        s.bind_value(0, bind.as_ref().map(|bytes| &bytes[..]));
        s.bind_list(1, fixed(SqlType::LONG, list), list.len());
        s.open().unwrap();
        assert_eq!(
            evaluate::<u8>(&mut s, &columns, 9),
            [[1, 1, 1, 1, 1, 0, 0, 0, 0], expected, [0; 9]]
        );
    };
    check(Some(42), &[43, 5], [0, 0, 1, 0, 0, 0, 1, 1, 0]);
    check(None, &[], [0, 0, 0, 0, 1, 0, 0, 0, 0]);
    let long: Vec<i64> = (43..10_000).collect();
    check(Some(0), &long, [0, 1, 0, 0, 0, 1, 0, 1, 1]);
    // the keys of rows no reader needs stay out: a list of another column
    // that varies is no list
    let mut w = Writer::default();
    let args = [w.column(0, SqlType::LONG), w.column(1, SqlType::LONG)];
    let varying = w.call("IN_LONG", SqlType::BOOLEAN, &args);
    w.root(varying);
    assert!(parse_error(&w, &tas).contains("unsupported operation [name=IN_LONG"));
}

/// Lists of every loop, over keys of every integer type. A LONG that is no INT
/// equals no key of a narrower type, and the NULL of both types is one value.
#[test]
fn integers_find_their_place_in_lists_of_every_length() {
    fn check<T: Copy + Into<i64>>(ty: SqlType, keys: &[T], null: i64) {
        let tas = TestAllocatorState::new();
        let widened = |key: T| match key.into() {
            key if key == null => LONG_NULL,
            key => key,
        };
        // a list repeats values, and holds others that no key has
        let others = [null, i64::MAX, 1 << 32, -(1 << 40), i64::from(i32::MIN) + 1];
        for len in [1, 3, 4, 5, 8, 9, 16, 17, 40] {
            let list: Vec<i64> = (0..len)
                .map(|at| match at % 3 {
                    0 => widened(keys[at * 5 % keys.len()]),
                    1 => others[at % others.len()],
                    _ => at as i64 / 4,
                })
                .collect();
            let mut w = Writer::default();
            let mut args = vec![w.column(0, ty)];
            args.extend(list.iter().map(|&element| w.long(element)));
            let is_in = w.call("IN_LONG", SqlType::BOOLEAN, &args);
            w.root(is_in);
            // the values of a SWITCH have the type of its key
            let size = std::mem::size_of::<T>();
            let whens: Vec<i64> = (0..len)
                .map(|at| keys[at * 7 % keys.len()].into())
                .collect();
            let mut args = vec![w.column(0, ty)];
            args.extend(
                whens
                    .iter()
                    .map(|when| w.constant(ty, &when.to_le_bytes()[..size])),
            );
            let index = w.call("SWITCH_KEY", SqlType::INT, &args);
            w.root(index);
            let mut s = state(&w, &tas);
            s.open().unwrap();
            // SAFETY: the keys outlive the evaluation.
            unsafe { s.evaluate(&[fixed(ty, keys)], keys.len()) }.unwrap();
            let is_in: Vec<u8> = values(&s.outputs()[0], keys.len());
            let index: Vec<i32> = values(&s.outputs()[1], keys.len());
            for (row, &key) in keys.iter().enumerate() {
                let expected = list.contains(&widened(key));
                assert_eq!(is_in[row] == 1, expected, "{} in {list:?}", key.into());
                let expected = whens.iter().position(|&when| when == key.into());
                let expected = expected.map_or(-1, |at| at as i32);
                assert_eq!(index[row], expected, "{} of {whens:?}", key.into());
            }
        }
    }
    let no_null = i64::from(i32::MIN) - 1;
    check(
        SqlType::BYTE,
        &[0i8, 1, -1, 3, i8::MIN, i8::MAX, 9, 2, 7, 5, 11],
        no_null,
    );
    check(
        SqlType::SHORT,
        &[0i16, 1, -1, 3, i16::MIN, i16::MAX, 9, 2, 7, 5, 11],
        no_null,
    );
    let ints = [0, 1, i32::MIN, i32::MIN + 1, i32::MAX, 2, -1, 9, 4, 6, 12];
    check(SqlType::INT, &ints, i64::from(i32::MIN));
    let longs = [
        0,
        1,
        LONG_NULL,
        LONG_NULL + 1,
        i64::MAX,
        1 << 32,
        -1,
        9,
        2,
        4,
        8,
    ];
    check(SqlType::LONG, &longs, LONG_NULL);
}

#[test]
fn in_finds_texts_of_every_length() {
    let tas = TestAllocatorState::new();
    // lengths around the prefix, pairs that differ in the last byte alone, a
    // text with a zero byte, and enough of them for a table
    let mut texts: Vec<Bytes> = vec![None, Some(vec![]), Some(b"a\0".to_vec())];
    for i in 0..60 {
        for len in [1, 2, 3, 4, 5, 8, 9, 17, 40] {
            let mut text = vec![b'a'; len];
            text[len - 1] = b' ' + i;
            texts.push(Some(text));
        }
    }
    let as_utf16 = |text: &Bytes| {
        text.as_ref()
            .map(|text| utf16(std::str::from_utf8(text).unwrap()))
    };
    for (name, ty) in [
        ("IN_VARCHAR", SqlType::VARCHAR),
        ("IN_STR", SqlType::STRING),
    ] {
        let encoded: Vec<Bytes> = if ty == SqlType::VARCHAR {
            texts.clone()
        } else {
            texts.iter().map(as_utf16).collect()
        };
        let column = |values: &[Bytes]| match ty {
            SqlType::VARCHAR => Column::varchar(values),
            _ => Column::strings(values),
        };
        for step in [1, 2, 3, 50] {
            let elements: Vec<Bytes> = encoded.iter().step_by(step).cloned().collect();
            // half the elements are constants, the others a list
            let (constants, list) = elements.split_at(elements.len() / 2);
            let mut w = Writer::default();
            let mut args = vec![w.column(0, ty)];
            for constant in constants {
                args.push(match constant {
                    Some(text) => w.constant(ty, text),
                    None => w.null(ty),
                });
            }
            args.push(w.bind_list(0, ty));
            let is_in = w.call(name, SqlType::BOOLEAN, &args);
            w.root(is_in);
            let mut s = slotted(&w, &tas);
            let list_column = column(list);
            s.bind_list(0, list_column.desc(), list.len());
            s.open().unwrap();
            let keys = column(&encoded);
            let expected: Vec<u8> = encoded
                .iter()
                .map(|key| elements.contains(key) as u8)
                .collect();
            let out = evaluate::<u8>(&mut s, &[keys.desc()], encoded.len());
            assert_eq!(out, [expected], "{name}, every {step}th");
        }
    }
}

/// Many constants in one instruction, which prepare with the program.
#[test]
fn a_list_of_constants_prepares_with_the_program() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let key = w.column(0, SqlType::LONG);
    let many: Vec<i64> = (0..100_000).map(|n| n * 3).collect();
    let bytes: Vec<u8> = many.iter().flat_map(|n| n.to_le_bytes()).collect();
    let list = w.constant_list(SqlType::LONG, &bytes, many.len());
    let root = w.call("IN_LONG", SqlType::BOOLEAN, &[key, list]);
    w.root(root);
    let key = w.column(1, SqlType::STRING);
    let mut bytes = Vec::new();
    for text in [Some("ab"), None, Some(""), Some("a longer text")] {
        let units: Vec<u16> = text.unwrap_or("").encode_utf16().collect();
        let length = text.map_or(-1, |_| units.len() as i32);
        bytes.extend_from_slice(&length.to_le_bytes());
        bytes.extend(units.iter().flat_map(|unit| unit.to_le_bytes()));
    }
    let list = w.constant_list(SqlType::STRING, &bytes, 4);
    let root = w.call("IN_STR", SqlType::BOOLEAN, &[key, list]);
    w.root(root);
    let mut s = state(&w, &tas);
    assert_eq!(is_prepared(s.program()), [true, true]);
    let texts = [
        Some("ab"),
        Some("b"),
        None,
        Some(""),
        Some("a longer text"),
        Some("a longer texts"),
    ];
    let texts = Column::strings(&texts.map(|text| text.map(utf16)));
    let columns = [
        fixed(SqlType::LONG, &[0i64, 1, 299_997, 300_000, LONG_NULL, 3]),
        texts.desc(),
    ];
    assert_eq!(
        evaluate::<u8>(&mut s, &columns, 6),
        [[1, 0, 1, 0, 0, 1], [1, 0, 1, 1, 1, 0]]
    );
}

/// A list that says it holds more than it does is an error, not a read past
/// its end.
#[test]
fn a_list_of_constants_checks_its_size() {
    let tas = TestAllocatorState::new();
    for (ty, name, bytes, count) in [
        (SqlType::LONG, "IN_LONG", vec![0u8; 15], 2),
        (SqlType::STRING, "IN_STR", vec![2, 0, 0, 0, b'a', 0], 1),
        (SqlType::STRING, "IN_STR", vec![0, 0, 0, 0], 2),
    ] {
        let mut w = Writer::default();
        let key = w.column(0, ty);
        let list = w.constant_list(ty, &bytes, count);
        let root = w.call(name, SqlType::BOOLEAN, &[key, list]);
        w.root(root);
        let error = parse(&w, &tas).err().unwrap().to_string();
        assert!(error.contains("constants of"), "{error}");
    }
}

/// When `prepared::prepare` returns early (either on a cell error in a later setup argument or
/// on OOM), every earlier list vector aliased to a temporary `OwnedVector` must be cleared
/// before `lists` is dropped so no dangling pointer survives in `Registers::vectors`.
#[test]
fn prepare_clears_aliased_list_vectors_on_early_exit() {
    use crate::kernel::error::KernelErrorKind;

    // 1. Setup arg 2 fails with a cell error (`InconvertibleChar`) after setup arg 1 (`BIND_LIST`).
    {
        let tas = TestAllocatorState::new();
        let mut w = Writer::default();
        let key = w.column(0, SqlType::LONG);
        let list = w.bind_list(0, SqlType::LONG);
        let bad_char = w.constant(SqlType::CHAR, &[b'x', 0]);
        let bad_long = w.call("CAST", SqlType::LONG, &[bad_char]);
        let root = w.call("IN_LONG", SqlType::BOOLEAN, &[key, list, bad_long]);
        w.root(root);

        let mut s = slotted(&w, &tas);
        let items = [10i64, 20, 30];
        s.bind_list(0, fixed(SqlType::LONG, &items), items.len());
        s.open().unwrap();
        assert_eq!(s.errors().len(), 1);
        assert_eq!(s.errors()[0].kind, ErrorKind::InconvertibleChar as u16);
        // The list vector must have been cleared before the temporary `OwnedVector` dropped.
        assert_eq!(s.vector(list).rows(), 0);
        assert!(s.vector(list).bytes().is_empty());
    }

    // 2. Setup arg 2 (`BIND_LIST`) hits OOM after setup arg 1 (`BIND_LIST`) succeeded.
    {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let mut w = Writer::default();
        let key = w.column(0, SqlType::LONG);
        let list0 = w.bind_list(0, SqlType::LONG);
        let list1 = w.bind_list(1, SqlType::LONG);
        let root = w.call("IN_LONG", SqlType::BOOLEAN, &[key, list0, list1]);
        w.root(root);

        let mut s = slotted(&w, &tas);
        let small = [1i64, 2, 3];
        let huge = vec![42i64; 10_000];
        s.bind_list(0, fixed(SqlType::LONG, &small), small.len());
        s.bind_list(1, fixed(SqlType::LONG, &huge), huge.len());

        // Allow list0 (24 bytes + AcVec metadata) to succeed while forcing list1 (80_000 bytes) to OOM.
        tas.set_tracker_limit(tas.tracker_used() + 4_096);
        let err = s.open().unwrap_err();
        assert!(
            matches!(err.kind(), KernelErrorKind::OutOfMemory(_)),
            "{err:?}"
        );
        assert_eq!(s.vector(list0).rows(), 0);
        assert!(s.vector(list0).bytes().is_empty());

        // Lift limit and confirm clean recovery on the same state.
        tas.set_tracker_limit(usize::MAX);
        s.open().unwrap();
        let keys = [1i64, 42, 99];
        assert_eq!(
            evaluate::<u8>(&mut s, &[fixed(SqlType::LONG, &keys)], 3),
            [[1, 1, 0]]
        );
        drop(s);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
