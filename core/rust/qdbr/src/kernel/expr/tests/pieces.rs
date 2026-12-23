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

//! What evaluations keep in memory: the pieces of a batch, and the outputs, which
//! outlive the state.

use super::layouts::{read, read_arrays, utf16, Bytes, Column};
use super::symbols::{read_symbols, Dictionary};
use super::*;
use crate::kernel::expr::output::{Lifetime, Values};
use crate::kernel::expr::random::Rnd;
use crate::kernel::expr::state::Options;
use crate::kernel::expr::view::View;

const ROWS: usize = 300;

/// The columns of a batch of [`ROWS`] rows, some of whose texts are `size` bytes
/// long.
struct Input {
    longs: Vec<i64>,
    flags: Vec<u8>,
    chars: Vec<u16>,
    varchars: Column,
    strings: Column,
    binaries: Column,
    arrays: Column,
    dictionary: Dictionary,
    keys: Vec<i32>,
    /// The rows of the columns that map theirs, in the reverse order.
    reversed: Vec<i32>,
}

impl Input {
    fn new(size: usize) -> Self {
        let texts: Vec<Option<String>> = (0..ROWS)
            .map(|row| match row % 7 {
                0 => None,
                1 => Some(String::new()),
                2 => Some(format!("{row}\u{e9}")),
                3 => Some("x".repeat(size)),
                _ => Some(format!("a text of row {row}")),
            })
            .collect();
        let bytes = |encode: fn(&str) -> Vec<u8>| -> Vec<Bytes> {
            texts.iter().map(|t| t.as_deref().map(encode)).collect()
        };
        let utf8 = bytes(|text| text.as_bytes().to_vec());
        let arrays: Vec<Option<Vec<f64>>> = (0..ROWS)
            .map(|row| (row % 5 > 0).then(|| vec![row as f64; row % 4]))
            .collect();
        let symbols: Vec<String> = (0..40).map(|key| format!("symbol {key}")).collect();
        Self {
            longs: (0..ROWS as i64)
                .map(|row| if row % 11 == 0 { LONG_NULL } else { row })
                .collect(),
            flags: (0..ROWS).map(|row| (row % 3 == 0) as u8).collect(),
            chars: (0..ROWS)
                .map(|row| if row % 50 == 49 { b'x' } else { b'1' } as u16)
                .collect(),
            varchars: Column::varchar(&utf8),
            strings: Column::strings(&bytes(utf16)),
            binaries: Column::binary(&utf8),
            arrays: Column::arrays(&arrays, DOUBLE_ARRAY),
            dictionary: Dictionary::new(&symbols, 1),
            keys: (0..ROWS as i32)
                .map(|row| if row % 13 == 0 { INT_NULL } else { row % 40 })
                .collect(),
            reversed: (0..ROWS as i32).rev().collect(),
        }
    }

    fn columns(&self) -> Vec<ColumnDesc> {
        vec![
            fixed(SqlType::LONG, &self.longs),
            fixed(SqlType::BOOLEAN, &self.flags),
            fixed(SqlType::CHAR, &self.chars),
            self.varchars.desc(),
            self.strings.desc(),
            self.binaries.desc(),
            self.arrays.desc(),
            self.dictionary.column(&self.keys),
            ColumnDesc {
                index: self.reversed.as_ptr() as u64,
                ..self.varchars.desc()
            },
            ColumnDesc {
                identity_start: ROWS as i32 - 1,
                identity_step: -1,
                ..fixed(SqlType::LONG, &self.longs)
            },
            ColumnDesc {
                identity_start: 5,
                identity_step: 0,
                ..self.strings.desc()
            },
        ]
    }
}

const DOUBLE_ARRAY: SqlType = SqlType::double_array(1);

/// Appends a root for every way an output takes its values.
fn write_roots(w: &mut Writer) {
    use SqlType as T;
    let one = w.long(1);
    let long = w.column(0, T::LONG);
    let sum = w.call("ADD_LONG", T::LONG, &[long, one]);
    w.root(sum);
    for (column, ty) in [
        (0, T::LONG),
        (3, T::VARCHAR),
        (4, T::STRING),
        (5, T::BINARY),
        (6, DOUBLE_ARRAY),
        (7, T::SYMBOL),
        (8, T::VARCHAR),
        (9, T::LONG),
        (10, T::STRING),
    ] {
        let root = w.column(column, ty);
        w.root(root);
    }
    // the same for every row
    let root = w.constant(T::VARCHAR, b"a constant");
    w.root(root);
    let (a, b) = (w.long(3), w.long(4));
    let root = w.call("ADD_LONG", T::LONG, &[a, b]);
    w.root(root);
    let root = w.bind(0, T::VARCHAR);
    w.root(root);
    // texts of the output, of an operand, of a column and of a constant
    for ty in [T::VARCHAR, T::STRING] {
        let column = if ty == T::VARCHAR { 3 } else { 4 };
        let text = w.column(column, ty);
        let root = w.call("QUOTE_IDENT", ty, &[text]);
        w.root(root);
        let when = w.column(1, T::BOOLEAN);
        let text = w.column(column, ty);
        let then = w.call("QUOTE_IDENT", ty, &[text]);
        let other = w.column(column, ty);
        let root = w.call("CASE", ty, &[when, then, other]);
        w.root(root);
        let (when, then) = (w.column(1, T::BOOLEAN), w.column(column, ty));
        let text = if ty == T::VARCHAR {
            b"another".to_vec()
        } else {
            utf16("another")
        };
        let other = w.constant(ty, &text);
        let root = w.call("CASE", ty, &[when, then, other]);
        w.root(root);
        let text = w.column(column, ty);
        let text = w.call("QUOTE_IDENT", ty, &[text]);
        let root = w.call("TRIM", ty, &[text]);
        w.root(root);
        // of the dictionary
        let symbol = w.column(7, T::SYMBOL);
        let root = w.call("CAST", ty, &[symbol]);
        w.root(root);
        let when = w.column(1, T::BOOLEAN);
        let symbol = w.column(7, T::SYMBOL);
        let then = w.call("CAST", ty, &[symbol]);
        let other = w.column(column, ty);
        let root = w.call("CASE", ty, &[when, then, other]);
        w.root(root);
    }
    let text = w.column(4, T::STRING);
    let root = w.call("CAST", T::SYMBOL, &[text]);
    w.root(root);
    // a row in fifty fails
    let text = w.column(2, T::CHAR);
    let root = w.call("CAST", T::INT, &[text]);
    w.root(root);
    // both draw for one row after another
    for _ in 0..2 {
        let root = w.call("RND_NUMBER", T::INT, &[]);
        w.root(root);
    }
}

type Cells = Vec<Vec<Bytes>>;

/// The values of every root of `w` in `values`.
fn cells(w: &Writer, outputs: &[OutputDesc]) -> Cells {
    outputs
        .iter()
        .zip(&w.roots)
        .map(|(output, &root)| {
            let ty = w.types[root as usize];
            if ty == DOUBLE_ARRAY {
                return read_arrays(output, ROWS, 1)
                    .into_iter()
                    .map(|array| Some(format!("{array:?}").into_bytes()))
                    .collect();
            }
            if ty.is_variable() {
                return read(output, ROWS);
            }
            let bytes = |value: &[u8]| Some(value.to_vec());
            match ty.fixed_width() {
                Some(8) => values::<i64>(output, ROWS)
                    .iter()
                    .map(|value| bytes(&value.to_le_bytes()))
                    .collect(),
                _ => values::<i32>(output, ROWS)
                    .iter()
                    .map(|value| bytes(&value.to_le_bytes()))
                    .collect(),
            }
        })
        .collect()
}

fn failed(values: &Values) -> Vec<(u16, u32, i64)> {
    let errors = values.errors().iter();
    errors.map(|e| (e.root, e.row, e.a)).collect()
}

/// Whatever the size of its pieces, a batch has the same outputs, errors and
/// random numbers, and its outputs do not depend on the state.
#[test]
fn the_pieces_of_a_batch_make_the_same_outputs() {
    let tas = TestAllocatorState::new();
    let input = Input::new(500);
    let mut w = Writer::default();
    write_roots(&mut w);
    let run = |share: usize, lifetime: Lifetime| {
        let mut input = Input::new(500);
        let columns = input.columns();
        let mut s = state(&w, &tas);
        s.set_bind(0, Some(b"a value of the execution")).unwrap();
        s.open().unwrap();
        let mut all = Vec::new();
        for _ in 0..2 {
            s.set_random(Rnd::new(42, -7));
            let mut values = Values::new(&tas.allocator());
            let options = Options { share, lifetime };
            // SAFETY: the columns outlive the evaluation and its outputs.
            unsafe { s.evaluate_into(&mut values, &columns, ROWS, options) }.unwrap();
            // the dictionary of a computed SYMBOL is that of the state
            let symbols: Vec<_> = values
                .outputs()
                .iter()
                .filter(|output| output.symbols != 0)
                .map(|output| read_symbols(output, ROWS))
                .collect();
            all.push((values, symbols));
        }
        // SAFETY: the state lives.
        let random = unsafe { *s.random_ptr() };
        drop(s);
        if lifetime == Lifetime::Values {
            // the next batch takes the memory of this one
            input.longs.fill(-7);
            input.varchars.data.fill(b'#');
            input.varchars.aux.fill(0);
        }
        let all: Vec<_> = all
            .iter()
            .map(|(values, symbols)| {
                let cells = cells(&w, values.outputs());
                (cells, failed(values), symbols.clone())
            })
            .collect();
        (all, random)
    };
    let (expected, random) = run(usize::MAX, Lifetime::Batch);
    assert_eq!(expected[0].1.len(), ROWS / 50);
    assert_eq!(expected[0].1[0].1, 49);
    // the texts of the columns as they are
    assert_eq!(expected[0].0[2], read_column(&input.varchars));
    assert_eq!(expected[0].0[3], read_column(&input.strings));
    assert_eq!(expected[0].0[2], {
        let mut reversed = expected[0].0[7].clone();
        reversed.reverse();
        reversed
    });
    assert_eq!(expected[0].0[9], vec![expected[0].0[3][5].clone(); ROWS]);
    let shares = [0, 1, 700, 5_000, 40_000, 1_000_000];
    let lifetimes = [Lifetime::Batch, Lifetime::Values];
    for (share, lifetime) in shares
        .into_iter()
        .flat_map(|share| lifetimes.map(|l| (share, l)))
    {
        let (actual, actual_random) = run(share, lifetime);
        for (batch, (actual, failed, symbols)) in actual.iter().enumerate() {
            for (root, (actual, expected)) in actual.iter().zip(&expected[batch].0).enumerate() {
                let row = (0..ROWS).find(|&row| actual[row] != expected[row]);
                assert_eq!(row, None, "share {share}, batch {batch}, root {root}");
            }
            assert_eq!(failed, &expected[batch].1);
            assert_eq!(symbols, &expected[batch].2);
        }
        assert_eq!(actual_random, random);
    }
}

/// The texts of `column`, through a root that is the column.
fn read_column(column: &Column) -> Vec<Bytes> {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let root = w.column(0, column.ty);
    w.root(root);
    let mut s = state(&w, &tas);
    // SAFETY: the column outlives the evaluation.
    unsafe { s.evaluate(&[column.desc()], ROWS) }.unwrap();
    read(&s.outputs()[0], ROWS)
}

/// `LENGTH(RPAD(text, size))`, and with `is_text` the padded text itself.
fn padded(size: i32, is_text: bool) -> Writer {
    let mut w = Writer::default();
    let text = w.column(3, SqlType::VARCHAR);
    let size = w.int(size);
    let declared = [SqlType::VARCHAR.code() as i64, SqlType::INT.code() as i64];
    let imms = [declared[0], declared[1], 1 << 30];
    let padded = w.instr("RPAD", 0, SqlType::VARCHAR, &[text, size], &imms);
    let root = if is_text {
        padded
    } else {
        w.call("LENGTH_VARCHAR", SqlType::INT, &[padded])
    };
    w.root(root);
    w
}

/// What a batch computes on the way to its outputs stays within a small multiple
/// of its share, which the arenas may pass by the size of a chunk.
#[test]
fn the_scratch_of_a_batch_stays_within_its_share() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    let input = Input::new(10);
    let columns = input.columns();
    let share = 1 << 20;
    // all at once would take 30 MB
    tas.set_tracker_limit(8 * share);
    let mut s = state(&padded(100_000, false), &tas);
    let options = Options { share, ..Options::default() };
    for _ in 0..3 {
        // SAFETY: the columns outlive the evaluation.
        unsafe { s.evaluate_own(&columns, ROWS, options) }.unwrap();
        let lengths = values::<i32>(&s.outputs()[0], ROWS);
        for (row, length) in lengths.into_iter().enumerate() {
            assert_eq!(length, if row % 7 == 0 { -1 } else { 100_000 });
        }
        // the caller sees what the lengths took on the way
        let scratch = s.variable_bytes();
        assert!((100_000..2 * share).contains(&scratch), "{scratch}");
    }
    // the output of all of them does not fit, whatever the pieces
    let mut s = state(&padded(100_000, true), &tas);
    // SAFETY: as above.
    unsafe { s.evaluate_own(&columns, ROWS, options) }.unwrap_err();
    // and the state goes on
    // SAFETY: as above.
    unsafe { s.evaluate_own(&columns, 20, options) }.unwrap();
    assert_eq!(
        read(&s.outputs()[0], 20)[1].as_ref().unwrap().len(),
        100_000
    );
}

/// The bytes of the values are those of the outputs, which the caller sizes the
/// next batch from.
#[test]
fn values_count_the_bytes_of_their_outputs() {
    let tas = TestAllocatorState::new();
    let input = Input::new(10);
    let columns = input.columns();
    for size in [100, 5_000] {
        let mut s = state(&padded(size, true), &tas);
        let mut values = Values::new(&tas.allocator());
        for _ in 0..3 {
            // SAFETY: the columns outlive the evaluation.
            unsafe { s.evaluate_into(&mut values, &columns, ROWS, Options::default()) }.unwrap();
            let texts = read(&values.outputs()[0], ROWS);
            let written = ROWS * size_of::<View>()
                + texts.iter().flatten().map(|text| text.len()).sum::<usize>();
            assert_eq!(values.desc().written, written as u64);
            assert!(values.desc().capacity >= written as u64);
        }
    }
    let count = |lifetime: Lifetime, write: &dyn Fn(&mut Writer) -> u16| {
        let mut w = Writer::default();
        let root = write(&mut w);
        w.root(root);
        let mut s = state(&w, &tas);
        let mut values = Values::new(&tas.allocator());
        let options = Options { lifetime, ..Options::default() };
        // SAFETY: the columns outlive the evaluation.
        unsafe { s.evaluate_into(&mut values, &columns, ROWS, options) }.unwrap();
        values.desc().written as usize
    };
    // a column of the batch takes no memory unless it outlives the batch, a
    // computed one a value per row, and one that every row shares one value
    let long = |w: &mut Writer| w.column(0, SqlType::LONG);
    assert_eq!(count(Lifetime::Batch, &long), 0);
    assert_eq!(count(Lifetime::Values, &long), ROWS * 8);
    let add = |w: &mut Writer, a: u16| {
        let one = w.long(1);
        w.call("ADD_LONG", SqlType::LONG, &[a, one])
    };
    let sum = |w: &mut Writer| {
        let long = w.column(0, SqlType::LONG);
        add(w, long)
    };
    assert_eq!(count(Lifetime::Batch, &sum), ROWS * 8);
    let constant = |w: &mut Writer| {
        let two = w.long(2);
        add(w, two)
    };
    assert_eq!(count(Lifetime::Batch, &constant), 8);
    // the entries, whose texts stay in the batch
    let texts = |w: &mut Writer| w.column(3, SqlType::VARCHAR);
    assert_eq!(count(Lifetime::Batch, &texts), ROWS * 16);
    let size: usize = read_column(&input.varchars)
        .iter()
        .flatten()
        .map(Vec::len)
        .sum();
    assert_eq!(count(Lifetime::Values, &texts), ROWS * 16 + size);
}

/// A value that every row of an execution shares evaluates once for the values
/// that take it, and again for another execution, of the same state or not.
#[test]
fn outputs_that_the_execution_shares_follow_their_execution() {
    use SqlType as T;
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let (bind, one) = (w.bind(0, T::LONG), w.long(1));
    let sum = w.call("ADD_LONG", T::LONG, &[bind, one]);
    w.root(sum);
    let bind = w.bind(0, T::LONG);
    let text = w.call("CAST", T::STRING, &[bind]);
    w.root(text);
    let mut other = Writer::default();
    let minus = other.long(-5);
    other.root(minus);
    let mut s = state(&w, &tas);
    let mut others = state(&other, &tas);
    others.open().unwrap();
    let mut values = Values::new(&tas.allocator());
    let set = |s: &mut State, bind: i64| {
        s.set_bind(0, Some(&bind.to_le_bytes())).unwrap();
        s.open().unwrap();
    };
    let check = |s: &mut State, values: &mut Values, bind: i64, rows: usize| {
        // SAFETY: the program reads no column.
        unsafe { s.evaluate_into(values, &[], rows, Options::default()) }.unwrap();
        assert!(s.errors().is_empty());
        let cells = cells(&w, values.outputs());
        let expected = [(bind + 1).to_le_bytes().to_vec(), utf16(&bind.to_string())];
        for (root, expected) in expected.into_iter().enumerate() {
            assert_eq!(values.outputs()[root].rows, 1, "root {root}");
            assert_eq!(cells[root], vec![Some(expected); ROWS], "root {root}");
        }
        *values.desc()
    };
    set(&mut s, 10);
    let first = check(&mut s, &mut values, 10, ROWS);
    assert!(first.written > 0 && first.capacity >= first.written);
    for rows in [ROWS, 1, 0, ROWS] {
        let desc = check(&mut s, &mut values, 10, rows);
        assert_eq!(desc.written, first.written);
        assert_eq!(desc.capacity, first.capacity);
    }
    // another program takes the values, and gives them back
    // SAFETY: the program reads no column.
    unsafe { others.evaluate_into(&mut values, &[], ROWS, Options::default()) }.unwrap();
    assert_eq!(
        cells(&other, values.outputs())[0][0],
        Some((-5i64).to_le_bytes().to_vec())
    );
    check(&mut s, &mut values, 10, ROWS);
    // a new execution has values of its own
    set(&mut s, -7);
    check(&mut s, &mut values, -7, ROWS);
    check(&mut s, &mut values, -7, ROWS);
}

#[test]
fn a_value_the_execution_shares_evaluates_once() {
    use SqlType as T;
    let tas = TestAllocatorState::new();
    let input = Input::new(10);
    let columns = input.columns();
    // a value of a fixed width, a text among the constants, texts and bytes the
    // state computes, and last a value per row
    let mut w = Writer::default();
    let (bind, one) = (w.bind(0, T::LONG), w.long(1));
    let sum = w.call("ADD_LONG", T::LONG, &[bind, one]);
    w.root(sum);
    let text = w.constant(T::VARCHAR, b"a constant");
    w.root(text);
    for ty in [T::VARCHAR, T::STRING] {
        let bind = w.bind(0, T::LONG);
        let text = w.call("CAST", ty, &[bind]);
        w.root(text);
    }
    let digits = w.constant(T::STRING, &utf16("AQAB"));
    let bytes = w.call("FROM_BASE64", T::BINARY, &[digits]);
    w.root(bytes);
    let (long, bind) = (w.column(0, T::LONG), w.bind(0, T::LONG));
    let sum = w.call("ADD_LONG", T::LONG, &[long, bind]);
    w.root(sum);
    let shared = 5;
    let mut other = Writer::default();
    let minus = other.long(-5);
    other.root(minus);

    let mut states = [state(&w, &tas), state(&w, &tas), state(&other, &tas)];
    let mut values = [Values::new(&tas.allocator()), Values::new(&tas.allocator())];
    let set = |s: &mut State, bind: i64| {
        s.set_bind(0, Some(&bind.to_le_bytes())).unwrap();
        s.open().unwrap();
    };
    set(&mut states[0], 10);
    set(&mut states[1], 20);
    let check = |s: &mut State, values: &mut Values, bind: i64, share: usize| {
        let options = Options { share, lifetime: Lifetime::Values };
        // SAFETY: the columns outlive the evaluation.
        unsafe { s.evaluate_into(values, &columns, ROWS, options) }.unwrap();
        let cells = cells(&w, values.outputs());
        let text = bind.to_string();
        let expected = [
            (bind + 1).to_le_bytes().to_vec(),
            b"a constant".to_vec(),
            text.as_bytes().to_vec(),
            utf16(&text),
            vec![1, 0, 1],
        ];
        for (root, expected) in expected.into_iter().enumerate() {
            assert_eq!(values.outputs()[root].rows, 1, "root {root}");
            assert_eq!(cells[root], vec![Some(expected); ROWS], "root {root}");
        }
        let sums = input.longs.iter().map(|&long| match long {
            LONG_NULL => LONG_NULL,
            long => long + bind,
        });
        let sums: Vec<Bytes> = sums.map(|sum| Some(sum.to_le_bytes().to_vec())).collect();
        assert_eq!(cells[shared], sums);
        let addresses = |output: &OutputDesc| (output.data, output.aux);
        values.outputs()[..shared]
            .iter()
            .map(addresses)
            .collect::<Vec<_>>()
    };
    for share in [0, 1, 700] {
        let [a, b] = &mut values;
        let first = check(&mut states[0], a, 10, share);
        check(&mut states[0], b, 10, share);
        // SAFETY: the output holds one LONG, which nothing else uses.
        let sum = unsafe { &mut *(first[0].0 as *mut i64) };
        let mut mark = |value: i64| std::mem::replace(sum, value);
        // the evaluations of the execution leave the value alone, and count it
        assert_eq!(mark(-1), 11);
        let options = Options { share, lifetime: Lifetime::Values };
        for _ in 0..3 {
            // SAFETY: the columns outlive the evaluation.
            unsafe { states[0].evaluate_into(a, &columns, ROWS, options) }.unwrap();
            assert_eq!(super::values::<i64>(&a.outputs()[0], ROWS), [-1; ROWS]);
        }
        assert_eq!(mark(11), -1);
        let written = a.desc().written;
        assert_eq!(check(&mut states[0], a, 10, share), first);
        assert_eq!(a.desc().written, written);
        // another state, one of another program, and another value of the slot
        check(&mut states[1], a, 20, share);
        // SAFETY: the program reads no column.
        unsafe { states[2].evaluate_into(a, &[], ROWS, options) }.unwrap();
        assert_eq!(super::values::<i64>(&a.outputs()[0], ROWS), [-5; ROWS]);
        check(&mut states[0], a, 10, share);
        set(&mut states[0], 30);
        check(&mut states[0], a, 30, share);
        check(&mut states[0], b, 30, share);
        set(&mut states[0], 10);
    }
}

/// The constants of two programs stay apart in the memory they evaluate into in
/// turns.
#[test]
fn a_constant_survives_the_values_of_another_program() {
    let tas = TestAllocatorState::new();
    let constant = |value: i64| {
        let mut w = Writer::default();
        let root = w.long(value);
        w.root(root);
        let int = w.int(value as i32);
        let root = w.call("CAST", SqlType::LONG, &[int]);
        w.root(root);
        state(&w, &tas)
    };
    let mut states = [(constant(5), 5), (constant(-7), -7)];
    let mut shared = Values::new(&tas.allocator());
    for rows in [3, 1, 70] {
        for (state, value) in &mut states {
            // SAFETY: the programs read no column.
            unsafe { state.evaluate_into(&mut shared, &[], rows, Options::default()) }.unwrap();
            for output in shared.outputs() {
                assert_eq!(super::values::<i64>(output, rows), vec![*value; rows]);
            }
        }
    }
}

/// A shared value that fails, or that no row has read, evaluates in every batch.
#[test]
fn a_shared_value_that_fails_fails_every_batch() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let text = w.bind(0, SqlType::CHAR);
    let digit = w.call("CAST", SqlType::INT, &[text]);
    w.root(digit);
    let mut s = state(&w, &tas);
    let mut run = |unit: Option<u8>, rows: usize| {
        if let Some(unit) = unit {
            s.set_bind(0, Some(&(unit as u16).to_le_bytes())).unwrap();
            s.open().unwrap();
        }
        // SAFETY: the program reads no column.
        unsafe { s.evaluate(&[], rows) }.unwrap();
        let output = match rows {
            0 => vec![],
            _ => values::<i32>(&s.outputs()[0], rows),
        };
        let failed: Vec<_> = s.errors().iter().map(|e| (e.row, e.a)).collect();
        (output, failed)
    };
    let every = |rows: u32| (0..rows).map(|row| (row, b'x' as i64)).collect::<Vec<_>>();
    for (unit, rows) in [(Some(b'x'), 0), (None, 1), (None, 3), (None, 1), (None, 2)] {
        let expected = (vec![INT_NULL; rows], every(rows as u32));
        assert_eq!(run(unit, rows), expected, "{rows} rows");
    }
    for (unit, rows) in [(Some(b'7'), 0), (None, 2), (None, 0), (None, 70)] {
        assert_eq!(run(unit, rows), (vec![7; rows], vec![]), "{rows} rows");
    }
    assert_eq!(run(Some(b'x'), 2), (vec![INT_NULL; 2], every(2)));
}

/// A table of the values of a dictionary that would take more than its share
/// makes room for them row by row.
#[test]
fn a_table_past_its_share_gives_up() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    let texts: Vec<String> = (0..200).map(|key| format!("k{key}")).collect();
    let dictionary = Dictionary::new(&texts, 1);
    let keys: Vec<i32> = (0..ROWS as i32).map(|row| row % 200).collect();
    let mut w = Writer::default();
    let symbol = w.column(0, SqlType::SYMBOL);
    let text = w.call("CAST", SqlType::STRING, &[symbol]);
    let size = w.int(10_000);
    let imms = [
        SqlType::STRING.code() as i64,
        SqlType::INT.code() as i64,
        1 << 30,
    ];
    let padded = w.instr("RPAD", 0, SqlType::STRING, &[text, size], &imms);
    let root = w.call("CONCAT", SqlType::STRING, &[padded]);
    w.root(root);
    let mut s = state(&w, &tas);
    // the table takes 4 MB
    let share = 200_000;
    tas.set_tracker_limit(4 << 20);
    for _ in 0..6 {
        let options = Options { share, ..Options::default() };
        // SAFETY: the column outlives the evaluation.
        unsafe { s.evaluate_own(&[dictionary.column(&keys)], 50, options) }.unwrap();
        for (row, text) in read(&s.outputs()[0], 50).into_iter().enumerate() {
            assert_eq!(text, Some(utf16(&format!("{:<10000}", texts[row]))));
        }
    }
}
