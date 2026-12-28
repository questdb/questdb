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

//! SYMBOL values: their dictionaries, the values a state keeps per key, and
//! the dictionaries it makes. An expression of a symbol must be that of the
//! symbol's text, which the tests of the text operations cover.

use super::layouts::{read, utf16, Bytes, Column};
use super::*;
use crate::kernel::dictionary::{self, Interner};
use crate::kernel::expr::output::Values;
use crate::kernel::expr::state::Options;
use crate::kernel::expr::symbols::{LookupDesc, Symbols, SymbolsDesc, FLAG_UNIQUE, NO_GENERATION};
use crate::kernel::expr::view::{Encoding, Utf16, View};
use crate::kernel::simd::Isa;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;

fn tiers() -> Vec<Tier> {
    Isa::ALL
        .iter()
        .filter_map(|&isa| Tier::new(isa).ok())
        .collect()
}

/// A dictionary as Java describes the one of a column.
pub(super) struct Dictionary {
    offsets: Vec<i64>,
    values: Vec<u8>,
    desc: Box<SymbolsDesc>,
}

impl Dictionary {
    pub(super) fn new(texts: &[String], id: i64) -> Self {
        let mut dictionary = Self {
            offsets: Vec::new(),
            values: Vec::new(),
            desc: Box::new(SymbolsDesc { id, flags: FLAG_UNIQUE, ..SymbolsDesc::default() }),
        };
        dictionary.add(texts);
        dictionary
    }

    fn add(&mut self, texts: &[String]) {
        for text in texts {
            self.offsets.push(self.values.len() as i64);
            let units = utf16(text);
            self.values
                .extend_from_slice(&(units.len() as i32 / 2).to_le_bytes());
            self.values.extend(units);
        }
        *self.desc = SymbolsDesc {
            offsets: self.offsets.as_ptr() as u64,
            values: self.values.as_ptr() as u64,
            values_size: self.values.len() as u64,
            count: self.offsets.len() as i32,
            ..*self.desc
        };
    }

    /// The column of `keys`.
    pub(super) fn column(&self, keys: &[i32]) -> ColumnDesc {
        ColumnDesc {
            symbols: &raw const *self.desc as u64,
            ..fixed(SqlType::SYMBOL, keys)
        }
    }
}

/// Distinct texts of every length up to 12 units and beyond.
pub(super) fn distinct(count: usize) -> Vec<String> {
    (0..count)
        .map(|key| match key {
            0 => String::new(),
            1 => "a".to_string(),
            2 => "\u{e9}".to_string(),
            3 => "\0".to_string(),
            _ if key % 3 == 0 => format!("a longer text of key {key}"),
            _ => format!("k{key}"),
        })
        .collect()
}

/// Expressions of the text in column `column`, of type `ty`, each with the
/// names of its operations over that type.
fn expressions(w: &mut Writer, column: u32, ty: SqlType) {
    use SqlType as T;
    let is_symbol = ty == T::SYMBOL;
    let equal = if is_symbol { "EQ_SYMBOL_STR" } else { "EQ_STR" };
    let length = if is_symbol {
        "LENGTH_SYMBOL"
    } else {
        "LENGTH_STR"
    };
    let is_in = if is_symbol { "IN_SYMBOL" } else { "IN_STR" };
    for text in ["", "a", "a longer text of key 9", "no key"] {
        for flags in [0, flags::NEGATED] {
            let a = w.column(column, ty);
            let b = w.constant(T::STRING, &utf16(text));
            let root = w.call_flags(equal, flags, T::BOOLEAN, &[a, b]);
            w.root(root);
        }
    }
    // the text of every other key, in both orders
    for is_swapped in [false, true] {
        let a = w.column(column, ty);
        let b = w.column(2, T::STRING);
        let args = if is_swapped { [b, a] } else { [a, b] };
        let root = w.call(equal, T::BOOLEAN, &args);
        w.root(root);
    }
    let a = w.column(column, ty);
    let null = w.null(T::STRING);
    let root = w.call(equal, T::BOOLEAN, &[a, null]);
    w.root(root);
    for texts in [&["a", "k5"][..], &["", "k4", "k5", "k7", "\u{e9}", "x"]] {
        let mut args = vec![w.column(column, ty)];
        args.extend(texts.iter().map(|text| w.constant(T::STRING, &utf16(text))));
        args.push(w.null(T::STRING));
        let root = w.call(is_in, T::BOOLEAN, &args);
        w.root(root);
    }
    let a = w.column(column, ty);
    let root = w.call(length, T::INT, &[a]);
    w.root(root);
    for target in [T::STRING, T::VARCHAR] {
        // through the other encoding, so that neither side is a plain column
        let a = w.column(column, ty);
        let b = w.call("CAST", T::VARCHAR, &[a]);
        let root = w.call("CAST", target, &[b]);
        w.root(root);
    }
    let a = w.column(column, ty);
    let two = w.int(2);
    let left = w.call("LEFT", T::STRING, &[a, two]);
    let b = w.column(column, ty);
    let b_text = w.constant(T::STRING, &utf16("k5"));
    let is_k5 = w.call(equal, T::BOOLEAN, &[b, b_text]);
    let whole = w.column(column, ty);
    let root = w.call("CASE", T::STRING, &[is_k5, whole, left]);
    w.root(root);
    // the rows a flag selects, of a call that fails for the shortest texts
    let flag = w.column(3, T::BOOLEAN);
    let a = w.column(column, ty);
    let one = w.int(1);
    let b = w.column(column, ty);
    let units = w.call(length, T::INT, &[b]);
    let two = w.int(-2);
    let size = w.call("ADD_INT", T::INT, &[units, two]);
    let part = w.call("SUBSTRING", T::STRING, &[a, one, size]);
    let otherwise = w.constant(T::STRING, &utf16("other"));
    let root = w.call("CASE", T::STRING, &[flag, part, otherwise]);
    w.root(root);
    let a = w.column(column, ty);
    let none = w.constant(T::STRING, &utf16("none"));
    let root = w.call("COALESCE", T::STRING, &[a, none]);
    w.root(root);
}

#[test]
fn an_expression_of_a_symbol_is_that_of_its_text() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    expressions(&mut w, 0, SqlType::SYMBOL);
    let count = w.roots.len();
    expressions(&mut w, 1, SqlType::STRING);
    for tier in tiers() {
        for size in [0, 1, 2, 3, 8, 64, 300, 9_000] {
            let texts = distinct(size);
            let dictionary = Dictionary::new(&texts, size as i64);
            let program = parse(&w, &tas).unwrap_or_else(|e| panic!("{e}"));
            assert!(program.sites().len() > 10, "{}", program.sites().len());
            let mut s = State::new(shared(program, &tas), tier, tas.allocator()).unwrap();
            // rows below and above the keys, so that both ways to compute run
            for (batch, rows) in [1, 7, 500, 0, 9, 10_000, 500].into_iter().enumerate() {
                let keys: Vec<i32> = (0..rows)
                    .map(|row| match (row + batch) * 7 % (size + 5) {
                        key if key < size => key as i32,
                        // the keys a dictionary does not hold read as NULL
                        key => [INT_NULL, -2, -1, size as i32, i32::MAX][key - size],
                    })
                    .collect();
                let text_of = |key: i32| texts.get(key as usize).map(|text| utf16(text));
                let strings: Vec<Bytes> = keys.iter().map(|&key| text_of(key)).collect();
                let strings = Column::strings(&strings);
                let others: Vec<Bytes> = keys
                    .iter()
                    .enumerate()
                    .map(|(row, &key)| text_of(if row % 2 == 0 { key } else { row as i32 }))
                    .collect();
                let others = Column::strings(&others);
                let selected: Vec<u8> = (0..rows).map(|row| (row % 3 == 0) as u8).collect();
                let columns = [
                    dictionary.column(&keys),
                    strings.desc(),
                    others.desc(),
                    fixed(SqlType::BOOLEAN, &selected),
                ];
                // SAFETY: the columns outlive the evaluation.
                unsafe { s.evaluate(&columns, rows) }.unwrap();
                let case = format!("{tier:?} {size} keys, {rows} rows");
                let outputs = s.outputs();
                for root in 0..count {
                    let [actual, expected] = [root, root + count].map(|at| {
                        if outputs[at].layout == layout::FIXED {
                            let size = outputs[at].data_size / outputs[at].rows.max(1) as u64;
                            if size == 1 {
                                values::<u8>(&outputs[at], rows)
                                    .into_iter()
                                    .map(|x| Some(vec![x]))
                                    .collect()
                            } else {
                                values::<[u8; 4]>(&outputs[at], rows)
                                    .into_iter()
                                    .map(|x| Some(x.to_vec()))
                                    .collect()
                            }
                        } else {
                            read(&outputs[at], rows)
                        }
                    });
                    assert_eq!(actual, expected, "{case}, root {root}");
                }
                let errors = |from: usize| -> Vec<CellError> {
                    s.errors()
                        .iter()
                        .filter(|error| (from..from + count).contains(&(error.root as usize)))
                        .map(|error| CellError { root: error.root - from as u16, ..*error })
                        .collect()
                };
                assert_eq!(errors(0), errors(count), "{case}");
                assert_eq!(errors(0).is_empty(), !fails(&keys, &texts), "{case}");
            }
        }
    }
}

/// Whether a selected row reads a text of less than 2 units.
fn fails(keys: &[i32], texts: &[String]) -> bool {
    keys.iter().step_by(3).any(|&key| {
        texts
            .get(key as usize)
            .is_some_and(|text| text.encode_utf16().count() < 2)
    })
}

/// The program of `PROBE(length(sym), $0)`, whose value is a thousand times the
/// length of the symbol and the number of times the state ran the probe.
fn probe() -> Writer {
    let mut w = Writer::default();
    let a = w.column(0, SqlType::SYMBOL);
    let length = w.call("LENGTH_SYMBOL", SqlType::INT, &[a]);
    let one = w.bind(0, SqlType::INT);
    let probe = w.call("PROBE", SqlType::INT, &[length, one]);
    w.root(probe);
    w
}

#[test]
fn a_state_computes_once_per_key_when_the_rows_outnumber_the_keys() {
    let tas = TestAllocatorState::new();
    let texts = distinct(200);
    let lengths: Vec<i32> = texts
        .iter()
        .map(|text| text.encode_utf16().count() as i32)
        .collect();
    let mut dictionary = Dictionary::new(&texts[..99], 1);
    let mut s = slotted(&probe(), &tas);
    s.bind_value(0, Some(&1i32.to_le_bytes()));
    s.open().unwrap();
    // the runs each row shows, over 40 rows from key `from` on
    let runs = |s: &mut State, dictionary: &Dictionary, from: i32| -> Vec<i32> {
        let mut keys: Vec<i32> = (from..from + 39).collect();
        keys.push(INT_NULL);
        let out = evaluate::<i32>(s, &[dictionary.column(&keys)], 40).remove(0);
        let mut runs = Vec::new();
        for (key, value) in keys.into_iter().zip(out) {
            let length = lengths
                .get(key as usize)
                .filter(|_| key < dictionary.desc.count);
            // the length of NULL is -1
            let length = length.copied().unwrap_or(-1);
            runs.push(value - length * 1_000);
        }
        runs.dedup();
        runs
    };
    // 100 values with that of NULL: 40 and 80 rows are fewer
    assert_eq!(runs(&mut s, &dictionary, 0), [1]);
    assert_eq!(runs(&mut s, &dictionary, 50), [2]);
    assert_eq!(runs(&mut s, &dictionary, 10), [3]);
    assert_eq!(runs(&mut s, &dictionary, 60), [3]);
    // 30 more keys are fewer than the rows: only they are computed
    dictionary.add(&texts[99..129]);
    assert_eq!(runs(&mut s, &dictionary, 80), [3, 4, 3]);
    // 71 more are not, and the rows compute alone until there are as many
    dictionary.add(&texts[129..200]);
    assert_eq!(runs(&mut s, &dictionary, 150), [5]);
    assert_eq!(runs(&mut s, &dictionary, 120), [4, 6, 3]);
    // the keys the table holds go with the generation
    dictionary.desc.generation = 1;
    assert_eq!(runs(&mut s, &dictionary, 150), [7]);
    // another dictionary, a small one
    let small = Dictionary::new(&texts[..39], 2);
    assert_eq!(runs(&mut s, &small, 0), [8]);
    assert_eq!(runs(&mut s, &small, 0), [8]);
    // fewer keys of the same generation: a table that shrinks starts anew
    let fewer = Dictionary::new(&texts[..30], 2);
    assert_eq!(runs(&mut s, &fewer, 0), [9]);
    // texts that may change under their keys
    let mut unstable = Dictionary::new(&texts[..39], 3);
    unstable.desc.generation = NO_GENERATION;
    assert_eq!(runs(&mut s, &unstable, 0), [10]);
    assert_eq!(runs(&mut s, &unstable, 0), [11]);
    // the rows of those computed alone, and the table of `fewer` is that of
    // `small` before it grew
    assert_eq!(runs(&mut s, &small, 0), [9, 12, 9]);
    // another execution, whose values the tree reads, starts anew
    s.open().unwrap();
    assert_eq!(runs(&mut s, &small, 0), [13]);
    s.bind_value(0, Some(&(-1i32).to_le_bytes()));
    s.open().unwrap();
    let keys = [3, INT_NULL];
    assert_eq!(
        evaluate::<i32>(&mut s, &[small.column(&keys)], 2),
        [[-999, 1_001]]
    );
}

/// A call that shows which rows it computed computes each of them, whatever
/// else the tree around it reads.
#[test]
fn an_ordered_call_takes_no_part_in_a_table() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let drawn = w.call("RND_BOOLEAN", SqlType::BOOLEAN, &[]);
    let a = w.column(0, SqlType::SYMBOL);
    let text = w.constant(SqlType::STRING, &utf16("a"));
    let equal = w.call("EQ_SYMBOL_STR", SqlType::BOOLEAN, &[a, text]);
    let root = w.call("AND", SqlType::BOOLEAN, &[drawn, equal]);
    w.root(root);
    let program = parse(&w, &tas).unwrap_or_else(|e| panic!("{e}"));
    let sites = program.sites();
    assert_eq!(sites.len(), 1);
    assert_ne!(sites[0].instr, program.roots()[0]);
}

#[test]
fn a_table_of_texts_survives_a_dictionary_that_moves() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let a = w.column(0, SqlType::SYMBOL);
    let text = w.call("CAST", SqlType::STRING, &[a]);
    w.root(text);
    let mut s = state(&w, &tas);
    let texts = distinct(20);
    let keys: Vec<i32> = (0..20).collect();
    let expected: Vec<Bytes> = texts.iter().map(|text| Some(utf16(text))).collect();
    for _ in 0..3 {
        // the same identity and generation at other addresses, and the texts
        // of the last one are gone
        let dictionary = Dictionary::new(&texts, 1);
        // SAFETY: the columns outlive the evaluation.
        unsafe { s.evaluate(&[dictionary.column(&keys)], 20) }.unwrap();
        assert_eq!(read(&s.outputs()[0], 20), expected);
    }
}

/// The error of a key shows a text that the evaluation of the keys computed, and
/// that of other keys wrote over.
#[test]
fn a_key_that_fails_shows_its_own_text() {
    let tas = TestAllocatorState::new();
    let texts: Vec<String> = (0..500)
        .map(|key| format!("{}{key}", if key % 3 == 0 { "key " } else { "" }))
        .collect();
    let mut dictionary = Dictionary::new(&texts[..400], 7);
    let mut w = Writer::default();
    let key = w.column(0, SqlType::SYMBOL);
    let upper = w.call("UPPER", SqlType::STRING, &[key]);
    let value = w.call("READ", SqlType::INT, &[upper]);
    w.root(value);
    let mut s = state(&w, &tas);
    for count in [400, 400, 500] {
        if count == 500 {
            dictionary.add(&texts[400..]);
        }
        let keys: Vec<i32> = (0..count).collect();
        // SAFETY: the column outlives the evaluation.
        unsafe { s.evaluate(&[dictionary.column(&keys)], keys.len()) }.unwrap();
        let failed: Vec<(usize, String)> = s
            .errors()
            .iter()
            .map(|error| {
                assert_eq!(error.kind, ErrorKind::InconvertibleText as u16);
                // SAFETY: the text lasts until the next evaluation.
                let units: Vec<u16> = unsafe { error.data() }
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|&unit| u16::from_le_bytes(unit))
                    .collect();
                (error.row as usize, String::from_utf16(&units).unwrap())
            })
            .collect();
        let expected: Vec<(usize, String)> = (0..count as usize)
            .step_by(3)
            .map(|key| (key, texts[key].to_uppercase()))
            .collect();
        assert_eq!(failed, expected);
    }
}

#[test]
fn an_error_of_a_cell_and_a_constant_column_read_no_table() {
    let tas = TestAllocatorState::new();
    let mut s = slotted(&probe(), &tas);
    s.bind_value(0, Some(&1i32.to_le_bytes()));
    s.open().unwrap();
    let dictionary = Dictionary::new(&distinct(3), 1);
    let keys = [1, 2, 0, 1];
    let failing = cell_errors(&[2]);
    let failed = ColumnDesc {
        errors: failing.as_ptr() as u64,
        error_count: 1,
        ..dictionary.column(&keys)
    };
    let out = evaluate::<i32>(&mut s, &[failed], 4);
    assert_eq!(out, [[1_001, 1_001, INT_NULL, 1_001]]);
    let errors: Vec<(u32, u16)> = s.errors().iter().map(|e| (e.row, e.kind)).collect();
    assert_eq!(errors, [(2, ErrorKind::NegativeLimit as u16)]);
    // the table of all 4 keys, read by one key
    let shared = ColumnDesc {
        identity_start: 2,
        identity_step: 0,
        ..dictionary.column(&keys)
    };
    assert_eq!(evaluate::<i32>(&mut s, &[shared], 5), [[2; 5]]);
    assert_eq!(s.outputs()[0].rows, 1);
    // a column the batch does not have has no dictionary, and is NULL
    let absent = ColumnDesc::default();
    assert_eq!(evaluate::<i32>(&mut s, &[absent], 2), [[-997; 2]]);
    // keys without a dictionary have no text
    let lost = fixed(SqlType::SYMBOL, &keys);
    // SAFETY: the column outlives the evaluation.
    let error = unsafe { s.evaluate(&[lost], 4) }.unwrap_err();
    assert_eq!(error.message(), "symbol 1 has no dictionary");
}

#[test]
fn symbols_compare_by_key_only_under_one_dictionary() {
    let tas = TestAllocatorState::new();
    for flags in [0, flags::NEGATED] {
        let mut w = Writer::default();
        let args = [w.column(0, SqlType::SYMBOL), w.column(1, SqlType::SYMBOL)];
        let equal = w.call_flags("EQ_SYMBOL", flags, SqlType::BOOLEAN, &args);
        w.root(equal);
        let mut s = state(&w, &tas);
        let texts = distinct(9);
        let reversed: Vec<String> = texts.iter().rev().cloned().collect();
        let one = Dictionary::new(&texts, 1);
        let other = Dictionary::new(&reversed, 2);
        // two keys of one text, in a dictionary that does not deny it
        let mut twice = Dictionary::new(&[&texts[..], &texts[..]].concat(), 3);
        twice.desc.flags = 0;
        let mut a: Vec<i32> = Vec::new();
        let mut b: Vec<i32> = Vec::new();
        for x in [INT_NULL, -2, 0, 1, 2, 3, 5, 6, 8, 9, 14] {
            for y in [INT_NULL, -2, 0, 1, 2, 3, 5, 6, 8, 9, 14] {
                a.push(x);
                b.push(y);
            }
        }
        for (left, right) in [
            (&one, &one),
            (&one, &other),
            (&twice, &twice),
            (&one, &twice),
        ] {
            let text = |dictionary: &Dictionary, key: i32| {
                let symbols = Symbols::new(*dictionary.desc).unwrap();
                // SAFETY: the dictionary lives.
                let view: View = unsafe { symbols.text(key) }.unwrap();
                // SAFETY: as above.
                (!view.is_null()).then(|| Utf16::bytes(unsafe { view.units::<Utf16>() }).to_vec())
            };
            let expected: Vec<u8> = a
                .iter()
                .zip(&b)
                .map(|(&a, &b)| ((text(left, a) == text(right, b)) == (flags == 0)) as u8)
                .collect();
            let columns = [left.column(&a), right.column(&b)];
            assert_eq!(evaluate::<u8>(&mut s, &columns, a.len()), [expected]);
        }
    }
}

#[test]
fn a_symbol_equals_a_character_and_a_number_by_its_text() {
    let tas = TestAllocatorState::new();
    let texts: Vec<String> = ["a", "ab", "", "\0", "7", "-7", "07", "9223372036854775807"]
        .map(String::from)
        .to_vec();
    let dictionary = Dictionary::new(&texts, 1);
    let chars = ['a' as u16, 'b' as u16, 0, '7' as u16];
    let longs = [7, -7, 0, i64::MAX, LONG_NULL];
    let keys: Vec<i32> = (0..texts.len() as i32).chain([INT_NULL]).collect();
    for flags in [0, flags::NEGATED] {
        let mut w = Writer::default();
        // a value per row, and then each value as a constant
        let a = w.column(0, SqlType::SYMBOL);
        let c = w.column(1, SqlType::CHAR);
        let root = w.call_flags("EQ_SYMBOL_CHAR", flags, SqlType::BOOLEAN, &[a, c]);
        w.root(root);
        let a = w.column(0, SqlType::SYMBOL);
        let n = w.column(2, SqlType::LONG);
        let root = w.call_flags("EQ_SYMBOL_LONG", flags, SqlType::BOOLEAN, &[a, n]);
        w.root(root);
        for c in chars {
            let a = w.column(0, SqlType::SYMBOL);
            let c = w.constant(SqlType::CHAR, &c.to_le_bytes());
            let root = w.call_flags("EQ_SYMBOL_CHAR", flags, SqlType::BOOLEAN, &[a, c]);
            w.root(root);
        }
        for n in longs {
            let a = w.column(0, SqlType::SYMBOL);
            let n = w.long(n);
            let root = w.call_flags("EQ_SYMBOL_LONG", flags, SqlType::BOOLEAN, &[a, n]);
            w.root(root);
        }
        let holds = |is_equal: bool| (is_equal == (flags == 0)) as u8;
        let equals_char = |key: i32, c: u16| {
            holds(match texts.get(key as usize) {
                Some(text) => text.encode_utf16().eq([c]),
                // the CHAR 0 is NULL
                None => c == 0,
            })
        };
        let equals_long = |key: i32, n: i64| {
            holds(match texts.get(key as usize) {
                Some(text) => n != LONG_NULL && *text == n.to_string(),
                None => n == LONG_NULL,
            })
        };
        let shifts = |tier| (0..longs.len()).map(move |shift| (tier, shift));
        for (tier, shift) in tiers().into_iter().flat_map(shifts) {
            let program = parse(&w, &tas).unwrap_or_else(|e| panic!("{e}"));
            let mut s = State::new(shared(program, &tas), tier, tas.allocator()).unwrap();
            let rows = keys.len();
            let c: Vec<u16> = (0..rows).map(|i| chars[(i + shift) % 4]).collect();
            let n: Vec<i64> = (0..rows).map(|i| longs[(i + shift) % 5]).collect();
            let columns = [
                dictionary.column(&keys),
                fixed(SqlType::CHAR, &c),
                fixed(SqlType::LONG, &n),
            ];
            let out = evaluate::<u8>(&mut s, &columns, rows);
            for (row, &key) in keys.iter().enumerate() {
                let case = format!("{:?} {flags}", texts.get(key as usize));
                assert_eq!(out[0][row], equals_char(key, c[row]), "{case} {}", c[row]);
                assert_eq!(out[1][row], equals_long(key, n[row]), "{case} {}", n[row]);
                for (at, &c) in chars.iter().enumerate() {
                    assert_eq!(out[2 + at][row], equals_char(key, c), "{case} {c}");
                }
                for (at, &n) in longs.iter().enumerate() {
                    assert_eq!(out[6 + at][row], equals_long(key, n), "{case} {n}");
                }
            }
        }
    }
}

/// A symbol converts to a type that is no text as its text does, and an error
/// names the type of the symbol.
#[test]
fn a_symbol_converts_through_its_text() {
    use SqlType as T;
    let tas = TestAllocatorState::new();
    let texts: Vec<String> = [
        "true",
        "7",
        "-7",
        "1.5",
        "x",
        "",
        "0x0a",
        "10.0.0.1",
        "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
    ]
    .map(String::from)
    .to_vec();
    let dictionary = Dictionary::new(&texts, 1);
    let keys: Vec<i32> = (0..texts.len() as i32).chain([INT_NULL]).collect();
    let rows = keys.len();
    let strings: Vec<Bytes> = texts
        .iter()
        .map(|text| Some(utf16(text)))
        .chain([None])
        .collect();
    let strings = Column::strings(&strings);
    let columns = [dictionary.column(&keys), strings.desc()];
    let targets = [
        T::BOOLEAN,
        T::BYTE,
        T::SHORT,
        T::CHAR,
        T::INT,
        T::LONG,
        T::FLOAT,
        T::DOUBLE,
        T::IPV4,
        T::UUID,
        T::LONG256,
        T::decimal(10, 2),
        T::VARCHAR,
        T::BINARY,
    ];
    let mut converted = 0;
    for target in targets {
        let program = |w: &mut Writer, column: u32, source: T| {
            let a = w.column(column, source);
            let root = w.call("CAST", target, &[a]);
            w.root(root);
        };
        let mut w = Writer::default();
        program(&mut w, 1, T::STRING);
        if parse(&w, &tas).is_err() {
            // no cast of a text, and none of a symbol
            let mut w = Writer::default();
            program(&mut w, 0, T::SYMBOL);
            assert!(parse(&w, &tas).is_err(), "{target}");
            continue;
        }
        converted += 1;
        program(&mut w, 0, T::SYMBOL);
        let mut s = state(&w, &tas);
        // SAFETY: the columns outlive the evaluation.
        unsafe { s.evaluate(&columns, rows) }.unwrap();
        let [expected, actual] = [0, 1].map(|root| {
            let output = &s.outputs()[root];
            if target.is_variable() {
                return read(output, rows);
            }
            let width = target.fixed_width().unwrap();
            // SAFETY: the output holds its values until the next evaluation.
            let bytes =
                unsafe { std::slice::from_raw_parts(output.data as *const u8, rows * width) };
            bytes
                .chunks_exact(width)
                .map(|value| Some(value.to_vec()))
                .collect()
        });
        assert_eq!(actual, expected, "{target}");
        let failed = |root: u16, source: T| -> Vec<u32> {
            let errors = s.errors().iter().filter(|error| error.root == root);
            errors
                .map(|error| {
                    if error.kind == ErrorKind::InconvertibleText as u16 {
                        assert_eq!(error.b as i32, source.code(), "{target}");
                    }
                    error.row
                })
                .collect()
        };
        assert_eq!(failed(1, T::SYMBOL), failed(0, T::STRING), "{target}");
    }
    assert_eq!(converted, 13);
}

/// A comparison with a CHAR reads the first character of a symbol, where a text
/// of another type must have no other.
#[test]
fn a_symbol_reads_as_its_first_character() {
    let tas = TestAllocatorState::new();
    let texts: Vec<String> = ["abc", "b", "", "\u{1f600}"].map(String::from).to_vec();
    let dictionary = Dictionary::new(&texts, 1);
    let keys = [0, 1, 2, 3, INT_NULL];
    let strings: Vec<Bytes> = texts
        .iter()
        .map(|text| Some(utf16(text)))
        .chain([None])
        .collect();
    let strings = Column::strings(&strings);
    let columns = [dictionary.column(&keys), strings.desc()];
    let mut w = Writer::default();
    for (column, ty) in [(0, SqlType::SYMBOL), (1, SqlType::STRING)] {
        let a = w.column(column, ty);
        let b = w.constant(SqlType::CHAR, &[b'b', 0]);
        let root = w.call("LT_CHAR", SqlType::BOOLEAN, &[a, b]);
        w.root(root);
    }
    let mut s = state(&w, &tas);
    // SAFETY: the columns outlive the evaluation.
    unsafe { s.evaluate(&columns, 5) }.unwrap();
    // the CHAR 0 is NULL, which is less than nothing
    assert_eq!(values::<u8>(&s.outputs()[0], 5), [1, 0, 0, 0, 0]);
    let failed: Vec<(u16, u32)> = s
        .errors()
        .iter()
        .map(|error| (error.root, error.row))
        .collect();
    assert_eq!(failed, [(1, 0), (1, 3)]);
}

#[test]
fn a_symbol_joins_a_concatenation_as_its_text() {
    let tas = TestAllocatorState::new();
    let texts: Vec<String> = ["a", "a longer text of a key"].map(String::from).to_vec();
    let dictionary = Dictionary::new(&texts, 1);
    let mut w = Writer::default();
    let dash = w.constant(SqlType::STRING, &utf16("-"));
    let a = w.column(0, SqlType::SYMBOL);
    let number = w.int(5);
    let root = w.call("CONCAT", SqlType::STRING, &[dash, a, number]);
    w.root(root);
    let mut s = state(&w, &tas);
    // SAFETY: the column outlives the evaluation.
    unsafe { s.evaluate(&[dictionary.column(&[1, INT_NULL, 0])], 3) }.unwrap();
    let expected = ["-a longer text of a key5", "-5", "-a5"].map(|text| Some(utf16(text)));
    assert_eq!(read(&s.outputs()[0], 3), expected);
}

/// The keys of a SYMBOL output, and the texts its dictionary gives them.
pub(super) fn read_symbols(output: &OutputDesc, rows: usize) -> (Vec<i32>, Vec<Bytes>) {
    let keys = values::<i32>(output, rows);
    // SAFETY: the output describes its dictionary until the next evaluation.
    let symbols = unsafe { Symbols::at(output.symbols) }.unwrap().unwrap();
    let texts = keys
        .iter()
        .map(|&key| {
            // SAFETY: as above.
            let view = unsafe { symbols.text(key) }.unwrap();
            // SAFETY: as above.
            (!view.is_null()).then(|| Utf16::bytes(unsafe { view.units::<Utf16>() }).to_vec())
        })
        .collect();
    (keys, texts)
}

#[test]
fn a_cast_to_symbol_hands_out_keys_for_one_execution() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    // the cast of a STRING, of a CHAR, and of the rows a flag selects
    let a = w.column(0, SqlType::STRING);
    let cast = w.call("CAST", SqlType::SYMBOL, &[a]);
    w.root(cast);
    let c = w.column(1, SqlType::CHAR);
    let cast = w.call("CAST", SqlType::SYMBOL, &[c]);
    w.root(cast);
    // a reader of text interns nothing
    let a = w.column(0, SqlType::STRING);
    let cast = w.call("CAST", SqlType::SYMBOL, &[a]);
    let length = w.call("LENGTH_SYMBOL", SqlType::INT, &[cast]);
    w.root(length);
    // a table's symbol passes through with its dictionary
    let s = w.column(2, SqlType::SYMBOL);
    w.root(s);
    let program = parse(&w, &tas).unwrap_or_else(|e| panic!("{e}"));
    // nothing but the length reads the text of the third cast
    assert_eq!(program.preparations().len(), 3);
    let mut s = State::new(shared(program, &tas), Tier::detect(), tas.allocator()).unwrap();
    let dictionary = Dictionary::new(&distinct(4), 1);
    let symbols = [3, INT_NULL, 0, 1];
    let run = |s: &mut State, texts: [Option<&str>; 4], chars: [u16; 4]| {
        let strings: Vec<Bytes> = texts.iter().map(|text| text.map(utf16)).collect();
        let column = Column::strings(&strings);
        let columns = [
            column.desc(),
            fixed(SqlType::CHAR, &chars),
            dictionary.column(&symbols),
        ];
        // SAFETY: the columns outlive the evaluation.
        unsafe { s.evaluate(&columns, 4) }.unwrap();
        let outputs = s.outputs();
        let (keys, read) = read_symbols(&outputs[0], 4);
        assert_eq!(read, strings);
        let (char_keys, read) = read_symbols(&outputs[1], 4);
        let expected: Vec<Bytes> = chars
            .iter()
            .map(|&c| (c != 0).then(|| c.to_le_bytes().to_vec()))
            .collect();
        assert_eq!(read, expected);
        let lengths: Vec<i32> = strings
            .iter()
            .map(|text| text.as_ref().map_or(-1, |text| text.len() as i32 / 2))
            .collect();
        assert_eq!(values::<i32>(&outputs[2], 4), lengths);
        assert_eq!(values::<i32>(&outputs[3], 4), symbols);
        assert_eq!(read_symbols(&outputs[3], 4).0, symbols);
        (keys, char_keys)
    };
    let (x, y) = ('x' as u16, 'y' as u16);
    assert_eq!(
        run(
            &mut s,
            [Some("b"), None, Some("a"), Some("b")],
            [y, 0, y, x]
        ),
        (vec![0, INT_NULL, 1, 0], vec![0, INT_NULL, 0, 1])
    );
    assert_eq!(
        run(
            &mut s,
            [Some("a"), Some(""), Some("c"), Some("b")],
            [x, x, y, 0]
        ),
        (vec![1, 2, 3, 0], vec![1, 1, 0, INT_NULL])
    );
    s.open().unwrap();
    assert_eq!(
        run(
            &mut s,
            [Some("c"), Some("a"), Some("c"), None],
            [x, x, x, x]
        ),
        (vec![0, 1, 0, INT_NULL], vec![0; 4])
    );
}

/// A driver that keeps the outputs of a batch evaluates the next one into other
/// values, while the dictionary of the state goes on.
#[test]
fn kept_values_keep_their_outputs_and_the_state_its_dictionary() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let a = w.column(0, SqlType::STRING);
    let cast = w.call("CAST", SqlType::SYMBOL, &[a]);
    w.root(cast);
    let a = w.column(0, SqlType::STRING);
    let twice = w.column(0, SqlType::STRING);
    let concat = w.call("CONCAT", SqlType::STRING, &[a, twice]);
    w.root(concat);
    let mut s = state(&w, &tas);
    let batches = [["a", "b"], ["c", "a"], ["b", "d"], ["e", "c"]];
    let twice = |text: &str| Some(utf16(&format!("{text}{text}")));
    let mut kept = Vec::new();
    let mut spare = None;
    let mut keys = Vec::new();
    for (index, texts) in batches.iter().enumerate() {
        let strings: Vec<Bytes> = texts.iter().map(|text| Some(utf16(text))).collect();
        let column = Column::strings(&strings);
        let mut values = spare
            .take()
            .unwrap_or_else(|| Values::new(&tas.allocator()));
        // SAFETY: the column outlives the evaluation, whose outputs copy its
        // texts.
        unsafe { s.evaluate_into(&mut values, &[column.desc()], 2, Options::default()) }.unwrap();
        let (batch_keys, dictionary) = read_symbols(&values.outputs()[0], 2);
        keys.extend(batch_keys);
        assert_eq!(dictionary, strings);
        // the next evaluation writes the values of the second batch again
        if index == 1 {
            spare = Some(values);
        } else {
            kept.push((texts, values));
        }
    }
    assert_eq!(keys, [0, 1, 2, 0, 1, 3, 4, 2]);
    drop(s);
    for (texts, values) in kept {
        assert_eq!(read(&values.outputs()[1], 2), texts.map(twice));
    }
}

#[test]
fn a_reader_of_another_type_reads_through_the_getter_of_the_type() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let a = w.column(0, SqlType::INT);
    let read_long = w.call("READ", SqlType::LONG, &[a]);
    w.root(read_long);
    // of the type it has
    let a = w.column(0, SqlType::INT);
    let read_int = w.call("READ", SqlType::INT, &[a]);
    w.root(read_int);
    // a text that is no number fails, where a CAST gives NULL
    let b = w.column(1, SqlType::STRING);
    let read_number = w.call("READ", SqlType::LONG, &[b]);
    w.root(read_number);
    // the text of a cast to SYMBOL interns nothing
    let b = w.column(1, SqlType::STRING);
    let cast = w.call("CAST", SqlType::SYMBOL, &[b]);
    let read_text = w.call("READ", SqlType::STRING, &[cast]);
    w.root(read_text);
    let mut s = state(&w, &tas);
    let ints = [7, INT_NULL, -1];
    let strings: Vec<Bytes> = vec![Some(utf16("12")), None, Some(utf16("x"))];
    let column = Column::strings(&strings);
    // SAFETY: the columns outlive the evaluation.
    unsafe { s.evaluate(&[fixed(SqlType::INT, &ints), column.desc()], 3) }.unwrap();
    assert_eq!(values::<i64>(&s.outputs()[0], 3), [7, i64::MIN, -1]);
    assert_eq!(values::<i32>(&s.outputs()[1], 3), ints);
    assert_eq!(values::<i64>(&s.outputs()[2], 3), [12, i64::MIN, i64::MIN]);
    assert_eq!(s.outputs()[3].layout, layout::STRING);
    assert_eq!(read(&s.outputs()[3], 3), strings);
    let failed: Vec<_> = s.errors().iter().map(|e| (e.root, e.row)).collect();
    assert_eq!(failed, [(2, 2)]);
}

#[test]
fn a_reader_of_a_type_without_a_getter_is_unsupported() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let a = w.column(0, SqlType::BINARY);
    let root = w.call("READ", SqlType::LONG, &[a]);
    w.root(root);
    parse_error(&w, &tas);
}

/// The keys that Java looked up for the comparisons of a program, by the number of
/// the comparison.
struct Lookups {
    keys: Vec<Vec<i32>>,
    descs: Vec<LookupDesc>,
}

impl Lookups {
    /// The keys of `values`, whose NULL is None, in the dictionary of `texts`.
    fn of(texts: &[String], values: &[Vec<Option<String>>]) -> Self {
        let find = |value: &Option<String>| match value {
            Some(value) => texts
                .iter()
                .position(|text| text == value)
                .map(|key| key as i32),
            None => Some(INT_NULL),
        };
        Self::new(
            values
                .iter()
                .map(|values| values.iter().filter_map(find).collect())
                .collect(),
        )
    }

    fn new(keys: Vec<Vec<i32>>) -> Self {
        let descs = keys
            .iter()
            .enumerate()
            .map(|(id, keys)| LookupDesc {
                id: id as i64,
                keys: keys.as_ptr() as u64,
                count: keys.len() as i64,
            })
            .collect();
        Self { keys, descs }
    }

    fn describe(&self, dictionary: &mut Dictionary) {
        assert_eq!(self.keys.len(), self.descs.len());
        dictionary.desc.lookups = self.descs.as_ptr() as u64;
        dictionary.desc.lookup_count = self.descs.len() as i64;
    }
}

impl Writer {
    /// `sym IN (values)`, or `sym = value` for one, of the SYMBOL column 0. With
    /// `lookup` Java looks the keys of the values up.
    fn listed(&mut self, values: &[Option<String>], flags: u16, lookup: Option<usize>) -> u16 {
        let column = self.column(0, SqlType::SYMBOL);
        let value = match values {
            [Some(value)] => self.constant(SqlType::STRING, &utf16(value)),
            [None] => self.null(SqlType::STRING),
            _ => {
                let mut bytes = Vec::new();
                for value in values {
                    let text = value.as_deref().map(utf16);
                    let length = text.as_ref().map_or(-1, |text| text.len() as i32 / 2);
                    bytes.extend(length.to_le_bytes());
                    bytes.extend(text.unwrap_or_default());
                }
                self.constant_list(SqlType::STRING, &bytes, values.len())
            }
        };
        let args = [column, value];
        let mut imms: Vec<i64> = args
            .iter()
            .map(|&arg| self.types[arg as usize].code() as i64)
            .collect();
        imms.extend(lookup.map(|id| id as i64));
        let is_in = values.len() != 1;
        let name = if is_in { "IN_SYMBOL" } else { "EQ_SYMBOL_STR" };
        let negated = if is_in { 0 } else { flags & flags::NEGATED };
        let looked_up = if lookup.is_some() {
            flags::LOOKED_UP
        } else {
            0
        };
        let found = self.instr(name, negated | looked_up, SqlType::BOOLEAN, &args, &imms);
        if is_in && flags & flags::NEGATED != 0 {
            self.call("NOT", SqlType::BOOLEAN, &[found])
        } else {
            found
        }
    }
}

/// Lists of values around the numbers of keys that compare one by one, some of them
/// absent from every dictionary, one twice, and with NULL.
fn lists() -> Vec<Vec<Option<String>>> {
    let text = |text: &str| Some(text.to_string());
    let mut lists = vec![
        vec![],
        vec![text("a")],
        vec![text("")],
        vec![text("no key")],
        vec![None],
        vec![text("a"), text("no key")],
        vec![text("a"), None],
        vec![text("no key"), text("none either")],
    ];
    for count in [3, 4, 5, 8, 9, 16, 17, 200] {
        let mut values: Vec<_> = distinct(3 * count)
            .into_iter()
            .step_by(3)
            .map(Some)
            .collect();
        lists.push(values.clone());
        values[count / 2] = None;
        values[count - 1] = values[0].clone();
        lists.push(values);
    }
    lists
}

#[test]
fn keys_that_java_looks_up_select_what_their_texts_do() {
    let tas = TestAllocatorState::new();
    let lists = lists();
    let mut w = Writer::default();
    for is_looked_up in [false, true] {
        for (at, values) in lists.iter().enumerate() {
            let lookup = is_looked_up.then_some(at);
            for flags in [0, flags::NEGATED] {
                let root = w.listed(values, flags, lookup);
                w.root(root);
            }
            // on the rows of a selection, and beside another column
            let flag = w.column(1, SqlType::BOOLEAN);
            let listed = w.listed(values, 0, lookup);
            let number = w.column(2, SqlType::INT);
            let otherwise = w.int(-1);
            let both = w.call("AND", SqlType::BOOLEAN, &[flag, listed]);
            let root = w.call("CASE", SqlType::INT, &[both, number, otherwise]);
            w.root(root);
            // in a tree of the symbol alone, which has a table itself
            let first = w.listed(values, 0, lookup);
            let one = w.int(1);
            let second = w.listed(&lists[1], flags::NEGATED, is_looked_up.then_some(1));
            let two = w.int(2);
            let root = w.call("CASE", SqlType::INT, &[first, one, second, two]);
            w.root(root);
        }
    }
    let half = w.roots.len() / 2;
    for tier in tiers() {
        let program = parse(&w, &tas).unwrap_or_else(|e| panic!("{e}"));
        let mut s = State::new(shared(program, &tas), tier, tas.allocator()).unwrap();
        for size in [0, 1, 2, 3, 8, 64, 300, 9_000] {
            let texts = distinct(size);
            // a dictionary that grows, by a key alone at last
            for count in [size / 2, size.saturating_sub(1), size] {
                let mut dictionary = Dictionary::new(&texts[..count], size as i64);
                let lookups = Lookups::of(&texts[..count], &lists);
                lookups.describe(&mut dictionary);
                for rows in [1, 7, 500, 0, 2_048] {
                    let keys: Vec<i32> = (0..rows)
                        .map(|row| match row * 7 % (count + 4) {
                            key if key < count => key as i32,
                            key => [INT_NULL, -1, count as i32, i32::MAX][key - count],
                        })
                        .collect();
                    let selected: Vec<u8> = (0..rows).map(|row| (row % 9 == 0) as u8).collect();
                    let numbers: Vec<i32> = (0..rows as i32).collect();
                    let columns = [
                        dictionary.column(&keys),
                        fixed(SqlType::BOOLEAN, &selected),
                        fixed(SqlType::INT, &numbers),
                    ];
                    // SAFETY: the columns outlive the evaluation.
                    unsafe { s.evaluate(&columns, rows) }.unwrap();
                    let outputs = s.outputs();
                    // no row has a value to compare
                    let half = if rows == 0 { 0 } else { half };
                    for root in 0..half {
                        let case = format!("{tier:?} {count} keys, {rows} rows, root {root}");
                        let [texts, keys] = [root, root + half].map(|at| &outputs[at]);
                        if root % 4 < 2 {
                            assert_eq!(
                                values::<u8>(keys, rows),
                                values::<u8>(texts, rows),
                                "{case}"
                            );
                        } else {
                            assert_eq!(
                                values::<i32>(keys, rows),
                                values::<i32>(texts, rows),
                                "{case}"
                            );
                        }
                    }
                }
            }
        }
    }
}

/// The rows compare the keys that Java found, whatever the texts are, from the first
/// batch on, and take new ones with each dictionary, more keys or another generation.
#[test]
fn a_comparison_reads_no_text_once_java_looked_its_keys_up() {
    let tas = TestAllocatorState::new();
    let value = [Some("k5".to_string())];
    let mut w = Writer::default();
    let root = w.listed(&value, 0, Some(0));
    w.root(root);
    let condition = w.listed(&value, flags::NEGATED, Some(0));
    let (one, number) = (w.int(1), w.column(1, SqlType::INT));
    let root = w.call("CASE", SqlType::INT, &[condition, one, number]);
    w.root(root);
    let mut s = state(&w, &tas);
    let texts = distinct(100);
    let numbers = [2; 200];
    let mut dictionary = Dictionary::new(&texts[..50], 1);
    // a few rows, and more than keys
    let mut found_in = |dictionary: &Dictionary, expected: i32| {
        for rows in [3, 200] {
            let keys: Vec<i32> = (0..rows).map(|row| (row + expected) % 60).collect();
            let columns = [dictionary.column(&keys), fixed(SqlType::INT, &numbers)];
            // SAFETY: the columns outlive the evaluation.
            unsafe { s.evaluate(&columns, keys.len()) }.unwrap();
            let is_found = |&key: &i32| key == expected;
            let holds: Vec<u8> = keys.iter().map(|key| is_found(key) as u8).collect();
            let cases: Vec<i32> = keys.iter().map(|key| 1 + is_found(key) as i32).collect();
            assert_eq!(values::<u8>(&s.outputs()[0], keys.len()), holds, "{rows}");
            assert_eq!(values::<i32>(&s.outputs()[1], keys.len()), cases, "{rows}");
        }
    };
    // without a lookup the text tells
    found_in(&dictionary, 5);
    let lookups = [7, 9, 11, 13, 15].map(|key| Lookups::new(vec![vec![key]]));
    lookups[0].describe(&mut dictionary);
    found_in(&dictionary, 7);
    // the keys of the same dictionary stay
    lookups[1].describe(&mut dictionary);
    found_in(&dictionary, 7);
    dictionary.add(&texts[50..51]);
    found_in(&dictionary, 9);
    dictionary.desc.generation = 1;
    lookups[2].describe(&mut dictionary);
    found_in(&dictionary, 11);
    dictionary.desc.id = 2;
    lookups[3].describe(&mut dictionary);
    found_in(&dictionary, 13);
    // each batch of a dictionary that may change
    dictionary.desc.generation = NO_GENERATION;
    lookups[4].describe(&mut dictionary);
    found_in(&dictionary, 15);
    lookups[0].describe(&mut dictionary);
    found_in(&dictionary, 7);
    // that of another comparison
    dictionary.desc.generation = 3;
    let other = [LookupDesc { id: 4, ..lookups[0].descs[0] }];
    dictionary.desc.lookups = other.as_ptr() as u64;
    found_in(&dictionary, 5);
}

/// Another thread adds texts to a dictionary while a state brings a table up to it, whose
/// tree holds a comparison for which Java looks nothing up, as in a shared dictionary: every
/// value is that of the text of its row, and stays so in the batches that follow.
#[test]
fn a_tree_follows_a_dictionary_that_another_thread_fills() {
    const BATCHES: usize = 200;
    // the state computes the values of so many keys at once, as the rows are more
    const TEXTS: usize = 1_500;
    const ROWS: usize = 2_048;
    let text = |at: usize| match at {
        0 => "k17".to_string(),
        _ => format!("text {at}"),
    };
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    // a key without a value in the table of the comparison would read as NULL, which it holds
    let listed = w.listed(&[Some(text(0)), None], 0, Some(0));
    let column = w.column(0, SqlType::SYMBOL);
    let (one, length) = (w.int(1), w.call("LENGTH_SYMBOL", SqlType::INT, &[column]));
    let root = w.call("CASE", SqlType::INT, &[listed, one, length]);
    w.root(root);
    let mut s = state(&w, &tas);
    let shared = dictionary::Dictionary::new(&tas.allocator()).unwrap();
    let desc = SymbolsDesc::of(&shared);
    let mut interner = Interner::new(Arc::clone(&shared));
    interner.intern(&utf16(&text(0))).unwrap();
    // the texts that have a key, and those that the other thread may add
    let (added, wanted) = (AtomicUsize::new(1), AtomicUsize::new(0));
    let mut wrong = Vec::new();
    thread::scope(|scope| {
        scope.spawn(|| {
            let mut other = Interner::new(Arc::clone(&shared));
            for at in 1..BATCHES * TEXTS {
                while at >= wanted.load(Ordering::Acquire) {
                    thread::yield_now();
                }
                other.intern(&utf16(&text(at))).unwrap();
                added.store(at + 1, Ordering::Release);
            }
        });
        for batch in 1..=BATCHES {
            wanted.store(batch * TEXTS, Ordering::Release);
            let added = added.load(Ordering::Acquire);
            // from the last texts on, as they are those of the newest keys, all over again
            let mut rows: Vec<usize> = (0..ROWS).map(|row| added - 1 - row * 7 % added).collect();
            rows[ROWS - 1] = 0;
            let mut keys: Vec<i32> = rows
                .iter()
                .map(|&at| interner.intern(&utf16(&text(at))).unwrap())
                .collect();
            keys[0] = INT_NULL;
            let column = ColumnDesc {
                symbols: &raw const desc as u64,
                ..fixed(SqlType::SYMBOL, &keys)
            };
            let out = evaluate::<i32>(&mut s, &[column], ROWS).remove(0);
            for (row, (&at, value)) in rows.iter().zip(out).enumerate() {
                let expected = match (row, at) {
                    (0, _) | (_, 0) => 1,
                    _ => text(at).len() as i32,
                };
                if value != expected {
                    wrong.push((batch, row, at, value));
                }
            }
        }
    });
    assert_eq!(wrong, []);
}

#[test]
fn a_lookup_without_its_keys_fails() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let root = w.listed(&[Some("a".to_string())], 0, Some(0));
    w.root(root);
    let mut s = state(&w, &tas);
    let keys = [0i32];
    for (address, count) in [(0, 1), (8, -1), (6, 1)] {
        let mut dictionary = Dictionary::new(&distinct(3), 1);
        let lookups = [LookupDesc { id: 0, keys: address, count }];
        dictionary.desc.lookups = lookups.as_ptr() as u64;
        dictionary.desc.lookup_count = 1;
        // SAFETY: the evaluation reads no key.
        let failure = unsafe { s.evaluate(&[dictionary.column(&keys)], 1) }.unwrap_err();
        assert!(
            failure
                .to_string()
                .contains(&format!("no {count} values at {address}")),
            "{failure}"
        );
    }
}

#[test]
fn dict_layout_symbol_does_not_dereference_dict_id_in_keyed() {
    use crate::kernel::expr::input::layout;

    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    // Build a `Keyed` site on SYMBOL column 0 (LENGTH_SYMBOL(col0)).
    let sym = w.column(0, SqlType::SYMBOL);
    let len = w.call("LENGTH_SYMBOL", SqlType::INT, &[sym]);
    w.root(len);
    let program = parse(&w, &tas).unwrap();
    assert!(!program.sites().is_empty(), "expected a Keyed site");
    let mut s = State::new(shared(program, &tas), Tier::detect(), tas.allocator()).unwrap();

    // Hostile `layout::DICT` descriptor with `ty == SYMBOL` and non-pointer `dict_id` in `symbols`.
    let codes = [0i32, -1, 0];
    let dict_vals = [0i32];
    let hostile = ColumnDesc {
        layout: layout::DICT,
        ty: SqlType::SYMBOL.code(),
        data: codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(&codes) as u64,
        aux: dict_vals.as_ptr() as u64,
        aux_size: std::mem::size_of_val(&dict_vals) as u64,
        identity_step: 1,
        symbols: 0xDEAD_BEEF,
        ..ColumnDesc::default()
    };
    // SAFETY: `codes` and `dict_vals` are valid; `symbols` must NOT be dereferenced.
    let err = unsafe { s.evaluate(&[hostile], 3) }.unwrap_err();
    assert!(
        err.to_string().contains("layout"),
        "expected layout rejection error, got: {err}"
    );
    drop(s);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn can_fail_row_distinguishes_pure_interning_from_fallible_ops() {
    use crate::kernel::expr::ffi::{
        qdb_expr_can_fail, qdb_expr_can_fail_row, qdb_expr_create_program,
        qdb_expr_destroy_program, ProgramHandle,
    };

    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    let check = |w: &Writer, expected_can_fail: bool, expected_can_fail_row: bool| {
        let bytes = w.bytes();
        let program = Program::parse(&bytes, alloc.clone()).unwrap();
        assert_eq!(program.can_fail(), expected_can_fail);
        assert_eq!(program.can_fail_row(), expected_can_fail_row);

        let handle = qdb_expr_create_program(&alloc, bytes.as_ptr(), bytes.len() as i32);
        assert!(handle > 0, "failed to create FFI program: {handle}");
        let ptr = handle as *const ProgramHandle;
        assert_eq!(qdb_expr_can_fail(ptr), i64::from(expected_can_fail));
        assert_eq!(qdb_expr_can_fail_row(ptr), i64::from(expected_can_fail_row));
        qdb_expr_destroy_program(ptr as *mut ProgramHandle);
    };

    // 1) Pure STRING -> SYMBOL interning: can_fail == true, can_fail_row == false
    let mut pure_intern = Writer::default();
    let col = pure_intern.column(0, SqlType::STRING);
    let sym = pure_intern.call("CAST", SqlType::SYMBOL, &[col]);
    pure_intern.root(sym);
    check(&pure_intern, true, false);

    // 2) Pure VARCHAR -> SYMBOL interning (through STRING): can_fail == true, can_fail_row == false
    let mut varchar_intern = Writer::default();
    let vc = varchar_intern.column(0, SqlType::VARCHAR);
    let vsym = varchar_intern.call("CAST", SqlType::SYMBOL, &[vc]);
    varchar_intern.root(vsym);
    check(&varchar_intern, true, false);

    // 3) Stage combining pure INTERN on root 0 with a genuinely fallible sibling on root 1
    let mut mixed = Writer::default();
    let s0 = mixed.column(0, SqlType::STRING);
    let s1 = mixed.column(1, SqlType::VARCHAR);
    let root_sym = mixed.call("CAST", SqlType::SYMBOL, &[s0]);
    let root_bad = mixed.call("READ", SqlType::INT, &[s1]);
    mixed.root(root_sym);
    mixed.root(root_bad);
    check(&mixed, true, true);

    // 3b) Pure INTERN + CAST(TIMESTAMP_MICRO -> TIMESTAMP_NANO) sibling also reports can_fail_row == true
    let mut mixed_cast = Writer::default();
    let c0 = mixed_cast.column(0, SqlType::STRING);
    let c1 = mixed_cast.column(1, SqlType::TIMESTAMP_MICRO);
    let r_sym = mixed_cast.call("CAST", SqlType::SYMBOL, &[c0]);
    let r_ns = mixed_cast.call("CAST", SqlType::TIMESTAMP_NANO, &[c1]);
    mixed_cast.root(r_sym);
    mixed_cast.root(r_ns);
    check(&mixed_cast, true, true);

    // 4) INTERN wrapping a fallible child expression propagates can_fail_row == true
    let mut nested = Writer::default();
    let ts = nested.column(0, SqlType::TIMESTAMP_MICRO);
    let ns = nested.call("CAST", SqlType::TIMESTAMP_NANO, &[ts]);
    let nested_sym = nested.call("CAST", SqlType::SYMBOL, &[ns]);
    nested.root(nested_sym);
    check(&nested, true, true);

    // 5) Infallible expression: both false
    let mut safe = Writer::default();
    let a = safe.column(0, SqlType::LONG);
    let b = safe.column(1, SqlType::LONG);
    let sum = safe.call("ADD_LONG", SqlType::LONG, &[a, b]);
    safe.root(sum);
    check(&safe, false, false);

    // 6) Hostile null handle rejected by FFI
    assert!(qdb_expr_can_fail_row(std::ptr::null()) < 0);
}

#[test]
fn eq_symbol_long_null_constant_matches_scalar_and_handles_edge_cases() {
    use SqlType as T;

    let tas = TestAllocatorState::new();

    // 1. Constant NULL text of every accepted text/NULL type compared against every numeric &
    //    temporal column type (both IS NULL and IS NOT NULL, dense + sparse, across all tiers and
    //    non-multiple-of-32/64 tail lengths). Verify against the scalar `equal_long` oracle
    //    (driven by a per-row NULL STRING column).
    let long_vals: [i64; 10] = [
        LONG_NULL,
        i64::MIN + 1,
        -1_000,
        -1,
        0,
        1,
        42,
        1_000,
        i64::MAX - 1,
        i64::MAX,
    ];
    let int_vals: [i32; 8] = [INT_NULL, i32::MIN + 1, -1, 0, 1, 42, i32::MAX - 1, i32::MAX];
    let short_vals: [i16; 7] = [i16::MIN, i16::MIN + 1, -1, 0, 1, 42, i16::MAX];
    let byte_vals: [i8; 7] = [i8::MIN, i8::MIN + 1, -1, 0, 1, 42, i8::MAX];

    let build_null_const = |w: &mut Writer, kind: usize| match kind {
        0 => w.constant(T::NULL, &[0]),
        1 => w.null(T::STRING),
        2 => w.null(T::VARCHAR),
        _ => w.constant(T::CHAR, &0u16.to_le_bytes()),
    };

    // Check instruction count proves resolve inserts no conversion for BYTE/SHORT/INT/LONG/DATE/TIMESTAMP.
    for col_ty in [
        T::BYTE,
        T::SHORT,
        T::INT,
        T::LONG,
        T::DATE,
        T::TIMESTAMP_MICRO,
        T::TIMESTAMP_NANO,
    ] {
        for kind in 0..4 {
            for flags in [0, flags::NEGATED] {
                let mut w = Writer::default();
                let null_arg = build_null_const(&mut w, kind);
                let col = w.column(0, col_ty);
                let eq = w.call_flags("EQ_SYMBOL_LONG", flags, T::BOOLEAN, &[null_arg, col]);
                w.root(eq);
                let program = parse(&w, &tas).unwrap();
                assert_eq!(
                    program.instrs().len(),
                    3,
                    "expected no conversion for {col_ty:?} kind={kind} flags={flags}"
                );
            }
        }
    }

    // Build a multi-root program comparing fast constant-NULL path vs per-row NULL STRING oracle.
    let mut w = Writer::default();
    let null_str_col = 7u32;
    let mask_col = 8u32;
    let mut pairs = Vec::new();
    let col_specs = [
        (0u32, T::LONG),
        (1, T::DATE),
        (2, T::TIMESTAMP_MICRO),
        (3, T::TIMESTAMP_NANO),
        (4, T::INT),
        (5, T::SHORT),
        (6, T::BYTE),
    ];
    for &(col_idx, col_ty) in &col_specs {
        for kind in 0..4 {
            for flags in [0, flags::NEGATED] {
                for is_sparse in [false, true] {
                    let c_null = build_null_const(&mut w, kind);
                    let c_val = w.column(col_idx, col_ty);
                    let mut fast =
                        w.call_flags("EQ_SYMBOL_LONG", flags, T::BOOLEAN, &[c_null, c_val]);
                    let r_null = w.column(null_str_col, T::STRING);
                    let r_val = w.column(col_idx, col_ty);
                    let mut oracle =
                        w.call_flags("EQ_SYMBOL_LONG", flags, T::BOOLEAN, &[r_null, r_val]);
                    if is_sparse {
                        let m0 = w.column(mask_col, T::BOOLEAN);
                        let m1 = w.column(mask_col, T::BOOLEAN);
                        fast = w.call("AND", T::BOOLEAN, &[m0, fast]);
                        oracle = w.call("AND", T::BOOLEAN, &[m1, oracle]);
                    }
                    let f_root = w.roots.len();
                    w.root(fast);
                    let o_root = w.roots.len();
                    w.root(oracle);
                    pairs.push((f_root, o_root, col_ty, kind, flags, is_sparse));
                }
            }
        }
    }
    let program = shared(parse(&w, &tas).unwrap(), &tas);

    for tier in tiers() {
        let mut s = State::new(program.clone(), tier, tas.allocator()).unwrap();
        for len in [0usize, 1, 7, 8, 15, 16, 31, 32, 33, 63, 64, 65, 67] {
            let longs: Vec<i64> = long_vals.iter().copied().cycle().take(len).collect();
            let ints: Vec<i32> = int_vals.iter().copied().cycle().take(len).collect();
            let shorts: Vec<i16> = short_vals.iter().copied().cycle().take(len).collect();
            let bytes: Vec<i8> = byte_vals.iter().copied().cycle().take(len).collect();
            let null_strs_data: Vec<Bytes> = vec![None; len];
            let null_strs = Column::strings(&null_strs_data);
            let mask: Vec<u8> = (0..len).map(|i| (i % 5 == 2) as u8).collect();
            let columns = [
                fixed(T::LONG, &longs),
                fixed(T::DATE, &longs),
                fixed(T::TIMESTAMP_MICRO, &longs),
                fixed(T::TIMESTAMP_NANO, &longs),
                fixed(T::INT, &ints),
                fixed(T::SHORT, &shorts),
                fixed(T::BYTE, &bytes),
                null_strs.desc(),
                fixed(T::BOOLEAN, &mask),
            ];
            // SAFETY: columns outlive the evaluation.
            unsafe { s.evaluate(&columns, len) }.unwrap();
            let outputs = s.outputs();
            for &(f_root, o_root, col_ty, kind, flags, is_sparse) in &pairs {
                let got = values::<u8>(&outputs[f_root], len);
                let exp = values::<u8>(&outputs[o_root], len);
                assert_eq!(
                    got, exp,
                    "tier={tier:?} len={len} col_ty={col_ty:?} kind={kind} flags={flags} is_sparse={is_sparse}"
                );
            }
            // Also check explicit expected semantics on LONG (index 0: kind=0, IS NULL, dense)
            // and SHORT (no NULL -> IS NULL is always 0, IS NOT NULL is always 1).
            let long_is_null = values::<u8>(&outputs[0], len);
            let expected_long: Vec<u8> = longs.iter().map(|&v| (v == LONG_NULL) as u8).collect();
            assert_eq!(long_is_null, expected_long);
        }
    }

    // 2. Non-NULL constant strings (empty, valid numbers, LONG_NULL text, invalid text) MUST stay
    //    on `equal_long` and match exact Java `EqSymLong` semantics.
    let texts = [
        "",
        "0",
        "42",
        "-1",
        "-9223372036854775808",
        "9223372036854775807",
        "abc",
    ];
    let mut w2 = Writer::default();
    for &text in &texts {
        for flags in [0, flags::NEGATED] {
            let c = w2.constant(T::STRING, &utf16(text));
            let col = w2.column(0, T::LONG);
            let root = w2.call_flags("EQ_SYMBOL_LONG", flags, T::BOOLEAN, &[c, col]);
            w2.root(root);
        }
    }
    let p2 = shared(parse(&w2, &tas).unwrap(), &tas);
    for tier in tiers() {
        let mut s = State::new(p2.clone(), tier, tas.allocator()).unwrap();
        let columns = [fixed(T::LONG, &long_vals)];
        // SAFETY: columns outlive the evaluation.
        unsafe { s.evaluate(&columns, long_vals.len()) }.unwrap();
        let outputs = s.outputs();
        let mut idx = 0;
        for &text in &texts {
            let parsed = text.parse::<i64>().ok().filter(|&v| v != LONG_NULL);
            for flags in [0, flags::NEGATED] {
                let is_negated = flags != 0;
                let expected: Vec<u8> = long_vals
                    .iter()
                    .map(|&v| {
                        let is_eq = parsed.is_some_and(|p| p == v);
                        (is_eq ^ is_negated) as u8
                    })
                    .collect();
                assert_eq!(
                    values::<u8>(&outputs[idx], long_vals.len()),
                    expected,
                    "tier={tier:?} text={text:?} is_negated={is_negated}"
                );
                idx += 1;
            }
        }
    }

    // 3. Scalar LONG constant with constant NULL text -> scalar output.
    for &(val, expected_is_null) in &[(LONG_NULL, 1u8), (0, 0), (i64::MIN + 1, 0), (i64::MAX, 0)] {
        let mut w3 = Writer::default();
        let n = w3.null(T::STRING);
        let c = w3.long(val);
        let eq = w3.call("EQ_SYMBOL_LONG", T::BOOLEAN, &[n, c]);
        w3.root(eq);
        let n2 = w3.null(T::STRING);
        let c2 = w3.long(val);
        let ne = w3.call_flags("EQ_SYMBOL_LONG", flags::NEGATED, T::BOOLEAN, &[n2, c2]);
        w3.root(ne);
        let p3 = shared(parse(&w3, &tas).unwrap(), &tas);
        let mut s = State::new(p3, Tier::detect(), tas.allocator()).unwrap();
        // SAFETY: no columns.
        unsafe { s.evaluate(&[], 17) }.unwrap();
        assert_eq!(
            values::<u8>(&s.outputs()[0], 17),
            vec![expected_is_null; 17]
        );
        assert_eq!(
            values::<u8>(&s.outputs()[1], 17),
            vec![1 - expected_is_null; 17]
        );
    }

    // 4. Non-digit CHAR arg1 with constant NULL still propagates InconvertibleChar error.
    let mut w4 = Writer::default();
    let n = w4.null(T::STRING);
    let ch = w4.column(0, T::CHAR);
    let eq = w4.call("EQ_SYMBOL_LONG", T::BOOLEAN, &[n, ch]);
    w4.root(eq);
    let p4 = shared(parse(&w4, &tas).unwrap(), &tas);
    let mut s4 = State::new(p4, Tier::detect(), tas.allocator()).unwrap();
    let chars = [b'0' as u16, b'5' as u16, b'x' as u16, 0u16];
    let cols = [fixed(T::CHAR, &chars)];
    // SAFETY: cols outlive evaluation.
    unsafe { s4.evaluate(&cols, chars.len()) }.unwrap();
    let err_rows: Vec<u32> = s4.errors().iter().map(|e| e.row).collect();
    assert_eq!(err_rows, vec![2, 3]);
    let got = values::<u8>(&s4.outputs()[0], chars.len());
    assert_eq!(got[0], 0); // '0' -> 0 -> IS NULL is false
    assert_eq!(got[1], 0); // '5' -> 5 -> IS NULL is false
}

#[test]
fn eq_symbol_long_bind_arg0_null_ipv4_and_symbol_null_const() {
    use SqlType as T;

    let tas = TestAllocatorState::new();
    let long_vals: Vec<i64> = [LONG_NULL, i64::MIN + 1, -1, 0, 1, 42, i64::MAX]
        .into_iter()
        .cycle()
        .take(37)
        .collect();

    // 1. Bind-variable `arg 0` (`EQ_SYMBOL_LONG($0, col)`) mutated across re-executions on the
    //    same State (`NULL` -> `"42"` -> `""` -> `"-9223372036854775808"` -> `NULL`), both `=`
    //    and `!=`.
    let mut wb = Writer::default();
    let b0 = wb.bind(0, T::STRING);
    let c0 = wb.column(0, T::LONG);
    let r_eq = wb.call("EQ_SYMBOL_LONG", T::BOOLEAN, &[b0, c0]);
    wb.root(r_eq);
    let b1 = wb.bind(0, T::STRING);
    let c1 = wb.column(0, T::LONG);
    let r_ne = wb.call_flags("EQ_SYMBOL_LONG", flags::NEGATED, T::BOOLEAN, &[b1, c1]);
    wb.root(r_ne);
    let prog_b = shared(parse(&wb, &tas).unwrap(), &tas);
    let cols = [fixed(T::LONG, &long_vals)];
    let bind_inputs: [Option<&str>; 6] = [
        None,
        Some("42"),
        Some(""),
        Some("-1"),
        Some("-9223372036854775808"),
        None,
    ];
    for tier in tiers() {
        let mut st = SlottedState::new(State::new(prog_b.clone(), tier, tas.allocator()).unwrap());
        for &input in &bind_inputs {
            let encoded = input.map(utf16);
            st.bind_value(0, encoded.as_deref());
            // SAFETY: cols outlive evaluation.
            unsafe { st.evaluate(&cols, long_vals.len()) }.unwrap();
            let parsed = input.and_then(|s| s.parse::<i64>().ok().filter(|&v| v != LONG_NULL));
            let exp_eq: Vec<u8> = long_vals
                .iter()
                .map(|&v| {
                    let is_eq = match input {
                        None => v == LONG_NULL,
                        Some(_) => parsed.is_some_and(|p| p == v),
                    };
                    is_eq as u8
                })
                .collect();
            let exp_ne: Vec<u8> = exp_eq.iter().map(|&v| 1 - v).collect();
            assert_eq!(
                values::<u8>(&st.outputs()[0], long_vals.len()),
                exp_eq,
                "bind eq input={input:?} tier={tier:?}"
            );
            assert_eq!(
                values::<u8>(&st.outputs()[1], long_vals.len()),
                exp_ne,
                "bind ne input={input:?} tier={tier:?}"
            );
        }
    }

    // 2. Constant NULL `arg 0` with `arg 1` of type `SqlType::NULL`.
    for (kind, make_null) in [
        (
            "STRING_NULL",
            (|w: &mut Writer| w.null(T::STRING)) as fn(&mut Writer) -> u16,
        ),
        ("BARE_NULL", |w: &mut Writer| w.constant(T::NULL, &[0])),
    ] {
        let mut wn = Writer::default();
        let a0 = make_null(&mut wn);
        let b0 = wn.constant(T::NULL, &[0]);
        let r0 = wn.call("EQ_SYMBOL_LONG", T::BOOLEAN, &[a0, b0]);
        wn.root(r0);
        let a1 = make_null(&mut wn);
        let b1 = wn.constant(T::NULL, &[0]);
        let r1 = wn.call_flags("EQ_SYMBOL_LONG", flags::NEGATED, T::BOOLEAN, &[a1, b1]);
        wn.root(r1);
        let pn = shared(parse(&wn, &tas).unwrap(), &tas);
        let mut s = State::new(pn, Tier::detect(), tas.allocator()).unwrap();
        // SAFETY: no columns.
        unsafe { s.evaluate(&[], 9) }.unwrap();
        assert_eq!(
            values::<u8>(&s.outputs()[0], 9),
            vec![1u8; 9],
            "{kind} IS NULL"
        );
        assert_eq!(
            values::<u8>(&s.outputs()[1], 9),
            vec![0u8; 9],
            "{kind} IS NOT NULL"
        );
    }

    // 3. Constant NULL `arg 0` with `arg 1` of type `SqlType::IPV4`: converts via `IPV4 -> LONG`
    //    (sign-extending `i32` to `i64`, so no `IPV4` value becomes `LONG_NULL`, not even `0` or
    //    `i32::MIN`) and matches the per-row NULL STRING oracle identically.
    let ipv4_vals: [i32; 7] = [0, 1, 42, -1, i32::MIN, i32::MIN + 1, i32::MAX];
    let mut wi = Writer::default();
    for flags in [0, flags::NEGATED] {
        let n = wi.null(T::STRING);
        let ip = wi.column(0, T::IPV4);
        let fast = wi.call_flags("EQ_SYMBOL_LONG", flags, T::BOOLEAN, &[n, ip]);
        wi.root(fast);
        let rn = wi.column(1, T::STRING);
        let rip = wi.column(0, T::IPV4);
        let oracle = wi.call_flags("EQ_SYMBOL_LONG", flags, T::BOOLEAN, &[rn, rip]);
        wi.root(oracle);
    }
    let pi = shared(parse(&wi, &tas).unwrap(), &tas);
    let null_strs_data: Vec<Bytes> = vec![None; ipv4_vals.len()];
    let null_strs = Column::strings(&null_strs_data);
    let ipv4_cols = [fixed(T::IPV4, &ipv4_vals), null_strs.desc()];
    for tier in tiers() {
        let mut s = State::new(pi.clone(), tier, tas.allocator()).unwrap();
        // SAFETY: ipv4_cols outlive evaluation.
        unsafe { s.evaluate(&ipv4_cols, ipv4_vals.len()) }.unwrap();
        let out = s.outputs();
        assert_eq!(
            values::<u8>(&out[0], ipv4_vals.len()),
            vec![0u8; ipv4_vals.len()],
            "IPV4 IS NULL must be 0 for all values including 0 and i32::MIN"
        );
        assert_eq!(
            values::<u8>(&out[0], ipv4_vals.len()),
            values::<u8>(&out[1], ipv4_vals.len()),
        );
        assert_eq!(
            values::<u8>(&out[2], ipv4_vals.len()),
            vec![1u8; ipv4_vals.len()],
            "IPV4 IS NOT NULL must be 1 for all values"
        );
        assert_eq!(
            values::<u8>(&out[2], ipv4_vals.len()),
            values::<u8>(&out[3], ipv4_vals.len()),
        );
    }

    // 4. Constant `SYMBOL` NULL (`INT_NULL`) as `arg 0` with `LONG` column hits the vectorized
    //    `is_null_number` path without conversion.
    let mut ws = Writer::default();
    let sym_null_0 = ws.constant(T::SYMBOL, &INT_NULL.to_le_bytes());
    let col0 = ws.column(0, T::LONG);
    let r_eq = ws.call("EQ_SYMBOL_LONG", T::BOOLEAN, &[sym_null_0, col0]);
    ws.root(r_eq);
    let sym_null_1 = ws.constant(T::SYMBOL, &INT_NULL.to_le_bytes());
    let col1 = ws.column(0, T::LONG);
    let r_ne = ws.call_flags(
        "EQ_SYMBOL_LONG",
        flags::NEGATED,
        T::BOOLEAN,
        &[sym_null_1, col1],
    );
    ws.root(r_ne);
    let ps = parse(&ws, &tas).unwrap();
    // 2 roots x (2 leaves + 1 EQ_SYMBOL_LONG) = 6 instructions (no conversion!).
    assert_eq!(ps.instrs().len(), 6);
    let ps = shared(ps, &tas);
    let exp_eq: Vec<u8> = long_vals.iter().map(|&v| (v == LONG_NULL) as u8).collect();
    let exp_ne: Vec<u8> = exp_eq.iter().map(|&v| 1 - v).collect();
    for tier in tiers() {
        let mut s = State::new(ps.clone(), tier, tas.allocator()).unwrap();
        // SAFETY: cols outlive evaluation.
        unsafe { s.evaluate(&cols, long_vals.len()) }.unwrap();
        assert_eq!(values::<u8>(&s.outputs()[0], long_vals.len()), exp_eq);
        assert_eq!(values::<u8>(&s.outputs()[1], long_vals.len()), exp_ne);
    }
}
