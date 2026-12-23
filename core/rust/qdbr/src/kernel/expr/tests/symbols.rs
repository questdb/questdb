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
use crate::kernel::expr::output::Values;
use crate::kernel::expr::state::Options;
use crate::kernel::expr::symbols::{Symbols, SymbolsDesc, FLAG_UNIQUE, NO_GENERATION};
use crate::kernel::expr::view::{Encoding, Utf16, View};
use crate::kernel::simd::Isa;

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
fn distinct(count: usize) -> Vec<String> {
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
    let mut s = state(&probe(), &tas);
    s.set_bind(0, Some(&1i32.to_le_bytes())).unwrap();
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
    s.set_bind(0, Some(&(-1i32).to_le_bytes())).unwrap();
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
    let mut s = state(&probe(), &tas);
    s.set_bind(0, Some(&1i32.to_le_bytes())).unwrap();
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
