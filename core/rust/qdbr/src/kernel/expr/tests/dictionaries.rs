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

//! The dictionaries that the states of an execution share: a text has one key,
//! whichever state and whichever program computes it, and an expression over a
//! dictionary that grows, and whose keys have gaps, is that of the texts.

use super::layouts::{utf16, Bytes, Column};
use super::symbols::{distinct, read_symbols, Dictionary};
use super::*;
use crate::kernel::boundary::tests::failure;
use crate::kernel::boundary::FAILED;
use crate::kernel::dictionary::{Dictionary as Shared, Interner, GROUP};
use crate::kernel::expr::ffi::{
    qdb_expr_create_dictionaries, qdb_expr_create_dictionary, qdb_expr_create_program,
    qdb_expr_create_state, qdb_expr_destroy_dictionaries, qdb_expr_destroy_dictionary,
    qdb_expr_destroy_program, qdb_expr_destroy_state, qdb_expr_dictionary,
    qdb_expr_give_dictionary, qdb_expr_share_dictionaries, DictionariesHandle, DictionaryHandle,
    ProgramHandle,
};
use crate::kernel::expr::symbols::{Symbols, SymbolsDesc};
use crate::kernel::test_seed;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::collections::HashMap;

/// The cast to SYMBOL of the text of column 0, of type `ty`: a SYMBOL gets another
/// key than its own.
fn symbol(w: &mut Writer, ty: SqlType) -> u16 {
    let a = w.column(0, ty);
    let text = w.call("CAST", SqlType::STRING, &[a]);
    w.call("CAST", SqlType::SYMBOL, &[text])
}

/// A program whose root 0 casts column 0, of type `ty`, to SYMBOL, and whose root 1
/// is the length of the text.
fn cast(ty: SqlType) -> Writer {
    let mut w = Writer::default();
    let symbol = symbol(&mut w, ty);
    w.root(symbol);
    let a = w.column(0, ty);
    let name = match ty {
        SqlType::SYMBOL => "LENGTH_SYMBOL",
        _ => "LENGTH_STR",
    };
    let length = w.call(name, SqlType::INT, &[a]);
    w.root(length);
    w
}

fn created<T>(address: i64) -> *mut T {
    assert_ne!(address, FAILED, "{:?}", failure());
    address as *mut T
}

#[test]
fn the_programs_of_an_execution_share_a_dictionary() {
    const THREADS: usize = 6;
    const BATCHES: usize = 60;
    let tas = TestAllocatorState::new();
    let seed = test_seed();
    let texts = distinct(5_000);
    // the texts of a SYMBOL column, whose own keys run the other way
    let reversed: Vec<String> = texts.iter().rev().cloned().collect();
    let own = Dictionary::new(&reversed, 1);
    let allocator = tas.allocator();
    let programs: Vec<i64> = [SqlType::STRING, SqlType::SYMBOL]
        .into_iter()
        .map(|ty| {
            let bytes = cast(ty).bytes();
            let len = bytes.len() as i32;
            let program = qdb_expr_create_program(&allocator, bytes.as_ptr(), len);
            created::<ProgramHandle>(program) as i64
        })
        .collect();
    let common: *mut DictionaryHandle = created(qdb_expr_create_dictionary(&allocator));
    let dictionaries: Vec<i64> = programs
        .iter()
        .map(|&program| {
            let dictionaries = qdb_expr_create_dictionaries(program as _, &allocator);
            let dictionaries: *mut DictionariesHandle = created(dictionaries);
            assert_ne!(
                qdb_expr_dictionary(dictionaries, 0),
                0,
                "the cast has a dictionary"
            );
            assert_eq!(qdb_expr_dictionary(dictionaries, 1), 0);
            assert_eq!(qdb_expr_give_dictionary(dictionaries, 1, common), FAILED);
            assert_eq!(
                failure().0,
                "native expression: root 1 is no cast to SYMBOL"
            );
            assert_eq!(qdb_expr_give_dictionary(dictionaries, 0, common), 0);
            // nothing changes the dictionaries that a state uses
            let state: *mut State = created(qdb_expr_create_state(program as _, &allocator));
            assert_eq!(qdb_expr_share_dictionaries(state, dictionaries), 0);
            assert_eq!(qdb_expr_give_dictionary(dictionaries, 0, common), FAILED);
            assert_eq!(
                failure().0,
                "native expression: the dictionaries are in use"
            );
            qdb_expr_destroy_state(state);
            dictionaries as i64
        })
        .collect();
    // the dictionary lives as long as those that have it
    qdb_expr_destroy_dictionary(common);

    let run = |thread: usize| -> Vec<(i32, Option<usize>)> {
        let mut rnd = StdRng::seed_from_u64(seed ^ thread as u64);
        let is_symbol = thread % 2 == 1;
        let program = programs[is_symbol as usize] as *const ProgramHandle;
        let dictionaries = dictionaries[is_symbol as usize] as *mut DictionariesHandle;
        let state: *mut State = created(qdb_expr_create_state(program, &allocator));
        assert_eq!(qdb_expr_share_dictionaries(state, dictionaries), 0);
        // SAFETY: only this thread uses the state.
        let s = unsafe { &mut *state };
        s.open().unwrap();
        let mut keys = Vec::new();
        for _ in 0..BATCHES {
            let rows = rnd.random_range(1..700);
            let ids: Vec<Option<usize>> = (0..rows)
                .map(|_| (!rnd.random_bool(0.1)).then(|| rnd.random_range(0..texts.len())))
                .collect();
            let strings: Vec<Bytes> = ids
                .iter()
                .map(|id| id.map(|id| utf16(&texts[id])))
                .collect();
            let own_keys: Vec<i32> = ids
                .iter()
                .map(|id| id.map_or(INT_NULL, |id| (texts.len() - 1 - id) as i32))
                .collect();
            let column = Column::strings(&strings);
            let desc = if is_symbol {
                own.column(&own_keys)
            } else {
                column.desc()
            };
            // SAFETY: the column outlives the evaluation.
            unsafe { s.evaluate(&[desc], rows) }.unwrap();
            let (batch, read) = read_symbols(&s.outputs()[0], rows);
            assert_eq!(read, strings);
            let lengths: Vec<i32> = strings
                .iter()
                .map(|text| text.as_ref().map_or(-1, |text| text.len() as i32 / 2))
                .collect();
            assert_eq!(values::<i32>(&s.outputs()[1], rows), lengths);
            keys.extend(batch.into_iter().zip(ids));
        }
        qdb_expr_destroy_state(state);
        keys
    };
    let results: Vec<_> = std::thread::scope(|scope| {
        let run = &run;
        let threads: Vec<_> = (0..THREADS).map(|t| scope.spawn(move || run(t))).collect();
        threads.into_iter().map(|t| t.join().unwrap()).collect()
    });
    let mut key_of: HashMap<usize, i32> = HashMap::new();
    let mut text_of: HashMap<i32, usize> = HashMap::new();
    for (key, id) in results.into_iter().flatten() {
        let Some(id) = id else {
            assert_eq!(key, INT_NULL);
            continue;
        };
        assert_eq!(*key_of.entry(id).or_insert(key), key, "a text has two keys");
        assert_eq!(*text_of.entry(key).or_insert(id), id, "a key has two texts");
    }
    assert!(key_of.len() > texts.len() / 2);
    // both programs describe the same dictionary
    let descs: Vec<SymbolsDesc> = dictionaries
        .iter()
        // SAFETY: the dictionaries live.
        .map(|&d| unsafe { *(qdb_expr_dictionary(d as _, 0) as *const SymbolsDesc) })
        .collect();
    assert_eq!(descs[0], descs[1]);
    for &d in &dictionaries {
        qdb_expr_destroy_dictionaries(d as *mut _);
    }
    for &program in &programs {
        qdb_expr_destroy_program(program as *mut _);
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// A dictionary that two hands fill, so that their blocks of keys leave gaps, and
/// the text of each key as a model holds it.
struct Growing {
    hands: Vec<Interner>,
    texts: HashMap<i32, String>,
    keys: Vec<i32>,
    desc: Box<SymbolsDesc>,
}

impl Growing {
    fn new(tas: &TestAllocatorState) -> Self {
        let shared = Shared::new(&tas.allocator()).unwrap();
        Self {
            desc: Box::new(SymbolsDesc::of(&shared)),
            hands: vec![
                Interner::new(Arc::clone(&shared)),
                Interner::new(Arc::clone(&shared)),
            ],
            texts: HashMap::new(),
            keys: vec![INT_NULL],
        }
    }

    fn add(&mut self, text: &str, hand: usize) {
        let key = self.hands[hand].intern(&utf16(text)).unwrap();
        if self.texts.insert(key, text.to_string()).is_none() {
            self.keys.push(key);
        }
    }

    fn column(&self, keys: &[i32]) -> ColumnDesc {
        ColumnDesc {
            symbols: &raw const *self.desc as u64,
            ..fixed(SqlType::SYMBOL, keys)
        }
    }

    fn draw(&self, rnd: &mut StdRng, rows: usize) -> Vec<i32> {
        (0..rows)
            .map(|_| self.keys[rnd.random_range(0..self.keys.len())])
            .collect()
    }
}

/// What a state keeps per key holds for keys that get their texts later, and for a
/// dictionary that grows, in which another thread leaves keys without a text.
#[test]
fn a_table_of_keys_follows_a_dictionary_with_gaps() {
    let tas = TestAllocatorState::new();
    let mut rnd = StdRng::seed_from_u64(test_seed());
    let mut w = Writer::default();
    let a = w.column(0, SqlType::SYMBOL);
    let length = w.call("LENGTH_SYMBOL", SqlType::INT, &[a]);
    w.root(length);
    let symbol = symbol(&mut w, SqlType::SYMBOL);
    w.root(symbol);
    let mut s = state(&w, &tas);
    let mut growing = Growing::new(&tas);
    let mut key_of: HashMap<String, i32> = HashMap::new();
    let mut names = 0;
    for _ in 0..200 {
        for _ in 0..rnd.random_range(0..3 * GROUP / 2) {
            names += 1;
            growing.add(
                &format!("{}{names}", "x".repeat(names % 7)),
                rnd.random_range(0..2),
            );
        }
        let rows = rnd.random_range(1..1_500);
        let keys = growing.draw(&mut rnd, rows);
        // SAFETY: the column outlives the evaluation.
        unsafe { s.evaluate(&[growing.column(&keys)], rows) }.unwrap();
        let texts: Vec<Option<&String>> = keys.iter().map(|key| growing.texts.get(key)).collect();
        let lengths: Vec<i32> = texts
            .iter()
            .map(|text| text.map_or(-1, |text| text.len() as i32))
            .collect();
        assert_eq!(values::<i32>(&s.outputs()[0], rows), lengths);
        let (computed, read) = read_symbols(&s.outputs()[1], rows);
        let expected: Vec<Bytes> = texts.iter().map(|text| text.map(|t| utf16(t))).collect();
        assert_eq!(read, expected);
        for (text, key) in texts.into_iter().zip(computed) {
            let expected = text.map_or(INT_NULL, |text| *key_of.entry(text.clone()).or_insert(key));
            assert_eq!(key, expected);
        }
    }
    assert!(names > 5_000);
}

/// Two columns of different dictionaries, either of which may grow, compare by the
/// keys of one, which the state translates once.
#[test]
fn symbols_of_two_growing_dictionaries_compare_by_their_texts() {
    let tas = TestAllocatorState::new();
    let mut rnd = StdRng::seed_from_u64(test_seed());
    for flags in [0, flags::NEGATED] {
        let mut w = Writer::default();
        let args = [w.column(0, SqlType::SYMBOL), w.column(1, SqlType::SYMBOL)];
        let equal = w.call_flags("EQ_SYMBOL", flags, SqlType::BOOLEAN, &args);
        w.root(equal);
        let mut s = state(&w, &tas);
        let texts = distinct(3_000);
        let fixed_texts: Vec<String> = texts.iter().step_by(3).cloned().collect();
        let own = Dictionary::new(&fixed_texts, 1);
        let mut growing = [Growing::new(&tas), Growing::new(&tas)];
        for round in 0..300 {
            for growing in &mut growing {
                for _ in 0..rnd.random_range(0..12) {
                    growing.add(
                        &texts[rnd.random_range(0..texts.len())],
                        rnd.random_range(0..2),
                    );
                }
            }
            // few rows at first, so that the state reads texts before it translates
            let rows = rnd.random_range(1..if round < 20 { 4 } else { 900 });
            let own_keys: Vec<i32> = (0..rows)
                .map(|_| rnd.random_range(-1..fixed_texts.len() as i32))
                .map(|key| if key < 0 { INT_NULL } else { key })
                .collect();
            let keys = [
                growing[0].draw(&mut rnd, rows),
                growing[1].draw(&mut rnd, rows),
            ];
            let sides = [
                (
                    own.column(&own_keys),
                    texts_of(&own_keys, |key| fixed_texts.get(key as usize)),
                ),
                (
                    growing[0].column(&keys[0]),
                    texts_of(&keys[0], |key| growing[0].texts.get(&key)),
                ),
                (
                    growing[1].column(&keys[1]),
                    texts_of(&keys[1], |key| growing[1].texts.get(&key)),
                ),
            ];
            // a pair of dictionaries for some rounds, so that a translation lasts and ends
            let (left, right) = [(0, 1), (1, 2), (2, 1), (1, 0)][round / 40 % 4];
            let expected: Vec<u8> = sides[left]
                .1
                .iter()
                .zip(&sides[right].1)
                .map(|(a, b)| ((a == b) == (flags == 0)) as u8)
                .collect();
            let actual = evaluate::<u8>(&mut s, &[sides[left].0, sides[right].0], rows);
            let wrong = (0..rows).find(|&row| actual[0][row] != expected[row]);
            let shown = wrong.map(|row| (row, sides[left].1[row], sides[right].1[row]));
            assert_eq!(shown, None, "round {round}");
        }
    }
}

fn texts_of<'a>(keys: &[i32], text: impl Fn(i32) -> Option<&'a String>) -> Vec<Option<&'a String>> {
    keys.iter().map(|&key| text(key)).collect()
}

/// A query without memory for the dictionary of a cast learns which cast it is.
#[test]
fn a_dictionary_past_the_limit_blames_its_cast() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let a = w.column(0, SqlType::STRING);
    w.position = 17;
    let symbol = w.call("CAST", SqlType::SYMBOL, &[a]);
    w.root(symbol);
    let mut s = state(&w, &tas);
    let strings: Vec<Bytes> = (0..2_000)
        .map(|i| Some(utf16(&format!("text {i}"))))
        .collect();
    let column = Column::strings(&strings);
    // room for the values of the batch, but not for the dictionary
    // SAFETY: the column outlives the evaluation.
    unsafe { s.evaluate(&[column.desc()], 1) }.unwrap();
    tas.set_mem_rss_limit(tas.rss_mem_used() + 42_000);
    // SAFETY: as above.
    let error = unsafe { s.evaluate(&[column.desc()], 2_000) }.unwrap_err();
    assert!(error.is_out_of_memory(), "{error}");
    assert_eq!(error.position(), 17);
}

/// A description says nothing of a dictionary that threads share but where it is.
#[test]
fn a_shared_dictionary_reads_through_its_address_alone() {
    let tas = TestAllocatorState::new();
    let mut growing = Growing::new(&tas);
    growing.add("a", 0);
    growing.add("b", 1);
    // SAFETY: the dictionary lives.
    let symbols = unsafe { Symbols::at(&raw const *growing.desc as u64) }
        .unwrap()
        .unwrap();
    assert!(symbols.is_shared() && symbols.is_unique() && symbols.is_stable());
    assert!(symbols.count() as usize > GROUP);
    // SAFETY: as above.
    let has_text: Vec<bool> = [0, 1, GROUP as i32]
        .iter()
        .map(|&key| unsafe { symbols.has_text(key) })
        .collect();
    assert_eq!(has_text, [true, false, true]);
    assert!(Symbols::new(*growing.desc).is_err());
}
