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

//! The aggregates whose states grow: texts, arrays, sets, lists, histograms and sketches.

use super::{is_equal, mixed, tiers, Bench, Checks, Column, Groups, Outcome, ROWS};
use crate::allocator::TestAllocatorState;
use crate::kernel::agg::create::{aggregate, Call, Function};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::types::{Bool, Byte, Ipv4, Long256, Short, Uuid, Views};
use crate::kernel::agg::Aggregate;
use crate::kernel::error::KernelErrorKind;
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::array::{self, count, to_int};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::expr::view::{Utf16, Utf8, View};
use crate::kernel::fixtures::Dictionary;
use crate::kernel::simd::Tier;
use rand::rngs::StdRng;
use rand::seq::IndexedRandom;
use rand::{RngExt, SeedableRng};
use std::collections::{BTreeSet, HashSet};

/// The aggregate `function` over arguments of the types `args`.
fn create(
    function: Function,
    args: &[SqlType],
    result: SqlType,
    params: &[i64],
) -> Box<dyn Aggregate> {
    create_on(Tier::detect(), function, args, result, params)
}

fn create_on(
    tier: Tier,
    function: Function,
    args: &[SqlType],
    result: SqlType,
    params: &[i64],
) -> Box<dyn Aggregate> {
    let tas = TestAllocatorState::new();
    let call = Call {
        function,
        args,
        result,
        params,
        allocator: &tas.allocator(),
    };
    let made = aggregate::<Views>(&call, tier).unwrap();
    assert!(made.grows());
    // the allocator lives as long as the test
    std::mem::forget(tas);
    made
}

fn bits(value: f64) -> i64 {
    value.to_bits() as i64
}

/// The order tokens of `rows` rows: each its own, in no order.
fn tokens(rng: &mut StdRng, rows: usize) -> Vec<i64> {
    let mut tokens: Vec<i64> = (0..rows as i64).map(|row| row * 3 - 50).collect();
    for row in (1..rows).rev() {
        tokens.swap(row, rng.random_range(0..=row));
    }
    tokens
}

/// Texts of the encodings, and NULL.
struct Texts {
    texts: Vec<Option<String>>,
    units: Vec<Vec<[u8; 2]>>,
}

const TEXTS: [Option<&str>; 12] = [
    None,
    Some(""),
    Some("a"),
    Some("b"),
    Some("abcd"),
    Some("abce"),
    Some("abcdefgh"),
    Some("abcdefghi, longer than a view has room for"),
    Some("\u{e9}"),
    Some("a\u{20ac}"),
    Some("\u{10348}"),
    Some("\u{ff5e}"),
];

impl Texts {
    fn new(texts: Vec<Option<String>>) -> Self {
        let units = |text: &Option<String>| {
            let units = text.iter().flat_map(|text| text.encode_utf16());
            units.map(|unit| unit.to_le_bytes()).collect()
        };
        Self { units: texts.iter().map(units).collect(), texts }
    }

    fn random(rng: &mut StdRng, rows: usize) -> Self {
        let specials: Vec<Option<String>> =
            TEXTS.iter().map(|text| text.map(String::from)).collect();
        let texts: Vec<usize> = (0..rows)
            .map(|_| rng.random_range(0..specials.len() + 20))
            .collect();
        let text_of = |&index: &usize| match specials.get(index) {
            Some(text) => text.clone(),
            None => Some(format!("{}{}", "text ".repeat(index % 4), index)),
        };
        Self::new(texts.iter().map(text_of).collect())
    }

    fn views(&self, ty: SqlType) -> Vec<View> {
        let view = |(text, units): (&Option<String>, &Vec<[u8; 2]>)| match text {
            None => View::NULL,
            Some(text) if ty == SqlType::VARCHAR => {
                View::text::<Utf8>(text.as_bytes(), text.is_ascii()).unwrap()
            }
            Some(_) => View::text::<Utf16>(units, false).unwrap(),
        };
        self.texts.iter().zip(&self.units).map(view).collect()
    }
}

/// The bytes of `text` in the encoding of `ty`.
fn encoded(text: &str, ty: SqlType) -> Vec<u8> {
    match ty == SqlType::VARCHAR {
        true => text.as_bytes().to_vec(),
        false => text
            .encode_utf16()
            .flat_map(|unit| unit.to_le_bytes())
            .collect(),
    }
}

fn text_outcome(text: Option<&str>, ty: SqlType) -> Outcome {
    text.map_or(Outcome::Null, |text| Outcome::Bytes(encoded(text, ty)))
}

const TEXT_TYPES: [SqlType; 2] = [SqlType::VARCHAR, SqlType::STRING];

/// Checks an aggregate of texts and tokens against `expected` of the texts of a group in
/// the order of their rows.
fn check_texts(
    function: Function,
    params: &[i64],
    result: impl Fn(SqlType) -> SqlType,
    expected: impl Fn(&[Option<&str>], SqlType) -> Outcome,
) {
    let mut bench = Bench::new();
    for ty in TEXT_TYPES {
        let aggregate = create(function, &[ty], result(ty), params);
        for rows in ROWS {
            let texts = Texts::random(&mut bench.rng, rows);
            let tokens = tokens(&mut bench.rng, rows);
            let checks = Checks {
                name: format!("{function:?} of {rows} values of {ty}"),
                aggregate: &*aggregate,
                columns: vec![Column::of(&texts.views(ty)), Column::of(&tokens)],
                result: result(ty),
                is_ordered: false,
                merges: true,
            };
            let expected = |rows: &[usize]| {
                let mut rows = rows.to_vec();
                rows.sort_by_key(|&row| tokens[row]);
                let texts: Vec<Option<&str>> = rows
                    .iter()
                    .map(|&row| texts.texts[row].as_deref())
                    .collect();
                expected(&texts, ty)
            };
            // a token that rows share is none of theirs
            bench.check_shared(&checks, &expected, &is_equal, &[0]);
        }
    }
}

#[test]
fn texts_by_their_rows() {
    let result = |ty| ty;
    check_texts(Function::First, &[], result, |texts, ty| {
        text_outcome(texts.first().copied().flatten(), ty)
    });
    check_texts(Function::Last, &[], result, |texts, ty| {
        text_outcome(texts.last().copied().flatten(), ty)
    });
    check_texts(Function::FirstNotNull, &[], result, |texts, ty| {
        text_outcome(texts.iter().copied().flatten().next(), ty)
    });
    check_texts(Function::LastNotNull, &[], result, |texts, ty| {
        text_outcome(texts.iter().copied().flatten().last(), ty)
    });
}

#[test]
fn least_and_greatest_texts() {
    // STRING values order by their units, among which surrogates are less than U+FF5E
    let units = |text: &&str| text.encode_utf16().collect::<Vec<u16>>();
    check_texts(
        Function::Max,
        &[],
        |ty| ty,
        |texts, ty| {
            let texts = texts.iter().copied().flatten();
            text_outcome(
                match ty == SqlType::VARCHAR {
                    true => texts.max(),
                    false => texts.max_by_key(units),
                },
                ty,
            )
        },
    );
    check_texts(
        Function::Min,
        &[],
        |ty| ty,
        |texts, ty| {
            let texts = texts.iter().copied().flatten();
            text_outcome(
                match ty == SqlType::VARCHAR {
                    true => texts.min(),
                    false => texts.min_by_key(units),
                },
                ty,
            )
        },
    );
}

/// Two texts of any length up to three words that differ at one place, or in their lengths:
/// in the prefix of the view, in a whole word, or in the last word, which overlaps the one
/// before.
#[test]
fn texts_order_by_the_first_difference() {
    let bench = Bench::new();
    for ty in TEXT_TYPES {
        for tier in tiers() {
            let extremes = [Function::Min, Function::Max]
                .map(|function| create_on(tier, function, &[ty], ty, &[]));
            for len in 0..=24 {
                let text = "m".repeat(len);
                let mut others = vec![format!("{text}\0"), format!("{text}m"), text.clone()];
                for place in 0..len {
                    for unit in ["\0", "l", "n", "\u{7f}"] {
                        // what comes after the first difference must not matter
                        let rest = ["m", "z"].map(|rest| rest.repeat(len - place - 1));
                        others.extend(rest.map(|rest| text[..place].to_string() + unit + &rest));
                    }
                }
                for other in others {
                    let least = text.as_str().min(&other);
                    let greatest = text.as_str().max(&other);
                    let pair = Texts::new(vec![Some(text.clone()), Some(other.clone())]);
                    let columns = [Column::of(&pair.views(ty)), Column::of(&[0i64, 1])];
                    let args = bench.vectors(&columns);
                    for (aggregate, expected) in extremes.iter().zip([least, greatest]) {
                        let checks = Checks {
                            name: String::new(),
                            aggregate: &**aggregate,
                            columns: vec![],
                            result: ty,
                            is_ordered: false,
                            merges: false,
                        };
                        let mut heap = Heap::new(bench.tas.allocator());
                        let mut groups = Groups::new(&**aggregate, 3, 0);
                        // both orders of the rows, and both in one call
                        for (group, rows) in [(0, &[0, 1][..]), (1, &[1, 0])] {
                            for row in rows {
                                let bases = groups.bases(&[group]);
                                aggregate
                                    .update(
                                        &args,
                                        Sel::Rows(&[*row]),
                                        groups.states(&bases),
                                        &mut heap,
                                    )
                                    .unwrap();
                            }
                        }
                        aggregate
                            .update_all(&args, Sel::All(2), groups.state(2), &mut heap)
                            .unwrap();
                        let bases = groups.bases(&[0, 1, 2]);
                        for result in bench.results(&checks, groups.states(&bases), &mut heap) {
                            assert_eq!(
                                result,
                                text_outcome(Some(expected), ty),
                                "{text:?} and {other:?} of {ty}"
                            );
                        }
                    }
                }
            }
        }
    }
}

/// The groups borrow the texts of a batch while it runs and own them after it, however many
/// there are.
#[test]
fn groups_own_their_texts_after_a_batch() {
    let bench = Bench::new();
    let ty = SqlType::VARCHAR;
    let functions = [
        Function::First,
        Function::Last,
        Function::FirstNotNull,
        Function::LastNotNull,
        Function::Min,
        Function::Max,
    ];
    for function in functions {
        let aggregate = create(function, &[ty], ty, &[]);
        for count in [1, 255, 256, 257, 512, 900] {
            // two texts of each group, of which the second is less and comes first
            let text = |row: usize| {
                let (group, is_second) = (row % count, row >= count);
                format!("the text number {} of group {group}", 1 - is_second as u8)
            };
            let mut texts: Vec<Vec<u8>> = (0..2 * count).map(|row| text(row).into()).collect();
            let views: Vec<View> = texts
                .iter()
                .map(|text| View::text::<Utf8>(text, true).unwrap())
                .collect();
            let tokens: Vec<i64> = (0..2 * count as i64).rev().collect();
            let columns = [Column::of(&views), Column::of(&tokens)];
            let args = bench.vectors(&columns);
            let mut heap = Heap::new(bench.tas.allocator());
            let mut groups = Groups::new(&*aggregate, count, 0);
            let places: Vec<usize> = (0..2 * count).map(|row| row % count).collect();
            let bases = groups.bases(&places);
            aggregate
                .update(&args, Sel::All(2 * count), groups.states(&bases), &mut heap)
                .unwrap();
            texts.iter_mut().for_each(|text| text.fill(b'?'));
            let checks = Checks {
                name: String::new(),
                aggregate: &*aggregate,
                columns: vec![],
                result: ty,
                is_ordered: false,
                merges: false,
            };
            let bases = groups.bases(&places[..count]);
            let results = bench.results(&checks, groups.states(&bases), &mut heap);
            for (group, result) in results.iter().enumerate() {
                let is_second = matches!(
                    function,
                    Function::First | Function::FirstNotNull | Function::Min
                );
                let expected = text(group + if is_second { count } else { 0 });
                let expected = text_outcome(Some(&expected), ty);
                assert_eq!(*result, expected, "{function:?}, {count} groups");
            }
        }
    }
}

#[test]
fn joined_texts() {
    for delimiter in [",", "\u{ff5e}"] {
        let unit = delimiter.encode_utf16().next().unwrap();
        let joined = |texts: &[&str], ty: SqlType| {
            // UTF-8 takes the low byte alone, as a character of 7 bits needs no more
            if ty == SqlType::VARCHAR && !delimiter.is_ascii() {
                let bytes: Vec<Vec<u8>> =
                    texts.iter().map(|text| text.as_bytes().to_vec()).collect();
                return Outcome::Bytes(bytes.join(&(unit as u8)));
            }
            text_outcome(Some(&texts.join(delimiter)), ty)
        };
        let params = [unit as i64, i64::MAX];
        check_texts(
            Function::StringAgg,
            &params,
            |ty| ty,
            |texts, ty| {
                let texts: Vec<&str> = texts.iter().copied().flatten().collect();
                if texts.is_empty() {
                    Outcome::Null
                } else {
                    joined(&texts, ty)
                }
            },
        );
        check_texts(
            Function::StringDistinctAgg,
            &params[..1],
            |ty| ty,
            |texts, ty| {
                let mut seen = HashSet::new();
                let mut texts: Vec<&str> = texts.iter().copied().flatten().collect();
                texts.retain(|text| seen.insert(*text));
                if texts.is_empty() {
                    Outcome::Null
                } else {
                    joined(&texts, ty)
                }
            },
        );
    }
}

/// Functions read a VARCHAR flagged as ASCII a byte per character, so the flag decides what
/// they make of a delimiter that is none.
#[test]
fn joined_texts_tell_whether_they_are_ascii() {
    let bench = Bench::new();
    let comma = ',' as i64;
    let wide = 0xa7;
    let all = Function::StringAgg;
    let distinct = Function::StringDistinctAgg;
    for (function, ty, delimiter, text, expected) in [
        (all, SqlType::VARCHAR, comma, "b", true),
        (all, SqlType::VARCHAR, comma, "\u{e9}", false),
        (all, SqlType::VARCHAR, wide, "b", false),
        (all, SqlType::STRING, comma, "b", true),
        (all, SqlType::STRING, comma, "\u{e9}", false),
        (all, SqlType::STRING, wide, "b", false),
        (distinct, SqlType::VARCHAR, comma, "b", true),
        (distinct, SqlType::VARCHAR, comma, "\u{e9}", false),
        (distinct, SqlType::VARCHAR, wide, "b", true),
        (distinct, SqlType::STRING, comma, "b", true),
        (distinct, SqlType::STRING, comma, "\u{e9}", false),
        (distinct, SqlType::STRING, wide, "b", false),
    ] {
        let params = [delimiter, i64::MAX];
        let params = &params[..if function == all { 2 } else { 1 }];
        let aggregate = create(function, &[ty], ty, params);
        let units: Vec<Vec<[u8; 2]>> = ["a", text]
            .into_iter()
            .map(|s| s.encode_utf16().map(u16::to_le_bytes).collect())
            .collect();
        let views: Vec<View> = ["a", text]
            .into_iter()
            .zip(&units)
            .map(|(s, units)| match ty == SqlType::VARCHAR {
                true => View::text::<Utf8>(s.as_bytes(), s.is_ascii()).unwrap(),
                false => View::text::<Utf16>(units, s.is_ascii()).unwrap(),
            })
            .collect();
        let columns = [Column::of(&views), Column::of(&[0i64, 1])];
        let mut heap = Heap::new(bench.tas.allocator());
        let mut groups = Groups::new(&*aggregate, 1, 0);
        aggregate
            .update_all(
                &bench.vectors(&columns),
                Sel::All(2),
                groups.state(0),
                &mut heap,
            )
            .unwrap();
        let mut out = OwnedVector::new(size_of::<View>(), bench.tas.allocator());
        let mut errors = CellErrors::new(bench.tas.allocator());
        let bases = groups.bases(&[0]);
        aggregate
            .finish(groups.states(&bases), &mut out, &mut heap, &mut errors)
            .unwrap();
        let is_ascii = out.values::<View>().unwrap()[0].is_ascii();
        assert_eq!(
            is_ascii, expected,
            "{function:?} of a and {text}, {ty:?}, {params:?}"
        );
    }
}

#[test]
fn distinct_texts() {
    check_texts(
        Function::CountDistinct,
        &[],
        |_| SqlType::LONG,
        |texts, _| {
            let texts: HashSet<&str> = texts.iter().copied().flatten().collect();
            Outcome::of(texts.len() as i64)
        },
    );
}

#[test]
fn joined_symbols() {
    let mut bench = Bench::new();
    let ty = SqlType::SYMBOL;
    let aggregate = create(
        Function::StringDistinctAgg,
        &[ty],
        SqlType::STRING,
        &[';' as i64],
    );
    let checks = Checks {
        name: "symbols".to_string(),
        aggregate: &*aggregate,
        columns: vec![],
        result: SqlType::STRING,
        is_ordered: false,
        merges: false,
    };
    let mut heap = Heap::new(bench.tas.allocator());
    let mut groups = super::Groups::new(&*aggregate, 3, 0);
    // the texts of each group so far, in the order of their rows
    let mut expected: [Vec<String>; 2] = Default::default();
    // the second round has a dictionary that gives the keys of the first one to other texts
    for round in 0..2 {
        let texts: Vec<String> = (0..40)
            .map(|key| format!("s{round}{}", "y".repeat(key)))
            .collect();
        let units = |text: &String| text.encode_utf16().flat_map(u16::to_le_bytes).collect();
        let dictionary = Dictionary::new(texts.iter().map(units).collect(), round + 1);
        let rows: Vec<i32> = mixed(&mut bench.rng, 900, &[i32::MIN], |rng| {
            rng.random_range(0..40)
        });
        let tokens: Vec<i64> = tokens(&mut bench.rng, rows.len())
            .iter()
            .map(|token| token + round * 1_000_000)
            .collect();
        let columns = [Column::of(&rows), Column::of(&tokens)];
        let mut args = bench.vectors(&columns);
        // SAFETY: the dictionary lives until the end of the round.
        args[0].set_symbols(unsafe { Symbols::at(dictionary.address()) }.unwrap());
        let of_row: Vec<usize> = (0..rows.len()).map(|row| row % 2).collect();
        let bases = groups.bases(&of_row);
        aggregate
            .update(
                &args,
                Sel::All(rows.len()),
                groups.states(&bases),
                &mut heap,
            )
            .unwrap();
        for (group, expected) in expected.iter_mut().enumerate() {
            let mut of_group: Vec<usize> = (0..rows.len())
                .filter(|&row| row % 2 == group && rows[row] != i32::MIN)
                .collect();
            of_group.sort_by_key(|&row| tokens[row]);
            let mut seen = HashSet::new();
            let new = of_group.iter().filter(|&&row| seen.insert(rows[row]));
            expected.extend(new.map(|&row| texts[rows[row] as usize].clone()));
        }
        let bases = groups.bases(&[0, 1, 2]);
        let results = bench.results(&checks, groups.states(&bases), &mut heap);
        for (result, expected) in results.iter().zip(&expected) {
            assert_eq!(
                *result,
                text_outcome(Some(&expected.join(";")), SqlType::STRING)
            );
        }
        assert_eq!(results[2], Outcome::Null);
    }
}

#[test]
fn a_joined_text_has_a_limit() {
    let bench = Bench::new();
    let aggregate = create(
        Function::StringAgg,
        &[SqlType::STRING],
        SqlType::STRING,
        &[',' as i64, 10],
    );
    let texts = Texts::new(vec![
        Some("ab".to_string()),
        Some("cd".to_string()),
        Some(String::new()),
    ]);
    let columns = [
        Column::of(&texts.views(SqlType::STRING)),
        Column::of(&[0i64, 1, 2]),
    ];
    let args = bench.vectors(&columns);
    let mut heap = Heap::new(bench.tas.allocator());
    let mut groups = super::Groups::new(&*aggregate, 1, 0);
    // 2 texts of 4 bytes and a delimiter of 2
    aggregate
        .update_all(&args, Sel::Rows(&[0, 1]), groups.state(0), &mut heap)
        .unwrap();
    let error = aggregate
        .update_all(&args, Sel::Rows(&[2]), groups.state(0), &mut heap)
        .unwrap_err();
    assert!(matches!(error.kind(), KernelErrorKind::Query));
    assert_eq!(
        error.message(),
        "string_agg() result exceeds max size of 10 bytes"
    );
}

/// Each heap counts the texts that it got, and a merge adds the delimiter between two groups and
/// nothing else, so that the sum is what the results take.
#[test]
fn the_heaps_count_the_joined_texts() {
    let bench = Bench::new();
    let texts = ["ab", "cd", "ef"].map(|text| Some(text.to_string()));
    let texts = Texts::new(texts.to_vec());
    let columns = [
        Column::of(&texts.views(SqlType::STRING)),
        Column::of(&[0i64, 1, 2]),
    ];
    let args = bench.vectors(&columns);
    for (max, is_refused) in [(16, false), (15, true)] {
        let aggregate = create(
            Function::StringAgg,
            &[SqlType::STRING],
            SqlType::STRING,
            &[',' as i64, max],
        );
        let mut heaps = [0, 1].map(|_| Heap::new(bench.tas.allocator()));
        let mut groups = super::Groups::new(&*aggregate, 2, 0);
        for (group, rows) in [(0, &[0, 1][..]), (1, &[2])] {
            let heap = &mut heaps[group];
            aggregate
                .update_all(&args, Sel::Rows(rows), groups.state(group), heap)
                .unwrap();
        }
        assert_eq!(heaps.each_ref().map(|heap| heap.text_bytes), [10, 4]);
        let (into, from) = (groups.bases(&[0]), groups.bases(&[1]));
        let (into, from) = (groups.states(&into), groups.states(&from).shared());
        aggregate.merge(into, from, &mut heaps[0]).unwrap();
        assert_eq!(heaps.each_ref().map(|heap| heap.text_bytes), [12, 4]);
        assert_eq!(aggregate.check_texts(16).is_err(), is_refused);
        heaps[0].clear(true);
        assert_eq!(heaps[0].text_bytes, 0);
    }
}

/// Where the groups go out one after another, the results before a group whose own texts pass the
/// limit are there, whatever they take together.
#[test]
fn a_group_whose_texts_pass_the_limit_has_no_result() {
    let bench = Bench::new();
    let aggregate = create(
        Function::StringAgg,
        &[SqlType::STRING],
        SqlType::STRING,
        &[',' as i64, 10, 7],
    );
    let texts = ["ab", "cd", "ef", "ab", "cd", "ef", "gh"].map(|text| Some(text.to_string()));
    let texts = Texts::new(texts.to_vec());
    let columns = vec![
        Column::of(&texts.views(SqlType::STRING)),
        Column::of(&[0i64, 1, 2, 3, 4, 5, 6]),
    ];
    let args = bench.vectors(&columns);
    let mut heap = Heap::new(bench.tas.allocator());
    heap.limits_groups = true;
    let mut groups = super::Groups::new(&*aggregate, 6, 0);
    // the texts of group 2 pass the limit as they come, those of groups 3 and 5 as their groups
    // merge into groups 2 and 4
    let bases = groups.bases(&[0, 1, 2, 2, 4, 4, 5]);
    aggregate
        .update(&args, Sel::All(7), groups.states(&bases), &mut heap)
        .unwrap();
    aggregate
        .update_all(&args, Sel::Rows(&[0, 1, 2, 3]), groups.state(3), &mut heap)
        .unwrap();
    let (into, from) = (groups.bases(&[2, 4]), groups.bases(&[3, 5]));
    let (into, from) = (groups.states(&into), groups.states(&from).shared());
    aggregate.merge(into, from, &mut heap).unwrap();
    // neither gets a result with more texts
    let more = groups.bases(&[4]);
    aggregate
        .update(&args, Sel::Rows(&[0]), groups.states(&more), &mut heap)
        .unwrap();
    let checks = Checks {
        name: "a limit".to_string(),
        aggregate: &*aggregate,
        columns,
        result: SqlType::STRING,
        is_ordered: true,
        merges: true,
    };
    let all = groups.bases(&[0, 1, 2, 3, 4]);
    let results = bench.results(&checks, groups.states(&all), &mut heap);
    let failed =
        || Outcome::Failed("[7] string_agg() result exceeds max size of 10 bytes".to_string());
    let text = |text| text_outcome(Some(text), SqlType::STRING);
    assert_eq!(
        results,
        [text("ab"), text("cd"), failed(), failed(), failed()]
    );
}

/// Finding #7 and #17(4): `string_agg` handles UTF-8 multi-byte, UTF-16 surrogate pairs, empty
/// strings vs NULL, delimiter-only overflow, and pre-checks `max_bytes`/`room` before allocating
/// so max-size errors win over OOM under tight query memory limits (both in `add` and `merge`).
#[test]
fn string_agg_edge_values_and_prechecked_limits() {
    // 1. Multi-byte UTF-8 (VARCHAR) & UTF-16 surrogate pairs (STRING), empty "" vs NULL.
    {
        let bench = Bench::new();
        for (ty, delimiter, max_bytes, expected_bytes) in [
            (SqlType::VARCHAR, b',' as i64, 64i64, "é,,日本語,😀"),
            (SqlType::STRING, ',' as i64, 64i64, "é,,日本語,😀"),
        ] {
            let agg = create(Function::StringAgg, &[ty], ty, &[delimiter, max_bytes, 13]);
            let inputs = vec![
                Some("é".to_string()),
                None,
                Some(String::new()),
                None,
                Some("日本語".to_string()),
                Some("😀".to_string()),
            ];
            let texts = Texts::new(inputs);
            let columns = vec![
                Column::of(&texts.views(ty)),
                Column::of(&[0i64, 1, 2, 3, 4, 5]),
            ];
            let args = bench.vectors(&columns);
            let mut heap = Heap::new(bench.tas.allocator());
            let mut groups = super::Groups::new(&*agg, 1, 0);
            agg.update_all(&args, Sel::All(6), groups.state(0), &mut heap)
                .unwrap();
            let expected_len = match ty {
                SqlType::STRING => expected_bytes.encode_utf16().count() as i64 * 2,
                _ => expected_bytes.len() as i64,
            };
            assert_eq!(heap.text_bytes, expected_len);
            let checks = Checks {
                name: format!("edge {ty}"),
                aggregate: &*agg,
                columns,
                result: ty,
                is_ordered: true,
                merges: true,
            };
            let all = groups.bases(&[0]);
            let out = bench.results(&checks, groups.states(&all), &mut heap);
            assert_eq!(out, [text_outcome(Some(expected_bytes), ty)]);
        }
    }

    // 2. Delimiter-only overflow: "" + "," + "" under max_bytes = 0 (UTF-8) and max_bytes = 1 (UTF-16).
    for (ty, max_bytes) in [(SqlType::VARCHAR, 0i64), (SqlType::STRING, 1i64)] {
        let bench = Bench::new();
        let agg = create(
            Function::StringAgg,
            &[ty],
            ty,
            &[b',' as i64, max_bytes, 19],
        );
        let texts = Texts::new(vec![Some(String::new()), Some(String::new())]);
        let columns = vec![Column::of(&texts.views(ty)), Column::of(&[0i64, 1])];
        let args = bench.vectors(&columns);
        let mut heap = Heap::new(bench.tas.allocator());
        let mut groups = super::Groups::new(&*agg, 1, 0);
        let err = agg
            .update_all(&args, Sel::All(2), groups.state(0), &mut heap)
            .unwrap_err();
        assert!(err.is_query());
        assert_eq!(
            err.message(),
            format!("string_agg() result exceeds max size of {max_bytes} bytes")
        );
    }

    // 3. Single huge string (256 KiB) exceeding max_bytes = 64 under a 4 KiB query memory limit:
    // pre-check must fail with max-size error (NOT OOM) for both limits_groups = false and true.
    for limits_groups in [false, true] {
        let huge = "a".repeat(256 * 1024);
        let texts = Texts::new(vec![Some(huge)]);
        let views = texts.views(SqlType::STRING);
        let tokens = [0i64];
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(4 * 1024);
        let allocator = tas.allocator();
        let agg = aggregate::<Views>(
            &Call {
                function: Function::StringAgg,
                args: &[SqlType::STRING],
                result: SqlType::STRING,
                params: &[b',' as i64, 64, 21],
                allocator: &allocator,
            },
            Tier::detect(),
        )
        .unwrap();
        let mut args = [Vector::new(16), Vector::new(8)];
        // SAFETY: `views` and `tokens` outlive `args`.
        unsafe {
            args[0].borrow(views.as_ptr().cast(), 1, false);
            args[1].borrow(tokens.as_ptr().cast(), 1, false);
        }
        let mut heap = Heap::new(allocator.clone());
        heap.limits_groups = limits_groups;
        let mut groups = super::Groups::new(&*agg, 1, 0);
        let res = agg.update_all(&args, Sel::All(1), groups.state(0), &mut heap);
        if !limits_groups {
            let err = res.unwrap_err();
            assert!(err.is_query(), "expected query error, got {err:?}");
            assert_eq!(
                err.message(),
                "string_agg() result exceeds max size of 64 bytes"
            );
            assert_eq!(heap.allocated(), 0);
        } else {
            res.unwrap();
            assert_eq!(heap.allocated(), 0);
            let mut out = OwnedVector::new(16, allocator.clone());
            let mut errors = CellErrors::new(allocator);
            let bases = groups.bases(&[0]);
            agg.finish(groups.states(&bases), &mut out, &mut heap, &mut errors)
                .unwrap();
            assert_eq!(errors.records().len(), 1);
            let err = errors.records()[0];
            assert_eq!(err.position, 21);
            // SAFETY: `errors` owns the UTF-16 LE message bytes.
            let raw = unsafe {
                std::slice::from_raw_parts(err.data as *const u8, err.data_size as usize)
            };
            let utf16: Vec<u16> = raw
                .as_chunks::<2>()
                .0
                .iter()
                .map(|&c| u16::from_le_bytes(c))
                .collect();
            let msg = String::from_utf16(&utf16).unwrap();
            assert_eq!(msg, "string_agg() result exceeds max size of 64 bytes");
        }
    }

    // 4. Merge exceeding max_bytes sets BEYOND_LIMIT and counts delimiter delta without allocating.
    {
        let bench = Bench::new();
        // STRING uses UTF-16 (2 bytes/char): "abcd" = 8 B, delimiter "," = 2 B -> 8 + 8 + 2 = 18 > 16.
        let agg = create(
            Function::StringAgg,
            &[SqlType::STRING],
            SqlType::STRING,
            &[b',' as i64, 16, 23],
        );
        let texts = Texts::new(vec![Some("abcd".to_string()), Some("efgh".to_string())]);
        let columns = vec![
            Column::of(&texts.views(SqlType::STRING)),
            Column::of(&[0i64, 1]),
        ];
        let args = bench.vectors(&columns);
        let mut heap = Heap::new(bench.tas.allocator());
        heap.limits_groups = true;
        let mut groups = super::Groups::new(&*agg, 2, 0);
        agg.update_all(&args, Sel::Rows(&[0]), groups.state(0), &mut heap)
            .unwrap();
        agg.update_all(&args, Sel::Rows(&[1]), groups.state(1), &mut heap)
            .unwrap();
        let before_alloc = heap.allocated();
        let before_bytes = heap.text_bytes;
        assert_eq!(before_bytes, 16);
        let into = groups.bases(&[0]);
        let from = groups.bases(&[1]);
        agg.merge(
            groups.states(&into),
            groups.states(&from).shared(),
            &mut heap,
        )
        .unwrap();
        // Delimiter delta (2 B for UTF-16 ',') is counted, and no extra heap bytes were allocated.
        assert_eq!(heap.text_bytes, before_bytes + 2);
        assert_eq!(heap.allocated(), before_alloc);
        let checks = Checks {
            name: "merge limit".to_string(),
            aggregate: &*agg,
            columns,
            result: SqlType::STRING,
            is_ordered: true,
            merges: true,
        };
        let out = bench.results(&checks, groups.states(&into), &mut heap);
        assert_eq!(
            out,
            [Outcome::Failed(
                "[23] string_agg() result exceeds max size of 16 bytes".to_string()
            )]
        );
    }
}

#[test]
fn arg_of_texts() {
    let mut bench = Bench::new();
    let ty = SqlType::VARCHAR;
    for (function, is_max) in [(Function::ArgMax, true), (Function::ArgMin, false)] {
        let aggregate = create(function, &[ty, SqlType::LONG], ty, &[]);
        for rows in ROWS {
            let texts = Texts::random(&mut bench.rng, rows);
            let keys = mixed(&mut bench.rng, rows, &[i64::MIN, 0, i64::MAX], |rng| {
                rng.random_range(-3..3)
            });
            let tokens = tokens(&mut bench.rng, rows);
            let columns = vec![
                Column::of(&texts.views(ty)),
                Column::of(&keys),
                Column::of(&tokens),
            ];
            let checks = Checks {
                name: format!("{function:?} of {rows} texts"),
                aggregate: &*aggregate,
                columns,
                result: ty,
                is_ordered: false,
                merges: true,
            };
            let expected = |rows: &[usize]| {
                // of rows of one key the first has the value
                let rows = rows.iter().copied().filter(|&row| keys[row] != i64::MIN);
                let row = match is_max {
                    true => rows.max_by_key(|&row| (keys[row], -tokens[row])),
                    false => rows.min_by_key(|&row| (keys[row], tokens[row])),
                };
                text_outcome(row.and_then(|row| texts.texts[row].as_deref()), ty)
            };
            bench.check_shared(&checks, &expected, &is_equal, &[0, 1]);
        }
    }
}

/// Checks `count_distinct` of the values of a type.
fn check_distinct<T: crate::kernel::expr::vector::Value + PartialEq + std::fmt::Debug>(
    ty: SqlType,
    grows: bool,
    value_of: impl Fn(i64) -> T,
    null: Option<T>,
) {
    let mut bench = Bench::new();
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let call = Call {
        function: Function::CountDistinct,
        args: &[ty],
        result: SqlType::LONG,
        params: &[],
        allocator,
    };
    for (tier, rows) in tiers().flat_map(|tier| ROWS.map(|rows| (tier, rows))) {
        let aggregate = aggregate::<Views>(&call, tier).unwrap();
        assert_eq!(aggregate.grows(), grows);
        for range in [2, 50, 100_000] {
            let numbers: Vec<Option<i64>> = (0..rows)
                .map(
                    |_| match null.is_some() && bench.rng.random_range(0..4) == 0 {
                        true => None,
                        false => Some(bench.rng.random_range(0..range)),
                    },
                )
                .collect();
            let values: Vec<T> = numbers
                .iter()
                .map(|number| number.map_or_else(|| null.unwrap(), &value_of))
                .collect();
            let checks = Checks {
                name: format!("count_distinct of {rows} values of {ty} below {range}"),
                aggregate: &*aggregate,
                columns: vec![Column::of(&values)],
                result: SqlType::LONG,
                is_ordered: false,
                merges: true,
            };
            // several numbers may be one value of a narrow type
            let names: Vec<Option<String>> = numbers
                .iter()
                .map(|number| number.map(|number| format!("{:?}", value_of(number))))
                .collect();
            let expected = |rows: &[usize]| {
                let names: HashSet<&String> =
                    rows.iter().filter_map(|&row| names[row].as_ref()).collect();
                Outcome::of(names.len() as i64)
            };
            bench.check(&checks, &expected, &is_equal);
        }
    }
}

#[test]
fn distinct_values() {
    check_distinct(SqlType::BYTE, false, |number| Byte(number as i8), None);
    check_distinct(SqlType::SHORT, true, |number| Short(-number as i16), None);
    let int = |number: i64| (number as i32).wrapping_mul(0x5bd1_e995) | 1;
    check_distinct(SqlType::INT, true, int, Some(i32::MIN));
    check_distinct(
        SqlType::SYMBOL,
        true,
        |number| number as i32,
        Some(i32::MIN),
    );
    check_distinct(
        SqlType::IPV4,
        true,
        |number| Ipv4(number as u32 + 1),
        Some(Ipv4(0)),
    );
    // 0 and the neighbour of NULL are values
    check_distinct(
        SqlType::LONG,
        true,
        |number| if number == 1 { i64::MIN + 1 } else { number },
        Some(i64::MIN),
    );
    check_distinct(SqlType::DATE, true, |number| -number, Some(i64::MIN));
    check_distinct(
        SqlType::TIMESTAMP_NANO,
        true,
        |number| number << 32,
        Some(i64::MIN),
    );
    // values that differ in either half, of which one half may be the null of a LONG
    let null = i64::MIN as u64;
    let uuid = |number: i64| match number % 2 {
        0 => Uuid([number as u64, null]),
        _ => Uuid([null, number as u64]),
    };
    check_distinct(SqlType::UUID, true, uuid, Some(Uuid([null; 2])));
    let long256 = |number: i64| {
        let mut words = [null; 4];
        words[number as usize % 4] = number as u64;
        Long256(words)
    };
    check_distinct(SqlType::LONG256, true, long256, Some(Long256([null; 4])));
}

/// States of one value, which have no table, merge with each other and with larger ones.
#[test]
fn sets_of_one_value_merge() {
    let bench = Bench::new();
    let aggregate = create(
        Function::CountDistinct,
        &[SqlType::LONG],
        SqlType::LONG,
        &[],
    );
    // the values of the states that merge one after another into the first
    let cases: [&[&[i64]]; 8] = [
        &[&[7], &[7]],
        &[&[7], &[7], &[7]],
        &[&[7], &[7], &[8], &[7]],
        &[&[7], &[8], &[8], &[7]],
        &[&[], &[7], &[7], &[]],
        &[&[7], &[7, 8, 9], &[7], &[9]],
        &[&[7, 8, 9], &[8], &[10]],
        &[&[7], &[7], &[8, 9], &[7, 9]],
    ];
    let checks = Checks {
        name: String::new(),
        aggregate: &*aggregate,
        columns: vec![],
        result: SqlType::LONG,
        is_ordered: false,
        merges: false,
    };
    for parts in cases {
        let mut heap = Heap::new(bench.tas.allocator());
        let mut groups = super::Groups::new(&*aggregate, parts.len(), 0);
        for (group, values) in parts.iter().enumerate() {
            let columns = [Column::of(values)];
            let args = bench.vectors(&columns);
            let sel = Sel::All(values.len());
            aggregate
                .update_all(&args, sel, groups.state(group), &mut heap)
                .unwrap();
        }
        let mut merged: HashSet<i64> = parts[0].iter().copied().collect();
        for (group, values) in parts.iter().enumerate().skip(1) {
            let (into, from) = (groups.bases(&[0]), groups.bases(&[group]));
            aggregate
                .merge(
                    groups.states(&into),
                    groups.states(&from).shared(),
                    &mut heap,
                )
                .unwrap();
            merged.extend(*values);
            let result = bench.results(&checks, groups.states(&into), &mut heap);
            assert_eq!(result, [Outcome::of(merged.len() as i64)], "{parts:?}");
        }
    }
}

/// Sets grow far beyond the caches, and merge into larger and smaller ones.
#[test]
fn large_sets_of_values() {
    let bench = Bench::new();
    let aggregate = create(
        Function::CountDistinct,
        &[SqlType::LONG],
        SqlType::LONG,
        &[],
    );
    let checks = Checks {
        name: String::new(),
        aggregate: &*aggregate,
        columns: vec![],
        result: SqlType::LONG,
        is_ordered: false,
        merges: false,
    };
    // the numbers of the set that takes the other's, of the other, and of both
    let cases = [
        (0i64..100_000, 50_000..60_000, 100_000i64),
        (50_000..60_000, 0..100_000, 100_000),
        (0..30_000, 20_000..70_000, 70_000),
        (0..5_000, 1_000_000..1_000_001, 5_001),
        (0..1, 0..5_000, 5_000),
    ];
    for (into, from, both) in cases {
        let mut heap = Heap::new(bench.tas.allocator());
        let mut groups = super::Groups::new(&*aggregate, 2, 0);
        for (group, numbers) in [(0, into.clone()), (1, from.clone())] {
            // each number twice, and a NULL for each
            let numbers = numbers.clone().chain(numbers);
            let values: Vec<i64> = numbers
                .flat_map(|number| [1_000 * number, i64::MIN])
                .collect();
            for values in values.chunks(1_777) {
                let columns = [Column::of(values)];
                let args = bench.vectors(&columns);
                let sel = Sel::All(values.len());
                aggregate
                    .update_all(&args, sel, groups.state(group), &mut heap)
                    .unwrap();
            }
        }
        let bases = groups.bases(&[0, 1]);
        let counts = [into.end - into.start, from.end - from.start].map(Outcome::of);
        let results = bench.results(&checks, groups.states(&bases), &mut heap);
        assert_eq!(results, counts, "{into:?} and {from:?}");
        let states = groups.states(&bases[1..]).shared();
        aggregate
            .merge(groups.states(&bases[..1]), states, &mut heap)
            .unwrap();
        let results = bench.results(&checks, groups.states(&bases[..1]), &mut heap);
        assert_eq!(results, [Outcome::of(both)], "{into:?} and {from:?}");
    }
}

/// A model of the sets of some groups, to which batches and merges go in any order. The numbers
/// of a batch lie in ranges of any width, so the sets become bytes, longer bytes and tables.
fn check_numbers<T: crate::kernel::expr::vector::Value>(
    ty: SqlType,
    bits: u32,
    value_of: impl Fn(Option<i64>) -> T,
) {
    const GROUPS: usize = 6;
    let mut bench = Bench::new();
    for tier in tiers() {
        let aggregate = create_on(tier, Function::CountDistinct, &[ty], SqlType::LONG, &[]);
        let checks = Checks {
            name: String::new(),
            aggregate: &*aggregate,
            columns: vec![],
            result: SqlType::LONG,
            is_ordered: false,
            merges: false,
        };
        for _ in 0..30 {
            let mut heap = Heap::new(bench.tas.allocator());
            let mut groups = super::Groups::new(&*aggregate, GROUPS, 0);
            let mut models: [HashSet<i64>; GROUPS] = Default::default();
            // small numbers more often than large ones
            let most = bench.rng.random_range(1..=bits);
            for _ in 0..20 {
                let widest = bench.rng.random_range(1..=most);
                let width = bench.rng.random_range(0..=widest);
                let first = match bench.rng.random_range(0..3) {
                    0 => bench.rng.random_range(0..1i64 << most.min(62)),
                    1 if ty != SqlType::IPV4 => -(1 << width) / 2,
                    _ => 0,
                };
                let rows = *[1usize, 3, 40, 1_000, 5_000]
                    .choose(&mut bench.rng)
                    .unwrap();
                let numbers: Vec<Option<i64>> = (0..rows)
                    .map(|_| match bench.rng.random_range(0..10) {
                        0 => None,
                        _ => Some(first + bench.rng.random_range(0..1i64 << width.min(61))),
                    })
                    // the values that a type has no number for
                    .map(|number| number.filter(|number| number.unsigned_abs() < 1 << bits))
                    // SHORT has 0 where others have NULL, and IPv4 has NULL for 0
                    .map(|number| match ty {
                        SqlType::SHORT => number.or(Some(0)),
                        SqlType::IPV4 => number.filter(|&number| number != 0),
                        _ => number,
                    })
                    .collect();
                let values: Vec<T> = numbers.iter().map(|&number| value_of(number)).collect();
                let columns = [Column::of(&values)];
                let args = bench.vectors(&columns);
                let group = bench.rng.random_range(0..GROUPS);
                if bench.rng.random_range(0..2) == 0 {
                    let state = groups.state(group);
                    let sel = Sel::All(rows);
                    aggregate.update_all(&args, sel, state, &mut heap).unwrap();
                    models[group].extend(numbers.iter().flatten());
                } else {
                    let of_rows: Vec<usize> = (0..rows)
                        .map(|_| bench.rng.random_range(0..=group))
                        .collect();
                    let bases = groups.bases(&of_rows);
                    let sel = Sel::All(rows);
                    aggregate
                        .update(&args, sel, groups.states(&bases), &mut heap)
                        .unwrap();
                    for (&group, number) in of_rows.iter().zip(&numbers) {
                        models[group].extend(number);
                    }
                }
                if bench.rng.random_range(0..4) == 0 {
                    let (into, from) = (group, (group + 1) % GROUPS);
                    let (to, of) = (groups.bases(&[into]), groups.bases(&[from]));
                    let states = groups.states(&of).shared();
                    aggregate
                        .merge(groups.states(&to), states, &mut heap)
                        .unwrap();
                    aggregate.init(groups.states(&of));
                    let taken = std::mem::take(&mut models[from]);
                    models[into].extend(taken);
                }
                let bases = groups.bases(&[0, 1, 2, 3, 4, 5]);
                let results = bench.results(&checks, groups.states(&bases), &mut heap);
                let expected = models
                    .each_ref()
                    .map(|model| Outcome::of(model.len() as i64));
                assert_eq!(results, expected, "{ty} below 2^{most}");
            }
        }
    }
}

#[test]
fn sets_of_numbers_change_their_form() {
    check_numbers(SqlType::SHORT, 15, |number| {
        Short(number.unwrap_or(0) as i16)
    });
    check_numbers(SqlType::INT, 31, |number| {
        number.map_or(i32::MIN, |number| number as i32)
    });
    check_numbers(SqlType::LONG, 62, |number| number.unwrap_or(i64::MIN));
    // 0 is NULL
    let address = |number: Option<i64>| Ipv4(number.unwrap_or(0) as u32);
    check_numbers(SqlType::IPV4, 32, address);
}

/// A set of small numbers takes a byte for each, not a slot of a table, and a store without a
/// comparison counts each number once.
#[test]
fn sets_of_small_numbers_take_a_byte_for_each() {
    let bench = Bench::new();
    let aggregate = create(
        Function::CountDistinct,
        &[SqlType::SYMBOL],
        SqlType::LONG,
        &[],
    );
    for numbers in [2usize, 3, 15, 16, 1_000, 100_000] {
        let mut heap = Heap::new(bench.tas.allocator());
        let mut groups = super::Groups::new(&*aggregate, 1, 0);
        let values: Vec<i32> = (0..numbers as i32).chain([i32::MIN]).collect();
        let columns = [Column::of(&values)];
        let args = bench.vectors(&columns);
        for _ in 0..2 {
            let sel = Sel::All(values.len());
            aggregate
                .update_all(&args, sel, groups.state(0), &mut heap)
                .unwrap();
        }
        // the bytes before the last ones may stay in the heap, whose first chunk has 4 KiB
        let bytes = (numbers + 1).next_power_of_two();
        let allocated = heap.allocated();
        assert!(
            allocated <= (3 * bytes).max(1 << 12),
            "{allocated} for {numbers}"
        );
    }
}

/// The approximate count of a BYTE is exact as well.
#[test]
fn distinct_booleans_and_bytes() {
    let count = Function::CountDistinct;
    check_few_values(count, SqlType::BOOLEAN, 2, |number| Bool(number as u8));
    for function in [count, Function::ApproxCountDistinct] {
        check_few_values(function, SqlType::BYTE, 256, |number| Byte(number as i8));
    }
}

fn check_few_values<T: crate::kernel::expr::vector::Value>(
    function: Function,
    ty: SqlType,
    most: u32,
    value_of: impl Fn(u32) -> T,
) {
    let mut bench = Bench::new();
    let tas = TestAllocatorState::new();
    let call = Call {
        function,
        args: &[ty],
        result: SqlType::LONG,
        // the precision of a sketch, which takes fewer registers than there are values
        params: &[4],
        allocator: &tas.allocator(),
    };
    for tier in tiers() {
        let aggregate = aggregate::<Views>(&call, tier).unwrap();
        assert!(!aggregate.grows());
        for (rows, range) in [
            (0, 1),
            (1, 2),
            (2, 2),
            (63, most),
            (100, 1),
            (100, 2),
            (3000, most),
        ] {
            let numbers: Vec<u32> = (0..rows)
                .map(|_| bench.rng.random_range(most - range..most))
                .collect();
            let values: Vec<T> = numbers.iter().map(|&number| value_of(number)).collect();
            let checks = Checks {
                name: format!("{function:?} of {rows} values of {ty}"),
                aggregate: &*aggregate,
                columns: vec![Column::of(&values)],
                result: SqlType::LONG,
                is_ordered: false,
                merges: true,
            };
            let expected = |rows: &[usize]| {
                let numbers: HashSet<u32> = rows.iter().map(|&row| numbers[row]).collect();
                Outcome::of(numbers.len() as i64)
            };
            bench.check(&checks, &expected, &is_equal);
        }
    }
}

/// The value of `rows` that `mode` returns: `GroupByLongLongHashMap`, to which they go one by
/// one, in plain code. The first value in its slots wins of those with the most rows.
fn legacy_mode(rows: &[i64], load_factor: f64, hash: &dyn Fn(i64) -> i64) -> Option<i64> {
    fn slot_of(slots: &[Option<(i64, usize)>], value: i64, hash: i64) -> usize {
        let mut slot = hash.rem_euclid(slots.len() as i64) as usize;
        while slots[slot].is_some_and(|(held, _)| held != value) {
            slot = (slot + 1) % slots.len();
        }
        slot
    }
    let mut slots = vec![None; ((4.0 / load_factor) as usize).next_power_of_two()];
    let (mut size, mut limit) = (0, (slots.len() as f64 * load_factor) as usize);
    for &value in rows {
        let slot = slot_of(&slots, value, hash(value));
        if let Some((_, count)) = &mut slots[slot] {
            *count += 1;
            continue;
        }
        slots[slot] = Some((value, 1));
        size += 1;
        if size >= limit {
            limit *= 2;
            let larger = vec![None; 2 * slots.len()];
            for (value, count) in std::mem::replace(&mut slots, larger).into_iter().flatten() {
                let slot = slot_of(&slots, value, hash(value));
                slots[slot] = Some((value, count));
            }
        }
    }
    let most = slots.iter().flatten().map(|&(_, count)| count).max();
    let mut held = slots.iter().flatten();
    held.find(|&&(_, count)| Some(count) == most)
        .map(|&(value, _)| value)
}

/// Checks `mode` over a few values that lead and many that are there once. `column` makes
/// the argument of numbers, `hash` is that of a number in the maps of the row-by-row engine.
fn check_mode(
    ty: SqlType,
    column: &dyn Fn(&[Option<i64>]) -> Column,
    hash: &dyn Fn(i64) -> i64,
    outcome: &dyn Fn(Option<i64>) -> Outcome,
) {
    let mut bench = Bench::new();
    // the first one is that of a server
    for load_factor in [0.7, 0.5, 0.9] {
        let aggregate = create(Function::Mode, &[ty], ty, &[bits(load_factor)]);
        for rows in ROWS {
            let numbers: Vec<Option<i64>> = (0..rows)
                .map(|row| match bench.rng.random_range(0..8) {
                    0 => None,
                    1 | 2 => Some(bench.rng.random_range(0..5)),
                    _ => Some(row as i64),
                })
                .collect();
            for tokens in [(0..rows as i64).collect(), tokens(&mut bench.rng, rows)] {
                let checks = Checks {
                    name: format!("mode of {rows} values of {ty}, maps filled to {load_factor}"),
                    aggregate: &*aggregate,
                    columns: vec![column(&numbers), Column::of(&tokens)],
                    result: ty,
                    is_ordered: false,
                    merges: true,
                };
                let expected = |rows: &[usize]| {
                    let mut rows = rows.to_vec();
                    rows.sort_by_key(|&row| tokens[row]);
                    let values: Vec<i64> = rows.iter().filter_map(|&row| numbers[row]).collect();
                    outcome(legacy_mode(&values, load_factor, hash))
                };
                bench.check_shared(&checks, &expected, &is_equal, &[0]);
            }
        }
    }
}

#[test]
fn modes() {
    /// `Hash.hashLong64`
    fn hash_long(key: i64) -> i64 {
        let mixed = (key ^ (key as u64 >> 37) as i64).wrapping_mul(0x1656_6791_9E37_79F9);
        mixed ^ (mixed as u64 >> 32) as i64
    }
    fn check_numbers<T: crate::kernel::expr::vector::Value>(
        ty: SqlType,
        null: T,
        value_of: impl Fn(i64) -> T,
        key_of: impl Fn(T) -> i64,
    ) {
        let value = |number: Option<i64>| number.map_or(null, &value_of);
        check_mode(
            ty,
            &|numbers| {
                Column::of(
                    &numbers
                        .iter()
                        .map(|&number| value(number))
                        .collect::<Vec<T>>(),
                )
            },
            &|number| hash_long(key_of(value_of(number))),
            &|number| Outcome::of(value(number)),
        );
    }
    check_numbers(
        SqlType::LONG,
        i64::MIN,
        |number| number * 1_000_003,
        |value| value,
    );
    check_numbers(
        SqlType::SYMBOL,
        i32::MIN,
        |number| number as i32,
        |value| value as i64,
    );
    check_numbers(
        SqlType::DOUBLE,
        f64::NAN,
        |number| number as f64 * 0.1,
        |value| value.to_bits() as i64,
    );
    let texts = Texts::new(
        (0..3000)
            .map(|number| Some(format!("text {number}")))
            .collect(),
    );
    for ty in TEXT_TYPES {
        let views = texts.views(ty);
        let view = |number: Option<i64>| number.map_or(View::NULL, |number| views[number as usize]);
        let text = |number: i64| texts.texts[number as usize].as_deref();
        // that of `String`, which is the same for the bytes of these texts
        let hash = |number: i64| {
            let add = |hash: i32, unit: u16| hash.wrapping_mul(31).wrapping_add(unit as i32);
            text(number).unwrap().encode_utf16().fold(0, add) as i64
        };
        check_mode(
            ty,
            &|numbers| {
                Column::of(
                    &numbers
                        .iter()
                        .map(|&number| view(number))
                        .collect::<Vec<_>>(),
                )
            },
            &hash,
            &|number| text_outcome(number.and_then(text), ty),
        );
    }
}

/// Of the keys of a computed SYMBOL with the most rows the one whose first row comes first.
#[test]
fn modes_of_computed_keys() {
    let mut bench = Bench::new();
    let params = [bits(0.7), 1];
    let aggregate = create(Function::Mode, &[SqlType::SYMBOL], SqlType::SYMBOL, &params);
    for (rows, distinct) in [(2, 9), (40, 9), (700, 200), (3000, 5000)] {
        let keys: Vec<i32> = (0..rows)
            .map(|_| match bench.rng.random_range(0..8) {
                0 => i32::MIN,
                _ => bench.rng.random_range(0..distinct),
            })
            .collect();
        let tokens = tokens(&mut bench.rng, rows);
        let checks = Checks {
            name: format!("mode of {rows} computed keys below {distinct}"),
            aggregate: &*aggregate,
            columns: vec![Column::of(&keys), Column::of(&tokens)],
            result: SqlType::SYMBOL,
            is_ordered: false,
            merges: true,
        };
        let expected = |rows: &[usize]| {
            let mut rows = rows.to_vec();
            rows.sort_by_key(|&row| tokens[row]);
            let keys: Vec<i32> = rows.iter().map(|&row| keys[row]).collect();
            let present = || keys.iter().filter(|&&key| key != i32::MIN);
            let rows_of = |key: &i32| present().filter(|&other| other == key).count();
            let most = present().map(rows_of).max();
            let mode = present().find(|&key| Some(rows_of(key)) == most);
            Outcome::of(mode.copied().unwrap_or(i32::MIN))
        };
        bench.check_shared(&checks, &expected, &is_equal, &[0]);
    }
}

/// An array of a test: its lengths and its elements in the order of rows.
#[derive(Clone)]
struct Grid {
    shape: Vec<usize>,
    elements: Vec<f64>,
}

impl Grid {
    fn view(&self, arena: &mut Arena) -> View {
        let shape: Vec<array::Int> = self.shape.iter().map(|&len| to_int(len)).collect();
        assert_eq!(count(&shape), self.elements.len());
        array::write(arena, SqlType::double_array(shape.len()), &shape, |out| {
            out.copy_from_slice(&self.elements);
            Ok(())
        })
        .unwrap()
    }

    fn outcome(&self) -> Outcome {
        let mut arena = Arena::new(TestAllocatorState::new().allocator());
        let view = self.view(&mut arena);
        // SAFETY: the arena holds the array.
        Outcome::Bytes(unsafe { view.bytes(SqlType::double_array(self.shape.len())) }.to_vec())
    }

    /// The element at `place`, if the array has it.
    fn at(&self, place: &[usize]) -> Option<f64> {
        let mut index = 0;
        for (&at, &len) in place.iter().zip(&self.shape) {
            if at >= len {
                return None;
            }
            index = index * len + at;
        }
        self.elements.get(index).copied()
    }
}

/// Arrays of up to `longest` elements along each of `dims` dimensions, and NULL.
fn arrays(rng: &mut StdRng, rows: usize, dims: usize, longest: usize) -> Vec<Option<Grid>> {
    let specials = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 0.0, -0.0];
    (0..rows)
        .map(|_| {
            if rng.random_range(0..6) == 0 {
                return None;
            }
            let shape: Vec<usize> = (0..dims).map(|_| rng.random_range(0..=longest)).collect();
            let len = shape.iter().product();
            let random = |rng: &mut StdRng| rng.random_range(-1000..1000) as f64 * 0.25;
            Some(Grid {
                elements: mixed(rng, len, &specials, random),
                shape,
            })
        })
        .collect()
}

fn array_column(arrays: &[Option<Grid>], arena: &mut Arena) -> Column {
    let views: Vec<View> = arrays
        .iter()
        .map(|array| array.as_ref().map_or(View::NULL, |array| array.view(arena)))
        .collect();
    Column::of(&views)
}

/// Whether two arrays differ in nothing but the bits of their NaNs.
fn is_same_array(a: &Outcome, b: &Outcome, _: &[usize]) -> bool {
    let words = |outcome: &Outcome| -> Vec<u64> {
        let Outcome::Bytes(bytes) = outcome else {
            return vec![];
        };
        let words = bytes.as_chunks::<8>().0.iter();
        words
            .map(|word| u64::from_le_bytes(*word))
            .map(|word| {
                if f64::from_bits(word).is_nan() {
                    f64::NAN.to_bits()
                } else {
                    word
                }
            })
            .collect()
    };
    matches!(a, Outcome::Null) == matches!(b, Outcome::Null) && words(a) == words(b)
}

#[test]
fn aggregates_of_positions() {
    type Position = fn(&[f64], f64) -> f64;
    let functions: [(Function, Position); 4] = [
        (Function::ArrayElemSum, |values, first| {
            match values.is_empty() {
                true => first,
                false => values.iter().sum(),
            }
        }),
        (Function::ArrayElemAvg, |values, _| {
            values.iter().sum::<f64>() / values.len() as f64
        }),
        (Function::ArrayElemMax, |values, first| {
            values
                .iter()
                .copied()
                .max_by(f64::total_cmp)
                .unwrap_or(first)
        }),
        (Function::ArrayElemMin, |values, first| {
            values
                .iter()
                .copied()
                .min_by(f64::total_cmp)
                .unwrap_or(first)
        }),
    ];
    let mut bench = Bench::new();
    for (function, position) in functions {
        for (dims, longest) in [(1, 9), (2, 4), (3, 3)] {
            let ty = SqlType::double_array(dims);
            for tier in tiers() {
                let aggregate = create_on(tier, function, &[ty], ty, &[1000]);
                for rows in [0, 1, 2, 31, 400] {
                    let arrays = arrays(&mut bench.rng, rows, dims, longest);
                    let tokens = tokens(&mut bench.rng, rows);
                    let mut arena = Arena::new(bench.tas.allocator());
                    let checks = Checks {
                        name: format!("{function:?} of {rows} arrays of {dims} dimensions"),
                        aggregate: &*aggregate,
                        columns: vec![array_column(&arrays, &mut arena), Column::of(&tokens)],
                        result: ty,
                        is_ordered: false,
                        merges: true,
                    };
                    let expected = |rows: &[usize]| {
                        let mut rows = rows.to_vec();
                        rows.sort_by_key(|&row| tokens[row]);
                        let arrays: Vec<&Grid> = rows
                            .iter()
                            .filter_map(|&row| arrays[row].as_ref())
                            .filter(|array| !array.elements.is_empty())
                            .collect();
                        let Some(first) = arrays.first() else {
                            return Outcome::Null;
                        };
                        let longest =
                            |dim: usize| arrays.iter().map(|array| array.shape[dim]).max();
                        let shape: Vec<usize> =
                            (0..dims).map(|dim| longest(dim).unwrap()).collect();
                        let elements = (0..shape.iter().product())
                            .map(|index: usize| {
                                let mut place = vec![0; dims];
                                let mut rest = index;
                                for dim in (0..dims).rev() {
                                    place[dim] = rest % shape[dim];
                                    rest /= shape[dim];
                                }
                                let values: Vec<f64> = arrays
                                    .iter()
                                    .filter_map(|array| array.at(&place))
                                    .filter(|value| value.is_finite())
                                    .collect();
                                position(&values, first.at(&place).unwrap_or(f64::NAN))
                            })
                            .collect();
                        Grid { shape, elements }.outcome()
                    };
                    bench.check_shared(&checks, &expected, &is_same_array, &[0]);
                }
            }
        }
    }
}

#[test]
fn positions_have_limits() {
    let bench = Bench::new();
    let ty = SqlType::double_array(2);
    let aggregate = create(Function::ArrayElemSum, &[ty], ty, &[5]);
    let mut arena = Arena::new(bench.tas.allocator());
    let grid = |shape: [usize; 2]| {
        Some(Grid {
            shape: shape.to_vec(),
            elements: vec![1.0; shape[0] * shape[1]],
        })
    };
    let columns = [
        array_column(&[grid([1, 3]), grid([2, 1])], &mut arena),
        Column::of(&[0i64, 1]),
    ];
    let args = bench.vectors(&columns);
    let mut heap = Heap::new(bench.tas.allocator());
    let mut groups = super::Groups::new(&*aggregate, 1, 0);
    let error = aggregate
        .update_all(&args, Sel::All(2), groups.state(0), &mut heap)
        .unwrap_err();
    assert_eq!(
        error.message(),
        "array element count exceeds max [max=5, cardinality=6]"
    );
}

/// A table read backward gives each group its rows from the last one on.
#[test]
fn arrays_from_the_last_one_on_take_no_memory() {
    let mut bench = Bench::new();
    let ty = SqlType::double_array(2);
    let functions = [
        Function::ArrayElemAvg,
        Function::ArrayElemMax,
        Function::ArrayElemMin,
        Function::ArrayElemSum,
    ];
    let mut arena = Arena::new(bench.tas.allocator());
    let rows = 2_000;
    let mut arrays = arrays(&mut bench.rng, rows, 2, 6);
    // the first row that comes has the longest array, so the block never grows
    arrays[0] = Some(Grid { shape: vec![6, 6], elements: vec![1.0; 36] });
    let tokens: Vec<i64> = (0..rows as i64).rev().collect();
    let columns = [array_column(&arrays, &mut arena), Column::of(&tokens)];
    let args = bench.vectors(&columns);
    for function in functions {
        let aggregate = create(function, &[ty], ty, &[1_000]);
        let mut heap = Heap::new(bench.tas.allocator());
        let mut groups = super::Groups::new(&*aggregate, 1, 0);
        let state = groups.state(0);
        aggregate
            .update_all(&args, Sel::All(1), state, &mut heap)
            .unwrap();
        let of_one = heap.allocated();
        aggregate
            .update_all(&args, Sel::All(rows), state, &mut heap)
            .unwrap();
        assert_eq!(heap.allocated(), of_one, "{function:?}");
    }
}

/// The values of rows in the order of their tokens.
fn in_order<T: Copy>(rows: &[usize], tokens: &[i64], values: &[T]) -> Vec<T> {
    let mut rows = rows.to_vec();
    rows.sort_by_key(|&row| tokens[row]);
    rows.iter().map(|&row| values[row]).collect()
}

const DOUBLES: [f64; 6] = [f64::NAN, 0.0, -0.0, f64::INFINITY, f64::NEG_INFINITY, 1e300];

#[test]
fn arrays_of_values() {
    let mut bench = Bench::new();
    let ty = SqlType::double_array(1);
    let aggregate = create(Function::ArrayAgg, &[SqlType::DOUBLE], ty, &[10_000]);
    for rows in ROWS {
        let values = mixed(&mut bench.rng, rows, &DOUBLES, |rng| {
            rng.random_range(-1.0..1.0)
        });
        let tokens = tokens(&mut bench.rng, rows);
        let checks = Checks {
            name: format!("array_agg of {rows} values"),
            aggregate: &*aggregate,
            columns: vec![Column::of(&values), Column::of(&tokens)],
            result: ty,
            is_ordered: false,
            merges: true,
        };
        let expected = |rows: &[usize]| {
            let elements = in_order(rows, &tokens, &values);
            match elements.is_empty() {
                true => Outcome::Null,
                false => Grid { shape: vec![elements.len()], elements }.outcome(),
            }
        };
        bench.check_shared(&checks, &expected, &is_equal, &[0]);
    }
    for dims in [1, 2] {
        let arg = SqlType::double_array(dims);
        let aggregate = create(Function::ArrayAgg, &[arg], ty, &[100_000]);
        for rows in ROWS {
            let arrays = arrays(&mut bench.rng, rows, dims, 4);
            let tokens = tokens(&mut bench.rng, rows);
            let mut arena = Arena::new(bench.tas.allocator());
            let checks = Checks {
                name: format!("array_agg of {rows} arrays"),
                aggregate: &*aggregate,
                columns: vec![array_column(&arrays, &mut arena), Column::of(&tokens)],
                result: ty,
                is_ordered: false,
                merges: true,
            };
            let expected = |rows: &[usize]| {
                let places: Vec<usize> = (0..arrays.len()).collect();
                let elements: Vec<f64> = in_order(rows, &tokens, &places)
                    .into_iter()
                    .filter_map(|row| arrays[row].as_ref())
                    .flat_map(|array| array.elements.iter().copied())
                    .collect();
                match elements.is_empty() {
                    true => Outcome::Null,
                    false => Grid { shape: vec![elements.len()], elements }.outcome(),
                }
            };
            bench.check_shared(&checks, &expected, &is_equal, &[0]);
        }
    }
}

#[test]
fn an_array_of_values_has_a_limit() {
    let bench = Bench::new();
    let ty = SqlType::double_array(1);
    let aggregate = create(Function::ArrayAgg, &[SqlType::DOUBLE], ty, &[3]);
    let columns = [Column::of(&[1.0; 4]), Column::of(&[0i64, 1, 2, 3])];
    let args = bench.vectors(&columns);
    let message = "array_agg: array size exceeds configured maximum [maxArrayElementCount=3]";
    let mut heap = Heap::new(bench.tas.allocator());
    let mut groups = super::Groups::new(&*aggregate, 3, 0);
    aggregate
        .update_all(&args, Sel::All(3), groups.state(0), &mut heap)
        .unwrap();
    let all = aggregate.update_all(&args, Sel::All(4), groups.state(1), &mut heap);
    assert_eq!(all.unwrap_err().message(), message);
    let bases = groups.bases(&[0]);
    let one = aggregate.update(&args, Sel::Rows(&[3]), groups.states(&bases), &mut heap);
    assert_eq!(one.unwrap_err().message(), message);
}

#[test]
fn time_weighted_averages() {
    let mut bench = Bench::new();
    let args = [SqlType::DOUBLE, SqlType::TIMESTAMP_MICRO];
    let aggregate = create(Function::Twap, &args, SqlType::DOUBLE, &[]);
    for rows in ROWS {
        // prices and times whose products are exact, so that every order of rows is
        let prices = mixed(&mut bench.rng, rows, &[f64::NAN], |rng| {
            rng.random_range(-400..400) as f64 * 0.25
        });
        let tokens = tokens(&mut bench.rng, rows);
        for is_same_time in [false, true] {
            let times: Vec<i64> = tokens
                .iter()
                .map(|&token| match token % 7 {
                    3 => i64::MIN,
                    _ if is_same_time => 77,
                    _ => token * 16,
                })
                .collect();
            let checks = Checks {
                name: format!("twap of {rows} prices"),
                aggregate: &*aggregate,
                columns: vec![Column::of(&prices), Column::of(&times), Column::of(&tokens)],
                result: SqlType::DOUBLE,
                is_ordered: false,
                merges: true,
            };
            let quotes: Vec<(f64, i64)> =
                prices.iter().copied().zip(times.iter().copied()).collect();
            let expected = |rows: &[usize]| {
                let mut quotes = in_order(rows, &tokens, &quotes);
                quotes.retain(|(price, time)| !price.is_nan() && *time != i64::MIN);
                let (Some(first), Some(last)) = (quotes.first(), quotes.last()) else {
                    return Outcome::of(f64::NAN);
                };
                let covered = last.1 - first.1;
                Outcome::of(match covered {
                    0 => quotes.iter().map(|quote| quote.0).sum::<f64>() / quotes.len() as f64,
                    _ => {
                        let pairs = quotes.windows(2);
                        let area: f64 = pairs
                            .map(|pair| pair[0].0 * (pair[1].1 - pair[0].1) as f64)
                            .sum();
                        area / covered as f64
                    }
                })
            };
            bench.check_shared(&checks, &expected, &is_equal, &[0]);
        }
    }
}

const BARS: [char; 8] = [
    '\u{2581}', '\u{2582}', '\u{2583}', '\u{2584}', '\u{2585}', '\u{2586}', '\u{2587}', '\u{2588}',
];

#[test]
fn sparklines() {
    let mut bench = Bench::new();
    let (nan, ty) = (bits(f64::NAN), SqlType::VARCHAR);
    // the bounds of the values, or those of the call, and results of a few bars
    for (min, max, width) in [
        (None, None, None),
        (Some(-1.0), Some(4.0), Some(5)),
        (None, Some(2.5), Some(100)),
    ] {
        let params = [
            min.map_or(nan, bits),
            max.map_or(nan, bits),
            width.is_some() as i64,
            width.unwrap_or(0) as i64,
            1,
            2,
            5000,
        ];
        let aggregate = create(Function::Sparkline, &[SqlType::DOUBLE], ty, &params);
        for rows in ROWS {
            let values = mixed(&mut bench.rng, rows, &[f64::NAN], |rng| {
                rng.random_range(0..16) as f64 * 0.25
            });
            let tokens = tokens(&mut bench.rng, rows);
            let checks = Checks {
                name: format!("sparkline of {rows} values"),
                aggregate: &*aggregate,
                columns: vec![Column::of(&values), Column::of(&tokens)],
                result: ty,
                is_ordered: false,
                merges: true,
            };
            let expected = |rows: &[usize]| {
                let mut values = in_order(rows, &tokens, &values);
                values.retain(|value| !value.is_nan());
                if values.is_empty() {
                    return Outcome::Null;
                }
                let min = min.unwrap_or(values.iter().copied().fold(f64::MAX, f64::min));
                let max = max.unwrap_or(values.iter().copied().fold(f64::MIN, f64::max));
                let count = values.len().min(width.unwrap_or(usize::MAX));
                let size = values.len() as f64 / count as f64;
                let bars: String = (0..count)
                    .map(|bar| {
                        let from = (bar as f64 * size) as usize;
                        let to = ((bar + 1) as f64 * size) as usize;
                        let bucket = &values[from..to];
                        let value = bucket.iter().sum::<f64>() / bucket.len() as f64;
                        match min == max {
                            true => BARS[7],
                            false => {
                                BARS[((value.clamp(min, max.max(min)) - min) / (max - min) * 7.0)
                                    as usize]
                            }
                        }
                    })
                    .collect();
                text_outcome(Some(&bars), ty)
            };
            // the least value may lie above the greatest one that the call has
            let is_valid = |rows: &[usize]| {
                let values = rows.iter().map(|&row| values[row]);
                min.is_some()
                    || max.is_none()
                    || values.fold(f64::MAX, f64::min) < max.unwrap_or(0.0)
            };
            let same = |a: &Outcome, b: &Outcome, rows: &[usize]| a == b || !is_valid(rows);
            bench.check_shared(&checks, &expected, &same, &[0]);
        }
    }
}

#[test]
fn a_sparkline_of_wrong_arguments_fails() {
    let bench = Bench::new();
    let columns = [Column::of(&[1.0, 2.0, 3.0]), Column::of(&[0i64, 1, 2])];
    let args = bench.vectors(&columns);
    let failed = |params: &[i64]| {
        let aggregate = create(
            Function::Sparkline,
            &[SqlType::DOUBLE],
            SqlType::VARCHAR,
            params,
        );
        let mut heap = Heap::new(bench.tas.allocator());
        let mut groups = super::Groups::new(&*aggregate, 2, 0);
        aggregate
            .update_all(&args, Sel::All(3), groups.state(1), &mut heap)
            .map_err(|error| error.message().to_string())?;
        let checks = Checks {
            name: "sparkline".to_string(),
            aggregate: &*aggregate,
            columns: vec![],
            result: SqlType::VARCHAR,
            is_ordered: false,
            merges: false,
        };
        let bases = groups.bases(&[0, 1]);
        let results = bench.results(&checks, groups.states(&bases), &mut heap);
        // a group without values has no error
        assert_eq!(results[0], Outcome::Null);
        Ok::<Outcome, String>(results[1].clone())
    };
    let (one, two) = (bits(1.0), bits(2.0));
    let message = "[7] sparkline() min must not exceed max [min=2.0, max=1.0]";
    assert_eq!(
        failed(&[two, one, 1, 5, 7, 9, 10]),
        Ok(Outcome::Failed(message.to_string()))
    );
    let message = "[9] width must be a positive integer";
    assert_eq!(
        failed(&[one, two, 1, 0, 7, 9, 10]),
        Ok(Outcome::Failed(message.to_string()))
    );
    let message = "sparkline() result exceeds max size of 6 bytes";
    assert_eq!(failed(&[one, two, 0, 0, 7, 9, 2]), Err(message.to_string()));
}

/// Checks a percentile function over DOUBLE values at one fraction and at a list.
fn check_percentiles(function: Function, specials: &[f64], percentile: fn(&[f64], f64) -> f64) {
    let mut bench = Bench::new();
    let list = SqlType::double_array(1);
    for rows in ROWS {
        let values = mixed(&mut bench.rng, rows, specials, |rng| {
            rng.random_range(-4000..4000) as f64 * 0.25
        });
        let sorted = |rows: &[usize]| {
            let mut values: Vec<f64> = rows
                .iter()
                .map(|&row| values[row])
                .filter(|value| value.is_finite())
                .collect();
            values.sort_by(f64::total_cmp);
            values
        };
        let mut check =
            |name: String, result, params: &[i64], expected: &dyn Fn(&[usize]) -> Outcome| {
                let aggregate = create(function, &[SqlType::DOUBLE], result, params);
                let checks = Checks {
                    name,
                    aggregate: &*aggregate,
                    columns: vec![Column::of(&values)],
                    result,
                    is_ordered: false,
                    merges: true,
                };
                bench.check(&checks, expected, &is_equal);
            };
        const FRACTIONS: [f64; 6] = [0.0, 0.07, 0.25, 0.5, 0.99, 1.0];
        for fraction in FRACTIONS {
            let expected = |rows: &[usize]| {
                let values = sorted(rows);
                Outcome::of(if values.is_empty() {
                    f64::NAN
                } else {
                    percentile(&values, fraction)
                })
            };
            let name = format!("{function:?} {fraction} of {rows} values");
            check(name, SqlType::DOUBLE, &[5, 0, bits(fraction)], &expected);
        }
        let mut params = vec![5, 1];
        params.extend(FRACTIONS.map(bits));
        let expected = |rows: &[usize]| {
            let values = sorted(rows);
            let elements = FRACTIONS.map(|fraction| match values.is_empty() {
                true => f64::NAN,
                false => percentile(&values, fraction),
            });
            match values.is_empty() {
                true => Outcome::Null,
                false => Grid {
                    shape: vec![elements.len()],
                    elements: elements.to_vec(),
                }
                .outcome(),
            }
        };
        check(
            format!("{function:?} of {rows} values"),
            list,
            &params,
            &expected,
        );
    }
}

/// The first value that `fraction` of the values do not pass.
fn discrete(count: usize, fraction: f64) -> usize {
    (1..count)
        .find(|&rank| rank as f64 / count as f64 >= fraction)
        .unwrap_or(count)
        - 1
}

#[test]
fn percentiles() {
    let (nan, infinity) = (f64::NAN, f64::INFINITY);
    let specials = [nan, 0.0, -0.0, f64::MAX, f64::MIN, infinity, -infinity];
    check_percentiles(Function::PercentileDisc, &specials, |values, fraction| {
        values[discrete(values.len(), fraction)]
    });
    check_percentiles(
        Function::PercentileCont,
        &specials[..3],
        |values, fraction| {
            let place = fraction * (values.len() - 1) as f64;
            let (low, high) = (place.floor() as usize, place.ceil() as usize);
            match low == high {
                true => values[low],
                false => values[low] + (values[high] - values[low]) * (place - low as f64),
            }
        },
    );
    let mut bench = Bench::new();
    for rows in ROWS {
        let values = mixed(
            &mut bench.rng,
            rows,
            &[i64::MIN, i64::MIN + 1, i64::MAX],
            |rng| rng.random_range(-90..90),
        );
        for fraction in [0.0, 0.3, 1.0] {
            let aggregate = create(
                Function::PercentileDisc,
                &[SqlType::LONG],
                SqlType::LONG,
                &[5, 0, bits(fraction)],
            );
            let checks = Checks {
                name: format!("percentile_disc {fraction} of {rows} LONG values"),
                aggregate: &*aggregate,
                columns: vec![Column::of(&values)],
                result: SqlType::LONG,
                is_ordered: false,
                merges: true,
            };
            let expected = |rows: &[usize]| {
                let mut values: Vec<i64> = rows
                    .iter()
                    .map(|&row| values[row])
                    .filter(|&value| value != i64::MIN)
                    .collect();
                values.sort();
                Outcome::of(match values.is_empty() {
                    true => i64::MIN,
                    false => values[discrete(values.len(), fraction)],
                })
            };
            bench.check(&checks, &expected, &is_equal);
        }
    }
}

#[test]
fn percentiles_out_of_range_fail() {
    let bench = Bench::new();
    let columns = [Column::of(&[1.0])];
    let args = bench.vectors(&columns);
    let list = SqlType::double_array(1);
    let range = |actual: &str| {
        format!("[5] invalid percentile [expected=range(0.0, 1.0), actual={actual}]")
    };
    let null = "[5] percentile array must not be NULL".to_string();
    let nested = "[5] array is not one-dimensional".to_string();
    for (result, params, message) in [
        (SqlType::DOUBLE, vec![0, bits(1.5)], range("1.5")),
        (SqlType::DOUBLE, vec![0, bits(-0.1)], range("-0.1")),
        (SqlType::DOUBLE, vec![0, bits(f64::NAN)], range("NaN")),
        (list, vec![1, bits(0.5), bits(2.0)], range("2.0")),
        (list, vec![2], null),
        (list, vec![3], nested),
    ] {
        for function in [Function::PercentileCont, Function::ApproxPercentile] {
            let mut all = if function == Function::PercentileCont {
                vec![5]
            } else {
                vec![3, 5]
            };
            all.extend(&params);
            let aggregate = create(function, &[SqlType::DOUBLE], result, &all);
            let mut heap = Heap::new(bench.tas.allocator());
            let mut groups = super::Groups::new(&*aggregate, 2, 0);
            aggregate
                .update_all(&args, Sel::All(1), groups.state(1), &mut heap)
                .unwrap();
            let checks = Checks {
                name: String::new(),
                aggregate: &*aggregate,
                columns: vec![],
                result,
                is_ordered: false,
                merges: false,
            };
            let bases = groups.bases(&[0, 1]);
            let results = bench.results(&checks, groups.states(&bases), &mut heap);
            let none = if result == list {
                Outcome::Null
            } else {
                Outcome::of(f64::NAN)
            };
            assert_eq!(results, [none, Outcome::Failed(message.clone())]);
        }
    }
}

/// Whether two doubles, or two arrays of them, differ by at most `error` of the first.
fn is_near(a: &Outcome, b: &Outcome, error: f64) -> bool {
    let (Outcome::Bytes(a), Outcome::Bytes(b)) = (a, b) else {
        return a == b;
    };
    let doubles = |bytes: &[u8]| -> Vec<f64> {
        let words = bytes.as_chunks::<8>().0.iter();
        words.map(|word| f64::from_le_bytes(*word)).collect()
    };
    let (a, b) = (doubles(a), doubles(b));
    a.len() == b.len()
        && a.iter()
            .zip(&b)
            .all(|(a, b)| a.to_bits() == b.to_bits() || (a - b).abs() <= a.abs() * error)
}

#[test]
fn approximate_percentiles_keep_their_digits() {
    let mut bench = Bench::new();
    const FRACTIONS: [f64; 5] = [0.0, 0.1, 0.5, 0.9, 1.0];
    let percentile = |values: &[f64], fraction: f64| {
        let rank = (fraction.next_down() * values.len() as f64).ceil().max(1.0) as usize;
        values[rank.min(values.len()) - 1]
    };
    for precision in 0..=5 {
        let error = 10f64.powi(-precision);
        for rows in [0, 1, 2, 65, 1500] {
            let longs: Vec<i64> = mixed(
                &mut bench.rng,
                rows,
                &[i64::MIN, 0, 1, 999, 1000, 1001],
                |rng| rng.random_range(0..1i64 << 40) >> rng.random_range(0..40),
            );
            // of 46 binary orders, as many as a histogram of five digits can cover
            let doubles: Vec<f64> = mixed(
                &mut bench.rng,
                rows,
                &[f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 0.0],
                |rng| rng.random_range(0.5..1.0) * 2f64.powi(rng.random_range(-22..24)),
            );
            for is_long in [true, false] {
                let values: Vec<Option<f64>> = (0..rows)
                    .map(|row| match is_long {
                        true => (longs[row] != i64::MIN).then_some(longs[row] as f64),
                        false => doubles[row].is_finite().then_some(doubles[row]),
                    })
                    .collect();
                let (ty, column) = match is_long {
                    true => (SqlType::LONG, Column::of(&longs)),
                    false => (SqlType::DOUBLE, Column::of(&doubles)),
                };
                let sorted = |rows: &[usize]| {
                    let mut values: Vec<f64> = rows.iter().filter_map(|&row| values[row]).collect();
                    values.sort_by(f64::total_cmp);
                    values
                };
                let list = SqlType::double_array(1);
                let mut params = vec![precision as i64, 5, 1];
                params.extend(FRACTIONS.map(bits));
                let aggregate = create(Function::ApproxPercentile, &[ty], list, &params);
                let checks = Checks {
                    name: format!(
                        "approx_percentile of {rows} values of {ty} to {precision} digits"
                    ),
                    aggregate: &*aggregate,
                    columns: vec![column.clone()],
                    result: list,
                    is_ordered: false,
                    merges: true,
                };
                let expected = |rows: &[usize]| {
                    let values = sorted(rows);
                    if values.is_empty() {
                        return Outcome::Null;
                    }
                    let elements = FRACTIONS
                        .map(|fraction| percentile(&values, fraction))
                        .to_vec();
                    Grid { shape: vec![elements.len()], elements }.outcome()
                };
                bench.check(&checks, &expected, &|a, b, _| is_near(a, b, error));
                let median = [precision as i64, 5, 0, bits(0.5)];
                let aggregate = create(Function::ApproxMedian, &[ty], SqlType::DOUBLE, &median);
                let checks = Checks {
                    aggregate: &*aggregate,
                    result: SqlType::DOUBLE,
                    ..checks
                };
                let expected = |rows: &[usize]| {
                    let values = sorted(rows);
                    Outcome::of(if values.is_empty() {
                        f64::NAN
                    } else {
                        percentile(&values, 0.5)
                    })
                };
                bench.check(&checks, &expected, &|a, b, _| is_near(a, b, error));
            }
        }
    }
}

/// A dense column counts blocks of values, a selection one value at a time: each value has
/// the same slot in both.
#[test]
fn blocks_of_a_histogram_count_like_single_values() {
    let mut bench = Bench::new();
    let fractions: Vec<f64> = (0..=200).map(|step| step as f64 / 200.0).collect();
    // on both sides of the ends of the buckets, and of the numbers that a double holds
    let longs: Vec<i64> = (0..63)
        .flat_map(|bits| [-1, 0, 1].map(|step| (1i64 << bits) + step))
        .chain([i64::MIN, 999, 1000, 1001, i64::MAX, i64::MAX - 1])
        .collect();
    let doubles = |orders: std::ops::RangeInclusive<i32>| -> Vec<f64> {
        orders
            .flat_map(|order| {
                let power = 2f64.powi(order);
                [power.next_down(), power, power.next_up(), 1.5 * power]
            })
            .chain([f64::NAN, 0.0, -0.0])
            .collect()
    };
    // the doubles of a histogram span less than 63 powers of two, at any magnitude
    for (precision, orders) in [(0, 20), (1, 20), (2, 20), (3, 15)] {
        for limit in [100, 1 << 30, i64::MAX] {
            let longs: Vec<i64> = longs.iter().copied().filter(|&v| v <= limit).collect();
            // whole blocks without NULL, and blocks with them
            let picks = [&longs[..], &[7, 8, 1 << 20], &[i64::MIN, 5]].map(|picks| {
                let picks = picks.iter().copied().filter(|&v| v <= limit);
                picks.collect::<Vec<_>>()
            });
            for picks in picks {
                let column = Column::of(&mixed(&mut bench.rng, 3000, &picks, |rng| {
                    rng.random_range(0..=limit) >> rng.random_range(0..60)
                }));
                same_by_blocks(&mut bench, SqlType::LONG, column, precision, &fractions);
            }
        }
        for (center, orders) in [(0, 0), (0, 3), (0, orders), (900, orders), (-900, orders)] {
            let orders = center - orders..=center + orders;
            let picks = doubles(orders.clone());
            let column = Column::of(&mixed(&mut bench.rng, 3000, &picks, |rng| {
                rng.random_range(1.0..2.0) * 2f64.powi(rng.random_range(orders.clone()))
            }));
            same_by_blocks(&mut bench, SqlType::DOUBLE, column, precision, &fractions);
        }
        for value in [0.0, 1.0, 1e300] {
            let column = Column::of(&vec![value; 100]);
            same_by_blocks(&mut bench, SqlType::DOUBLE, column, precision, &fractions);
        }
    }
}

#[test]
fn a_histogram_moves_the_counts_of_blocks() {
    let mut bench = Bench::new();
    let fractions: Vec<f64> = (0..=40).map(|step| step as f64 / 40.0).collect();
    let power = |order: i32| 1.5 * 2f64.powi(order);
    // The first value lies in the lowest order of its range, or in the highest one when it is
    // past 2^800. The blocks stay within the range or reach its ends, or have next to no
    // numbers, and the value after them lies outside.
    for (precision, first) in (0..=3).flat_map(|precision| [(precision, 0), (precision, 900)]) {
        for of_block in (first - 12..=first + 12).step_by(2) {
            for outside in (first - 28..=first + 28).step_by(7) {
                for others in [[power(of_block); 3], [f64::NAN; 3], [0.0, f64::NAN, 0.0]] {
                    let mut values = vec![power(first)];
                    for _ in 0..4 {
                        values.push(power(of_block));
                        values.extend(others);
                    }
                    values.push(power(outside));
                    let column = Column::of(&values);
                    same_by_blocks(&mut bench, SqlType::DOUBLE, column, precision, &fractions);
                }
            }
        }
        // a range that holds nothing but zeros moves as far as it has to
        let zeros = [&[0.0; 16][..], &[0.0, f64::NAN].repeat(8), &[power(first)]].concat();
        let column = Column::of(&zeros);
        same_by_blocks(&mut bench, SqlType::DOUBLE, column, precision, &fractions);
    }
}

/// Checks that all rows of `column` give the same percentiles in every tier as a column and
/// as a selection.
fn same_by_blocks(
    bench: &mut Bench,
    ty: SqlType,
    column: Column,
    precision: i64,
    fractions: &[f64],
) {
    let list = SqlType::double_array(1);
    let mut params = vec![precision, 5, 1];
    params.extend(fractions.iter().map(|&fraction| bits(fraction)));
    let rows: Vec<u32> = (0..column.rows as u32).collect();
    for tier in tiers() {
        let aggregate = create_on(tier, Function::ApproxPercentile, &[ty], list, &params);
        let checks = Checks {
            name: String::new(),
            aggregate: &*aggregate,
            columns: vec![],
            result: list,
            is_ordered: false,
            merges: false,
        };
        let columns = [column.clone()];
        let args = bench.vectors(&columns);
        let mut heap = Heap::new(bench.tas.allocator());
        let mut groups = Groups::new(&*aggregate, 2, 0);
        for (group, sel) in [Sel::All(rows.len()), Sel::Rows(&rows)]
            .into_iter()
            .enumerate()
        {
            aggregate
                .update_all(&args, sel, groups.state(group), &mut heap)
                .unwrap();
        }
        let bases = groups.bases(&[0, 1]);
        let results = bench.results(&checks, groups.states(&bases), &mut heap);
        assert_eq!(results[0], results[1], "{ty} to {precision} digits");
    }
}

#[test]
fn a_histogram_moves_its_counts() {
    // each value lies outside of the range that the ones before it need
    let bench = Bench::new();
    let zeros_and = |values: &[f64]| -> Vec<f64> { [&[0.0], values, &[0.0]].concat() };
    for precision in [0, 2, 3, 5] {
        for values in [
            zeros_and(&[1.0, 1e3, 1e6, 1e9]),
            zeros_and(&[1.0, 1e-3, 1e-6, 1e-9]),
            zeros_and(&[1e-200, 1e-201, 1e-199]),
            zeros_and(&[1e200, 3e200, 1e198, 5.0 * 1e200]),
            vec![1.0, 1024.0, 1.0 / 1024.0],
            vec![2f64.powi(-1000), 2f64.powi(-1001)],
            vec![f64::from_bits((1023 + 1022) << 52)],
        ] {
            let mut sorted = values.clone();
            sorted.sort_by(f64::total_cmp);
            for (rank, &value) in sorted.iter().enumerate() {
                let fraction = (rank as f64 + 0.5) / sorted.len() as f64;
                let params = [precision, 5, 0, bits(fraction)];
                let aggregate = create(
                    Function::ApproxPercentile,
                    &[SqlType::DOUBLE],
                    SqlType::DOUBLE,
                    &params,
                );
                let checks = Checks {
                    name: String::new(),
                    aggregate: &*aggregate,
                    columns: vec![],
                    result: SqlType::DOUBLE,
                    is_ordered: false,
                    merges: false,
                };
                let columns = [Column::of(&values)];
                let args = bench.vectors(&columns);
                let mut heap = Heap::new(bench.tas.allocator());
                let mut groups = super::Groups::new(&*aggregate, 3, 0);
                let (all, half) = (values.len(), values.len() / 2);
                let rows: Vec<u32> = (0..all as u32).collect();
                for (group, rows) in [(0, &rows[..]), (1, &rows[..half]), (2, &rows[half..])] {
                    aggregate
                        .update_all(&args, Sel::Rows(rows), groups.state(group), &mut heap)
                        .unwrap();
                }
                let (into, from) = (groups.bases(&[1]), groups.bases(&[2]));
                aggregate
                    .merge(
                        groups.states(&into),
                        groups.states(&from).shared(),
                        &mut heap,
                    )
                    .unwrap();
                let bases = groups.bases(&[0, 1]);
                for result in bench.results(&checks, groups.states(&bases), &mut heap) {
                    let error = 10f64.powi(-(precision as i32));
                    assert!(
                        is_near(&Outcome::of(value), &result, error),
                        "{precision} digits, {values:?}: {value} but {result:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn values_that_a_histogram_refuses() {
    let bench = Bench::new();
    let refused = |ty: SqlType, digits: i64, column: Column| {
        let rows = column.rows;
        let columns = [column];
        let args = bench.vectors(&columns);
        let aggregate = create(
            Function::ApproxMedian,
            &[ty],
            SqlType::DOUBLE,
            &[digits, 5, 0, bits(0.5)],
        );
        let mut heap = Heap::new(bench.tas.allocator());
        let mut groups = super::Groups::new(&*aggregate, 1, 0);
        let error = aggregate
            .update_all(&args, Sel::All(rows), groups.state(0), &mut heap)
            .unwrap_err();
        assert!(matches!(error.kind(), KernelErrorKind::Query));
        error.message().to_string()
    };
    // both ends are powers of 2, which the message tells with all their digits
    let assert_range = |message: &str, lowest: f64, limit: f64| {
        let (_, range) = message.split_once("current covered range [").unwrap();
        let (range, _) = range.split_once(')').unwrap();
        let (from, to) = range.split_once(", ").unwrap();
        for (bound, expected) in [(from, lowest), (to, limit)] {
            let ratio = bound.parse::<f64>().unwrap() / expected;
            assert!((ratio - 1.0).abs() < 1e-15, "{bound} for {expected}");
        }
    };
    assert_eq!(
        refused(SqlType::LONG, 3, Column::of(&[-1i64])),
        "Histogram recorded value cannot be negative."
    );
    let message = refused(SqlType::DOUBLE, 3, Column::of(&[-1.5]));
    assert!(message
        .starts_with("The value -1.5 is out of bounds for histogram, current covered range ["));
    // where `DoubleHistogram` begins with FIRST_RANGE = 1000: ratio = 2^(10 + 1) = 2^11
    assert_range(&message, 2f64.powi(800), 2f64.powi(811));
    assert!(message.contains("Caused by: [-1] Negative values cannot be recorded\n"));
    // the ratio of an integer to so small a value passes the DOUBLE range, in legacy as well
    let message = refused(SqlType::DOUBLE, 3, Column::of(&[f64::MIN_POSITIVE]));
    assert!(message.contains("value 9223372036854775807 outside of histogram covered range"));
    let message = refused(SqlType::DOUBLE, 3, Column::of(&[f64::MAX]));
    assert!(message.contains("Caused by: [-1] Values above "));
    // values further apart than the slots of a histogram: the doubling steps stop at 2^36 wide
    // before the next step would overflow i64::MAX
    let message = refused(SqlType::DOUBLE, 5, Column::of(&[446_814.9, 1e-9]));
    assert_range(&message, 524_288.0 / 2f64.powi(36), 524_288.0);
    assert!(message
        .starts_with("The value 1.0E-9 is out of bounds for histogram, current covered range ["));
    assert!(message.ends_with(
        ", 524288.0) cannot be extended any further.\n\
         Caused by: [-1] Cannot resize histogram covered range beyond (1L << 63) / (1L << 17) - 1.\n\
         Caused by: [-1] Operation would overflow, would discard recorded value counts\n\
         Hint: Try normalizing your values to fit into the covered range\n\
         Or lower the histogram precision (for example, use approx_median(x, 0))"
    ));
}

/// The orders of the values and the ways to split them among drivers all give the same counts,
/// or no histogram.
#[test]
fn a_histogram_takes_values_in_any_order() {
    fn permutations(values: &[f64]) -> Vec<Vec<f64>> {
        let Some((&first, rest)) = values.split_first() else {
            return vec![vec![]];
        };
        let rest = permutations(rest);
        let places = |values: &Vec<f64>| {
            let values = values.clone();
            (0..=values.len()).map(move |place| {
                let mut values = values.clone();
                values.insert(place, first);
                values
            })
        };
        rest.iter().flat_map(places).collect()
    }
    let bench = Bench::new();
    let list = SqlType::double_array(1);
    let power = |order: i32| 1.5 * 2f64.powi(order);
    // the binary orders that a histogram covers at most
    for (precision, orders) in [(0, 63), (1, 59), (3, 53), (5, 46)] {
        // `DoubleHistogram` takes the values of the first set to 5 digits in some orders alone
        let sets = [
            (vec![97_831.013, 446_814.947, 0.0, 0.0296, 1.37e-6], true),
            (vec![power(0), power(orders - 1), power(20), 0.0], true),
            (vec![power(0), power(orders), power(20), 0.0], false),
            (vec![power(900), power(901 - orders), power(870), 0.0], true),
            (vec![power(900), power(900 - orders), power(870)], false),
        ];
        for (values, is_covered) in sets {
            let mut sorted = values.clone();
            sorted.sort_by(f64::total_cmp);
            let mut params = vec![precision, 5, 1];
            let of_each = |rank| bits((rank as f64 + 0.5) / values.len() as f64);
            params.extend((0..values.len()).map(of_each));
            let ty = SqlType::DOUBLE;
            let aggregate = create(Function::ApproxPercentile, &[ty], list, &params);
            let mut results = vec![];
            for (order, split) in permutations(&values)
                .into_iter()
                .flat_map(|order| (0..order.len()).map(move |split| (order.clone(), split)))
            {
                let rows: Vec<u32> = (0..order.len() as u32).collect();
                let columns = [Column::of(&order)];
                let args = bench.vectors(&columns);
                let mut heap = Heap::new(bench.tas.allocator());
                let mut groups = super::Groups::new(&*aggregate, 2, 0);
                let parts = [&rows[split..], &rows[..split]];
                let mut outcome = Ok(());
                for (group, rows) in parts.into_iter().enumerate() {
                    let state = groups.state(group);
                    let added = aggregate.update_all(&args, Sel::Rows(rows), state, &mut heap);
                    outcome = outcome.and(added);
                }
                let (into, from) = (groups.bases(&[0]), groups.bases(&[1]));
                let outcome = outcome.and_then(|()| {
                    let from = groups.states(&from).shared();
                    aggregate.merge(groups.states(&into), from, &mut heap)
                });
                assert_eq!(outcome.is_ok(), is_covered, "{precision} digits, {order:?}");
                if is_covered {
                    let states = groups.states(&into);
                    results.extend(
                        bench
                            .outcomes(&*aggregate, list, states, &mut heap)
                            .unwrap(),
                    );
                }
            }
            for result in &results {
                assert_eq!(*result, results[0], "{precision} digits, {values:?}");
            }
            if let Some(Outcome::Bytes(bytes)) = results.first() {
                let error = 10f64.powi(-(precision as i32));
                let found = bytes[8..].as_chunks::<8>().0.iter();
                for (&value, &found) in sorted.iter().zip(found) {
                    let found = Outcome::of(f64::from_le_bytes(found));
                    assert!(
                        is_near(&Outcome::of(value), &found, error),
                        "{value} {found:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn approximate_counts() {
    // always the same values: the error of a sketch has no bound that random ones keep, as
    // an ideal one of 16 registers more than doubles one count of 170
    let mut bench = Bench { rng: StdRng::seed_from_u64(2), ..Bench::new() };
    for precision in [4, 10, 14, 18] {
        for (distinct, rows) in [(1, 1), (40, 3000), (30_000, 30_000)] {
            let values: Vec<i64> = (0..rows)
                .map(|row| match row % 11 {
                    0 => i64::MIN,
                    _ => bench.rng.random_range(0..distinct) * 1_000_003,
                })
                .collect();
            let ints: Vec<i32> = values
                .iter()
                .map(|&value| {
                    if value == i64::MIN {
                        i32::MIN
                    } else {
                        value as i32
                    }
                })
                .collect();
            for (ty, column, result) in [
                (SqlType::LONG, Column::of(&values), SqlType::LONG),
                (SqlType::INT, Column::of(&ints), SqlType::LONG),
            ] {
                let aggregate = create(Function::ApproxCountDistinct, &[ty], result, &[precision]);
                let checks = Checks {
                    name: format!("approx_count_distinct of {rows} values of {ty} to {precision}"),
                    aggregate: &*aggregate,
                    columns: vec![column],
                    result,
                    is_ordered: false,
                    merges: true,
                };
                let count = |rows: &[usize]| {
                    let values = rows.iter().map(|&row| values[row]);
                    values
                        .filter(|&value| value != i64::MIN)
                        .collect::<BTreeSet<_>>()
                        .len() as i64
                };
                let expected = |rows: &[usize]| Outcome::of(count(rows));
                // 5 standard errors, and collisions of the few registers of a set
                let error = 5.0 * 1.04 / 2f64.powi(precision as i32).sqrt();
                let same = |a: &Outcome, b: &Outcome, _: &[usize]| {
                    let [a, b] = [a, b].map(|outcome| match outcome {
                        Outcome::Bytes(bytes) => {
                            i64::from_le_bytes(bytes.as_slice().try_into().unwrap())
                        }
                        _ => panic!("not a count"),
                    });
                    (a - b).abs() as f64 <= (a as f64 * error).max(if a < 5 { 0.0 } else { 3.0 })
                };
                bench.check(&checks, &expected, &same);
            }
        }
    }
}

#[test]
fn a_sketch_does_not_depend_on_the_split() {
    // the registers of any split are those of all rows, so the estimates are equal
    let mut bench = Bench::new();
    let values: Vec<i64> = (0..20_000)
        .map(|_| bench.rng.random_range(0..1i64 << 40))
        .collect();
    let columns = [Column::of(&values)];
    let args = bench.vectors(&columns);
    for precision in 4..=18 {
        let aggregate = create(
            Function::ApproxCountDistinct,
            &[SqlType::LONG],
            SqlType::LONG,
            &[precision],
        );
        let checks = Checks {
            name: String::new(),
            aggregate: &*aggregate,
            columns: vec![],
            result: SqlType::LONG,
            is_ordered: false,
            merges: false,
        };
        let mut heap = Heap::new(bench.tas.allocator());
        for split in [1, 10, 5000, 10_000, 19_990] {
            let mut groups = super::Groups::new(&*aggregate, 4, 0);
            let rows: Vec<u32> = (0..values.len() as u32).collect();
            for (group, rows) in [
                (0, &rows[..]),
                (1, &rows[..split]),
                (2, &rows[split..]),
                (3, &rows[..split]),
            ] {
                aggregate
                    .update_all(&args, Sel::Rows(rows), groups.state(group), &mut heap)
                    .unwrap();
            }
            // into the larger part, and what both have
            for (into, from) in [(1, 2), (1, 3)] {
                let (into, from) = (groups.bases(&[into]), groups.bases(&[from]));
                aggregate
                    .merge(
                        groups.states(&into),
                        groups.states(&from).shared(),
                        &mut heap,
                    )
                    .unwrap();
            }
            let bases = groups.bases(&[0, 1]);
            let results = bench.results(&checks, groups.states(&bases), &mut heap);
            assert_eq!(
                results[0], results[1],
                "precision {precision}, split at {split}"
            );
        }
    }
}

/// Exhaustively tests the specialized 1-byte direct-array path for `count_distinct(SYMBOL)`:
/// empty input, all-NULLs, mixed NULLs and key 0, sparse dictionaries, dynamic growth across
/// thresholds and fallback past 1 MiB, negative non-NULL keys, FILTER selections, multi-group
/// duplicate chunks, parallel byte/table merges, and tight memory limits.
#[test]
fn symbol_count_distinct_direct_array_edge_cases() {
    let bench = Bench::new();
    let agg = create(
        Function::CountDistinct,
        &[SqlType::SYMBOL],
        SqlType::LONG,
        &[],
    );
    let checks = Checks {
        name: String::from("symbol count_distinct"),
        aggregate: &*agg,
        columns: vec![],
        result: SqlType::LONG,
        is_ordered: false,
        merges: false,
    };
    let read_i64 = |outcome: &Outcome| match outcome {
        Outcome::Bytes(bytes) => i64::from_le_bytes(bytes.as_slice().try_into().unwrap()),
        other => panic!("expected i64 bytes, got {other:?}"),
    };

    // 1. Empty input, all-NULL input, single key 0, mixed NULL + sparse keys, dynamic growth
    //    (10 -> 1k -> 150k -> 600k -> 2M fallback to hash table), negative non-NULL keys.
    let sparse: Vec<i32> = (0..4_000).map(|i| (i % 500) * 199).collect();
    let mut dynamic = Vec::with_capacity(6_000);
    for i in 0..1_000 {
        dynamic.push(i % 10);
    }
    for i in 0..1_000 {
        dynamic.push(if i % 7 == 0 { i32::MIN } else { i % 1_000 });
    }
    for i in 0..1_000 {
        dynamic.push((i % 200) * 750);
    }
    for i in 0..1_000 {
        dynamic.push(500_000 + (i % 300));
    }
    // Exceeds EAGER_SYMBOL_MAX_BYTES (1 MiB) -> clean fallback to hash set
    for i in 0..2_000 {
        dynamic.push(2_000_000 + (i % 400));
    }
    let negatives: Vec<i32> = [
        [0, 1, 2, i32::MIN].repeat(20),
        vec![-1, -2, -42, i32::MIN + 1, i32::MAX, i32::MIN, 0, 50_000],
    ]
    .concat();

    for (label, data) in [
        ("empty", vec![]),
        ("all_null", vec![i32::MIN; 256]),
        (
            "only_zero_and_null",
            [vec![0; 64], vec![i32::MIN; 64]].concat(),
        ),
        ("sparse_100k", sparse),
        ("dynamic_growth_to_2m", dynamic),
        ("negatives_and_nulls", negatives),
    ] {
        let expected = data
            .iter()
            .copied()
            .filter(|&v| v != i32::MIN)
            .collect::<HashSet<_>>()
            .len() as i64;
        let col = [Column::of(&data)];
        let args = bench.vectors(&col);
        let mut heap = Heap::new(bench.tas.allocator());
        let mut groups = Groups::new(&*agg, 3, 0);
        // Whole dense run (`update_all` -> `add_run_i32::<true>`).
        agg.update_all(&args, Sel::All(data.len()), groups.state(0), &mut heap)
            .unwrap();
        // Split across two batches and merged (`merge_counts` + SIMD OR).
        let mid = data.len() / 2;
        let first_rows: Vec<u32> = (0..mid as u32).collect();
        let second_rows: Vec<u32> = (mid as u32..data.len() as u32).collect();
        agg.update_all(&args, Sel::Rows(&first_rows), groups.state(1), &mut heap)
            .unwrap();
        agg.update_all(&args, Sel::Rows(&second_rows), groups.state(2), &mut heap)
            .unwrap();
        let (into, from) = (groups.bases(&[1]), groups.bases(&[2]));
        agg.merge(
            groups.states(&into),
            groups.states(&from).shared(),
            &mut heap,
        )
        .unwrap();
        let bases = groups.bases(&[0, 1]);
        let results = bench.results(&checks, groups.states(&bases), &mut heap);
        assert_eq!(read_i64(&results[0]), expected, "{label} whole");
        assert_eq!(read_i64(&results[1]), expected, "{label} merged");
    }

    // 2. Multi-group `update` (16 groups with duplicate groups in same 32-row chunk, NULLs,
    //    sparse keys, and one group growing past 1 MiB while others stay in byte arrays).
    let mut keys = Vec::with_capacity(8_000);
    let mut grp_ids = Vec::with_capacity(8_000);
    let mut expected_sets: Vec<HashSet<i32>> = vec![HashSet::new(); 16];
    for i in 0..8_000usize {
        let g = if i % 4 == 0 { 0 } else { i % 16 };
        let val = if i % 19 == 0 {
            i32::MIN
        } else if g == 15 && i > 4_000 {
            2_500_000 + (i % 200) as i32
        } else {
            ((i * 37) % 80_000) as i32
        };
        keys.push(val);
        grp_ids.push(g);
        if val != i32::MIN {
            expected_sets[g].insert(val);
        }
    }
    let col = [Column::of(&keys)];
    let args = bench.vectors(&col);
    let mut heap = Heap::new(bench.tas.allocator());
    let mut groups = Groups::new(&*agg, 16, 0);
    let row_bases = groups.bases(&grp_ids);
    agg.update(
        &args,
        Sel::All(keys.len()),
        groups.states(&row_bases),
        &mut heap,
    )
    .unwrap();
    // Also exercise FILTER (`Sel::Rows`) on multi-group byte arrays.
    let filter_rows: Vec<u32> = (0..keys.len() as u32).step_by(3).collect();
    let mut filt_groups = Groups::new(&*agg, 16, 0);
    let filt_bases: Vec<u64> = filter_rows
        .iter()
        .map(|&r| filt_groups.bases(&[grp_ids[r as usize]])[0])
        .collect();
    agg.update(
        &args,
        Sel::Rows(&filter_rows),
        filt_groups.states(&filt_bases),
        &mut heap,
    )
    .unwrap();
    let all_g: Vec<usize> = (0..16).collect();
    let all_bases = groups.bases(&all_g);
    let res_all = bench.results(&checks, groups.states(&all_bases), &mut heap);
    for g in 0..16 {
        assert_eq!(
            read_i64(&res_all[g]),
            expected_sets[g].len() as i64,
            "group {g}"
        );
    }
    let mut filt_expected: Vec<HashSet<i32>> = vec![HashSet::new(); 16];
    for &r in &filter_rows {
        let v = keys[r as usize];
        if v != i32::MIN {
            filt_expected[grp_ids[r as usize]].insert(v);
        }
    }
    let filt_all_bases = filt_groups.bases(&all_g);
    let res_filt = bench.results(&checks, filt_groups.states(&filt_all_bases), &mut heap);
    for g in 0..16 {
        assert_eq!(
            read_i64(&res_filt[g]),
            filt_expected[g].len() as i64,
            "filtered group {g}"
        );
    }

    // 3. Tight global RSS limit and per-query MemoryTracker `free_share(8)` force fallback from
    //    eager byte array (both initial upgrade and in-place `grow_bytes`) to a hash table, with
    //    zero leaked bytes.
    let tas = TestAllocatorState::new();
    {
        let sparse_large: Vec<i32> = (0..2_000).map(|i| (i % 50) * 10_000).collect();
        let col = [Column::of(&sparse_large)];
        let args = bench.vectors(&col);
        // Tight global RSS limit: 64 KiB cannot hold a 512 KiB eager array, so `try_upgrade_symbol_bytes`
        // catches OOM and falls back cleanly to a compact hash table.
        tas.set_mem_rss_limit(64 * 1024);
        let mut heap = Heap::new(tas.allocator());
        let mut groups = Groups::new(&*agg, 1, 0);
        agg.update_all(
            &args,
            Sel::All(sparse_large.len()),
            groups.state(0),
            &mut heap,
        )
        .unwrap();
        let bases = groups.bases(&[0]);
        let results = bench.results(&checks, groups.states(&bases), &mut heap);
        assert_eq!(read_i64(&results[0]), 50);

        // Existing 16 KiB SYMBOL byte array (`0..10_000`) growing toward 512 KiB (`400_000`) under
        // a tight global RSS limit (64 KiB) falls back from `grow_bytes` OOM to a hash table.
        tas.set_mem_rss_limit(usize::MAX);
        let mut heap2 = Heap::new(tas.allocator());
        let mut g2 = Groups::new(&*agg, 1, 0);
        let initial_16k: Vec<i32> = (0..10_000).collect();
        let col_init = [Column::of(&initial_16k)];
        let args_init = bench.vectors(&col_init);
        agg.update_all(
            &args_init,
            Sel::All(initial_16k.len()),
            g2.state(0),
            &mut heap2,
        )
        .unwrap();
        // Keep room for a ~16K-slot hash table (64 KiB) but reject a 512 KiB `grow_bytes`.
        tas.set_mem_rss_limit(tas.rss_mem_used() + 128 * 1024);
        let trigger_grow: Vec<i32> = (0..64).map(|i| 400_000 + (i % 10)).collect();
        let col_grow = [Column::of(&trigger_grow)];
        let args_grow = bench.vectors(&col_grow);
        agg.update_all(
            &args_grow,
            Sel::All(trigger_grow.len()),
            g2.state(0),
            &mut heap2,
        )
        .unwrap();
        let b2 = g2.bases(&[0]);
        let r2 = bench.results(&checks, g2.states(&b2), &mut heap2);
        assert_eq!(read_i64(&r2[0]), 10_010);
    }
    assert_eq!(tas.rss_mem_used(), 0);

    // Real per-query MemoryTracker exercising `free_share(8)` on both initial eager upgrade and
    // existing 16 KiB byte-array growth toward 512 KiB.
    let tracked = TestAllocatorState::new().with_memory_tracker();
    {
        // Limit = 1 MiB -> `free_share(8)` = 128 KiB, so a 512 KiB eager array is refused cleanly
        // by `free_share(8)` before allocation and falls back to a hash table.
        tracked.set_tracker_limit(1 << 20);
        let sparse_500k: Vec<i32> = (0..2_000).map(|i| (i % 50) * 10_000).collect();
        let col = [Column::of(&sparse_500k)];
        let args = bench.vectors(&col);
        let mut heap = Heap::new(tracked.allocator());
        let mut groups = Groups::new(&*agg, 1, 0);
        agg.update_all(
            &args,
            Sel::All(sparse_500k.len()),
            groups.state(0),
            &mut heap,
        )
        .unwrap();
        let bases = groups.bases(&[0]);
        let results = bench.results(&checks, groups.states(&bases), &mut heap);
        assert_eq!(read_i64(&results[0]), 50);

        // Existing 16 KiB SYMBOL byte array (`<= 128 KiB` free_share) growing toward 512 KiB
        // (`> 128 KiB` free_share) falls back via `free_share(8)` to a hash table cleanly.
        let mut heap2 = Heap::new(tracked.allocator());
        let mut g2 = Groups::new(&*agg, 1, 0);
        let init: Vec<i32> = (0..10_000).collect();
        let col_init = [Column::of(&init)];
        let args_init = bench.vectors(&col_init);
        agg.update_all(&args_init, Sel::All(init.len()), g2.state(0), &mut heap2)
            .unwrap();
        let jump: Vec<i32> = (0..64).map(|i| 400_000 + (i % 7)).collect();
        let col_jump = [Column::of(&jump)];
        let args_jump = bench.vectors(&col_jump);
        agg.update_all(&args_jump, Sel::All(jump.len()), g2.state(0), &mut heap2)
            .unwrap();
        let b2 = g2.bases(&[0]);
        let r2 = bench.results(&checks, g2.states(&b2), &mut heap2);
        assert_eq!(read_i64(&r2[0]), 10_007);
    }
    assert_eq!(tracked.rss_mem_used(), 0);
    assert_eq!(tracked.tracker_used(), 0);

    // 4. Critical regression: 1-element SYMBOL byte array falling back to hash table must never
    //    produce an illegal `count == 1` table state across single-driver, multi-driver merge,
    //    and multi-group `update`.
    {
        let mut heap = Heap::new(bench.tas.allocator());
        // Single-driver: `[0; 40]` -> 1-element byte array, then `[2_000_000, 0]` and `[-1, 0]`.
        let zeros = [0i32; 40];
        let col_z = [Column::of(&zeros)];
        let args_z = bench.vectors(&col_z);
        for second in [[2_000_000i32, 0], [-1i32, 0]] {
            let mut g = Groups::new(&*agg, 1, 0);
            agg.update_all(&args_z, Sel::All(zeros.len()), g.state(0), &mut heap)
                .unwrap();
            let col_s = [Column::of(&second)];
            let args_s = bench.vectors(&col_s);
            agg.update_all(&args_s, Sel::All(second.len()), g.state(0), &mut heap)
                .unwrap();
            let b = g.bases(&[0]);
            let r = bench.results(&checks, g.states(&b), &mut heap);
            assert_eq!(read_i64(&r[0]), 2, "single-driver fallback {second:?}");
        }

        // Multi-driver merge: D0 `[0; 40]` (1-element byte array), D1 `[100]` (`single`), D2 `[0]`.
        for d1_val in [100i32, 2_000_000, -5] {
            let mut g = Groups::new(&*agg, 3, 0);
            agg.update_all(&args_z, Sel::All(zeros.len()), g.state(0), &mut heap)
                .unwrap();
            let d1 = [d1_val];
            let d2 = [0i32];
            let col_d1 = [Column::of(&d1)];
            let col_d2 = [Column::of(&d2)];
            let args_d1 = bench.vectors(&col_d1);
            let args_d2 = bench.vectors(&col_d2);
            agg.update_all(&args_d1, Sel::All(1), g.state(1), &mut heap)
                .unwrap();
            agg.update_all(&args_d2, Sel::All(1), g.state(2), &mut heap)
                .unwrap();
            let (b0, b1, b2) = (g.bases(&[0]), g.bases(&[1]), g.bases(&[2]));
            agg.merge(g.states(&b0), g.states(&b1).shared(), &mut heap)
                .unwrap();
            agg.merge(g.states(&b0), g.states(&b2).shared(), &mut heap)
                .unwrap();
            let r = bench.results(&checks, g.states(&b0), &mut heap);
            assert_eq!(read_i64(&r[0]), 2, "multi-driver fallback d1={d1_val}");
        }

        // Multi-group `update`: group 0 holds 1-element byte array (`[0; 40]`), then receives
        // `10_000` (exceeds 16B cap and `count=1` eager budget? No, `2_000_000` exceeds 1 MiB!)
        // and `0` in `update`.
        for trigger in [10_000i32, 2_000_000, -7] {
            let mut g = Groups::new(&*agg, 2, 0);
            agg.update_all(&args_z, Sel::All(zeros.len()), g.state(0), &mut heap)
                .unwrap();
            let batch = [trigger, 0, 5];
            let col_b = [Column::of(&batch)];
            let args_b = bench.vectors(&col_b);
            let bases = g.bases(&[0, 0, 1]);
            agg.update(&args_b, Sel::All(batch.len()), g.states(&bases), &mut heap)
                .unwrap();
            let all_b = g.bases(&[0, 1]);
            let r = bench.results(&checks, g.states(&all_b), &mut heap);
            assert_eq!(read_i64(&r[0]), 2, "multi-group fallback trigger={trigger}");
            assert_eq!(read_i64(&r[1]), 1);
        }
    }

    // 5. High-cardinality SYMBOL (> 1 MiB key) across many 4,096-row chunks completes linearly
    //    without quadratic hash-table rescans.
    {
        let mut heap = Heap::new(bench.tas.allocator());
        let mut g = Groups::new(&*agg, 1, 0);
        let mut big: Vec<i32> = (0..200_000).collect();
        big.push(2_000_000);
        // Append 20 additional 4,096-row chunks of existing low keys to exercise chunk dispatch.
        for c in 0..20 {
            big.extend((0..4_096).map(|i| (c * 17 + i) % 50_000));
        }
        let col_big = [Column::of(&big)];
        let args_big = bench.vectors(&col_big);
        agg.update_all(&args_big, Sel::All(big.len()), g.state(0), &mut heap)
            .unwrap();
        let b = g.bases(&[0]);
        let r = bench.results(&checks, g.states(&b), &mut heap);
        assert_eq!(read_i64(&r[0]), 200_001);
    }
}

/// Verifies `approx_percentile` preserves output order for unsorted/descending/duplicate
/// percentile arrays on both sparse and flat histograms, handles `LONG >= 2^53` (epoch nanos
/// and `i64::MAX`) across precisions 0..=5, and reports the exact offending row on negative
/// values under contiguous `Sel::Rows`.
#[test]
fn approx_percentile_unsorted_arrays_and_epoch_nanos() {
    let mut bench = Bench::new();
    let list = SqlType::double_array(1);

    let read_array = |outcome: &Outcome| -> Vec<f64> {
        let Outcome::Bytes(bytes) = outcome else {
            panic!("expected array bytes");
        };
        let len = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
        let payload = &bytes[bytes.len() - len * 8..];
        payload
            .as_chunks::<8>()
            .0
            .iter()
            .map(|c| f64::from_le_bytes(*c))
            .collect()
    };

    let asc = [0.0, 0.1, 0.5, 0.9, 0.95, 0.99, 1.0];
    let unsorted_cases: &[&[f64]] = &[
        &[1.0, 0.99, 0.95, 0.9, 0.5, 0.1, 0.0],
        &[0.95, 0.1, 0.5, 0.99, 0.0, 1.0, 0.9],
        &[0.5, 0.5, 0.99, 0.1, 0.99, 0.0, 0.5],
    ];
    let run_percentiles = |bench: &mut Bench,
                           ty: SqlType,
                           column: Column,
                           precision: i64,
                           fractions: &[f64]|
     -> Vec<f64> {
        let mut params = vec![precision, 5, 1];
        params.extend(fractions.iter().map(|&f| bits(f)));
        let agg = create(Function::ApproxPercentile, &[ty], list, &params);
        let checks = Checks {
            name: String::new(),
            aggregate: &*agg,
            columns: vec![],
            result: list,
            is_ordered: false,
            merges: false,
        };
        let cols = [column];
        let args = bench.vectors(&cols);
        let mut heap = Heap::new(bench.tas.allocator());
        let mut groups = Groups::new(&*agg, 1, 0);
        agg.update_all(&args, Sel::All(cols[0].rows), groups.state(0), &mut heap)
            .unwrap();
        let bases = groups.bases(&[0]);
        let res = bench.results(&checks, groups.states(&bases), &mut heap);
        read_array(&res[0])
    };

    // Both sparse (`Counts::Some`, 30 rows) and flat (`Counts::All`, 10_000 rows) histograms.
    let sparse_longs: Vec<i64> = (0..30).map(|i| i * 1_000 + 7).collect();
    let flat_longs: Vec<i64> = (0..10_000).map(|i| (i * 73) % 50_000).collect();
    let flat_doubles: Vec<f64> = (0..10_000)
        .map(|i| ((i * 73) % 50_000) as f64 * 0.25)
        .collect();

    for (ty, col, prec) in [
        (SqlType::LONG, Column::of(&sparse_longs), 3),
        (SqlType::LONG, Column::of(&flat_longs), 3),
        (SqlType::DOUBLE, Column::of(&flat_doubles), 3),
    ] {
        let ref_vals = run_percentiles(&mut bench, ty, col.clone(), prec, &asc);
        for &case in unsorted_cases {
            let got = run_percentiles(&mut bench, ty, col.clone(), prec, case);
            assert_eq!(got.len(), case.len());
            for (got_v, &frac) in got.iter().zip(case) {
                let pos = asc.iter().position(|&a| a == frac).unwrap();
                assert_eq!(got_v.to_bits(), ref_vals[pos].to_bits(), "frac {frac}");
            }
        }
    }

    // Epoch nanoseconds (`>= 2^53`), `i64::MAX`, bit-boundary masks, and NULLs across precision 0..=5.
    let mut epoch_ns: Vec<i64> = (0..4_000)
        .map(|i| {
            if i % 17 == 0 {
                i64::MIN
            } else {
                1_700_000_000_000_000_000 + i * 1_000_003
            }
        })
        .collect();
    epoch_ns.extend([
        (1i64 << 62) | ((1i64 << 50) - 1),
        (1i64 << 53) - 1,
        1i64 << 53,
        (1i64 << 53) + 1,
        i64::MAX - 1,
        i64::MAX,
    ]);
    for precision in 0..=5 {
        same_by_blocks(
            &mut bench,
            SqlType::LONG,
            Column::of(&epoch_ns),
            precision,
            &[0.99, 0.5, 0.0, 0.95],
        );
    }

    // Contiguous `Sel::Rows(&[100..120])` with a negative value at row 113 reports row 113.
    let mut with_neg: Vec<i64> = (0..200).collect();
    with_neg[113] = -5;
    let params = [2, 5, 0, bits(0.5)];
    let agg = create(
        Function::ApproxPercentile,
        &[SqlType::LONG],
        SqlType::DOUBLE,
        &params,
    );
    let cols = [Column::of(&with_neg)];
    let args = bench.vectors(&cols);
    let mut heap = Heap::new(bench.tas.allocator());
    let mut groups = Groups::new(&*agg, 1, 0);
    let sel_rows: Vec<u32> = (100..120).collect();
    let err = agg
        .update_all(&args, Sel::Rows(&sel_rows), groups.state(0), &mut heap)
        .unwrap_err();
    assert_eq!(err.row(), Some(113));

    // Unsorted/duplicate percentile edge cases across `ApproxPercentile`, `PercentileCont`, and
    // `PercentileDisc`: empty group, single value, all-identical values, `[-0.0, 0.0]`, and
    // invalid/NULL fractions inside unsorted lists.
    let run_fn_outcomes = |bench: &mut Bench,
                           function: Function,
                           ty: SqlType,
                           values: Option<Column>,
                           fractions: &[f64]|
     -> Outcome {
        let mut params = if function == Function::ApproxPercentile {
            vec![3, 5, 1]
        } else {
            vec![5, 1]
        };
        params.extend(fractions.iter().map(|&f| bits(f)));
        let agg = create(function, &[ty], list, &params);
        let checks = Checks {
            name: String::new(),
            aggregate: &*agg,
            columns: vec![],
            result: list,
            is_ordered: false,
            merges: false,
        };
        let mut heap = Heap::new(bench.tas.allocator());
        let mut groups = Groups::new(&*agg, 1, 0);
        if let Some(col) = values {
            let cols = [col];
            let args = bench.vectors(&cols);
            agg.update_all(&args, Sel::All(cols[0].rows), groups.state(0), &mut heap)
                .unwrap();
        }
        let bases = groups.bases(&[0]);
        bench
            .results(&checks, groups.states(&bases), &mut heap)
            .pop()
            .unwrap()
    };

    let single_d = [42.0f64];
    let identical_d = [77.0f64; 200];
    let mixed_d: Vec<f64> = (0..500).map(|i| ((i * 29) % 1_000) as f64 * 0.5).collect();
    let unsorted_dup = [0.95, 0.1, 0.5, 0.95, 0.0, 1.0];
    let signed_zero_fracs = [0.5, -0.0, 0.0];
    for function in [
        Function::ApproxPercentile,
        Function::PercentileCont,
        Function::PercentileDisc,
    ] {
        // Empty group -> NULL.
        assert_eq!(
            run_fn_outcomes(&mut bench, function, SqlType::DOUBLE, None, &unsorted_dup),
            Outcome::Null,
            "{function:?} empty"
        );
        // Single-value and all-identical groups -> every output slot equals the constant.
        for (label, vals, expected_v) in [
            ("single", &single_d[..], 42.0),
            ("identical", &identical_d[..], 77.0),
        ] {
            let got = read_array(&run_fn_outcomes(
                &mut bench,
                function,
                SqlType::DOUBLE,
                Some(Column::of(vals)),
                &unsorted_dup,
            ));
            assert_eq!(got.len(), unsorted_dup.len());
            for v in got {
                assert!(
                    (v - expected_v).abs() <= 0.1,
                    "{function:?} {label}: got {v}, expected ~{expected_v}"
                );
            }
        }
        // Unsorted duplicate list and `[0.5, -0.0, 0.0]` match ascending mapped back to original positions.
        let asc_base = [0.0, 0.1, 0.5, 0.95, 1.0];
        let ref_v = read_array(&run_fn_outcomes(
            &mut bench,
            function,
            SqlType::DOUBLE,
            Some(Column::of(&mixed_d)),
            &asc_base,
        ));
        let got_dup = read_array(&run_fn_outcomes(
            &mut bench,
            function,
            SqlType::DOUBLE,
            Some(Column::of(&mixed_d)),
            &unsorted_dup,
        ));
        for (got, &f) in got_dup.iter().zip(&unsorted_dup) {
            let pos = asc_base.iter().position(|&a| a == f).unwrap();
            assert_eq!(got.to_bits(), ref_v[pos].to_bits(), "{function:?} dup {f}");
        }
        let got_sz = read_array(&run_fn_outcomes(
            &mut bench,
            function,
            SqlType::DOUBLE,
            Some(Column::of(&mixed_d)),
            &signed_zero_fracs,
        ));
        assert_eq!(got_sz[0].to_bits(), ref_v[2].to_bits());
        assert_eq!(got_sz[1].to_bits(), ref_v[0].to_bits());
        assert_eq!(got_sz[2].to_bits(), ref_v[0].to_bits());

        // NULL / out-of-range fraction inside an unsorted list fails cleanly.
        for bad in [
            &[0.9, f64::NAN, 0.1][..],
            &[0.9, 1.5, 0.1],
            &[0.9, -0.1, 0.1],
        ] {
            let out = run_fn_outcomes(
                &mut bench,
                function,
                SqlType::DOUBLE,
                Some(Column::of(&single_d)),
                bad,
            );
            assert!(
                matches!(out, Outcome::Failed(_)),
                "{function:?} expected failure for {bad:?}, got {out:?}"
            );
        }
    }
}

#[test]
fn dict_count_distinct_unseen_and_grouped_helpers() {
    use crate::kernel::agg::distinct::{
        add_dict_fixed_unseen, add_dict_varchar_grouped, add_dict_varchar_unseen, Distinct,
        DistinctText,
    };
    use crate::kernel::agg::sets::Set;
    use crate::kernel::agg::words::Word;
    use crate::kernel::agg::{Finish, State, States};
    use crate::kernel::expr::input::{layout, ColumnDesc, DictInput, VARCHAR_ASCII, VARCHAR_NULL};
    use crate::kernel::fixtures::breach_everywhere;
    use crate::kernel::group::dict_cache::DictWordCache;

    // 1. `add_dict_varchar_unseen` + `add_dict_varchar_grouped` across RG rotation & heap clear
    let run = |tas: &TestAllocatorState| -> crate::kernel::error::KernelResult<()> {
        let alloc = tas.allocator();
        let mut heap = Heap::new(alloc.clone());
        let mut cache = DictWordCache::new(&alloc);

        let mut dict0: Vec<Option<String>> = vec![
            Some("alpha".to_string()),
            Some("🔥🚀".to_string()),
            Some(String::new()),
            Some("alpha".to_string()), // duplicate entry
            None,                      // null entry inside aux
        ];
        // Add enough distinct entries to trigger multiple set growths and > 10 OOM breach points.
        for i in 0..160 {
            dict0.push(Some(format!("dict_entry_{i:04}_payload_bytes")));
        }
        let storage0: Vec<String> = dict0
            .iter()
            .map(|o| o.clone().unwrap_or_default())
            .collect();
        let aux0: Vec<[u64; 2]> = dict0
            .iter()
            .zip(&storage0)
            .map(|(o, s)| match o {
                None => [VARCHAR_NULL, 0],
                Some(_) => {
                    let flags = if s.is_ascii() || s.is_empty() {
                        VARCHAR_ASCII | 1
                    } else {
                        1
                    };
                    [
                        ((s.len() as u64) << 4) | flags,
                        if s.is_empty() { 0 } else { s.as_ptr() as u64 },
                    ]
                }
            })
            .collect();
        let mut codes0: Vec<i32> = vec![0, 1, -1, 2, 3, 4, 0, 1];
        for i in 0..160i32 {
            codes0.push(5 + i);
        }
        let desc0 = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: codes0.as_ptr() as u64,
            data_size: (codes0.len() * 4) as u64,
            aux: aux0.as_ptr() as u64,
            aux_size: (aux0.len() * 16) as u64,
            identity_step: 1,
            symbols: 11,
            ..ColumnDesc::default()
        };

        // Ungrouped unseen helper
        let mut state_val = Set::<Word<()>>::EMPTY;
        let state = unsafe { State::at(&raw mut state_val as *mut u8) };
        let dict = unsafe {
            DictInput::parse(
                &desc0,
                0,
                SqlType::VARCHAR,
                codes0.len(),
                Sel::All(codes0.len()),
            )
        }?;
        let all_unseen: Vec<u32> = (0..dict0.len() as u32).collect();
        unsafe { add_dict_varchar_unseen(&all_unseen, &dict, 0, state, &mut heap) }?;

        // Finish and assert exact count: {"alpha", "🔥🚀", ""} + 160 unique entries = 163
        let mut out = OwnedVector::new(8, alloc.clone());
        let mut errors = CellErrors::new(alloc.clone());
        let bases = [&raw mut state_val as u64];
        let agg = DistinctText::<Utf8, View>::default();
        agg.finish(
            unsafe { States::new(&bases, 0) },
            &mut out,
            &mut heap,
            &mut errors,
        )?;
        assert_eq!(out.values::<i64>()?, &[163]);

        // Grouped helper: 2 groups (even rows -> g0, odd rows -> g1)
        let mut g_states = [Set::<Word<()>>::EMPTY; 2];
        let g_bases: Vec<u64> = (0..codes0.len())
            .map(|i| (&raw mut g_states[i % 2]) as u64)
            .collect();
        unsafe {
            add_dict_varchar_grouped(
                &dict,
                0,
                Sel::All(codes0.len()),
                States::new(&g_bases, 0),
                &mut cache,
                &mut heap,
            )
        }?;
        // Group 0: "alpha" + 80 even-indexed dict_entry_* = 81
        // Group 1: "🔥🚀", "" + 80 odd-indexed dict_entry_* = 82
        let fin_bases = [(&raw mut g_states[0]) as u64, (&raw mut g_states[1]) as u64];
        agg.finish(
            unsafe { States::new(&fin_bases, 0) },
            &mut out,
            &mut heap,
            &mut errors,
        )?;
        assert_eq!(out.values::<i64>()?, &[81, 82]);

        // Fixed-width unseen helper (`LONG` with `i64::MIN` NULL entry inside aux)
        let long_dict = [100i64, i64::MIN, 200, 100];
        let long_codes = [0i32, 1, 2, 3];
        let long_desc = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::LONG.code(),
            data: long_codes.as_ptr() as u64,
            data_size: 16,
            aux: long_dict.as_ptr() as u64,
            aux_size: 32,
            identity_step: 1,
            symbols: 22,
            ..ColumnDesc::default()
        };
        let long_dict_in =
            unsafe { DictInput::parse(&long_desc, 0, SqlType::LONG, 4, Sel::All(4)) }?;
        let mut l_state_val = Set::<i64>::EMPTY;
        let l_state = unsafe { State::at(&raw mut l_state_val as *mut u8) };
        unsafe {
            add_dict_fixed_unseen(
                SqlType::LONG,
                &[0, 1, 2, 3],
                &long_dict_in,
                l_state,
                &mut heap,
            )
        }?;
        let l_bases = [&raw mut l_state_val as u64];
        let l_agg = Distinct::<i64>::new(Tier::detect());
        l_agg.finish(
            unsafe { States::new(&l_bases, 0) },
            &mut out,
            &mut heap,
            &mut errors,
        )?;
        assert_eq!(out.values::<i64>()?, &[2]);
        Ok(())
    };

    breach_everywhere(run);

    // Malformed `VarcharSlice` entry in `add_dict_varchar_unseen` reports `dictEntry=` (not `physicalRow=`).
    {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut heap = Heap::new(alloc);
        let bad_aux: [[u64; 2]; 2] = [
            [(1u64 << 4) | VARCHAR_ASCII | 1, b"a".as_ptr() as u64],
            [(5u64 << 4) | VARCHAR_ASCII | 1, 0], // non-zero len with null pointer
        ];
        let codes = [1i32];
        let bad_desc = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: codes.as_ptr() as u64,
            data_size: 4,
            aux: bad_aux.as_ptr() as u64,
            aux_size: 32,
            identity_step: 1,
            symbols: 33,
            ..ColumnDesc::default()
        };
        let dict =
            unsafe { DictInput::parse(&bad_desc, 0, SqlType::VARCHAR, 1, Sel::All(1)) }.unwrap();
        let mut state_val = Set::<Word<()>>::EMPTY;
        let state = unsafe { State::at(&raw mut state_val as *mut u8) };
        let err = unsafe { add_dict_varchar_unseen(&[1], &dict, 0, state, &mut heap) }.unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("dictEntry=1"), "expected dictEntry=1: {msg}");
        assert!(
            !msg.contains("physicalRow="),
            "must not report misleading physicalRow: {msg}"
        );
        heap.clear(false);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

/// x86 searches a table bucket by bucket and ARM slot by slot, to the same slot.
#[test]
fn buckets_and_slots_find_the_same() {
    use crate::kernel::agg::sets::{Set, Slot};

    fn check<S: Slot>(bench: &mut Bench, value_of: impl Fn(i64) -> S) {
        for count in [2usize, 3, 4, 12, 13, 48, 49, 5_000] {
            let mut heap = Heap::new(bench.tas.allocator());
            let mut set = Set::<S>::EMPTY.with_room(2, &mut heap).unwrap();
            // numbers so far apart that no set takes a byte for each
            let numbers = 1..2 * count as i64;
            let mut number = || value_of((bench.rng.random_range(numbers.clone()) << 19) + 7);
            while set.count < count {
                let element = number();
                let hash = element.hash();
                let slot = set.find(&element, hash);
                // SAFETY: the set has a table with a free slot.
                if unsafe { &*slot }.is_free() {
                    unsafe { *slot = element };
                    set.count += 1;
                    set = set.with_room(0, &mut heap).unwrap();
                }
            }
            assert!(!set.has_bytes());
            for _ in 0..2 * count {
                let element = number();
                let hash = element.hash();
                let mut slot = hash as usize & (set.slots().len() - 1) & !(S::BUCKET - 1);
                while !(set.slots()[slot].is_free() || set.slots()[slot].is_same(&element)) {
                    slot = (slot + 1) % set.slots().len();
                }
                let expected = &raw const set.slots()[slot];
                assert_eq!(set.find_in_buckets(&element, hash).cast_const(), expected);
                assert_eq!(set.find(&element, hash).cast_const(), expected);
            }
        }
    }
    let mut bench = Bench::new();
    check(&mut bench, |number| number as i32);
    check(&mut bench, |number| number);
    check(&mut bench, |number| Ipv4(number as u32));
}

/// Sets with bytes and sets with tables in the same batches, in every proportion: a batch tells
/// how the next one begins.
#[test]
fn bytes_and_tables_in_one_batch() {
    use crate::kernel::agg::sets::{Set, Slot};
    use crate::kernel::expr::vector::Value;

    const GROUPS: usize = 40;

    fn check<T: Value + Slot>(ty: SqlType, value_of: impl Fn(i64) -> T) {
        let mut bench = Bench::new();
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let call = Call {
            function: Function::CountDistinct,
            args: &[ty],
            result: SqlType::LONG,
            params: &[],
            allocator,
        };
        for tier in tiers() {
            let aggregate = aggregate::<Views>(&call, tier).unwrap();
            let mut groups = Groups::new(&*aggregate, GROUPS, 0);
            let mut heap = Heap::new(bench.tas.allocator());
            let mut expected = vec![HashSet::new(); GROUPS];
            // the largest number of an even group rises, past the bytes that its set has
            let turns = [
                (40, 50),
                (900, 100),
                (900, 0),
                (3_000, 3),
                (3_000, 50),
                (3_000, 97),
            ];
            let more = [
                (3_000, 100),
                (3_000, 60),
                (10_000, 40),
                (10_000, 100),
                (10_000, 0),
            ];
            for (largest, share) in turns.into_iter().chain(more) {
                let rows = 20_000 + bench.rng.random_range(0..32);
                let mut places = Vec::with_capacity(rows);
                let mut values = Vec::with_capacity(rows);
                for _ in 0..rows {
                    let has_bytes = bench.rng.random_range(0..100) < share;
                    let group = 2 * bench.rng.random_range(0..GROUPS / 2) + !has_bytes as usize;
                    let value = match (bench.rng.random_range(0..20), has_bytes) {
                        (0, _) => T::FREE,
                        (_, true) => value_of(bench.rng.random_range(1..=largest)),
                        // too large for bytes
                        (_, false) => value_of(bench.rng.random_range(1i64..700) << 21),
                    };
                    places.push(group);
                    values.push(value);
                    if !value.is_free() {
                        expected[group].insert(value.word());
                    }
                }
                let column = Column::of(&values);
                let args = bench.vectors(std::slice::from_ref(&column));
                let bases = groups.bases(&places);
                aggregate
                    .update(&args, Sel::All(rows), groups.states(&bases), &mut heap)
                    .unwrap();
                for (group, expected) in expected.iter().enumerate() {
                    // SAFETY: the state of the group is a set.
                    let set: Set<T> = groups.state(group).read();
                    assert_eq!(set.elements(), expected.len(), "{ty}, group {group}");
                    if expected.len() > 500 {
                        assert_eq!(set.has_bytes(), group % 2 == 0, "{ty}, group {group}");
                    }
                }
            }
            heap.clear(false);
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }
    check(SqlType::INT, |number| number as i32);
    check(SqlType::LONG, |number| number);
    check(SqlType::IPV4, |number| Ipv4(number as u32));
}

#[test]
fn word_of_symbol_hashes_utf16_bytes_not_raw_key() {
    use crate::kernel::agg::sets::{Set, Slot};
    use crate::kernel::agg::words::Word;

    let tas = TestAllocatorState::new();
    {
        let mut heap = Heap::new(tas.allocator());
        let samples: [&str; 3] = ["", "alpha", "\u{00e9}\u{1f680}sym"];
        for sample in samples {
            let units: Vec<u16> = sample.encode_utf16().collect();
            let raw_bytes: Vec<u8> = units.iter().flat_map(|u| u.to_le_bytes()).collect();
            let ptr = heap.allocate(raw_bytes.len().max(1)).unwrap();
            // SAFETY: heap block has room for `raw_bytes.len()`.
            unsafe {
                std::ptr::copy_nonoverlapping(raw_bytes.as_ptr(), ptr, raw_bytes.len());
            }
            let view = View::of_head(units.len() as u64, ptr as u64);
            // Put the exact same UTF-16 text at two different symbol keys (0 and 5),
            // leaving View::NULL at intermediate slots.
            let texts = [view, View::NULL, View::NULL, View::NULL, View::NULL, view];
            let w0 = Word::of_symbol(0, &texts, 10i64);
            let w5 = Word::of_symbol(5, &texts, 3i64);
            assert!(!w0.is_free());
            assert_eq!(
                w0.hash(),
                w5.hash(),
                "same text under different keys must share hash"
            );
            assert!(w0.is_same(&w5));
            // Empty slot (address == 0) and negative/OOB key must return FREE.
            assert!(Word::<i64>::of_symbol(1, &texts, 0).is_free());
            assert!(Word::<i64>::of_symbol(-1, &texts, 0).is_free());
            assert!(Word::<i64>::of_symbol(99, &texts, 0).is_free());

            // Inserting both into a Set deduplicates to 1 element keeping min(kept) = 3.
            let mut set = Set::<Word<i64>>::EMPTY;
            let seed = heap.hash_seed();
            set.add::<true>(&w0, w0.hash_seeded(seed), &mut heap)
                .unwrap();
            set.add::<true>(&w5, w5.hash_seeded(seed), &mut heap)
                .unwrap();
            assert_eq!(set.count, 1);
            let only = set.iter().next().unwrap();
            assert_eq!(only.kept, 3);
        }
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn mode_rejects_invalid_and_tiny_load_factors() {
    use crate::kernel::agg::mode;

    for bad in [
        1e-10,
        1e-300,
        0.0099,
        0.0,
        -0.5,
        1.0,
        1.5,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ] {
        assert!(
            mode::of_numbers::<i64>(bad).is_err(),
            "numbers load_factor={bad}"
        );
        assert!(
            mode::of_texts::<Utf8, View>(bad).is_err(),
            "texts load_factor={bad}"
        );
    }
    for good in [0.01, 0.5, 0.75, 0.99] {
        assert!(
            mode::of_numbers::<i64>(good).is_ok(),
            "numbers load_factor={good}"
        );
        assert!(
            mode::of_texts::<Utf8, View>(good).is_ok(),
            "texts load_factor={good}"
        );
    }
}

#[test]
fn lists_check_enforces_limit_on_single_entry() {
    use crate::kernel::agg::lists::Lists;
    use crate::kernel::agg::sequence::ArrayAgg;

    let bench = Bench::new();
    let mut heap = Heap::new(bench.tas.allocator());
    let agg = Lists(ArrayAgg::new(SqlType::double_array(1), 0));
    let values = [1.5f64];
    let tokens = [0i64];
    let columns = [Column::of(&values), Column::of(&tokens)];
    let args = bench.vectors(&columns);

    let mut groups = Groups::new(&agg, 1, 0);
    let bases = groups.bases(&[0]);
    assert!(agg
        .update(&args, Sel::All(1), groups.states(&bases), &mut heap)
        .is_err());

    let mut groups2 = Groups::new(&agg, 1, 0);
    assert!(agg
        .update_all(&args, Sel::All(1), groups2.state(0), &mut heap)
        .is_err());
}

#[test]
fn ordered_arrays_reject_mismatched_dimensions() {
    let bench = Bench::new();
    let mut heap = Heap::new(bench.tas.allocator());
    let cube_ty = SqlType::double_array(3);
    let mut arena = Arena::new(bench.tas.allocator());
    // Encode a 2D array (1x2) view tagged with DOUBLE[][].
    let view = Grid { shape: vec![1, 2], elements: vec![1.5, -2.5] }.view(&mut arena);
    let views = [view];
    let tokens = [1i64];
    let columns = [Column::of(&views), Column::of(&tokens)];
    let args = bench.vectors(&columns);

    for function in [
        Function::First,
        Function::Last,
        Function::FirstNotNull,
        Function::LastNotNull,
    ] {
        let agg = create(function, &[cube_ty], cube_ty, &[]);
        for is_all in [false, true] {
            let mut groups = Groups::new(&*agg, 1, 0);
            let err = if is_all {
                agg.update_all(&args, Sel::All(1), groups.state(0), &mut heap)
                    .unwrap_err()
            } else {
                let bases = groups.bases(&[0]);
                agg.update(&args, Sel::All(1), groups.states(&bases), &mut heap)
                    .unwrap_err()
            };
            assert!(
                err.to_string().contains(
                    "array dimensionality mismatch [expected=DOUBLE[][][], actual=DOUBLE[][]]"
                ),
                "{function:?} is_all={is_all}: {err}"
            );
            // State must remain clean (NULL, no dangling borrowed pointer).
            let bases = groups.bases(&[0]);
            let checks = Checks {
                name: String::new(),
                aggregate: &*agg,
                columns: vec![],
                result: cube_ty,
                is_ordered: false,
                merges: false,
            };
            let results = bench.results(&checks, groups.states(&bases), &mut heap);
            assert_eq!(results[0], Outcome::Null, "{function:?} is_all={is_all}");
        }
    }
}

#[test]
fn texts_borrowers_settle_oom_disarms_remaining_and_visit_short_circuits() {
    use crate::kernel::agg::Takes;

    let tas = TestAllocatorState::new();
    {
        let alloc = tas.allocator();
        let agg = create(Function::First, &[SqlType::VARCHAR], SqlType::VARCHAR, &[]);
        let group_count = 8usize;
        let mut texts: Vec<Vec<u8>> = (0..group_count)
            .map(|g| vec![b'a' + (g as u8); 4_096])
            .collect();
        let views: Vec<View> = texts
            .iter()
            .map(|t| View::text::<Utf8>(t, true).unwrap())
            .collect();
        let tokens: Vec<i64> = (0..group_count as i64).collect();
        let bench = Bench::new();
        let columns = [Column::of(&views), Column::of(&tokens)];
        let args = bench.vectors(&columns);

        // 1. OOM midway through `Borrowers::settle` inside `Texts::update`
        {
            let mut heap = Heap::new(alloc.clone());
            let mut groups = Groups::new(&*agg, group_count, 0);
            let places: Vec<usize> = (0..group_count).collect();
            let bases = groups.bases(&places);
            // Allow at least one 4 KiB allocation, fail before all 8 complete.
            let base_rss = tas.rss_mem_used();
            tas.set_mem_rss_limit(base_rss + 10_000);
            let err = agg
                .update(
                    &args,
                    Sel::All(group_count),
                    groups.states(&bases),
                    &mut heap,
                )
                .unwrap_err();
            assert!(
                matches!(err.kind(), KernelErrorKind::OutOfMemory(_)),
                "expected OutOfMemory, got {err:?}"
            );
            tas.set_mem_rss_limit(usize::MAX);

            // Poison the input batch buffers so any dangling BORROWED pointer would read 0xFF.
            texts.iter_mut().for_each(|t| t.fill(0xFF));
            let mut out = OwnedVector::new(size_of::<View>(), alloc.clone());
            let mut errors = CellErrors::new(alloc.clone());
            agg.finish(groups.states(&bases), &mut out, &mut heap, &mut errors)
                .unwrap();
            let finished = out.values::<View>().unwrap();
            assert_eq!(finished.len(), group_count);
            let mut owned_count = 0usize;
            let mut null_count = 0usize;
            for (g, view) in finished.iter().enumerate() {
                if view.is_null() {
                    null_count += 1;
                } else {
                    // SAFETY: settled slot owns its bytes on `heap`.
                    let bytes = unsafe { view.bytes(SqlType::VARCHAR) };
                    assert_eq!(bytes, vec![b'a' + (g as u8); 4_096]);
                    owned_count += 1;
                }
            }
            assert!(
                owned_count >= 1,
                "at least one group should settle before OOM"
            );
            assert!(null_count >= 1, "unsettled groups must be disarmed to NULL");
        }

        // 2. OOM inside `Texts::apply` also disarms remaining borrowers cleanly.
        {
            let mut fresh: Vec<Vec<u8>> = (0..group_count)
                .map(|g| vec![b'A' + (g as u8); 4_096])
                .collect();
            let fresh_views: Vec<View> = fresh
                .iter()
                .map(|t| View::text::<Utf8>(t, true).unwrap())
                .collect();
            let v_cols = [Column::of(&fresh_views)];
            let v_vecs = bench.vectors(&v_cols);
            let mut heap = Heap::new(alloc.clone());
            let mut groups = Groups::new(&*agg, group_count, 0);
            let places: Vec<usize> = (0..group_count).collect();
            let bases = groups.bases(&places);
            let taken: Vec<u32> = (0..group_count as u32).collect();
            let takes: &dyn Takes = agg.takes().unwrap();
            let base_rss = tas.rss_mem_used();
            tas.set_mem_rss_limit(base_rss + 10_000);
            let err = takes
                .apply(&v_vecs[0], &taken, groups.states(&bases), &mut heap)
                .unwrap_err();
            assert!(
                matches!(err.kind(), KernelErrorKind::OutOfMemory(_)),
                "expected OutOfMemory, got {err:?}"
            );
            tas.set_mem_rss_limit(usize::MAX);
            fresh.iter_mut().for_each(|t| t.fill(0xFE));
            let mut out = OwnedVector::new(size_of::<View>(), alloc.clone());
            let mut errors = CellErrors::new(alloc.clone());
            agg.finish(groups.states(&bases), &mut out, &mut heap, &mut errors)
                .unwrap();
            for (g, view) in out.values::<View>().unwrap().iter().enumerate() {
                if !view.is_null() {
                    // SAFETY: settled slot owns its bytes on `heap`.
                    let bytes = unsafe { view.bytes(SqlType::VARCHAR) };
                    assert_eq!(bytes, vec![b'A' + (g as u8); 4_096]);
                }
            }
        }
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// F5: `ApproxCountDistinct` uses zero-copy dense slicing and `fold::gather` without per-row
/// bounds checks across `Sel::All`, `Sel::Rows`, scalar, NULLs, and >256-row multi-chunk batches.
#[test]
fn hll_gather_dense_sparse_and_scalar_all_tiers() {
    let rows = 600usize;
    let mut vals: Vec<i64> = (0..rows as i64).map(|i| (i * 19) % 300).collect();
    vals[0] = i64::MIN;
    vals[255] = i64::MIN;
    vals[256] = i64::MIN;
    vals[599] = i64::MIN;
    let selected: Vec<u32> = (0..rows as u32).filter(|r| r % 3 != 0).collect();
    let group_of_all: Vec<usize> = (0..rows).map(|r| r % 5).collect();
    let group_of_sel: Vec<usize> = (0..selected.len()).map(|i| i % 5).collect();
    let all_groups = [0, 1, 2, 3, 4];

    for tier in tiers() {
        let bench = Bench::new();
        let agg = create_on(
            tier,
            Function::ApproxCountDistinct,
            &[SqlType::LONG],
            SqlType::LONG,
            &[12],
        );
        let mut heap = Heap::new(bench.tas.allocator());
        let cols = [Column::of(&vals)];
        let args = bench.vectors(&cols);

        // 1. Sel::All vs single-row oracle.
        let mut g_all = Groups::new(&*agg, 5, 0);
        let b_all = g_all.bases(&group_of_all);
        agg.update(&args, Sel::All(rows), g_all.states(&b_all), &mut heap)
            .unwrap();
        let mut g_ref = Groups::new(&*agg, 5, 0);
        for (r, &g) in group_of_all.iter().enumerate() {
            agg.update_all(&args, Sel::Rows(&[r as u32]), g_ref.state(g), &mut heap)
                .unwrap();
        }
        let checks = Checks {
            name: "hll-all".to_string(),
            aggregate: &*agg,
            columns: vec![],
            result: SqlType::LONG,
            is_ordered: false,
            merges: false,
        };
        let ba = g_all.bases(&all_groups);
        let br = g_ref.bases(&all_groups);
        assert_eq!(
            bench.results(&checks, g_all.states(&ba), &mut heap),
            bench.results(&checks, g_ref.states(&br), &mut heap),
            "HLL Sel::All tier={tier:?}"
        );

        // 2. Sel::Rows (exercises `fold::gather`) vs single-row oracle.
        let mut g_sel = Groups::new(&*agg, 5, 0);
        let b_sel = g_sel.bases(&group_of_sel);
        agg.update(&args, Sel::Rows(&selected), g_sel.states(&b_sel), &mut heap)
            .unwrap();
        let mut g_sref = Groups::new(&*agg, 5, 0);
        for (&r, &g) in selected.iter().zip(&group_of_sel) {
            agg.update_all(&args, Sel::Rows(&[r]), g_sref.state(g), &mut heap)
                .unwrap();
        }
        let bs = g_sel.bases(&all_groups);
        let bsr = g_sref.bases(&all_groups);
        assert_eq!(
            bench.results(&checks, g_sel.states(&bs), &mut heap),
            bench.results(&checks, g_sref.states(&bsr), &mut heap),
            "HLL Sel::Rows tier={tier:?}"
        );

        // 3. Scalar constant vector (exercises `gather` shared path).
        let mut scalar_vec = Vector::new(size_of::<i64>());
        let one = 777i64;
        // SAFETY: `one` lives across the call.
        unsafe { scalar_vec.borrow(&raw const one as *const u8, 1, true) };
        let s_args = [scalar_vec];
        let mut g_sc = Groups::new(&*agg, 5, 0);
        let b_sc = g_sc.bases(&group_of_all);
        agg.update(&s_args, Sel::All(rows), g_sc.states(&b_sc), &mut heap)
            .unwrap();
        let bsc = g_sc.bases(&all_groups);
        for res in bench.results(&checks, g_sc.states(&bsc), &mut heap) {
            assert_eq!(res, Outcome::of(1i64));
        }
    }
}

/// Verifies `Mode::prepare_finish_step`, `Mode::complete_finish_step`, and `Mode::merge_step`
/// yield multiple bounded `NotDone` steps on high-cardinality inputs, match single-shot `finish`
/// and `merge` bit-for-bit (including ties), and leak zero bytes when dropped mid-step.
#[test]
fn mode_step_finish_and_merge_match_single_shot_and_drop_cleanly() {
    use crate::kernel::agg::{FinishStep, MergeStep};

    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();
    {
        let bench = Bench::new();
        let params = [bits(0.7)];

        // 1. Numeric mode (LONG) with 25_000 distinct values and ties, merged across two states.
        let call = Call {
            function: Function::Mode,
            args: &[SqlType::LONG],
            result: SqlType::LONG,
            params: &params,
            allocator: &alloc,
        };
        let agg = aggregate::<Views>(&call, Tier::detect()).unwrap();
        let n_rows = 45_000usize;
        let vals_a: Vec<i64> = (0..n_rows as i64).map(|i| i % 25_000).collect();
        let toks_a: Vec<i64> = (0..n_rows as i64).collect();
        let vals_b: Vec<i64> = (0..n_rows as i64).map(|i| (i + 7_000) % 25_000).collect();
        let toks_b: Vec<i64> = (n_rows as i64..(2 * n_rows) as i64).collect();

        let cols_a = [Column::of(&vals_a), Column::of(&toks_a)];
        let cols_b = [Column::of(&vals_b), Column::of(&toks_b)];
        let vecs_a = bench.vectors(&cols_a);
        let vecs_b = bench.vectors(&cols_b);

        // Single-shot reference
        let mut heap_ref = Heap::new(alloc.clone());
        let mut g_ref = Groups::new(&*agg, 2, 0);
        let bases_ref = g_ref.bases(&[0, 1]);
        agg.update_all(
            &vecs_a,
            Sel::All(n_rows),
            g_ref.states(&bases_ref[0..1]).get(0).unwrap(),
            &mut heap_ref,
        )
        .unwrap();
        agg.update_all(
            &vecs_b,
            Sel::All(n_rows),
            g_ref.states(&bases_ref[1..2]).get(0).unwrap(),
            &mut heap_ref,
        )
        .unwrap();
        let from_ref = g_ref.states(&bases_ref[1..2]).shared();
        agg.merge(g_ref.states(&bases_ref[0..1]), from_ref, &mut heap_ref)
            .unwrap();
        let mut out_ref = OwnedVector::new(size_of::<i64>(), alloc.clone());
        let mut errs_ref = CellErrors::new(alloc.clone());
        agg.finish(
            g_ref.states(&bases_ref[0..1]),
            &mut out_ref,
            &mut heap_ref,
            &mut errs_ref,
        )
        .unwrap();
        let expected = out_ref.values::<i64>().unwrap()[0];

        // Step-based merge_step + prepare_finish_step + complete_finish_step
        let mut heap_step = Heap::new(alloc.clone());
        let mut g_step = Groups::new(&*agg, 2, 0);
        let bases_step = g_step.bases(&[0, 1]);
        agg.update_all(
            &vecs_a,
            Sel::All(n_rows),
            g_step.states(&bases_step[0..1]).get(0).unwrap(),
            &mut heap_step,
        )
        .unwrap();
        agg.update_all(
            &vecs_b,
            Sel::All(n_rows),
            g_step.states(&bases_step[1..2]).get(0).unwrap(),
            &mut heap_step,
        )
        .unwrap();
        let mut merge_resume: Option<Box<dyn MergeStep, crate::allocator::QdbAllocator>> = None;
        let mut merge_steps = 0usize;
        let into_s = g_step.states(&bases_step[0..1]).get(0).unwrap();
        let from_s =
            crate::kernel::agg::SharedState::from(g_step.states(&bases_step[1..2]).get(0).unwrap());
        loop {
            merge_steps += 1;
            if agg
                .merge_step(into_s, from_s, &mut heap_step, &mut merge_resume)
                .unwrap()
            {
                break;
            }
        }
        assert!(
            merge_steps >= 2,
            "expected multi-step merge_step, got {merge_steps}"
        );
        assert!(merge_resume.is_none());

        // Drop finish resume state mid-step to verify zero leak on mid-call cancellation.
        {
            let mut drop_resume: Option<Box<dyn FinishStep, crate::allocator::QdbAllocator>> = None;
            let done = agg
                .prepare_finish_step(
                    g_step.states(&bases_step[0..1]),
                    &mut heap_step,
                    &mut drop_resume,
                )
                .unwrap();
            assert!(!done, "expected NotDone on first step of 25k mode finish");
            assert!(drop_resume.is_some());
            drop(drop_resume);
        }

        // Complete full step-by-step finish and verify bit-exact match with single-shot finish.
        let mut finish_resume: Option<Box<dyn FinishStep, crate::allocator::QdbAllocator>> = None;
        let mut finish_steps = 0usize;
        loop {
            finish_steps += 1;
            if agg
                .prepare_finish_step(
                    g_step.states(&bases_step[0..1]),
                    &mut heap_step,
                    &mut finish_resume,
                )
                .unwrap()
            {
                break;
            }
        }
        assert!(
            finish_steps >= 3,
            "expected multiple NotDone steps on 25k mode finish, got {finish_steps}"
        );
        let mut out_step = OwnedVector::new(size_of::<i64>(), alloc.clone());
        let mut errs_step = CellErrors::new(alloc.clone());
        agg.complete_finish_step(
            g_step.states(&bases_step[0..1]),
            &mut out_step,
            &mut heap_step,
            &mut errs_step,
            &mut finish_resume,
        )
        .unwrap();
        assert!(finish_resume.is_none());
        assert_eq!(out_step.values::<i64>().unwrap()[0], expected);

        // 2. Text mode (VARCHAR) with 12_000 distinct values: verify multi-step parity and mid-drop.
        let text_call = Call {
            function: Function::Mode,
            args: &[SqlType::VARCHAR],
            result: SqlType::VARCHAR,
            params: &params,
            allocator: &alloc,
        };
        let text_agg = aggregate::<Views>(&text_call, Tier::detect()).unwrap();
        let raw_texts: Vec<Option<String>> = (0..20_000usize)
            .map(|i| Some(format!("key_{:05}", i % 12_000)))
            .collect();
        let texts = Texts::new(raw_texts);
        let t_views = texts.views(SqlType::VARCHAR);
        // Reverse tokens so tallies.last becomes UNORDERED and exercises full MapOrder merge-sort + fill.
        let t_toks: Vec<i64> = (0..20_000i64).rev().collect();
        let t_cols = [Column::of(&t_views), Column::of(&t_toks)];
        let t_vecs = bench.vectors(&t_cols);

        let mut t_heap = Heap::new(alloc.clone());
        let mut t_groups = Groups::new(&*text_agg, 1, 0);
        let t_bases = t_groups.bases(&[0]);
        text_agg
            .update_all(
                &t_vecs,
                Sel::All(20_000),
                t_groups.states(&t_bases).get(0).unwrap(),
                &mut t_heap,
            )
            .unwrap();
        let mut t_out_ref = OwnedVector::new(size_of::<View>(), alloc.clone());
        let mut t_errs = CellErrors::new(alloc.clone());
        text_agg
            .finish(
                t_groups.states(&t_bases),
                &mut t_out_ref,
                &mut t_heap,
                &mut t_errs,
            )
            .unwrap();
        // SAFETY: `t_heap` owns the bytes of the finished view.
        let expected_text =
            unsafe { t_out_ref.values::<View>().unwrap()[0].bytes(SqlType::VARCHAR) }.to_vec();

        let mut t_resume: Option<Box<dyn FinishStep, crate::allocator::QdbAllocator>> = None;
        let mut t_steps = 0usize;
        loop {
            t_steps += 1;
            if text_agg
                .prepare_finish_step(t_groups.states(&t_bases), &mut t_heap, &mut t_resume)
                .unwrap()
            {
                break;
            }
        }
        assert!(t_steps >= 2, "expected multi-step text mode finish");
        let mut t_out_step = OwnedVector::new(size_of::<View>(), alloc.clone());
        text_agg
            .complete_finish_step(
                t_groups.states(&t_bases),
                &mut t_out_step,
                &mut t_heap,
                &mut t_errs,
                &mut t_resume,
            )
            .unwrap();
        // SAFETY: `t_heap` owns the bytes of the finished view.
        let actual_text =
            unsafe { t_out_step.values::<View>().unwrap()[0].bytes(SqlType::VARCHAR) }.to_vec();
        assert_eq!(actual_text, expected_text);
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn mode_merge_step_frees_less_table_and_bounds_small_into_full_rehash() {
    use crate::kernel::agg::{MergeStep, SharedState};

    let tas = TestAllocatorState::new();
    {
        let alloc = tas.allocator();
        let params = [bits(0.7)];
        let call = Call {
            function: Function::Mode,
            args: &[SqlType::LONG],
            result: SqlType::LONG,
            params: &params,
            allocator: &alloc,
        };
        let agg = aggregate::<Views>(&call, Tier::detect()).unwrap();
        let bench = Bench::new();

        // H1: Verify SetMergeStep frees `less.table` immediately upon merge completion
        // (before Heap is dropped), preventing 2x peak memory retention across merges.
        let n_large = 100_000usize;
        let a_vals: Vec<i64> = (0..n_large as i64).collect();
        let b_vals: Vec<i64> = (0..n_large as i64).map(|x| x + 1_000_000).collect();
        let a_toks: Vec<i64> = (0..n_large as i64).collect();
        let b_toks: Vec<i64> = (0..n_large as i64).map(|x| x + n_large as i64).collect();

        let a_cols = [Column::of(&a_vals), Column::of(&a_toks)];
        let b_cols = [Column::of(&b_vals), Column::of(&b_toks)];
        let a_vecs = bench.vectors(&a_cols);
        let b_vecs = bench.vectors(&b_cols);

        let mut heap = Heap::new(alloc.clone());
        let mut groups = Groups::new(&*agg, 2, 0);
        let bases = groups.bases(&[0, 1]);
        agg.update_all(
            &a_vecs,
            Sel::All(n_large),
            groups.states(&bases[0..1]).get(0).unwrap(),
            &mut heap,
        )
        .unwrap();
        agg.update_all(
            &b_vecs,
            Sel::All(n_large),
            groups.states(&bases[1..2]).get(0).unwrap(),
            &mut heap,
        )
        .unwrap();

        let bytes_before_merge = heap.allocated();
        // Also measure the exact single-shot reference allocation footprint after merge.
        let mut heap_ref = Heap::new(alloc.clone());
        let mut groups_ref = Groups::new(&*agg, 2, 0);
        let bases_ref = groups_ref.bases(&[0, 1]);
        agg.update_all(
            &a_vecs,
            Sel::All(n_large),
            groups_ref.states(&bases_ref[0..1]).get(0).unwrap(),
            &mut heap_ref,
        )
        .unwrap();
        agg.update_all(
            &b_vecs,
            Sel::All(n_large),
            groups_ref.states(&bases_ref[1..2]).get(0).unwrap(),
            &mut heap_ref,
        )
        .unwrap();
        let from_ref = groups_ref.states(&bases_ref[1..2]).shared();
        agg.merge(groups_ref.states(&bases_ref[0..1]), from_ref, &mut heap_ref)
            .unwrap();
        let expected_after_merge = heap_ref.allocated();

        let mut resume: Option<Box<dyn MergeStep, crate::allocator::QdbAllocator>> = None;
        let mut steps = 0usize;
        let mut peak_before_last = 0usize;
        let into_s = groups.states(&bases[0..1]).get(0).unwrap();
        let from_s = SharedState::from(groups.states(&bases[1..2]).get(0).unwrap());
        loop {
            steps += 1;
            let done = agg
                .merge_step(into_s, from_s, &mut heap, &mut resume)
                .unwrap();
            if done {
                break;
            }
            peak_before_last = peak_before_last.max(heap.allocated());
        }
        assert!(steps >= 4, "expected multi-step merge, got {steps}");
        assert!(resume.is_none());
        let bytes_after_merge = heap.allocated();
        assert_eq!(
            bytes_after_merge, expected_after_merge,
            "SetMergeStep must free less.table immediately upon completion (before={bytes_before_merge}, peak={peak_before_last}, after={bytes_after_merge}, expected={expected_after_merge})"
        );
        assert!(
            bytes_after_merge < peak_before_last,
            "heap.allocated() must drop immediately when MergeLess frees less.table (peak={peak_before_last}, after={bytes_after_merge})"
        );
        drop(heap);
        drop(heap_ref);

        // H2: Verify Mode::merge_step enters SetMergeStep and yields Ok(false) during grow+rehash
        // even when less.count <= FAST_STEP_THRESHOLD (e.g. 500 <= 4_096), whenever into.is_full(less.count).
        // Number uses LEGACY_MAP load factor 5/8: a 262_144-slot table has limit 163_840, so
        // 163_500 + 500 = 164_000 >= 163_840 triggers a grow+rehash into a 524_288-slot table.
        let n_into = 163_500usize;
        let n_small = 500usize;
        let into_vals: Vec<i64> = (0..n_into as i64).collect();
        let mut small_vals: Vec<i64> = (0..n_small as i64).map(|x| x + 2_000_000).collect();
        // Repeat one value twice in small_vals so the merged winner is deterministic.
        small_vals[0] = 42;
        let into_toks: Vec<i64> = (0..n_into as i64).collect();
        let small_toks: Vec<i64> = (0..n_small as i64).map(|x| x + n_into as i64).collect();

        let into_cols = [Column::of(&into_vals), Column::of(&into_toks)];
        let small_cols = [Column::of(&small_vals), Column::of(&small_toks)];
        let into_vecs = bench.vectors(&into_cols);
        let small_vecs = bench.vectors(&small_cols);

        // Reference single-shot merge + finish.
        let mut h_ref = Heap::new(alloc.clone());
        let mut g_ref = Groups::new(&*agg, 2, 0);
        let b_ref = g_ref.bases(&[0, 1]);
        agg.update_all(
            &into_vecs,
            Sel::All(n_into),
            g_ref.states(&b_ref[0..1]).get(0).unwrap(),
            &mut h_ref,
        )
        .unwrap();
        agg.update_all(
            &small_vecs,
            Sel::All(n_small),
            g_ref.states(&b_ref[1..2]).get(0).unwrap(),
            &mut h_ref,
        )
        .unwrap();
        let from_ref2 = g_ref.states(&b_ref[1..2]).shared();
        agg.merge(g_ref.states(&b_ref[0..1]), from_ref2, &mut h_ref)
            .unwrap();
        let mut out_ref = OwnedVector::new(size_of::<i64>(), alloc.clone());
        let mut errs = CellErrors::new(alloc.clone());
        agg.finish(
            g_ref.states(&b_ref[0..1]),
            &mut out_ref,
            &mut h_ref,
            &mut errs,
        )
        .unwrap();
        let expected_winner = out_ref.values::<i64>().unwrap()[0];
        assert_eq!(expected_winner, 42);

        // Bounded step merge: MUST yield Ok(false) across InitTable + RehashOld + MergeLess.
        let mut h_step = Heap::new(alloc.clone());
        let mut g_step = Groups::new(&*agg, 2, 0);
        let b_step = g_step.bases(&[0, 1]);
        agg.update_all(
            &into_vecs,
            Sel::All(n_into),
            g_step.states(&b_step[0..1]).get(0).unwrap(),
            &mut h_step,
        )
        .unwrap();
        agg.update_all(
            &small_vecs,
            Sel::All(n_small),
            g_step.states(&b_step[1..2]).get(0).unwrap(),
            &mut h_step,
        )
        .unwrap();

        let mut step_resume: Option<Box<dyn MergeStep, crate::allocator::QdbAllocator>> = None;
        let mut rehash_steps = 0usize;
        let into_step_s = g_step.states(&b_step[0..1]).get(0).unwrap();
        let from_step_s = SharedState::from(g_step.states(&b_step[1..2]).get(0).unwrap());
        loop {
            rehash_steps += 1;
            let done = agg
                .merge_step(into_step_s, from_step_s, &mut h_step, &mut step_resume)
                .unwrap();
            if done {
                break;
            }
        }
        assert!(
            rehash_steps >= 4,
            "expected bounded grow+rehash steps when less ({n_small}) <= FAST_STEP_THRESHOLD causes into to grow, got {rehash_steps}"
        );
        assert!(step_resume.is_none());
        assert_eq!(
            h_step.allocated(),
            h_ref.allocated(),
            "bounded rehash merge must match single-shot allocation footprint"
        );
        let mut out_step = OwnedVector::new(size_of::<i64>(), alloc.clone());
        agg.finish(
            g_step.states(&b_step[0..1]),
            &mut out_step,
            &mut h_step,
            &mut errs,
        )
        .unwrap();
        assert_eq!(out_step.values::<i64>().unwrap()[0], expected_winner);
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn w2_p1_105_mode_is_not_morsel_ordered() {
    let tas = TestAllocatorState::new();
    {
        let alloc = tas.allocator();
        let params = [bits(0.7), 0];
        for &ty in &[
            SqlType::SYMBOL,
            SqlType::LONG,
            SqlType::DOUBLE,
            SqlType::STRING,
            SqlType::VARCHAR,
        ] {
            let call = Call {
                function: Function::Mode,
                args: &[ty],
                result: ty,
                params: &params,
                allocator: &alloc,
            };
            let agg = aggregate::<Views>(&call, Tier::detect()).unwrap();
            assert!(
                !agg.is_morsel_ordered(),
                "mode({ty:?}) must accumulate across morsels in one driver state"
            );
        }
    }
    assert_eq!(tas.rss_mem_used(), 0);
}
