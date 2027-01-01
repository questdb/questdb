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

//! The rows that a filter selects, whatever the order of its conjuncts, the
//! pieces of the batch and the conjuncts that hold already.

use super::layouts::{utf16, Column};
use super::symbols::Dictionary;
use super::*;
use crate::kernel::expr::filter::{Candidates, Outcome};
use crate::kernel::expr::random::Rnd;
use crate::kernel::expr::state::{Filtered, Known};

const ROWS: usize = 300;
const SHARES: [usize; 3] = [0, 3_000, usize::MAX];

struct Input {
    longs: Vec<i64>,
    ints: Vec<i32>,
    texts: Vec<Option<String>>,
    varchars: Column,
    /// `T` and `F`, or what no BOOLEAN is written as.
    chars: Vec<u16>,
    others: Vec<u16>,
    dictionary: Dictionary,
    keys: Vec<i32>,
}

impl Input {
    /// `failing` are the rows whose texts in the two CHAR columns are no BOOLEAN.
    fn new(failing: [&[usize]; 2]) -> Self {
        let texts: Vec<Option<String>> = (0..ROWS)
            .map(|row| match row % 5 {
                0 => None,
                1 => Some(String::new()),
                2 => Some(format!("a text of row {row} that ends in fox")),
                _ => Some(format!("fox {row}")),
            })
            .collect();
        let bytes: Vec<_> = texts
            .iter()
            .map(|t| t.as_deref().map(|t| t.as_bytes().to_vec()))
            .collect();
        let chars = |failing: &[usize], every: usize| {
            (0..ROWS)
                .map(|row| match row {
                    _ if failing.contains(&row) => b'?' as u16,
                    _ if row % every == 0 => b'F' as u16,
                    _ => b'T' as u16,
                })
                .collect()
        };
        let symbols: Vec<String> = (0..9).map(|key| format!("s{key}")).collect();
        Self {
            longs: (0..ROWS as i64)
                .map(|row| {
                    if row % 11 == 0 {
                        LONG_NULL
                    } else {
                        row * 37 % 100
                    }
                })
                .collect(),
            ints: (0..ROWS as i32)
                .map(|row| if row % 13 == 0 { INT_NULL } else { row })
                .collect(),
            varchars: Column::varchar(&bytes),
            texts,
            chars: chars(failing[0], 7),
            others: chars(failing[1], 6),
            dictionary: Dictionary::new(&symbols, 1),
            keys: (0..ROWS as i32)
                .map(|row| if row % 17 == 0 { INT_NULL } else { row % 9 })
                .collect(),
        }
    }

    fn columns(&self) -> Vec<ColumnDesc> {
        vec![
            fixed(SqlType::LONG, &self.longs),
            fixed(SqlType::INT, &self.ints),
            self.varchars.desc(),
            fixed(SqlType::CHAR, &self.chars),
            fixed(SqlType::CHAR, &self.others),
            self.dictionary.column(&self.keys),
        ]
    }
}

/// A conjunct, and what it is for a row: `None` when it fails.
#[derive(Copy, Clone, Debug, PartialEq)]
enum Term {
    LongBelow,
    IntAbove,
    IsLike,
    /// Of the column with the index.
    IsTrue(u32),
    IsSymbol,
    Either,
}

impl Term {
    fn write(self, w: &mut Writer) -> u16 {
        use SqlType as T;
        match self {
            Term::LongBelow => {
                let (a, b) = (w.column(0, T::LONG), w.long(80));
                w.call("LT_LONG", T::BOOLEAN, &[a, b])
            }
            Term::IntAbove => {
                let (a, b) = (w.int(20), w.column(1, T::INT));
                w.call("LT_INT", T::BOOLEAN, &[a, b])
            }
            Term::IsLike => {
                let a = w.column(2, T::VARCHAR);
                let b = w.constant(T::STRING, &utf16("%fox%"));
                w.call("LIKE", T::BOOLEAN, &[a, b])
            }
            Term::IsTrue(column) => {
                let a = w.column(column, T::CHAR);
                w.call("CAST", T::BOOLEAN, &[a])
            }
            Term::IsSymbol => {
                let a = w.column(5, T::SYMBOL);
                let b = w.constant(T::STRING, &utf16("s4"));
                w.call_flags("EQ_SYMBOL_STR", flags::NEGATED, T::BOOLEAN, &[a, b])
            }
            Term::Either => {
                let a = Term::LongBelow.write(w);
                let b = Term::IsLike.write(w);
                w.call("OR", T::BOOLEAN, &[a, b])
            }
        }
    }

    fn holds(self, input: &Input, row: usize) -> Option<bool> {
        match self {
            Term::LongBelow => Some(input.longs[row] != LONG_NULL && input.longs[row] < 80),
            Term::IntAbove => Some(input.ints[row] != INT_NULL && input.ints[row] > 20),
            Term::IsLike => {
                let text = input.texts[row].as_deref();
                Some(text.is_some_and(|text| text.contains("fox")))
            }
            Term::IsTrue(column) => {
                let chars = if column == 3 {
                    &input.chars
                } else {
                    &input.others
                };
                match chars[row] as u8 {
                    b'T' => Some(true),
                    b'F' => Some(false),
                    _ => None,
                }
            }
            Term::IsSymbol => Some(input.keys[row] != 4),
            Term::Either => {
                Some(Term::LongBelow.holds(input, row)? || Term::IsLike.holds(input, row)?)
            }
        }
    }
}

/// The conjunction of `terms`, with the ANDs nested to the left or to the right.
fn conjunction(terms: &[Term], is_left: bool) -> Writer {
    let mut w = Writer::default();
    let args: Vec<u16> = terms.iter().map(|term| term.write(&mut w)).collect();
    let mut and = |a: u16, b: u16| w.call("AND", SqlType::BOOLEAN, &[a, b]);
    let root = if is_left {
        args.into_iter().reduce(&mut and)
    } else {
        args.into_iter().rev().reduce(|b, a| and(a, b))
    };
    w.root(root.unwrap());
    w
}

/// The rows a filter keeps before the first that fails, that row, and the
/// column of the text it failed on.
type Selected = (Vec<u32>, Option<(u32, char)>);

fn expected(terms: &[Term], input: &Input) -> Selected {
    expected_among(0..ROWS, terms, input)
}

fn expected_among(
    candidates: impl IntoIterator<Item = usize>,
    terms: &[Term],
    input: &Input,
) -> Selected {
    let mut rows = Vec::new();
    for row in candidates {
        let mut is_kept = true;
        for term in terms {
            match term.holds(input, row) {
                Some(true) => {}
                Some(false) => {
                    is_kept = false;
                    break;
                }
                None => return (rows, Some((row as u32, '?'))),
            }
        }
        if is_kept {
            rows.push(row as u32);
        }
    }
    (rows, None)
}

fn filter(s: &mut State, columns: &[ColumnDesc], share: usize, proven: u64) -> Selected {
    filter_among(s, columns, share, proven, None)
}

fn filter_among(
    s: &mut State,
    columns: &[ColumnDesc],
    share: usize,
    proven: u64,
    candidates: Option<Candidates>,
) -> Selected {
    let mut target = vec![u32::MAX; ROWS];
    // SAFETY: the columns outlive the evaluation.
    let count = unsafe { s.filter(columns, ROWS, share, proven, candidates, &mut target) };
    let count = count.unwrap();
    target.truncate(count);
    let failed = s.errors().first().map(|error| {
        assert_eq!(error.kind, ErrorKind::InconvertibleChar as u16);
        assert_eq!(error.root, 0);
        (error.row, error.a as u8 as char)
    });
    assert!(s.errors().len() <= 1);
    (target, failed)
}

fn permutations(terms: &[Term]) -> Vec<Vec<Term>> {
    let Some((&last, shorter)) = terms.split_last() else {
        return vec![Vec::new()];
    };
    let mut out = Vec::new();
    for shorter in permutations(shorter) {
        for at in 0..terms.len() {
            let mut order = shorter.clone();
            order.insert(at, last);
            out.push(order);
        }
    }
    out
}

#[test]
fn every_order_selects_the_rows_that_every_conjunct_holds_for() {
    let tas = TestAllocatorState::new();
    let input = Input::new([&[], &[]]);
    let columns = input.columns();
    let terms = [
        Term::LongBelow,
        Term::IsLike,
        Term::IntAbove,
        Term::IsTrue(3),
    ];
    let (rows, _) = expected(&terms, &input);
    assert!(rows.len() > 20 && rows.len() < ROWS / 2, "{}", rows.len());
    for (at, order) in permutations(&terms).into_iter().enumerate() {
        let tiers = tiers();
        let w = conjunction(&order, at % 2 == 0);
        let mut s = state_on(&w, tiers[at % tiers.len()], &tas);
        // enough batches for a round of trials and the rest after it
        for batch in 0..150 {
            let (actual, failed) = filter(&mut s, &columns, SHARES[batch % 3], 0);
            assert_eq!(actual, rows, "{order:?}, batch {batch}");
            assert_eq!(failed, None);
        }
    }
}

#[test]
fn light_and_nested_conjuncts_merge() {
    let tas = TestAllocatorState::new();
    let input = Input::new([&[], &[]]);
    let columns = input.columns();
    let cases: [&[Term]; 6] = [
        &[Term::LongBelow],
        &[Term::IsLike],
        &[Term::LongBelow, Term::IntAbove],
        &[
            Term::LongBelow,
            Term::IntAbove,
            Term::LongBelow,
            Term::IntAbove,
        ],
        &[
            Term::IsSymbol,
            Term::Either,
            Term::IntAbove,
            Term::LongBelow,
        ],
        &[Term::IntAbove, Term::IsSymbol, Term::IsSymbol, Term::IsLike],
    ];
    for tier in tiers() {
        for terms in cases {
            for is_left in [false, true] {
                let mut s = state_on(&conjunction(terms, is_left), tier, &tas);
                for share in SHARES {
                    assert_eq!(
                        filter(&mut s, &columns, share, 0),
                        expected(terms, &input),
                        "{terms:?}, {share}"
                    );
                }
            }
        }
    }
}

/// The first row that fails is that of the written order, whatever moved, and
/// a row that an earlier conjunct drops does not fail.
#[test]
fn a_row_fails_as_in_the_written_order() {
    let tas = TestAllocatorState::new();
    // row 21 is F for the other column, and 0 is NULL for both numbers
    let cases: [[&[usize]; 2]; 5] = [
        [&[0], &[]],
        [&[0, 21, 140, 299], &[]],
        [&[], &[0, 21, 143]],
        [&[60, 200], &[60, 100]],
        [&[0, 13, 26], &[0, 11, 22]],
    ];
    let terms = [
        Term::LongBelow,
        Term::IsTrue(3),
        Term::IntAbove,
        Term::IsTrue(4),
        Term::IsLike,
    ];
    let mut outcomes = std::collections::HashSet::new();
    for failing in cases {
        let input = Input::new(failing);
        let columns = input.columns();
        for (at, order) in permutations(&terms).into_iter().enumerate() {
            let expected = expected(&order, &input);
            outcomes.insert(expected.clone());
            let mut s = state(&conjunction(&order, at % 2 == 0), &tas);
            for batch in 0..12 {
                let actual = filter(&mut s, &columns, SHARES[batch % 3], 0);
                assert_eq!(actual, expected, "{failing:?}, {order:?}, batch {batch}");
            }
        }
    }
    assert!(outcomes.len() > 5, "{}", outcomes.len());
}

/// An error of a cell fails the rows that read it, in the written order, and
/// those alone.
#[test]
fn a_cell_with_an_error_fails_the_rows_that_read_it() {
    let tas = TestAllocatorState::new();
    let input = Input::new([&[], &[]]);
    let mut columns = input.columns();
    let mut errors = cell_errors(&[13, 172, 200]);
    for (error, text) in errors.iter_mut().zip("xyz".chars()) {
        error.kind = ErrorKind::InconvertibleChar as u16;
        error.a = text as i64;
    }
    columns[1].errors = errors.as_ptr() as u64;
    columns[1].error_count = errors.len() as u64;
    // LongBelow drops row 13, and no conjunct drops row 172
    assert_eq!([13, 172].map(|row| input.longs[row]), [81, 64]);
    for (terms, row) in [
        ([Term::LongBelow, Term::IsLike, Term::IntAbove], 172),
        ([Term::IntAbove, Term::LongBelow, Term::IsLike], 13),
    ] {
        let mut s = state(&conjunction(&terms, true), &tas);
        for batch in 0..30 {
            let share = SHARES[batch % 3];
            let (rows, failed) = filter(&mut s, &columns, share, 0);
            let text = if row == 13 { 'x' } else { 'y' };
            assert_eq!(failed, Some((row, text)), "{terms:?}, {share}");
            let (mut left, _) = expected(&terms, &input);
            left.retain(|&at| at < row);
            assert_eq!(rows, left);
        }
    }
}

#[test]
fn conjuncts_that_hold_already_do_not_evaluate() {
    let tas = TestAllocatorState::new();
    // the first conjunct fails for its first row, unless it holds already
    let input = Input::new([&[0], &[]]);
    let columns = input.columns();
    let terms = [
        Term::IsTrue(3),
        Term::LongBelow,
        Term::IsLike,
        Term::IntAbove,
    ];
    for is_left in [false, true] {
        let mut s = state(&conjunction(&terms, is_left), &tas);
        for proven in 0..1 << terms.len() {
            let left: Vec<Term> = (0..terms.len())
                .filter(|at| proven >> at & 1 == 0)
                .map(|at| terms[at])
                .collect();
            for share in SHARES {
                assert_eq!(
                    filter(&mut s, &columns, share, proven),
                    expected(&left, &input),
                    "{proven:b}, {share}"
                );
            }
        }
    }
}

/// Whether the rows that a test before the filter left are many or few, and
/// whatever bit is that of the first row, the filter keeps those of them that it
/// keeps of all rows, and fails for no other.
#[test]
fn only_candidates_pass_or_fail() {
    let tas = TestAllocatorState::new();
    let input = Input::new([&[7, 100, 211], &[]]);
    let columns = input.columns();
    let orders = [
        [Term::LongBelow, Term::IsTrue(3), Term::IntAbove],
        [Term::IntAbove, Term::LongBelow, Term::IsLike],
        [Term::IsLike, Term::LongBelow, Term::IsTrue(3)],
        [Term::IsTrue(3), Term::IsSymbol, Term::Either],
    ];
    let sets: [fn(usize) -> bool; 7] = [
        |_| true,
        |_| false,
        |row| row == 100,
        |row| row % 7 != 0,
        |row| row % 7 == 0,
        |row| (60..200).contains(&row),
        |row| row == 0 || row == ROWS - 1,
    ];
    let mut failures = 0;
    for terms in orders {
        let mut s = state(&conjunction(&terms, true), &tas);
        for (at, is_candidate) in sets.into_iter().enumerate() {
            let rows: Vec<usize> = (0..ROWS).filter(|&row| is_candidate(row)).collect();
            for proven in [0, 0b010] {
                let left: Vec<Term> = (0..terms.len())
                    .filter(|at| proven >> at & 1 == 0)
                    .map(|at| terms[at])
                    .collect();
                let expected = expected_among(rows.iter().copied(), &left, &input);
                failures += expected.1.is_some() as usize;
                for (first, is_backward) in [
                    (0, false),
                    (64, false),
                    (77, false),
                    (ROWS - 1, true),
                    (ROWS + 19, true),
                    (383, true),
                ] {
                    // the bits of other rows are set
                    let mut words = vec![u64::MAX; (first + ROWS).div_ceil(64)];
                    for row in (0..ROWS).filter(|&row| !is_candidate(row)) {
                        let bit = if is_backward {
                            first - row
                        } else {
                            first + row
                        };
                        words[bit / 64] &= !(1 << (bit % 64));
                    }
                    for share in SHARES {
                        let candidates = Candidates::new(&words, first, is_backward);
                        let actual =
                            filter_among(&mut s, &columns, share, proven, Some(candidates));
                        assert_eq!(
                            actual, expected,
                            "{terms:?}, set {at}, {proven:b}, {first}, {is_backward}, {share}"
                        );
                    }
                }
            }
        }
    }
    assert!(failures > 10, "{failures}");
}

#[test]
fn a_conjunct_tells_what_it_is_for_each_row() {
    let tas = TestAllocatorState::new();
    let input = Input::new([&[0, 7, 299], &[]]);
    let terms = [
        Term::LongBelow,
        Term::IsTrue(3),
        Term::IsLike,
        Term::Either,
        Term::IsSymbol,
    ];
    let mut s = state(&conjunction(&terms, true), &tas);
    let conjuncts = s.program().conjuncts().to_vec();
    // a symbol is no value of its column
    let columns = [
        Some((0, SqlType::LONG)),
        Some((3, SqlType::CHAR)),
        Some((2, SqlType::VARCHAR)),
        None,
        None,
    ];
    for (at, conjunct) in conjuncts.iter().enumerate() {
        assert_eq!(conjunct.index, at);
        assert_eq!(conjunct.bit(), Some(1 << at));
        assert_eq!(conjunct.can_fail, at == 1);
        assert!(!conjunct.is_volatile);
        let column = conjunct.column.map(|(column, ty)| (column, ty.code()));
        assert_eq!(column, columns[at].map(|(column, ty)| (column, ty.code())));
    }
    let all = input.columns();
    let execution = s.execution();
    for share in SHARES {
        for (at, column) in columns.iter().enumerate() {
            let Some((column, _)) = column else {
                continue;
            };
            // the other columns do not matter
            let mut alone = vec![ColumnDesc::default(); all.len()];
            alone[*column as usize] = all[*column as usize];
            let mut outcomes = vec![Outcome::Drops; ROWS];
            // SAFETY: the columns outlive the evaluation.
            unsafe { s.test_conjunct(at, &alone, ROWS, share, &mut outcomes) }.unwrap();
            for (row, outcome) in outcomes.into_iter().enumerate() {
                let expected = match terms[at].holds(&input, row) {
                    Some(true) => Outcome::Holds,
                    Some(false) => Outcome::Drops,
                    None => Outcome::Fails,
                };
                assert_eq!(outcome, expected, "{:?}, row {row}, {share}", terms[at]);
            }
        }
        // the filter evaluates as before
        assert_eq!(filter(&mut s, &all, share, 0), expected(&terms, &input));
    }
    assert_eq!(s.execution(), execution);
    s.open().unwrap();
    assert_ne!(s.execution(), execution);
    // SAFETY: the columns outlive the evaluation.
    let error = unsafe { s.test_conjunct(9, &all, ROWS, 0, &mut []) }.unwrap_err();
    assert_eq!(error.message(), "no conjunct 9");
}

/// What several columns, no column or a random number decide is not what one column
/// decides.
#[test]
fn tells_the_column_of_a_conjunct() {
    use SqlType as T;
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let terms = {
        let (a, b) = (w.column(0, T::LONG), w.column(0, T::LONG));
        let twice = w.call("LT_LONG", T::BOOLEAN, &[a, b]);
        let (a, b) = (w.column(0, T::LONG), w.column(1, T::LONG));
        let two = w.call("LT_LONG", T::BOOLEAN, &[a, b]);
        let (a, b) = (w.bind(0, T::LONG), w.long(3));
        let none = w.call("LT_LONG", T::BOOLEAN, &[a, b]);
        let (a, b) = (w.bind(0, T::LONG), w.column(1, T::LONG));
        let bound = w.call("LT_LONG", T::BOOLEAN, &[a, b]);
        let (a, b) = (w.call("RND_NUMBER", T::INT, &[]), w.column(2, T::INT));
        let drawn = w.call("LT_INT", T::BOOLEAN, &[a, b]);
        [twice, two, none, bound, drawn]
    };
    let root = terms
        .into_iter()
        .reduce(|a, b| w.call("AND", T::BOOLEAN, &[a, b]))
        .unwrap();
    w.root(root);
    let s = state(&w, &tas);
    let columns: Vec<_> = s
        .program()
        .conjuncts()
        .iter()
        .map(|c| (c.column.map(|(at, _)| at), c.is_volatile))
        .collect();
    let expected = [
        (Some(0), false),
        (None, false),
        (None, false),
        (Some(1), false),
        (None, true),
    ];
    assert_eq!(columns, expected);
    let mut number = Writer::default();
    let root = number.column(0, T::LONG);
    number.root(root);
    assert!(state(&number, &tas).program().conjuncts().is_empty());
}

/// A conjunct that draws keeps its rows and its place, so a filter draws what
/// the evaluation of the whole expression draws.
#[test]
fn random_conjuncts_draw_for_the_same_rows() {
    let tas = TestAllocatorState::new();
    let input = Input::new([&[], &[]]);
    let columns = input.columns();
    let write = |calls: usize| {
        let mut w = Writer::default();
        let mut root = Term::IsLike.write(&mut w);
        for call in 0..calls {
            let (a, b) = (w.call("RND_NUMBER", SqlType::INT, &[]), w.int(0));
            let term = w.call("LT_INT", SqlType::BOOLEAN, &[a, b]);
            root = w.call("AND", SqlType::BOOLEAN, &[root, term]);
            let next = if call == 0 {
                Term::IsTrue(3)
            } else {
                Term::LongBelow
            };
            let next = next.write(&mut w);
            root = w.call("AND", SqlType::BOOLEAN, &[root, next]);
        }
        w.root(root);
        w
    };
    for calls in [1, 2, 3] {
        let w = write(calls);
        let (mut whole, mut s) = (state(&w, &tas), state(&w, &tas));
        for state in [&mut whole, &mut s] {
            state.set_random(Rnd::new(42, -7));
        }
        let mut kept = 0;
        for batch in 0..40 {
            let holds = evaluate::<u8>(&mut whole, &columns, ROWS);
            let expected: Vec<u32> = (0..ROWS as u32)
                .filter(|&row| holds[0][row as usize] == 1)
                .collect();
            kept += expected.len();
            let actual = filter(&mut s, &columns, usize::MAX, 0);
            assert_eq!(actual, (expected, None), "{calls} calls, batch {batch}");
            // SAFETY: both states live.
            let random = unsafe { (*whole.random_ptr(), *s.random_ptr()) };
            assert_eq!(random.0, random.1);
        }
        assert!(kept > 100, "{kept}");
    }
}

#[test]
fn constant_conjuncts_keep_all_rows_or_none() {
    let tas = TestAllocatorState::new();
    let input = Input::new([&[], &[]]);
    let columns = input.columns();
    let all: Vec<u32> = (0..ROWS as u32).collect();
    for constants in [&[1u8][..], &[0], &[1, 1], &[1, 0], &[0, 1], &[1, 1, 1]] {
        let mut w = Writer::default();
        let root = constants
            .iter()
            .map(|&value| w.constant(SqlType::BOOLEAN, &[value]))
            .collect::<Vec<_>>()
            .into_iter()
            .reduce(|a, b| w.call("AND", SqlType::BOOLEAN, &[a, b]))
            .unwrap();
        w.root(root);
        let mut s = state(&w, &tas);
        let rows = if constants.contains(&0) {
            &[][..]
        } else {
            &all
        };
        for share in SHARES {
            assert_eq!(filter(&mut s, &columns, share, 0), (rows.to_vec(), None));
        }
    }
}

#[test]
fn a_batch_without_rows_selects_none() {
    let tas = TestAllocatorState::new();
    let input = Input::new([&[], &[]]);
    let mut s = state(&conjunction(&[Term::IsLike, Term::LongBelow], true), &tas);
    // SAFETY: the columns outlive the evaluation.
    let count = unsafe { s.filter(&input.columns(), 0, usize::MAX, 0, None, &mut []) }.unwrap();
    assert_eq!(count, 0);
}

#[test]
fn only_a_single_boolean_is_a_filter() {
    let tas = TestAllocatorState::new();
    let input = Input::new([&[], &[]]);
    let columns = input.columns();
    let mut target = [0; ROWS];
    let error = |w: &Writer, columns: &[ColumnDesc], target: &mut [u32]| {
        let mut s = state(w, &tas);
        // SAFETY: the columns outlive the evaluation.
        unsafe { s.filter(columns, ROWS, usize::MAX, 0, None, target) }
            .unwrap_err()
            .message()
            .to_string()
    };
    let mut number = Writer::default();
    let root = number.column(0, SqlType::LONG);
    number.root(root);
    let mut two = conjunction(&[Term::LongBelow], true);
    let root = Term::LongBelow.write(&mut two);
    two.root(root);
    for w in [&number, &two] {
        let message = error(w, &columns, &mut target);
        assert_eq!(message, "the program is not that of a filter");
    }
    let one = conjunction(&[Term::LongBelow], true);
    assert_eq!(
        error(&one, &[], &mut target),
        "the program reads 1 columns, the batch has 0"
    );
    assert_eq!(
        error(&one, &columns, &mut target[..ROWS - 1]),
        "no room for the rows of a selection"
    );
}

/// An execution of a filter computes in the memory that the one before left, and in other
/// memory where that was too much.
#[test]
fn a_renewed_filter_keeps_its_memory() {
    let input = Input::new([&[], &[]]);
    let columns = input.columns();
    let tas = TestAllocatorState::new();
    for terms in [
        &[Term::LongBelow, Term::IntAbove] as &[_],
        &[Term::LongBelow, Term::IntAbove, Term::IsLike],
    ] {
        let mut s = state(&conjunction(terms, true), &tas);
        assert_keeps_memory(&tas, true, |excess| {
            s.open().unwrap();
            let selected = filter(&mut s, &columns, usize::MAX, 0);
            assert_eq!(selected, expected(terms, &input));
            s.renew(&mut Excess::new(excess));
        });
    }
}

#[test]
fn a_reader_of_the_tail_gets_the_error_of_the_last_row_that_fails() {
    let tas = TestAllocatorState::new();
    let all: Vec<usize> = (0..ROWS).collect();
    // the first conjunct drops row 299, which does not fail so
    let cases: [[&[usize]; 2]; 5] = [
        [&[], &[]],
        [&[3, 150], &[7, 260]],
        [&[260], &[299, 11]],
        [&[0], &[]],
        [&all, &all],
    ];
    for (failing, tier) in cases.into_iter().zip(tiers().into_iter().cycle()) {
        let input = Input::new(failing);
        let columns = input.columns();
        let terms = [
            Term::IntAbove,
            Term::IsTrue(3),
            Term::LongBelow,
            Term::IsTrue(4),
        ];
        let fails = |row: &usize| {
            let mut outcomes = terms.iter().map(|term| term.holds(&input, *row));
            outcomes.find(|outcome| *outcome != Some(true)) == Some(None)
        };
        let last = (0..ROWS).rev().find(fails);
        let mut s = state_on(&conjunction(&terms, true), tier, &tas);
        for share in SHARES {
            let mut target = vec![u32::MAX; ROWS];
            // SAFETY: the columns outlive the evaluation.
            let count = unsafe { s.filter_from_tail(&columns, ROWS, share, 0, None, &mut target) };
            target.truncate(count.unwrap());
            let failed: Vec<usize> = s.errors().iter().map(|error| error.row as usize).collect();
            assert_eq!(failed, Vec::from_iter(last), "{failing:?}, {share}");
            let kept = match last {
                Some(_) => vec![],
                None => expected(&terms, &input).0,
            };
            assert_eq!(target, kept);
        }
    }
}

/// Regression test for M7-H1 / M8-H1: when an early-exiting conjunct drops all rows (`return Ok(0)`)
/// after an earlier conjunct captured a timing sample, `Adaptive` must flush that sample instead of
/// staying permanently trapped in measurement mode.
#[test]
fn adaptive_completes_measurement_on_zero_selectivity_conjunct() {
    let tas = TestAllocatorState::new();
    // Conjunct 0: `col0 < 50` (50% selectivity, cheap)
    // Conjunct 1: `col1 < -1` (0% selectivity on non-negative ints -> triggers early `return Ok(0)`)
    // Conjunct 2: `col2 LIKE '%fox%'` (expensive, forces narrowing after conjunct 1!)
    let mut w = Writer::default();
    let c0 = {
        let a = w.column(0, SqlType::LONG);
        let b = w.long(50);
        w.call("LT_LONG", SqlType::BOOLEAN, &[a, b])
    };
    let c1 = {
        let a = w.column(1, SqlType::INT);
        let b = w.int(-1);
        w.call("LT_INT", SqlType::BOOLEAN, &[a, b])
    };
    let c2 = Term::IsLike.write(&mut w);
    let c01 = w.call("AND", SqlType::BOOLEAN, &[c0, c1]);
    let root = w.call("AND", SqlType::BOOLEAN, &[c01, c2]);
    w.root(root);

    let input = Input::new([&[], &[]]);
    let columns = input.columns();
    let mut s = state(&w, &tas);
    s.open().unwrap();
    let mut target = vec![0u32; ROWS];
    // Run batches until `Adaptive` finishes its measurement round and enters `Rest`.
    // Without flushing the captured sample before early `return Ok(0)`, `Phase::Measure(0)`
    // stays stuck forever and never enters `Rest`.
    let mut entered_rest = false;
    for _ in 0..60 {
        let count = unsafe { s.filter(&columns, ROWS, usize::MAX, 0, None, &mut target) }.unwrap();
        assert_eq!(count, 0);
        if !s.adaptive_is_measuring() {
            entered_rest = true;
            break;
        }
    }
    assert!(
        entered_rest,
        "Adaptive must finish measuring and enter Rest even when a conjunct has 0% selectivity"
    );
}

/// Regression test for M8-M2: direct sparse `Candidates` bitmask selection must match a scalar
/// reference across sparse, dense, empty, unaligned, and backward bitmasks on every SIMD tier.
#[test]
fn sparse_candidates_direct_selection_matches_oracle() {
    let tas = TestAllocatorState::new();
    let input = Input::new([&[], &[]]);
    let columns = input.columns();
    let terms = [Term::LongBelow, Term::IsLike];
    let w = conjunction(&terms, true);
    let (all_matching, _) = expected(&terms, &input);

    // Build bitmasks covering empty, 1-bit sparse, <=4-bit sparse, dense, and full words.
    let masks: Vec<Vec<u64>> = vec![
        vec![0u64; 8],
        vec![
            1u64 << 3,
            1u64 << 63,
            (1u64 << 1) | (1u64 << 27),
            0,
            1u64 << 12,
            0,
            0,
            0,
        ],
        vec![0x5555_5555_5555_5555u64; 8],
        vec![u64::MAX; 8],
    ];
    for tier in tiers() {
        let mut s = state_on(&w, tier, &tas);
        s.open().unwrap();
        for bits in &masks {
            for (first, is_backward) in [
                (0usize, false),
                (7, false),
                (63, false),
                (ROWS - 1, true),
                (ROWS + 13, true),
            ] {
                let candidates = Candidates::new(bits, first, is_backward);
                let mut target = vec![u32::MAX; ROWS];
                let count = unsafe {
                    s.filter(&columns, ROWS, usize::MAX, 0, Some(candidates), &mut target)
                }
                .unwrap();
                target.truncate(count);
                let oracle: Vec<u32> = all_matching
                    .iter()
                    .copied()
                    .filter(|&row| {
                        let bit = if is_backward {
                            first - row as usize
                        } else {
                            first + row as usize
                        };
                        (bits[bit >> 6] >> (bit & 63)) & 1 != 0
                    })
                    .collect();
                assert_eq!(
                    target, oracle,
                    "tier={tier:?} first={first} is_backward={is_backward}"
                );
            }
        }
    }
}

/// Exhaustive tests for merging multiple shared bounds on the same column into one range test:
/// all bound combinations (`<`, `<=`, `>`, `>=`, `=`, reversed operand order), 2/3/9 bounds,
/// all numeric/temporal types (and mixed compared types), NULL/NaN/+-Inf/-0.0/MIN+1/MAX/empty/
/// single-point intervals, runtime bind mutations (including `NaN` fallback), `proven` bitmasks,
/// `Candidates`, `Adaptive` convergence, cell errors, and fallible/volatile barriers.
#[test]
fn merged_column_bounds_match_oracle_across_types_and_modes() {
    use SqlType as T;

    const DOUBLE_TOLERANCE: f64 = 0.000_000_000_1;
    let double_equals =
        |l: f64, r: f64| (!l.is_finite() && !r.is_finite()) || (l - r).abs() <= DOUBLE_TOLERANCE;
    let less_than_double = |a: f64, b: f64, is_negated: bool| {
        let is_eq = double_equals(a, b);
        if is_negated {
            is_eq || a > b
        } else {
            !is_eq && a < b
        }
    };
    let less_than_long = |a: i64, b: i64, is_negated: bool| {
        let is_eq = a == b;
        (is_eq || (a != LONG_NULL && b != LONG_NULL))
            && if is_negated {
                is_eq || a > b
            } else {
                !is_eq && a < b
            }
    };
    let less_than_ipv4 = |a: i32, b: i32, is_negated: bool| {
        let (a1, b1) = (a as u32, b as u32);
        let is_eq = a1 == b1;
        (is_eq || (a != 0 && b != 0))
            && if is_negated {
                is_eq || a1 > b1
            } else {
                !is_eq && a1 < b1
            }
    };

    let tas = TestAllocatorState::new();

    // Helper: write a single bound comparison `(op, flags, is_col_left)` on `col`.
    fn write_bound(
        w: &mut Writer,
        (col_idx, col_ty): (u32, SqlType),
        cmp_name: &str,
        cmp_ty: SqlType,
        bytes: &[u8],
        flags: u16,
        is_col_left: bool,
    ) -> u16 {
        let c = w.column(col_idx, col_ty);
        let v = w.constant(cmp_ty, bytes);
        let args = if is_col_left { [c, v] } else { [v, c] };
        w.call_flags(cmp_name, flags, T::BOOLEAN, &args)
    }

    type LongBound = (i64, u16, bool);

    // 1. All bound pairs (`<`, `<=`, `>`, `>=`, both operand orders) on LONG, including
    //    `LONG_NULL`, `i64::MIN + 1`, `i64::MAX`, empty (`lo > hi`, `x > 5 AND x < 5`,
    //    `x > 5 AND x < 6`), single-point (`x >= 5 AND x <= 5`), open (`x >= 5 AND x >= 10`),
    //    and >8 bounds (9 bounds on one column -> tests `MAX_MERGED_GROUP = 8` splitting).
    let long_data: Vec<i64> = {
        let base = [
            LONG_NULL,
            i64::MIN + 1,
            i64::MIN + 2,
            -10,
            -1,
            0,
            4,
            5,
            6,
            10,
            19,
            20,
            21,
            i64::MAX - 1,
            i64::MAX,
        ];
        base.iter().copied().cycle().take(73).collect()
    };
    let long_cases: [(&[LongBound], &str); 10] = [
        // x >= 5 AND x < 20 (TPC-H Q6 shape)
        (&[(5, flags::NEGATED, true), (20, 0, true)], "ge_lt"),
        // 5 <= x AND 20 >= x (reversed operand order: `5 <= x` is `!(x < 5)` = col_on_left=true NEGATED;
        // `x <= 20` is `!(20 < x)` = col_on_left=false NEGATED)
        (
            &[(5, flags::NEGATED, true), (20, flags::NEGATED, false)],
            "ge_le",
        ),
        // x > 5 AND x <= 20
        (&[(5, 0, false), (20, flags::NEGATED, false)], "gt_le"),
        // x > 5 AND x < 20
        (&[(5, 0, false), (20, 0, true)], "gt_lt"),
        // Single-point: x >= 5 AND x <= 5
        (
            &[(5, flags::NEGATED, true), (5, flags::NEGATED, false)],
            "single_point",
        ),
        // Empty: x > 5 AND x < 5
        (&[(5, 0, false), (5, 0, true)], "empty_eq"),
        // Empty integer gap: x > 5 AND x < 6
        (&[(5, 0, false), (6, 0, true)], "empty_gap"),
        // Reversed empty: x >= 20 AND x < 5
        (
            &[(20, flags::NEGATED, true), (5, 0, true)],
            "empty_reversed",
        ),
        // Boundary MIN+1 / MAX: x >= MIN+1 AND x <= MAX
        (
            &[
                (i64::MIN + 1, flags::NEGATED, true),
                (i64::MAX, flags::NEGATED, false),
            ],
            "full_non_null",
        ),
        // 9 bounds on the same column (> MAX_MERGED_GROUP=8)
        (
            &[
                (-10, flags::NEGATED, true),
                (-1, flags::NEGATED, true),
                (0, flags::NEGATED, true),
                (4, 0, false),
                (5, flags::NEGATED, true),
                (21, 0, true),
                (20, 0, true),
                (19, flags::NEGATED, false),
                (10, flags::NEGATED, false),
            ],
            "nine_bounds",
        ),
    ];

    for (bounds, label) in long_cases {
        let mut w = Writer::default();
        let terms: Vec<u16> = bounds
            .iter()
            .map(|&(v, fl, left)| {
                write_bound(
                    &mut w,
                    (0, T::LONG),
                    "LT_LONG",
                    T::LONG,
                    &v.to_le_bytes(),
                    fl,
                    left,
                )
            })
            .collect();
        let root = terms
            .into_iter()
            .reduce(|a, b| w.call("AND", T::BOOLEAN, &[a, b]))
            .unwrap();
        w.root(root);

        let eval_one = |x: i64, (v, fl, is_col_left): (i64, u16, bool)| {
            let is_negated = fl != 0;
            if is_col_left {
                less_than_long(x, v, is_negated)
            } else {
                less_than_long(v, x, is_negated)
            }
        };

        let cols = [fixed(T::LONG, &long_data)];
        for tier in tiers() {
            let mut s = state_on(&w, tier, &tas);
            s.open().unwrap();
            // Test every proven combination on small groups (and 0 + single bits on large groups).
            let proven_masks: Vec<u64> = if bounds.len() <= 3 {
                (0..(1u64 << bounds.len())).collect()
            } else {
                vec![0, 1, 1 << 4, 1 << 8]
            };
            for proven in proven_masks {
                let mut target = vec![u32::MAX; long_data.len()];
                // SAFETY: cols outlive evaluation.
                let count = unsafe {
                    s.filter(
                        &cols,
                        long_data.len(),
                        usize::MAX,
                        proven,
                        None,
                        &mut target,
                    )
                }
                .unwrap();
                target.truncate(count);
                let oracle: Vec<u32> = long_data
                    .iter()
                    .enumerate()
                    .filter(|(_, &x)| {
                        bounds
                            .iter()
                            .enumerate()
                            .all(|(i, &b)| (proven & (1u64 << i) != 0) || eval_one(x, b))
                    })
                    .map(|(row, _)| row as u32)
                    .collect();
                assert_eq!(
                    target, oracle,
                    "LONG {label} tier={tier:?} proven={proven:#x}"
                );
            }
        }
    }

    // 2. All other numeric & temporal types: BYTE, SHORT, INT (+ mixed INT/DOUBLE), IPV4, DATE,
    //    TIMESTAMP_MICRO, TIMESTAMP_NANO, FLOAT, DOUBLE (including NaN, +-Inf, -0.0, +0.0,
    //    DOUBLE_TOLERANCE, and NotEqual alongside bounds).
    {
        let n = 67usize;
        let bytes_col: Vec<i8> = [i8::MIN, i8::MIN + 1, -5, 0, 5, 10, i8::MAX]
            .into_iter()
            .cycle()
            .take(n)
            .collect();
        let shorts_col: Vec<i16> = [i16::MIN, i16::MIN + 1, -100, 0, 100, 500, i16::MAX]
            .into_iter()
            .cycle()
            .take(n)
            .collect();
        let ints_col: Vec<i32> = [INT_NULL, i32::MIN + 1, -5, 0, 10, 15, 20, 21, i32::MAX]
            .into_iter()
            .cycle()
            .take(n)
            .collect();
        let ipv4_col: Vec<i32> = [0, 1, 10, 100, i32::MAX, i32::MIN, -10, -1]
            .into_iter()
            .cycle()
            .take(n)
            .collect();
        let ts_col: Vec<i64> = [LONG_NULL, i64::MIN + 1, -1000, 0, 100, 500, 1000, i64::MAX]
            .into_iter()
            .cycle()
            .take(n)
            .collect();
        let float_col: Vec<f32> = [
            f32::NAN,
            f32::NEG_INFINITY,
            f32::INFINITY,
            -0.0,
            0.0,
            0.05,
            0.06,
            0.07,
            1.0,
            f32::MIN,
            f32::MAX,
        ]
        .into_iter()
        .cycle()
        .take(n)
        .collect();
        let double_col: Vec<f64> = [
            f64::NAN,
            -f64::NAN,
            f64::NEG_INFINITY,
            f64::INFINITY,
            -0.0,
            0.0,
            0.05 - 2e-10,
            0.05,
            0.06,
            0.07,
            0.07 + 2e-10,
            f64::MIN,
            f64::MAX,
        ]
        .into_iter()
        .cycle()
        .take(n)
        .collect();

        // Build one filter per type and verify against scalar oracle on every tier.
        // 2a. BYTE: col >= -5 AND col <= 10 (compared as INT)
        {
            let mut w = Writer::default();
            let b0 = write_bound(
                &mut w,
                (0, T::BYTE),
                "LT_INT",
                T::INT,
                &(-5i32).to_le_bytes(),
                flags::NEGATED,
                true,
            );
            let b1 = write_bound(
                &mut w,
                (0, T::BYTE),
                "LT_INT",
                T::INT,
                &10i32.to_le_bytes(),
                flags::NEGATED,
                false,
            );
            let r = w.call("AND", T::BOOLEAN, &[b0, b1]);
            w.root(r);
            let cols = [fixed(T::BYTE, &bytes_col)];
            let oracle: Vec<u32> = bytes_col
                .iter()
                .enumerate()
                .filter(|(_, &x)| (-5..=10).contains(&x))
                .map(|(i, _)| i as u32)
                .collect();
            for tier in tiers() {
                let mut s = state_on(&w, tier, &tas);
                let mut target = vec![0u32; n];
                let count =
                    unsafe { s.filter(&cols, n, usize::MAX, 0, None, &mut target) }.unwrap();
                target.truncate(count);
                assert_eq!(target, oracle, "BYTE tier={tier:?}");
            }
        }
        // 2b. SHORT: col > -100 AND col < 500
        {
            let mut w = Writer::default();
            let b0 = write_bound(
                &mut w,
                (0, T::SHORT),
                "LT_INT",
                T::INT,
                &(-100i32).to_le_bytes(),
                0,
                false,
            );
            let b1 = write_bound(
                &mut w,
                (0, T::SHORT),
                "LT_INT",
                T::INT,
                &500i32.to_le_bytes(),
                0,
                true,
            );
            let r = w.call("AND", T::BOOLEAN, &[b0, b1]);
            w.root(r);
            let cols = [fixed(T::SHORT, &shorts_col)];
            let oracle: Vec<u32> = shorts_col
                .iter()
                .enumerate()
                .filter(|(_, &x)| x > -100 && x < 500)
                .map(|(i, _)| i as u32)
                .collect();
            for tier in tiers() {
                let mut s = state_on(&w, tier, &tas);
                let mut target = vec![0u32; n];
                let count =
                    unsafe { s.filter(&cols, n, usize::MAX, 0, None, &mut target) }.unwrap();
                target.truncate(count);
                assert_eq!(target, oracle, "SHORT tier={tier:?}");
            }
        }
        // 2c. INT with mixed compared types (`INT >= 10` as INT, `INT < 20.5` as DOUBLE, AND `INT != 15`)
        {
            let mut w = Writer::default();
            let b0 = write_bound(
                &mut w,
                (0, T::INT),
                "LT_INT",
                T::INT,
                &10i32.to_le_bytes(),
                flags::NEGATED,
                true,
            );
            let b1 = write_bound(
                &mut w,
                (0, T::INT),
                "LT_DOUBLE",
                T::DOUBLE,
                &20.5f64.to_le_bytes(),
                0,
                true,
            );
            let ne = write_bound(
                &mut w,
                (0, T::INT),
                "EQ_INT",
                T::INT,
                &15i32.to_le_bytes(),
                flags::NEGATED,
                true,
            );
            let r0 = w.call("AND", T::BOOLEAN, &[b0, ne]);
            let r = w.call("AND", T::BOOLEAN, &[r0, b1]);
            w.root(r);
            let cols = [fixed(T::INT, &ints_col)];
            let oracle: Vec<u32> = ints_col
                .iter()
                .enumerate()
                .filter(|(_, &x)| x != INT_NULL && x >= 10 && (x as f64) < 20.5 && x != 15)
                .map(|(i, _)| i as u32)
                .collect();
            for tier in tiers() {
                let mut s = state_on(&w, tier, &tas);
                let mut target = vec![0u32; n];
                let count =
                    unsafe { s.filter(&cols, n, usize::MAX, 0, None, &mut target) }.unwrap();
                target.truncate(count);
                assert_eq!(target, oracle, "INT mixed+NE tier={tier:?}");
            }
        }
        // 2d. IPV4 (unsigned comparison across sign boundary: `10 <= ip <= 0xFFFF_FFF6`)
        {
            let mut w = Writer::default();
            let b0 = write_bound(
                &mut w,
                (0, T::IPV4),
                "LT_IPV4",
                T::IPV4,
                &10i32.to_le_bytes(),
                flags::NEGATED,
                true,
            );
            let b1 = write_bound(
                &mut w,
                (0, T::IPV4),
                "LT_IPV4",
                T::IPV4,
                &(-10i32).to_le_bytes(),
                flags::NEGATED,
                false,
            );
            let r = w.call("AND", T::BOOLEAN, &[b0, b1]);
            w.root(r);
            let cols = [fixed(T::IPV4, &ipv4_col)];
            let oracle: Vec<u32> = ipv4_col
                .iter()
                .enumerate()
                .filter(|(_, &x)| less_than_ipv4(x, 10, true) && less_than_ipv4(-10, x, true))
                .map(|(i, _)| i as u32)
                .collect();
            for tier in tiers() {
                let mut s = state_on(&w, tier, &tas);
                let mut target = vec![0u32; n];
                let count =
                    unsafe { s.filter(&cols, n, usize::MAX, 0, None, &mut target) }.unwrap();
                target.truncate(count);
                assert_eq!(target, oracle, "IPV4 tier={tier:?}");
            }
        }
        // 2e. DATE, TIMESTAMP_MICRO, TIMESTAMP_NANO
        for (ty, op) in [
            (T::DATE, "LT_DATE"),
            (T::TIMESTAMP_MICRO, "LT_TIMESTAMP"),
            (T::TIMESTAMP_NANO, "LT_TIMESTAMP"),
        ] {
            let mut w = Writer::default();
            let b0 = write_bound(
                &mut w,
                (0, ty),
                op,
                ty,
                &0i64.to_le_bytes(),
                flags::NEGATED,
                true,
            );
            let b1 = write_bound(&mut w, (0, ty), op, ty, &1000i64.to_le_bytes(), 0, true);
            let r = w.call("AND", T::BOOLEAN, &[b0, b1]);
            w.root(r);
            let cols = [fixed(ty, &ts_col)];
            let oracle: Vec<u32> = ts_col
                .iter()
                .enumerate()
                .filter(|(_, &x)| less_than_long(x, 0, true) && less_than_long(x, 1000, false))
                .map(|(i, _)| i as u32)
                .collect();
            for tier in tiers() {
                let mut s = state_on(&w, tier, &tas);
                let mut target = vec![0u32; n];
                let count =
                    unsafe { s.filter(&cols, n, usize::MAX, 0, None, &mut target) }.unwrap();
                target.truncate(count);
                assert_eq!(target, oracle, "{ty:?} tier={tier:?}");
            }
        }
        // 2f. FLOAT and DOUBLE (TPC-H Q6 discount range + `= 0.0` with `-0.0` + `NaN`/`+-Inf`)
        {
            let mut wf = Writer::default();
            let f0 = write_bound(
                &mut wf,
                (0, T::FLOAT),
                "LT_DOUBLE",
                T::DOUBLE,
                &0.05f64.to_le_bytes(),
                flags::NEGATED,
                true,
            );
            let f1 = write_bound(
                &mut wf,
                (0, T::FLOAT),
                "LT_DOUBLE",
                T::DOUBLE,
                &0.07f64.to_le_bytes(),
                flags::NEGATED,
                false,
            );
            let rf = wf.call("AND", T::BOOLEAN, &[f0, f1]);
            wf.root(rf);
            let cols = [fixed(T::FLOAT, &float_col)];
            let oracle: Vec<u32> = float_col
                .iter()
                .enumerate()
                .filter(|(_, &x)| {
                    let d = x as f64;
                    less_than_double(d, 0.05, true) && less_than_double(0.07, d, true)
                })
                .map(|(i, _)| i as u32)
                .collect();
            for tier in tiers() {
                let mut s = state_on(&wf, tier, &tas);
                let mut target = vec![0u32; n];
                let count =
                    unsafe { s.filter(&cols, n, usize::MAX, 0, None, &mut target) }.unwrap();
                target.truncate(count);
                assert_eq!(target, oracle, "FLOAT tier={tier:?}");
            }
        }
        // 2g. DOUBLE with runtime bind variables mutated across executions: finite range,
        //     `NaN` (exercises the `Ok(None)` fallback!), `+Inf`, `-Inf`, `0.0`, reversed range.
        {
            let mut wd = Writer::default();
            let c0 = wd.column(0, T::DOUBLE);
            let b0 = wd.bind(0, T::DOUBLE);
            let ge = wd.call_flags("LT_DOUBLE", flags::NEGATED, T::BOOLEAN, &[c0, b0]);
            let c1 = wd.column(0, T::DOUBLE);
            let b1 = wd.bind(1, T::DOUBLE);
            let le = wd.call_flags("LT_DOUBLE", flags::NEGATED, T::BOOLEAN, &[b1, c1]);
            let r = wd.call("AND", T::BOOLEAN, &[ge, le]);
            wd.root(r);
            let program = shared(parse(&wd, &tas).unwrap(), &tas);
            let cols = [fixed(T::DOUBLE, &double_col)];
            let bind_pairs = [
                (0.05f64, 0.07f64),
                (0.0, 0.0),
                (-0.0, 0.0),
                (f64::NAN, 0.07),
                (0.05, f64::NAN),
                (f64::NAN, f64::NAN),
                (f64::NEG_INFINITY, 0.07),
                (0.05, f64::INFINITY),
                (f64::INFINITY, f64::NEG_INFINITY),
                (0.07, 0.05),
                (f64::MIN, f64::MAX),
            ];
            for tier in tiers() {
                let mut st =
                    SlottedState::new(State::new(program.clone(), tier, tas.allocator()).unwrap());
                for &(lo, hi) in &bind_pairs {
                    st.bind_value(0, Some(&lo.to_le_bytes()));
                    st.bind_value(1, Some(&hi.to_le_bytes()));
                    let mut target = vec![u32::MAX; n];
                    // SAFETY: cols outlive evaluation.
                    let count =
                        unsafe { st.filter(&cols, n, usize::MAX, 0, None, &mut target) }.unwrap();
                    target.truncate(count);
                    let oracle: Vec<u32> = double_col
                        .iter()
                        .enumerate()
                        .filter(|(_, &x)| {
                            less_than_double(x, lo, true) && less_than_double(hi, x, true)
                        })
                        .map(|(i, _)| i as u32)
                        .collect();
                    assert_eq!(target, oracle, "DOUBLE bind ({lo}, {hi}) tier={tier:?}");
                }
            }
        }
        // 2h. DOUBLE equality merged with upper bound (`x = 0.0 AND x <= 0.05`)
        {
            let mut w = Writer::default();
            let eq = write_bound(
                &mut w,
                (0, T::DOUBLE),
                "EQ_DOUBLE",
                T::DOUBLE,
                &0.0f64.to_le_bytes(),
                0,
                true,
            );
            let le = write_bound(
                &mut w,
                (0, T::DOUBLE),
                "LT_DOUBLE",
                T::DOUBLE,
                &0.05f64.to_le_bytes(),
                flags::NEGATED,
                false,
            );
            let r = w.call("AND", T::BOOLEAN, &[eq, le]);
            w.root(r);
            let cols = [fixed(T::DOUBLE, &double_col)];
            let oracle: Vec<u32> = double_col
                .iter()
                .enumerate()
                .filter(|(_, &x)| double_equals(x, 0.0) && less_than_double(0.05, x, true))
                .map(|(i, _)| i as u32)
                .collect();
            for tier in tiers() {
                let mut s = state_on(&w, tier, &tas);
                let mut target = vec![0u32; n];
                let count =
                    unsafe { s.filter(&cols, n, usize::MAX, 0, None, &mut target) }.unwrap();
                target.truncate(count);
                assert_eq!(target, oracle, "DOUBLE eq+le tier={tier:?}");
            }
        }
    }

    // 3. Fallible barrier MUST NOT allow bounds on opposite sides to merge:
    //    `col0 >= 10 AND CAST(col1 AS BOOLEAN) AND col0 < 20` with row `col0 = 25, col1 = '?'`.
    //    Original order MUST evaluate `col0 >= 10` (true) -> fail on `col1 = '?'` at that row!
    {
        let mut w = Writer::default();
        let ge = write_bound(
            &mut w,
            (0, T::LONG),
            "LT_LONG",
            T::LONG,
            &10i64.to_le_bytes(),
            flags::NEGATED,
            true,
        );
        let ch = w.column(1, T::CHAR);
        let cast = w.call("CAST", T::BOOLEAN, &[ch]);
        let lt = write_bound(
            &mut w,
            (0, T::LONG),
            "LT_LONG",
            T::LONG,
            &20i64.to_le_bytes(),
            0,
            true,
        );
        let a = w.call("AND", T::BOOLEAN, &[ge, cast]);
        let root = w.call("AND", T::BOOLEAN, &[a, lt]);
        w.root(root);

        // Row 0: col0=15, 'T' (passes)
        // Row 1: col0=5,  '?' (ge drops it before cast -> no error)
        // Row 2: col0=25, '?' (passes ge -> MUST fail on cast; merged lt must NOT drop it!)
        // Row 3: col0=12, 'T' (after failure)
        let longs = [15i64, 5, 25, 12];
        let chars = [b'T' as u16, b'?' as u16, b'?' as u16, b'T' as u16];
        let cols = [fixed(T::LONG, &longs), fixed(T::CHAR, &chars)];
        for tier in tiers() {
            let mut s = state_on(&w, tier, &tas);
            let mut target = vec![0u32; longs.len()];
            // SAFETY: cols outlive evaluation.
            let count =
                unsafe { s.filter(&cols, longs.len(), usize::MAX, 0, None, &mut target) }.unwrap();
            target.truncate(count);
            assert_eq!(target, vec![0], "barrier tier={tier:?}");
            assert_eq!(s.errors().len(), 1, "barrier must fail on row 2");
            assert_eq!(s.errors()[0].row, 2);
            assert_eq!(s.errors()[0].kind, ErrorKind::InconvertibleChar as u16);
        }
    }

    // 4. `Adaptive` converges cleanly to `Rest` when a merged group is present (including both
    //    non-empty and 0%-selectivity merged groups alongside an expensive `LIKE` conjunct).
    {
        let input = Input::new([&[], &[]]);
        let columns = input.columns();
        for hi in [50i64, 5i64] {
            // `long >= 10 AND long < hi AND varchar LIKE '%fox%'` (`hi = 5` makes the merged group
            // empty -> exercises the unreached probe path too!)
            let mut w = Writer::default();
            let ge = write_bound(
                &mut w,
                (0, T::LONG),
                "LT_LONG",
                T::LONG,
                &10i64.to_le_bytes(),
                flags::NEGATED,
                true,
            );
            let lt = write_bound(
                &mut w,
                (0, T::LONG),
                "LT_LONG",
                T::LONG,
                &hi.to_le_bytes(),
                0,
                true,
            );
            let like = Term::IsLike.write(&mut w);
            let a = w.call("AND", T::BOOLEAN, &[ge, lt]);
            let root = w.call("AND", T::BOOLEAN, &[a, like]);
            w.root(root);

            let oracle: Vec<u32> = (0..ROWS)
                .filter(|&row| {
                    let x = input.longs[row];
                    less_than_long(x, 10, true)
                        && less_than_long(x, hi, false)
                        && Term::IsLike.holds(&input, row) == Some(true)
                })
                .map(|row| row as u32)
                .collect();

            let mut s = state(&w, &tas);
            s.open().unwrap();
            let mut has_entered_rest = false;
            for _ in 0..60 {
                let mut target = vec![u32::MAX; ROWS];
                // SAFETY: columns outlive evaluation.
                let count =
                    unsafe { s.filter(&columns, ROWS, usize::MAX, 0, None, &mut target) }.unwrap();
                target.truncate(count);
                assert_eq!(target, oracle, "adaptive merged hi={hi}");
                if !s.adaptive_is_measuring() {
                    has_entered_rest = true;
                    break;
                }
            }
            assert!(
                has_entered_rest,
                "Adaptive must enter Rest for merged group hi={hi}"
            );
        }
    }
}

/// Covers `time_merged` (unreached probe after a 0%-selectivity narrowing conjunct,
/// both normal folding and `DOUBLE >= NaN` fallback), timed fallback with a prior conjunct in
/// `kept`, sparse/dense/backward `Candidates`, column cell errors (`batch.has_input_errors()`),
/// volatile `RND_NUMBER` barriers, and `layout::DICT` columns with ready `DictKeyTable`s.
#[test]
fn merged_bounds_handle_unreached_probes_candidates_errors_volatile_and_dict() {
    use crate::kernel::expr::input::layout;
    use SqlType as T;

    const DOUBLE_TOLERANCE: f64 = 0.000_000_000_1;
    let double_equals =
        |l: f64, r: f64| (!l.is_finite() && !r.is_finite()) || (l - r).abs() <= DOUBLE_TOLERANCE;
    let less_than_double = |a: f64, b: f64, is_negated: bool| {
        let is_eq = double_equals(a, b);
        if is_negated {
            is_eq || a > b
        } else {
            !is_eq && a < b
        }
    };
    let less_than_long = |a: i64, b: i64, is_negated: bool| {
        let is_eq = a == b;
        (is_eq || (a != LONG_NULL && b != LONG_NULL))
            && if is_negated {
                is_eq || a > b
            } else {
                !is_eq && a < b
            }
    };

    let tas = TestAllocatorState::new();
    let input = Input::new([&[], &[]]);

    // 1. 0%-selectivity conjunct + narrowing `LIKE` BEFORE a merged group so the merged group is
    //    unreached and exercises `time_merged` (both normal folding and `DOUBLE >= NaN` fallback).
    {
        let double_col: Vec<f64> = (0..ROWS)
            .map(|r| match r % 7 {
                0 => f64::NAN,
                1 => f64::NEG_INFINITY,
                2 => f64::INFINITY,
                _ => (r % 20) as f64 * 0.01,
            })
            .collect();
        let mut columns = input.columns();
        columns.push(fixed(T::DOUBLE, &double_col)); // col 6

        // 1a. Normal folding in `time_merged`:
        //     `int_col < -1` (0% selectivity) AND `varchar LIKE '%fox%'` (narrowing -> early exit!)
        //     AND `long_col >= 10` AND `long_col < 50` (merged leader at place 2).
        let mut w = Writer::default();
        let zero_sel = {
            let a = w.column(1, T::INT);
            let b = w.int(-1);
            w.call("LT_INT", T::BOOLEAN, &[a, b])
        };
        let narrow = Term::IsLike.write(&mut w);
        let ge = {
            let a = w.column(0, T::LONG);
            let b = w.long(10);
            w.call_flags("LT_LONG", flags::NEGATED, T::BOOLEAN, &[a, b])
        };
        let lt = {
            let a = w.column(0, T::LONG);
            let b = w.long(50);
            w.call("LT_LONG", T::BOOLEAN, &[a, b])
        };
        let a0 = w.call("AND", T::BOOLEAN, &[zero_sel, narrow]);
        let a1 = w.call("AND", T::BOOLEAN, &[a0, ge]);
        let root = w.call("AND", T::BOOLEAN, &[a1, lt]);
        w.root(root);

        let mut s = state(&w, &tas);
        s.open().unwrap();
        let mut has_entered_rest = false;
        for _ in 0..60 {
            let mut target = vec![u32::MAX; ROWS];
            // SAFETY: columns outlive evaluation.
            let count =
                unsafe { s.filter(&columns, ROWS, usize::MAX, 0, None, &mut target) }.unwrap();
            assert_eq!(count, 0);
            if !s.adaptive_is_measuring() {
                has_entered_rest = true;
                break;
            }
        }
        assert!(
            has_entered_rest,
            "Adaptive must probe unreached merged group via time_merged and enter Rest"
        );

        // 1b. `DOUBLE >= NaN` fallback inside BOTH `time_merged` (when `int_col < -1` drops all
        //     rows before `d_ge AND d_le`) AND the main-loop timed fallback with prior conjuncts
        //     in `kept` (when `int_col < 200` keeps rows before `d_ge AND d_le`, with a trailing
        //     narrowing `Term::IsLike` so `Adaptive` runs `Phase::Measure` and exercises
        //     `count_all_true` under both `Sel::All` and sparse `Sel::Rows`).
        let sparse_bits = [0x0101_0101_0101_0101u64; 8];
        for int_limit in [-1i32, 200i32] {
            let mut wd = Writer::default();
            let first = {
                let a = wd.column(1, T::INT);
                let b = wd.int(int_limit);
                wd.call("LT_INT", T::BOOLEAN, &[a, b])
            };
            let second = if int_limit < 0 {
                // narrowing conjunct triggers early exit before unreached DOUBLE group
                Term::IsLike.write(&mut wd)
            } else {
                // non-narrowing conjunct stays in `kept` before timed DOUBLE fallback
                let a = wd.column(0, T::LONG);
                let b = wd.long(80);
                wd.call("LT_LONG", T::BOOLEAN, &[a, b])
            };
            let d_ge = {
                let c = wd.column(6, T::DOUBLE);
                let b = wd.bind(0, T::DOUBLE);
                wd.call_flags("LT_DOUBLE", flags::NEGATED, T::BOOLEAN, &[c, b])
            };
            let d_le = {
                let c = wd.column(6, T::DOUBLE);
                let b = wd.bind(1, T::DOUBLE);
                wd.call_flags("LT_DOUBLE", flags::NEGATED, T::BOOLEAN, &[b, c])
            };
            let x0 = wd.call("AND", T::BOOLEAN, &[first, second]);
            let x1 = wd.call("AND", T::BOOLEAN, &[x0, d_ge]);
            let x2 = wd.call("AND", T::BOOLEAN, &[x1, d_le]);
            let root = if int_limit < 0 {
                x2
            } else {
                // trailing narrowing conjunct activates `Phase::Measure` so `Adaptive` times the
                // merged fallback and executes `count_all_true`
                let like = Term::IsLike.write(&mut wd);
                wd.call("AND", T::BOOLEAN, &[x2, like])
            };
            wd.root(root);

            let prog = shared(parse(&wd, &tas).unwrap(), &tas);
            for is_sparse in [false, true] {
                let mut st = SlottedState::new(
                    State::new(prog.clone(), Tier::detect(), tas.allocator()).unwrap(),
                );
                st.bind_value(0, Some(&f64::NAN.to_le_bytes()));
                st.bind_value(1, Some(&0.10f64.to_le_bytes()));
                let oracle: Vec<u32> = (0..ROWS)
                    .filter(|&r| {
                        let is_cand = !is_sparse || ((sparse_bits[r >> 6] >> (r & 63)) & 1 != 0);
                        let c0 = input.ints[r] != INT_NULL && input.ints[r] < int_limit;
                        let c1 = if int_limit < 0 {
                            Term::IsLike.holds(&input, r) == Some(true)
                        } else {
                            less_than_long(input.longs[r], 80, false)
                                && Term::IsLike.holds(&input, r) == Some(true)
                        };
                        let d = double_col[r];
                        is_cand
                            && c0
                            && c1
                            && less_than_double(d, f64::NAN, true)
                            && less_than_double(0.10, d, true)
                    })
                    .map(|r| r as u32)
                    .collect();

                let mut has_entered_rest = false;
                let mut batches = 0usize;
                for batch in 0..160 {
                    let candidates = is_sparse.then(|| Candidates::new(&sparse_bits, 0, false));
                    let mut target = vec![u32::MAX; ROWS];
                    // SAFETY: columns outlive evaluation.
                    let count = unsafe {
                        st.filter(&columns, ROWS, usize::MAX, 0, candidates, &mut target)
                    }
                    .unwrap();
                    target.truncate(count);
                    assert_eq!(
                        target, oracle,
                        "DOUBLE NaN fallback int_limit={int_limit} is_sparse={is_sparse}"
                    );
                    batches = batch + 1;
                    if batch == 0 {
                        assert!(
                            st.adaptive_is_measuring(),
                            "Adaptive must still measure after batch 0 (int_limit={int_limit} is_sparse={is_sparse})"
                        );
                    }
                    if !st.adaptive_is_measuring() {
                        has_entered_rest = true;
                        break;
                    }
                }
                assert!(
                    has_entered_rest && batches > 1,
                    "Adaptive must measure and enter Rest on DOUBLE NaN fallback (int_limit={int_limit} is_sparse={is_sparse} batches={batches})"
                );
            }
        }
    }

    // 2. Merged bounds with sparse (`count * FEW < rows`), dense, and backward `Candidates`.
    {
        let mut w = Writer::default();
        let ge = {
            let a = w.column(0, T::LONG);
            let b = w.long(15);
            w.call_flags("LT_LONG", flags::NEGATED, T::BOOLEAN, &[a, b])
        };
        let lt = {
            let a = w.column(0, T::LONG);
            let b = w.long(65);
            w.call("LT_LONG", T::BOOLEAN, &[a, b])
        };
        let root = w.call("AND", T::BOOLEAN, &[ge, lt]);
        w.root(root);

        let cols = input.columns();
        let masks: [Vec<u64>; 4] = [
            vec![0u64; 8],                                         // empty
            vec![1u64 << 3, 1u64 << 40, 0, 1u64 << 5, 0, 0, 0, 0], // sparse (< rows/4)
            vec![0x5555_5555_5555_5555u64; 8],                     // dense (50%)
            vec![u64::MAX; 8],                                     // all
        ];
        for tier in tiers() {
            let mut s = state_on(&w, tier, &tas);
            s.open().unwrap();
            for bits in &masks {
                for (first, is_backward) in [
                    (0usize, false),
                    (11, false),
                    (ROWS - 1, true),
                    (ROWS + 17, true),
                ] {
                    let candidates = Candidates::new(bits, first, is_backward);
                    let mut target = vec![u32::MAX; ROWS];
                    // SAFETY: cols outlive evaluation.
                    let count = unsafe {
                        s.filter(&cols, ROWS, usize::MAX, 0, Some(candidates), &mut target)
                    }
                    .unwrap();
                    target.truncate(count);
                    let oracle: Vec<u32> = (0..ROWS)
                        .filter(|&row| {
                            let bit = if is_backward {
                                first - row
                            } else {
                                first + row
                            };
                            let is_cand = (bits[bit >> 6] >> (bit & 63)) & 1 != 0;
                            is_cand
                                && less_than_long(input.longs[row], 15, true)
                                && less_than_long(input.longs[row], 65, false)
                        })
                        .map(|row| row as u32)
                        .collect();
                    assert_eq!(
                        target, oracle,
                        "merged candidates tier={tier:?} first={first} is_backward={is_backward}"
                    );
                }
            }
        }
    }

    // 3. Column cell errors (`batch.has_input_errors()` -> written order, no merging):
    //    `col0 >= 10 AND col1 > 20 AND col0 < 20` where col1 has a cell error at row 2 (`col0 = 25`):
    //    Written order MUST keep row 2 past `col0 >= 10` and raise col1's error at row 2!
    {
        let mut w = Writer::default();
        let ge = {
            let a = w.column(0, T::LONG);
            let b = w.long(10);
            w.call_flags("LT_LONG", flags::NEGATED, T::BOOLEAN, &[a, b])
        };
        let gt_col1 = {
            let a = w.int(20);
            let b = w.column(1, T::INT);
            w.call("LT_INT", T::BOOLEAN, &[a, b])
        };
        let lt = {
            let a = w.column(0, T::LONG);
            let b = w.long(20);
            w.call("LT_LONG", T::BOOLEAN, &[a, b])
        };
        let a0 = w.call("AND", T::BOOLEAN, &[ge, gt_col1]);
        let root = w.call("AND", T::BOOLEAN, &[a0, lt]);
        w.root(root);

        let longs = [15i64, 5, 25, 12];
        let ints = [30i32, 30, 30, 30];
        let mut errors = cell_errors(&[1, 2]);
        for (err, ch) in errors.iter_mut().zip(['a', 'b']) {
            err.kind = ErrorKind::InconvertibleChar as u16;
            err.a = ch as i64;
        }
        let mut cols = [fixed(T::LONG, &longs), fixed(T::INT, &ints)];
        cols[1].errors = errors.as_ptr() as u64;
        cols[1].error_count = errors.len() as u64;
        for tier in tiers() {
            let mut s = state_on(&w, tier, &tas);
            let mut target = vec![u32::MAX; longs.len()];
            // SAFETY: cols and errors outlive evaluation.
            let count =
                unsafe { s.filter(&cols, longs.len(), usize::MAX, 0, None, &mut target) }.unwrap();
            target.truncate(count);
            // Row 0 passes; row 1 dropped by `col0 >= 10` (suppressing error 'a'); row 2 passes
            // `col0 >= 10` and MUST fail on col1 error 'b' (not dropped by merged `col0 < 20`).
            assert_eq!(target, vec![0], "cell-error tier={tier:?}");
            assert_eq!(s.errors().len(), 1, "cell-error tier={tier:?}");
            assert_eq!(s.errors()[0].row, 2);
            assert_eq!(s.errors()[0].a, 'b' as i64);
        }
    }

    // 4. Volatile barrier (`RND_NUMBER`) between two bounds on the same column MUST NOT merge
    //    across the barrier, and must produce the exact same rows as running with an explicit
    //    `Rnd` replay (each row reaching the `RND_NUMBER` conjunct draws once).
    {
        let mut w = Writer::default();
        let ge = {
            let a = w.column(0, T::LONG);
            let b = w.long(10);
            w.call_flags("LT_LONG", flags::NEGATED, T::BOOLEAN, &[a, b])
        };
        let rnd = {
            let r = w.call("RND_NUMBER", T::INT, &[]);
            let z = w.int(0);
            w.call("LT_INT", T::BOOLEAN, &[r, z])
        };
        let lt = {
            let a = w.column(0, T::LONG);
            let b = w.long(60);
            w.call("LT_LONG", T::BOOLEAN, &[a, b])
        };
        let a0 = w.call("AND", T::BOOLEAN, &[ge, rnd]);
        let root = w.call("AND", T::BOOLEAN, &[a0, lt]);
        w.root(root);

        // Compare against a baseline program whose second bound reads a copy of col0 on col1 so
        // it cannot possibly merge across the volatile barrier.
        let mut w_ref = Writer::default();
        let ge_r = {
            let a = w_ref.column(0, T::LONG);
            let b = w_ref.long(10);
            w_ref.call_flags("LT_LONG", flags::NEGATED, T::BOOLEAN, &[a, b])
        };
        let rnd_r = {
            let r = w_ref.call("RND_NUMBER", T::INT, &[]);
            let z = w_ref.int(0);
            w_ref.call("LT_INT", T::BOOLEAN, &[r, z])
        };
        let lt_r = {
            let a = w_ref.column(1, T::LONG);
            let b = w_ref.long(60);
            w_ref.call("LT_LONG", T::BOOLEAN, &[a, b])
        };
        let a0_r = w_ref.call("AND", T::BOOLEAN, &[ge_r, rnd_r]);
        let root_r = w_ref.call("AND", T::BOOLEAN, &[a0_r, lt_r]);
        w_ref.root(root_r);

        let cols = [fixed(T::LONG, &input.longs), fixed(T::LONG, &input.longs)];
        for tier in tiers() {
            let mut s = state_on(&w, tier, &tas);
            let mut s_ref = state_on(&w_ref, tier, &tas);
            s.open().unwrap();
            s_ref.open().unwrap();
            let mut t_actual = vec![u32::MAX; ROWS];
            let mut t_ref = vec![u32::MAX; ROWS];
            // SAFETY: cols outlive evaluation.
            let n_act =
                unsafe { s.filter(&cols, ROWS, usize::MAX, 0, None, &mut t_actual) }.unwrap();
            let n_ref =
                unsafe { s_ref.filter(&cols, ROWS, usize::MAX, 0, None, &mut t_ref) }.unwrap();
            t_actual.truncate(n_act);
            t_ref.truncate(n_ref);
            assert_eq!(
                t_actual, t_ref,
                "volatile barrier must preserve exact RND draw alignment, tier={tier:?}"
            );
        }
    }

    // 5. `layout::DICT` column with two bounds separated by another column in the AST so both
    //    bounds are standalone `DictSite`s (exercising `active_bound_groups` + `DictKeyTable`
    //    promotion across batches).
    {
        let mut w = Writer::default();
        let ge = {
            let a = w.column(0, T::LONG);
            let b = w.long(10);
            w.call_flags("LT_LONG", flags::NEGATED, T::BOOLEAN, &[a, b])
        };
        let other = Term::IntAbove.write(&mut w);
        let lt = {
            let a = w.column(0, T::LONG);
            let b = w.long(50);
            w.call("LT_LONG", T::BOOLEAN, &[a, b])
        };
        let a0 = w.call("AND", T::BOOLEAN, &[ge, other]);
        let root = w.call("AND", T::BOOLEAN, &[a0, lt]);
        w.root(root);

        // Populate 400 dictionary entries (> max(EAGER_DICT_TABLE_ENTRIES=64, ROWS=300)) so
        // batch 0 runs with `has_ready_dict == false` (merged bounds on `layout::DICT`) and
        // batch 1+ promotes `DictKeyTable` to `has_ready_dict == true`.
        let dict_vals: Vec<i64> = (0..400)
            .map(|i| match i % 100 {
                0 => LONG_NULL,
                m => m as i64 - 20,
            })
            .collect();
        let codes: Vec<i32> = (0..ROWS)
            .map(|r| {
                if r % 11 == 0 {
                    -1
                } else {
                    ((r * 7) % dict_vals.len()) as i32
                }
            })
            .collect();
        let dict_col = ColumnDesc {
            layout: layout::DICT,
            ty: T::LONG.code(),
            data: codes.as_ptr() as u64,
            data_size: (codes.len() * size_of::<i32>()) as u64,
            aux: dict_vals.as_ptr() as u64,
            aux_size: (dict_vals.len() * size_of::<i64>()) as u64,
            identity_step: 1,
            symbols: 99,
            ..ColumnDesc::default()
        };
        let cols = [dict_col, fixed(T::INT, &input.ints)];
        let oracle: Vec<u32> = (0..ROWS)
            .filter(|&r| {
                let v = match codes[r] {
                    -1 => LONG_NULL,
                    c => dict_vals[c as usize],
                };
                less_than_long(v, 10, true)
                    && less_than_long(v, 50, false)
                    && Term::IntAbove.holds(&input, r) == Some(true)
            })
            .map(|r| r as u32)
            .collect();

        for tier in tiers() {
            let mut s = state_on(&w, tier, &tas);
            s.open().unwrap();
            // Run multiple batches so `DictKeyTable` lazily discovers sites, promotes, and
            // becomes ready; verify both before and after promotion match the oracle.
            for batch in 0..8 {
                let mut target = vec![u32::MAX; ROWS];
                // SAFETY: cols outlive evaluation.
                let count =
                    unsafe { s.filter(&cols, ROWS, usize::MAX, 0, None, &mut target) }.unwrap();
                target.truncate(count);
                assert_eq!(target, oracle, "DICT column tier={tier:?} batch={batch}");
            }
            assert!(
                s.program()
                    .found_dict_sites()
                    .is_some_and(|sites| sites.len() >= 2),
                "expected standalone DictSites for both bounds after DICT batches"
            );
        }
    }
}

#[test]
fn light_conjuncts_short_circuit_empty_narrow_sparse_and_reorder() {
    use crate::kernel::expr::rows;
    use crate::kernel::expr::vector::OwnedVector;

    let tas = TestAllocatorState::new();
    let alloc = tas.allocator();

    // 1. Direct unit check of `rows::and_count` across all scalar/dense combinations,
    //    non-0/1 bytes (Java BOOLEAN `byte == 1`), tail lengths, and >255*64 (16,320) chunk flush.
    for tier in tiers() {
        for &n in &[0usize, 1, 7, 63, 64, 65, 130, 2048, 20_000] {
            let mut l_vec = OwnedVector::new(1, alloc.clone());
            let mut r_vec = OwnedVector::new(1, alloc.clone());
            let mut o_vec = OwnedVector::new(1, alloc.clone());
            let l = l_vec.with_room(n).unwrap();
            let r = r_vec.with_room(n).unwrap();
            let o = o_vec.with_room(n).unwrap();

            let l_vals: Vec<u8> = (0..n)
                .map(|i| match i % 5 {
                    0 => 0,
                    1 | 2 => 1,
                    3 => 2,
                    _ => 0xA5,
                })
                .collect();
            let r_vals: Vec<u8> = (0..n)
                .map(|i| match i % 7 {
                    0 => 0,
                    1 | 3 | 5 => 1,
                    2 => 2,
                    4 => 0xA5,
                    _ => 255,
                })
                .collect();
            let l_norm: Vec<u8> = l_vals.iter().map(|&v| u8::from(v == 1)).collect();
            let r_norm: Vec<u8> = r_vals.iter().map(|&v| u8::from(v == 1)).collect();
            let l_true = l_norm.iter().filter(|&&v| v == 1).count();
            let r_true = r_norm.iter().filter(|&&v| v == 1).count();
            let expected: Vec<u8> = l_vals
                .iter()
                .zip(&r_vals)
                .map(|(&a, &b)| u8::from(a == 1 && b == 1))
                .collect();
            let expected_count = expected.iter().filter(|&&v| v == 1).count();

            // dense & dense
            l.dense::<u8>(n).unwrap().copy_from_slice(&l_vals);
            r.dense::<u8>(n).unwrap().copy_from_slice(&r_vals);
            let count = rows::and_count(tier, n, l, r, o).unwrap();
            assert_eq!(count, expected_count, "dense&dense n={n} tier={tier:?}");
            assert_eq!(o.values::<u8>().unwrap(), expected.as_slice());

            // scalar(1) & dense (must normalize non-0/1 bytes in right)
            l.set_scalar(1u8).unwrap();
            assert_eq!(rows::and_count(tier, n, l, r, o).unwrap(), r_true);
            assert_eq!(o.values::<u8>().unwrap(), r_norm.as_slice());

            // scalar(0) & dense and scalar(2) & dense
            for bad in [0u8, 2u8, 0xA5] {
                l.set_scalar(bad).unwrap();
                assert_eq!(rows::and_count(tier, n, l, r, o).unwrap(), 0);
                assert!(o.is_scalar());
                assert_eq!(o.first::<u8>().unwrap(), 0);
            }

            // dense & scalar(1) (must normalize non-0/1 bytes in left)
            l.dense::<u8>(n).unwrap().copy_from_slice(&l_vals);
            r.set_scalar(1u8).unwrap();
            assert_eq!(rows::and_count(tier, n, l, r, o).unwrap(), l_true);
            assert_eq!(o.values::<u8>().unwrap(), l_norm.as_slice());

            // dense & scalar(0) and dense & scalar(0xA5)
            for bad in [0u8, 2u8, 0xA5] {
                r.set_scalar(bad).unwrap();
                assert_eq!(rows::and_count(tier, n, l, r, o).unwrap(), 0);
                assert!(o.is_scalar());
                assert_eq!(o.first::<u8>().unwrap(), 0);
            }

            // scalar & scalar combinations (including non-0/1)
            for (lv, rv) in [(1u8, 1u8), (1, 0), (0, 1), (0, 0), (2, 1), (1, 0xA5)] {
                l.set_scalar(lv).unwrap();
                r.set_scalar(rv).unwrap();
                let exp_bit = u8::from(lv == 1 && rv == 1);
                let exp_cnt = if exp_bit == 1 { n } else { 0 };
                assert_eq!(rows::and_count(tier, n, l, r, o).unwrap(), exp_cnt);
                assert!(o.is_scalar());
                assert_eq!(o.first::<u8>().unwrap(), exp_bit);
            }
        }
    }

    // 2. Q37-shaped chain of 6 non-narrowing conjuncts (including merged bounds and VARCHAR IS NOT NULL)
    //    with the most selective conjunct placed LAST in written order.
    let mut w = Writer::default();
    // c0: col0 == 0 (mostly true)
    let c0 = {
        let a = w.column(0, SqlType::INT);
        let b = w.constant(SqlType::INT, &0i32.to_le_bytes());
        w.call("EQ_INT", SqlType::BOOLEAN, &[a, b])
    };
    // c1: col1 != 0 (mostly true)
    let c1 = {
        let a = w.column(1, SqlType::INT);
        let b = w.constant(SqlType::INT, &0i32.to_le_bytes());
        w.call_flags("EQ_INT", flags::NEGATED, SqlType::BOOLEAN, &[a, b])
    };
    // c2 & c3: col2 >= 10 AND col2 < 50 (merged range bounds, mostly true)
    let c2 = {
        let a = w.column(2, SqlType::LONG);
        let b = w.long(10);
        w.call_flags("LT_LONG", flags::NEGATED, SqlType::BOOLEAN, &[a, b])
    };
    let c3 = {
        let a = w.column(2, SqlType::LONG);
        let b = w.long(50);
        w.call("LT_LONG", SqlType::BOOLEAN, &[a, b])
    };
    // c4: col4 IS NOT NULL (VARCHAR)
    let c4 = {
        let a = w.column(4, SqlType::VARCHAR);
        let null_v = w.null(SqlType::VARCHAR);
        w.call_flags("EQ_VARCHAR", flags::NEGATED, SqlType::BOOLEAN, &[a, null_v])
    };
    // c5 (LAST!): col3 == 62 (selective: 0%, 2% sparse, 30% dense, or 100% all-pass)
    let c5 = {
        let a = w.column(3, SqlType::INT);
        let b = w.constant(SqlType::INT, &62i32.to_le_bytes());
        w.call("EQ_INT", SqlType::BOOLEAN, &[a, b])
    };
    let a0 = w.call("AND", SqlType::BOOLEAN, &[c0, c1]);
    let a1 = w.call("AND", SqlType::BOOLEAN, &[a0, c2]);
    let a2 = w.call("AND", SqlType::BOOLEAN, &[a1, c3]);
    let a3 = w.call("AND", SqlType::BOOLEAN, &[a2, c4]);
    let root = w.call("AND", SqlType::BOOLEAN, &[a3, c5]);
    w.root(root);

    const N: usize = 2048;
    let make_batch = |mode: usize| {
        let col0: Vec<i32> = (0..N)
            .map(|i| {
                if mode == 3 {
                    0
                } else if i % 17 == 0 {
                    1
                } else {
                    0
                }
            })
            .collect();
        let col1: Vec<i32> = (0..N)
            .map(|i| {
                if mode == 3 {
                    1
                } else if i % 23 == 0 {
                    0
                } else {
                    1
                }
            })
            .collect();
        let col2: Vec<i64> = (0..N)
            .map(|i| {
                if mode == 3 {
                    25
                } else if i % 19 == 0 {
                    99
                } else {
                    20 + (i % 20) as i64
                }
            })
            .collect();
        let col3: Vec<i32> = (0..N)
            .map(|i| match mode {
                0 => 0, // 0% empty chunk
                1 => {
                    if i % 64 == 5 {
                        62
                    } else {
                        0
                    }
                } // 32/2048 = 1.56% (triggers sparse narrow)
                2 => {
                    if i % 3 == 0 {
                        62
                    } else {
                        0
                    }
                } // 33% (stays dense)
                _ => 62, // 100% all-pass
            })
            .collect();
        let texts: Vec<Option<Vec<u8>>> = (0..N)
            .map(|i| {
                if mode != 3 && i % 29 == 0 {
                    None
                } else {
                    Some(format!("https://example.com/p/{i}").into_bytes())
                }
            })
            .collect();
        let col4 = Column::varchar(&texts);
        let oracle: Vec<u32> = (0..N)
            .filter(|&i| {
                col0[i] == 0
                    && col1[i] != 0
                    && (10..50).contains(&col2[i])
                    && texts[i].is_some()
                    && col3[i] == 62
            })
            .map(|i| i as u32)
            .collect();
        (col0, col1, col2, col3, col4, oracle)
    };

    for tier in tiers() {
        let mut s = state_on(&w, tier, &tas);
        s.open().unwrap();
        // Verify all 4 modes (empty, sparse, dense, all-pass) and count-only mode match oracle.
        for mode in 0..4 {
            let (col0, col1, col2, col3, col4, oracle) = make_batch(mode);
            let cols = [
                fixed(SqlType::INT, &col0),
                fixed(SqlType::INT, &col1),
                fixed(SqlType::LONG, &col2),
                fixed(SqlType::INT, &col3),
                col4.desc(),
            ];
            let mut target = vec![u32::MAX; N];
            let n = unsafe { s.filter(&cols, N, usize::MAX, 0, None, &mut target) }.unwrap();
            target.truncate(n);
            assert_eq!(target, oracle, "mode={mode} tier={tier:?}");

            let _guard = rows::enter_count_only();
            let count = unsafe { s.filter(&cols, N, usize::MAX, 0, None, &mut target) }.unwrap();
            assert_eq!(count, oracle.len(), "count-only mode={mode} tier={tier:?}");
        }

        // Feed repeated sparse batches so adaptive ordering measures the all-light conjuncts and
        // still produces exact results across every adaptive phase (Measure, Trial, Rest).
        let (col0, col1, col2, col3, col4, oracle) = make_batch(1);
        let cols = [
            fixed(SqlType::INT, &col0),
            fixed(SqlType::INT, &col1),
            fixed(SqlType::LONG, &col2),
            fixed(SqlType::INT, &col3),
            col4.desc(),
        ];
        for batch in 0..64 {
            let mut target = vec![u32::MAX; N];
            let n = unsafe { s.filter(&cols, N, usize::MAX, 0, None, &mut target) }.unwrap();
            target.truncate(n);
            assert_eq!(target, oracle, "adaptive batch={batch} tier={tier:?}");
        }
    }

    // 3. FilterMaskCapture consistency across an empty-chunk early exit followed by a dense
    //    non-empty chunk (both 64-row-aligned slices of a 2,048-row batch).
    {
        let mut wm = Writer::default();
        let m0 = {
            let a = wm.column(0, SqlType::INT);
            let b = wm.constant(SqlType::INT, &62i32.to_le_bytes());
            wm.call("EQ_INT", SqlType::BOOLEAN, &[a, b])
        };
        let m1 = {
            let a = wm.column(1, SqlType::INT);
            let b = wm.constant(SqlType::INT, &0i32.to_le_bytes());
            wm.call("EQ_INT", SqlType::BOOLEAN, &[a, b])
        };
        let root = wm.call("AND", SqlType::BOOLEAN, &[m0, m1]);
        wm.root(root);

        let chunk = 512usize;
        // Chunk 0: 0 matches -> triggers empty early exit + capture_empty(512).
        let c0_empty = vec![0i32; chunk];
        let c1_empty = vec![0i32; chunk];
        // Chunk 1: 50% match -> stays dense Sel::All and writes exact bitmask words.
        let c0_dense: Vec<i32> = (0..chunk)
            .map(|i| if i % 2 == 0 { 62 } else { 0 })
            .collect();
        let c1_dense: Vec<i32> = (0..chunk).map(|i| if i % 4 == 0 { 0 } else { 1 }).collect();
        let oracle_chunk1: Vec<u32> = (0..chunk)
            .filter(|&i| c0_dense[i] == 62 && c1_dense[i] == 0)
            .map(|i| i as u32)
            .collect();

        for tier in tiers() {
            let mut s = state_on(&wm, tier, &tas);
            s.open().unwrap();
            let mut capture = rows::FilterMaskCapture::new();
            let mut target = vec![u32::MAX; chunk];
            {
                let _guard = unsafe { rows::enter_capture_mask(&mut capture) };
                let cols0 = [
                    fixed(SqlType::INT, &c0_empty),
                    fixed(SqlType::INT, &c1_empty),
                ];
                let n0 =
                    unsafe { s.filter(&cols0, chunk, usize::MAX, 0, None, &mut target) }.unwrap();
                assert_eq!(n0, 0);

                let cols1 = [
                    fixed(SqlType::INT, &c0_dense),
                    fixed(SqlType::INT, &c1_dense),
                ];
                let n1 =
                    unsafe { s.filter(&cols1, chunk, usize::MAX, 0, None, &mut target) }.unwrap();
                assert_eq!(n1, oracle_chunk1.len());
                assert_eq!(&target[..n1], oracle_chunk1.as_slice());
            }
            assert!(capture.is_valid, "capture must stay valid, tier={tier:?}");
            assert_eq!(capture.total_rows, 2 * chunk);
            assert_eq!(capture.kept_rows, oracle_chunk1.len());
            // First 8 words (512 rows) must all be zero.
            assert!(capture.words[..8].iter().all(|&w| w == 0));
            // Next 8 words must have bits set exactly at `oracle_chunk1`.
            let mut decoded = Vec::new();
            for (wi, &word) in capture.words[8..16].iter().enumerate() {
                let mut bits = word;
                while bits != 0 {
                    let b = bits.trailing_zeros() as usize;
                    decoded.push((wi * 64 + b) as u32);
                    bits &= bits - 1;
                }
            }
            assert_eq!(
                decoded, oracle_chunk1,
                "captured mask mismatch, tier={tier:?}"
            );
        }
    }

    // 4. `batch.has_input_errors()` with sparse light conjuncts (<= 1/16 survivors triggering
    //    sparse narrowing) followed by a fallible conjunct must preserve written-order errors.
    {
        let mut we = Writer::default();
        // Light conjunct 0: col0 == 62 (sparse: 20 of 512 rows <= 512/16 = 32 -> narrows to Sel::Rows)
        let e0 = {
            let a = we.column(0, SqlType::INT);
            let b = we.constant(SqlType::INT, &62i32.to_le_bytes());
            we.call("EQ_INT", SqlType::BOOLEAN, &[a, b])
        };
        // Light conjunct 1: col1 == 1 (col1 has input cell errors!)
        let e1 = {
            let a = we.column(1, SqlType::INT);
            let b = we.constant(SqlType::INT, &1i32.to_le_bytes());
            we.call("EQ_INT", SqlType::BOOLEAN, &[a, b])
        };
        // Fallible conjunct 2: CHAR col2 cast to BOOLEAN (fails on '?')
        let e2 = {
            let a = we.column(2, SqlType::CHAR);
            we.call("CAST", SqlType::BOOLEAN, &[a])
        };
        let a0 = we.call("AND", SqlType::BOOLEAN, &[e0, e1]);
        let root = we.call("AND", SqlType::BOOLEAN, &[a0, e2]);
        we.root(root);

        let rows_n = 512usize;
        // Rows passing col0 == 62: 10, 40, 80, 120, 160 (5 of 512 -> sparse narrow!).
        let mut col0 = vec![0i32; rows_n];
        for &r in &[10usize, 40, 80, 120, 160] {
            col0[r] = 62;
        }
        let col1 = vec![1i32; rows_n];
        let mut col2 = vec![b'T' as u16; rows_n];
        col2[40] = b'?' as u16; // fallible conjunct 2 fails on row 40
                                // Input cell errors on col1 at row 5 (dropped by col0==62 -> MUST be suppressed) and
                                // row 80 (passes col0==62, AFTER row 40's conjunct-2 failure -> row 40 wins!).
                                // Also test a second case where col1's error is at row 20 (skipped) and row 40 (before e2!).
        let mut errors_after = cell_errors(&[5, 80]);
        for (err, ch) in errors_after.iter_mut().zip(['x', 'y']) {
            err.kind = ErrorKind::InconvertibleChar as u16;
            err.a = ch as i64;
        }
        let mut cols = [
            fixed(SqlType::INT, &col0),
            fixed(SqlType::INT, &col1),
            fixed(SqlType::CHAR, &col2),
        ];
        cols[1].errors = errors_after.as_ptr() as u64;
        cols[1].error_count = errors_after.len() as u64;

        for tier in tiers() {
            let mut s = state_on(&we, tier, &tas);
            s.open().unwrap();
            let mut target = vec![u32::MAX; rows_n];
            let n = unsafe { s.filter(&cols, rows_n, usize::MAX, 0, None, &mut target) }.unwrap();
            target.truncate(n);
            // Row 10 passes all 3; row 40 fails on e2 (before row 80's col1 error); row 5 suppressed.
            assert_eq!(target, vec![10], "input-errors+sparse tier={tier:?}");
            assert_eq!(s.errors().len(), 1, "input-errors+sparse tier={tier:?}");
            assert_eq!(s.errors()[0].row, 40, "earliest failing row must be 40");
        }
    }
}

#[test]
fn direct_pred_fixed_widths_varchar_null_modes_and_fallbacks() {
    use crate::kernel::expr::input::{layout, ColumnDesc, VARCHAR_ASCII, VARCHAR_NULL};
    use crate::kernel::expr::rows;
    use crate::kernel::expr::types::SqlType as T;

    let tas = TestAllocatorState::new();

    // 1. Every same-width direct equality/inequality (BYTE, SHORT, CHAR, INT, IPV4, LONG,
    //    TIMESTAMP_MICRO) + VARCHAR IS NOT NULL across boundary batch sizes (0..=2048),
    //    dense/sparse/empty/all-pass, CountOnly, FilterMaskCapture, and non-zero `first`.
    for &n in &[
        0usize, 1, 2, 7, 15, 16, 31, 32, 63, 64, 65, 127, 128, 129, 257, 2048,
    ] {
        let c_byte: Vec<i8> = (0..n)
            .map(|i| match i % 7 {
                0 => 0,
                1 => i8::MIN,
                2 => i8::MAX,
                _ => (i % 5) as i8,
            })
            .collect();
        let c_short: Vec<i16> = (0..n)
            .map(|i| match i % 5 {
                0 => 7,
                1 => i16::MIN,
                2 => i16::MAX,
                _ => (i % 13) as i16,
            })
            .collect();
        let c_char: Vec<u16> = (0..n)
            .map(|i| match i % 4 {
                0 => b'A' as u16,
                1 => 0,
                _ => b'Z' as u16,
            })
            .collect();
        let c_int: Vec<i32> = (0..n)
            .map(|i| match i % 19 {
                0 => 62,
                1 => INT_NULL,
                2 => i32::MIN + 1,
                3 => i32::MAX,
                _ => (i % 100) as i32,
            })
            .collect();
        let c_ipv4: Vec<i32> = (0..n)
            .map(|i| if i % 3 == 0 { -1 } else { i as i32 })
            .collect();
        let c_long: Vec<i64> = (0..n)
            .map(|i| match i % 37 {
                0 => 3_594_120_000_172_545_465i64,
                1 => LONG_NULL,
                2 => i64::MIN + 1,
                3 => i64::MAX,
                _ => (i as i64).wrapping_mul(17),
            })
            .collect();
        let c_ts: Vec<i64> = (0..n)
            .map(|i| {
                if i % 2 == 0 {
                    1_372_636_800_000_000i64
                } else {
                    LONG_NULL
                }
            })
            .collect();
        let v_texts: Vec<Option<Vec<u8>>> = (0..n)
            .map(|i| match i % 6 {
                0 => None,
                1 => Some(Vec::new()),
                2 => Some(b"short".to_vec()),
                3 => Some("éé".as_bytes().to_vec()),
                _ => Some(format!("https://example.org/item/{i}/long_payload").into_bytes()),
            })
            .collect();
        let v_col = Column::varchar(&v_texts);

        let mut w = Writer::default();
        let p_byte = {
            let a = w.column(0, T::BYTE);
            let b = w.constant(T::BYTE, &0i8.to_le_bytes());
            w.call("EQ_BYTE", T::BOOLEAN, &[a, b])
        };
        let p_short = {
            let a = w.column(1, T::SHORT);
            let b = w.constant(T::SHORT, &i16::MIN.to_le_bytes());
            w.call_flags("EQ_SHORT", flags::NEGATED, T::BOOLEAN, &[a, b])
        };
        let p_char = {
            let a = w.column(2, T::CHAR);
            let b = w.constant(T::CHAR, &(0u16).to_le_bytes());
            w.call_flags("EQ_CHAR", flags::NEGATED, T::BOOLEAN, &[a, b])
        };
        let p_int = {
            let a = w.column(3, T::INT);
            let b = w.constant(T::INT, &62i32.to_le_bytes());
            w.call("EQ_INT", T::BOOLEAN, &[a, b])
        };
        let p_ipv4 = {
            let a = w.column(4, T::IPV4);
            let b = w.constant(T::IPV4, &(-1i32).to_le_bytes());
            w.call("EQ_IPV4", T::BOOLEAN, &[a, b])
        };
        let p_long = {
            let a = w.column(5, T::LONG);
            let b = w.constant(T::LONG, &3_594_120_000_172_545_465i64.to_le_bytes());
            w.call("EQ_LONG", T::BOOLEAN, &[a, b])
        };
        let p_ts = {
            let a = w.column(6, T::TIMESTAMP_MICRO);
            let b = w.constant(T::TIMESTAMP_MICRO, &1_372_636_800_000_000i64.to_le_bytes());
            w.call("EQ_TIMESTAMP", T::BOOLEAN, &[a, b])
        };
        let p_v_not_null = {
            let a = w.column(7, T::VARCHAR);
            let b = w.constant(T::NULL, &[0]);
            w.call_flags("EQ_VARCHAR_STR", flags::NEGATED, T::BOOLEAN, &[a, b])
        };
        let all = [
            p_byte,
            p_short,
            p_char,
            p_int,
            p_ipv4,
            p_long,
            p_ts,
            p_v_not_null,
        ]
        .into_iter()
        .reduce(|a, b| w.call("AND", T::BOOLEAN, &[a, b]))
        .unwrap();
        w.root(all);

        let oracle: Vec<u32> = (0..n)
            .filter(|&i| {
                c_byte[i] == 0
                    && c_short[i] != i16::MIN
                    && c_char[i] != 0
                    && c_int[i] == 62
                    && c_ipv4[i] == -1
                    && c_long[i] == 3_594_120_000_172_545_465i64
                    && c_ts[i] == 1_372_636_800_000_000i64
                    && v_texts[i].is_some()
            })
            .map(|i| i as u32)
            .collect();

        // Mark VARCHAR column aux-only (`data = 0, data_size = 0`) to prove DirectPred::VarcharNull
        // never touches `.d`!
        let mut aux_only_desc = v_col.desc();
        aux_only_desc.data = 0;
        aux_only_desc.data_size = 0;

        let cols = [
            fixed(T::BYTE, &c_byte),
            fixed(T::SHORT, &c_short),
            fixed(T::CHAR, &c_char),
            fixed(T::INT, &c_int),
            fixed(T::IPV4, &c_ipv4),
            fixed(T::LONG, &c_long),
            fixed(T::TIMESTAMP_MICRO, &c_ts),
            aux_only_desc,
        ];

        for tier in tiers() {
            let mut s = state_on(&w, tier, &tas);
            s.open().unwrap();
            let mut target = vec![u32::MAX; n];
            // Run multiple batches to exercise adaptive timing, `timed > place` sparse copy, and rest.
            for iter in 0..16 {
                let count =
                    unsafe { s.filter(&cols, n, usize::MAX, 0, None, &mut target) }.unwrap();
                assert_eq!(
                    &target[..count],
                    oracle.as_slice(),
                    "n={n} iter={iter} tier={tier:?}"
                );
                if iter == 0 {
                    let _guard = rows::enter_count_only();
                    let cnt =
                        unsafe { s.filter(&cols, n, usize::MAX, 0, None, &mut target) }.unwrap();
                    assert_eq!(cnt, oracle.len(), "count-only n={n} tier={tier:?}");
                }
            }
            if n == 65 || n == 131 {
                let first = 17u32;
                let mut capture = rows::FilterMaskCapture::new();
                let mut cap_target = vec![u32::MAX; n];
                let done = {
                    let _guard = unsafe { rows::enter_capture_mask(&mut capture) };
                    unsafe {
                        s.filter_next::<false>(
                            &cols,
                            n,
                            usize::MAX,
                            Known { proven: 0, candidates: None, first },
                            Filtered::default(),
                            &mut cap_target,
                        )
                    }
                    .unwrap()
                };
                assert_eq!(done.tested, n);
                let shifted: Vec<u32> = oracle.iter().map(|&r| r + first).collect();
                assert_eq!(
                    &cap_target[..done.passed],
                    shifted.as_slice(),
                    "capture target n={n} tier={tier:?}"
                );
                assert!(capture.is_valid, "capture valid n={n} tier={tier:?}");
                assert_eq!(capture.total_rows, n, "capture rows n={n} tier={tier:?}");
                assert_eq!(
                    capture.kept_rows,
                    oracle.len(),
                    "capture kept n={n} tier={tier:?}"
                );
                for row in 0..n {
                    let bit = (capture.words[row / 64] >> (row % 64)) & 1 != 0;
                    assert_eq!(
                        bit,
                        oracle.contains(&(row as u32)),
                        "capture bit row={row} n={n} tier={tier:?}"
                    );
                }
            }
        }
    }

    // 2. DirectPred::VarcharNull on VARCHAR_SLICE, ABSENT, backward scan, and IS NULL (non-negated).
    for is_negated in [false, true] {
        let mut w = Writer::default();
        let col = w.column(0, T::VARCHAR);
        let null = w.null(T::VARCHAR);
        let call = w.call_flags(
            "EQ_VARCHAR",
            if is_negated { flags::NEGATED } else { 0 },
            T::BOOLEAN,
            &[col, null],
        );
        w.root(call);

        let n = 131usize;
        let payloads: Vec<Option<Vec<u8>>> = (0..n)
            .map(|i| match i % 5 {
                0 => None,
                1 => Some(Vec::new()),
                2 => Some(b"ok".to_vec()),
                _ => Some(format!("slice_value_{i}_padding_bytes").into_bytes()),
            })
            .collect();
        let slice_entries: Vec<[u64; 2]> = payloads
            .iter()
            .map(|opt| match opt {
                None => [VARCHAR_NULL, 0],
                Some(bytes) => {
                    let flags = if bytes.is_ascii() { VARCHAR_ASCII } else { 0 };
                    let addr = if bytes.is_empty() {
                        0
                    } else {
                        bytes.as_ptr() as u64
                    };
                    [((bytes.len() as u64) << 4) | flags, addr]
                }
            })
            .collect();
        let slice_desc = ColumnDesc {
            ty: T::VARCHAR.code(),
            layout: layout::VARCHAR_SLICE,
            data: 0,
            data_size: 0,
            aux: slice_entries.as_ptr() as u64,
            aux_size: (slice_entries.len() * 16) as u64,
            symbols: 0,
            index: 0,
            identity_start: 0,
            identity_step: 1,
            errors: 0,
            error_count: 0,
            slice_pages: 0,
            slice_pages_count: 0,
        };
        let absent_desc = ColumnDesc {
            ty: T::VARCHAR.code(),
            layout: layout::ABSENT,
            data: 0,
            data_size: 0,
            aux: 0,
            aux_size: 0,
            symbols: 0,
            index: 0,
            identity_start: 0,
            identity_step: 1,
            errors: 0,
            error_count: 0,
            slice_pages: 0,
            slice_pages_count: 0,
        };
        let backward_desc = ColumnDesc {
            identity_start: (n - 1) as i32,
            identity_step: -1,
            ..slice_desc
        };

        let oracle_fwd: Vec<u32> = (0..n)
            .filter(|&i| payloads[i].is_none() != is_negated)
            .map(|i| i as u32)
            .collect();
        let oracle_bwd: Vec<u32> = (0..n)
            .filter(|&i| payloads[n - 1 - i].is_none() != is_negated)
            .map(|i| i as u32)
            .collect();
        let oracle_absent: Vec<u32> = if is_negated {
            Vec::new()
        } else {
            (0..n as u32).collect()
        };

        for tier in tiers() {
            let mut s = state_on(&w, tier, &tas);
            s.open().unwrap();
            let mut target = vec![u32::MAX; n];

            let c_fwd =
                unsafe { s.filter(&[slice_desc], n, usize::MAX, 0, None, &mut target) }.unwrap();
            assert_eq!(
                &target[..c_fwd],
                oracle_fwd.as_slice(),
                "slice fwd neg={is_negated} {tier:?}"
            );

            let c_bwd =
                unsafe { s.filter(&[backward_desc], n, usize::MAX, 0, None, &mut target) }.unwrap();
            assert_eq!(
                &target[..c_bwd],
                oracle_bwd.as_slice(),
                "slice bwd neg={is_negated} {tier:?}"
            );

            let c_abs =
                unsafe { s.filter(&[absent_desc], n, usize::MAX, 0, None, &mut target) }.unwrap();
            assert_eq!(
                &target[..c_abs],
                oracle_absent.as_slice(),
                "absent neg={is_negated} {tier:?}"
            );
        }
    }

    // 3. Direct dense mask followed by non-direct conjunct (`flush_mask` dense AND sparse branches)
    //    plus degenerate `Always(true)` range bound on BYTE.
    {
        let mut w = Writer::default();
        // BYTE < 1000 -> DirectIntTest::Always(true)
        let always_true = {
            let a = w.column(0, T::BYTE);
            let b = w.constant(T::INT, &1000i32.to_le_bytes());
            w.call("LT_INT", T::BOOLEAN, &[a, b])
        };
        // INT != 1 (dense 50% or sparse 5%)
        let p_int = {
            let a = w.column(1, T::INT);
            let b = w.constant(T::INT, &1i32.to_le_bytes());
            w.call_flags("EQ_INT", flags::NEGATED, T::BOOLEAN, &[a, b])
        };
        // Non-direct: col1 % 2 = 0 (forces `flush_mask`!)
        let p_mod = {
            let a = w.column(1, T::INT);
            let two = w.constant(T::INT, &2i32.to_le_bytes());
            let rem = w.call("REM_INT", T::INT, &[a, two]);
            let zero = w.constant(T::INT, &0i32.to_le_bytes());
            w.call("EQ_INT", T::BOOLEAN, &[rem, zero])
        };
        let r0 = w.call("AND", T::BOOLEAN, &[always_true, p_int]);
        let root = w.call("AND", T::BOOLEAN, &[r0, p_mod]);
        w.root(root);

        let n = 193usize;
        let bytes = vec![5i8; n];
        // Dense: ~50% pass p_int; Sparse: ~10% pass p_int (triggers flush_mask sparse branch: < n/4).
        for sparse in [false, true] {
            let ints: Vec<i32> = (0..n)
                .map(|i| {
                    if sparse {
                        if i % 10 == 0 {
                            i as i32
                        } else {
                            1
                        }
                    } else if i % 2 == 0 {
                        i as i32
                    } else {
                        1
                    }
                })
                .collect();
            let oracle: Vec<u32> = (0..n)
                .filter(|&i| ints[i] != 1 && ints[i] % 2 == 0)
                .map(|i| i as u32)
                .collect();
            let cols = [fixed(T::BYTE, &bytes), fixed(T::INT, &ints)];
            for tier in tiers() {
                let mut s = state_on(&w, tier, &tas);
                s.open().unwrap();
                let mut target = vec![u32::MAX; n];
                let count =
                    unsafe { s.filter(&cols, n, usize::MAX, 0, None, &mut target) }.unwrap();
                assert_eq!(
                    &target[..count],
                    oracle.as_slice(),
                    "flush_mask sparse={sparse} {tier:?}"
                );
            }
        }
    }

    // 4. Degenerate `DirectIntTest::Always(false)` (BYTE > 1000) in normal, CountOnly, and
    //    FilterMaskCapture modes across non-64-multiple batch sizes.
    {
        let mut w = Writer::default();
        let a = w.constant(T::INT, &1000i32.to_le_bytes());
        let b = w.column(0, T::BYTE);
        let root = w.call("LT_INT", T::BOOLEAN, &[a, b]);
        w.root(root);

        for &n in &[65usize, 131] {
            let bytes: Vec<i8> = (0..n).map(|i| (i % 127) as i8).collect();
            let cols = [fixed(T::BYTE, &bytes)];
            for tier in tiers() {
                let mut s = state_on(&w, tier, &tas);
                s.open().unwrap();
                let mut target = vec![u32::MAX; n];
                let count =
                    unsafe { s.filter(&cols, n, usize::MAX, 0, None, &mut target) }.unwrap();
                assert_eq!(count, 0, "always(false) normal n={n} {tier:?}");

                {
                    let _guard = rows::enter_count_only();
                    let cnt =
                        unsafe { s.filter(&cols, n, usize::MAX, 0, None, &mut target) }.unwrap();
                    assert_eq!(cnt, 0, "always(false) count-only n={n} {tier:?}");
                }

                let mut capture = rows::FilterMaskCapture::new();
                let done = {
                    let _guard = unsafe { rows::enter_capture_mask(&mut capture) };
                    unsafe {
                        s.filter_next::<false>(
                            &cols,
                            n,
                            usize::MAX,
                            Known { proven: 0, candidates: None, first: 17 },
                            Filtered::default(),
                            &mut target,
                        )
                    }
                    .unwrap()
                };
                assert_eq!(done.tested, n);
                assert_eq!(done.passed, 0, "always(false) capture n={n} {tier:?}");
                assert!(capture.is_valid);
                assert_eq!(capture.total_rows, n);
                assert_eq!(capture.kept_rows, 0);
                assert!(capture.words[..n.div_ceil(64)]
                    .iter()
                    .all(|&word| word == 0));
            }
        }
    }

    // 5. Dense `Candidates` (>= rows / 4, hitting `mask_words` init in `filter.rs`) combined with
    //    direct predicates, non-64-multiple `n` (65, 131), forward and backward candidate bit
    //    orders, non-zero `first = 17`, and `FilterMaskCapture`.
    {
        let mut w = Writer::default();
        let p0 = {
            let a = w.column(0, T::INT);
            let b = w.constant(T::INT, &0i32.to_le_bytes());
            w.call_flags("EQ_INT", flags::NEGATED, T::BOOLEAN, &[a, b])
        };
        let p1 = {
            let a = w.column(1, T::BYTE);
            let b = w.constant(T::BYTE, &1i8.to_le_bytes());
            w.call("EQ_BYTE", T::BOOLEAN, &[a, b])
        };
        let root = w.call("AND", T::BOOLEAN, &[p0, p1]);
        w.root(root);

        for &n in &[65usize, 131] {
            let ints: Vec<i32> = (0..n)
                .map(|i| if i % 5 == 0 { 0 } else { i as i32 })
                .collect();
            let bytes: Vec<i8> = (0..n).map(|i| if i % 3 == 0 { 0 } else { 1 }).collect();
            let cols = [fixed(T::INT, &ints), fixed(T::BYTE, &bytes)];
            let is_cand = |row: usize| !row.is_multiple_of(3); // ~67% >= rows / 4
            let oracle: Vec<u32> = (0..n)
                .filter(|&row| is_cand(row) && ints[row] != 0 && bytes[row] == 1)
                .map(|row| row as u32)
                .collect();
            let first = 17u32;
            let shifted: Vec<u32> = oracle.iter().map(|&r| r + first).collect();

            for (cand_first, is_backward) in [(7usize, false), (n + 11, true)] {
                let mut words = vec![u64::MAX; (cand_first + n).div_ceil(64)];
                for row in (0..n).filter(|&row| !is_cand(row)) {
                    let bit = if is_backward {
                        cand_first - row
                    } else {
                        cand_first + row
                    };
                    words[bit / 64] &= !(1u64 << (bit % 64));
                }
                for tier in tiers() {
                    let mut s = state_on(&w, tier, &tas);
                    s.open().unwrap();
                    let candidates = Candidates::new(&words, cand_first, is_backward);
                    let mut capture = rows::FilterMaskCapture::new();
                    let mut target = vec![u32::MAX; n];
                    let done = {
                        let _guard = unsafe { rows::enter_capture_mask(&mut capture) };
                        unsafe {
                            s.filter_next::<false>(
                                &cols,
                                n,
                                usize::MAX,
                                Known { proven: 0, candidates: Some(candidates), first },
                                Filtered::default(),
                                &mut target,
                            )
                        }
                        .unwrap()
                    };
                    assert_eq!(done.tested, n);
                    assert_eq!(
                        &target[..done.passed],
                        shifted.as_slice(),
                        "dense candidates n={n} bwd={is_backward} {tier:?}"
                    );
                    assert!(capture.is_valid);
                    assert_eq!(capture.total_rows, n);
                    assert_eq!(capture.kept_rows, oracle.len());
                    for row in 0..n {
                        let bit = (capture.words[row / 64] >> (row % 64)) & 1 != 0;
                        assert_eq!(
                            bit,
                            oracle.contains(&(row as u32)),
                            "dense candidates capture row={row} n={n} bwd={is_backward} {tier:?}"
                        );
                    }
                }
            }
        }
    }

    // 6. `DirectPred::SameEq` with runtime NULL bind variable on INT, LONG, IPV4, and CHAR for both
    //    `=` and `<>` (and verifying mutation from non-NULL to NULL across executions).
    {
        let n = 131usize;
        let ints: Vec<i32> = (0..n)
            .map(|i| if i % 4 == 0 { INT_NULL } else { i as i32 - 50 })
            .collect();
        let longs: Vec<i64> = (0..n)
            .map(|i| if i % 5 == 0 { LONG_NULL } else { i as i64 - 50 })
            .collect();
        let ipv4s: Vec<i32> = (0..n)
            .map(|i| {
                if i % 3 == 0 {
                    0
                } else {
                    (i as i32) | (1 << 30)
                }
            })
            .collect();
        let chars: Vec<u16> = (0..n)
            .map(|i| {
                if i % 6 == 0 {
                    0
                } else {
                    b'A' as u16 + (i % 26) as u16
                }
            })
            .collect();
        let cols = [
            fixed(T::INT, &ints),
            fixed(T::LONG, &longs),
            fixed(T::IPV4, &ipv4s),
            fixed(T::CHAR, &chars),
        ];

        for is_negated in [false, true] {
            let fl = if is_negated { flags::NEGATED } else { 0 };
            let cases: [(&str, u32, T, Vec<u32>); 4] = [
                (
                    "EQ_INT",
                    0,
                    T::INT,
                    (0..n)
                        .filter(|&i| (ints[i] == INT_NULL) != is_negated)
                        .map(|i| i as u32)
                        .collect(),
                ),
                (
                    "EQ_LONG",
                    1,
                    T::LONG,
                    (0..n)
                        .filter(|&i| (longs[i] == LONG_NULL) != is_negated)
                        .map(|i| i as u32)
                        .collect(),
                ),
                (
                    "EQ_IPV4",
                    2,
                    T::IPV4,
                    (0..n)
                        .filter(|&i| (ipv4s[i] == 0) != is_negated)
                        .map(|i| i as u32)
                        .collect(),
                ),
                (
                    "EQ_CHAR",
                    3,
                    T::CHAR,
                    (0..n)
                        .filter(|&i| (chars[i] == 0) != is_negated)
                        .map(|i| i as u32)
                        .collect(),
                ),
            ];
            for (op, col_idx, ty, oracle) in cases {
                let mut w = Writer::default();
                let a = w.column(col_idx, ty);
                let b = w.bind(0, ty);
                let root = w.call_flags(op, fl, T::BOOLEAN, &[a, b]);
                w.root(root);

                for tier in tiers() {
                    let mut st = SlottedState::new(state_on(&w, tier, &tas));
                    st.bind_value(0, None);
                    let mut target = vec![u32::MAX; n];
                    let count =
                        unsafe { st.filter(&cols, n, usize::MAX, 0, None, &mut target) }.unwrap();
                    assert_eq!(
                        &target[..count],
                        oracle.as_slice(),
                        "null bind {op} neg={is_negated} {tier:?}"
                    );
                }
            }
        }
    }

    // 7. `DirectIntTest::Range` on IPV4 crossing `0x7FFF_FFFF` (`i32::MAX`), exercising unsigned
    //    range wrap-around for both single-bound and merged two-bound filters, dense and sparse.
    {
        let n = 131usize;
        let special: [u32; 11] = [
            0, // IPV4_NULL
            1,
            0x7FFF_FFEF,
            0x7FFF_FFF0,
            0x7FFF_FFF1,
            0x7FFF_FFFF, // i32::MAX
            0x8000_0000, // i32::MIN as u32
            0x8000_0001,
            0x8000_000F,
            0x8000_0010,
            0xFFFF_FFFF,
        ];
        let ipv4_u32: Vec<u32> = (0..n).map(|i| special[i % special.len()]).collect();
        let ipv4_i32: Vec<i32> = ipv4_u32.iter().map(|&v| v as i32).collect();
        // Selective leading column (~15% pass) to also exercise the sparse direct path.
        let gate: Vec<i32> = (0..n).map(|i| if i % 7 == 0 { 1 } else { 0 }).collect();
        let cols = [fixed(T::IPV4, &ipv4_i32), fixed(T::INT, &gate)];

        let lo_bound = 0x7FFF_FFF0u32 as i32;
        let hi_bound = 0x8000_0010u32 as i32;
        let mid_bound = 0x7FFF_FFFFu32 as i32;

        // 7a. Merged unsigned range crossing 0x7FFF_FFFF: col >= 0x7FFF_FFF0 AND col <= 0x8000_0010
        let mut w_cross = Writer::default();
        let ge = {
            let a = w_cross.column(0, T::IPV4);
            let b = w_cross.constant(T::IPV4, &lo_bound.to_le_bytes());
            w_cross.call_flags("LT_IPV4", flags::NEGATED, T::BOOLEAN, &[a, b])
        };
        let le = {
            let a = w_cross.constant(T::IPV4, &hi_bound.to_le_bytes());
            let b = w_cross.column(0, T::IPV4);
            w_cross.call_flags("LT_IPV4", flags::NEGATED, T::BOOLEAN, &[a, b])
        };
        let root_cross = w_cross.call("AND", T::BOOLEAN, &[ge, le]);
        w_cross.root(root_cross);
        let oracle_cross: Vec<u32> = (0..n)
            .filter(|&i| {
                ipv4_u32[i] != 0 && ipv4_u32[i] >= 0x7FFF_FFF0 && ipv4_u32[i] <= 0x8000_0010
            })
            .map(|i| i as u32)
            .collect();

        // 7b. Sparse variant: gate == 1 AND col >= 0x7FFF_FFF0 AND col <= 0x8000_0010
        let mut w_sparse = Writer::default();
        let p_gate = {
            let a = w_sparse.column(1, T::INT);
            let b = w_sparse.constant(T::INT, &1i32.to_le_bytes());
            w_sparse.call("EQ_INT", T::BOOLEAN, &[a, b])
        };
        let ge_s = {
            let a = w_sparse.column(0, T::IPV4);
            let b = w_sparse.constant(T::IPV4, &lo_bound.to_le_bytes());
            w_sparse.call_flags("LT_IPV4", flags::NEGATED, T::BOOLEAN, &[a, b])
        };
        let le_s = {
            let a = w_sparse.constant(T::IPV4, &hi_bound.to_le_bytes());
            let b = w_sparse.column(0, T::IPV4);
            w_sparse.call_flags("LT_IPV4", flags::NEGATED, T::BOOLEAN, &[a, b])
        };
        let r_s = w_sparse.call("AND", T::BOOLEAN, &[ge_s, le_s]);
        let root_sparse = w_sparse.call("AND", T::BOOLEAN, &[p_gate, r_s]);
        w_sparse.root(root_sparse);
        let oracle_sparse: Vec<u32> = (0..n)
            .filter(|&i| {
                gate[i] == 1
                    && ipv4_u32[i] != 0
                    && ipv4_u32[i] >= 0x7FFF_FFF0
                    && ipv4_u32[i] <= 0x8000_0010
            })
            .map(|i| i as u32)
            .collect();

        // 7c. Single-bound upper at i32::MAX (col <= 0x7FFF_FFFF) & lower crossing (col >= 0x7FFF_FFF0)
        let mut w_le_max = Writer::default();
        {
            let a = w_le_max.constant(T::IPV4, &mid_bound.to_le_bytes());
            let b = w_le_max.column(0, T::IPV4);
            let root = w_le_max.call_flags("LT_IPV4", flags::NEGATED, T::BOOLEAN, &[a, b]);
            w_le_max.root(root);
        }
        let oracle_le_max: Vec<u32> = (0..n)
            .filter(|&i| ipv4_u32[i] != 0 && ipv4_u32[i] <= 0x7FFF_FFFF)
            .map(|i| i as u32)
            .collect();

        let mut w_ge_lo = Writer::default();
        {
            let a = w_ge_lo.column(0, T::IPV4);
            let b = w_ge_lo.constant(T::IPV4, &lo_bound.to_le_bytes());
            let root = w_ge_lo.call_flags("LT_IPV4", flags::NEGATED, T::BOOLEAN, &[a, b]);
            w_ge_lo.root(root);
        }
        let oracle_ge_lo: Vec<u32> = (0..n)
            .filter(|&i| ipv4_u32[i] != 0 && ipv4_u32[i] >= 0x7FFF_FFF0)
            .map(|i| i as u32)
            .collect();

        for (label, writer, oracle) in [
            ("ipv4_cross_dense", &w_cross, &oracle_cross),
            ("ipv4_cross_sparse", &w_sparse, &oracle_sparse),
            ("ipv4_le_i32_max", &w_le_max, &oracle_le_max),
            ("ipv4_ge_crossing", &w_ge_lo, &oracle_ge_lo),
        ] {
            for tier in tiers() {
                let mut s = state_on(writer, tier, &tas);
                s.open().unwrap();
                let mut target = vec![u32::MAX; n];
                let count =
                    unsafe { s.filter(&cols, n, usize::MAX, 0, None, &mut target) }.unwrap();
                assert_eq!(&target[..count], oracle.as_slice(), "{label} {tier:?}");
            }
        }
    }
}

/// Column-free multi-conjunct `AND` subtrees are marked `is_held` and planned into 1-row
/// `Room::Ahead` registers. `filter::conjuncts` must not split them into separate per-batch
/// conjuncts; otherwise shared subexpressions overwrite 1-row scalar registers and `CASE` /
/// `COALESCE` fail on batches of > 8 rows.
#[test]
fn column_free_multi_conjunct_held_and_subtrees() {
    use SqlType as T;
    let tas = TestAllocatorState::new();
    let n = 300usize;
    let longs: Vec<i64> = (0..n as i64)
        .map(|i| if i % 11 == 0 { LONG_NULL } else { i - 50 })
        .collect();
    let cols = [fixed(T::LONG, &longs)];
    let col_oracle: Vec<u32> = (0..n)
        .filter(|&i| longs[i] != LONG_NULL && longs[i] > 0)
        .map(|i| i as u32)
        .collect();

    // 1. Shared subexpression inside held AND subtree:
    //    `col > 0 AND ((:n - 1) * 10 >= 0 AND (:n - 1) >= 2)`
    {
        let mut w = Writer::default();
        let col_gt = {
            let a = w.long(0);
            let b = w.column(0, T::LONG);
            w.call("LT_LONG", T::BOOLEAN, &[a, b])
        };
        let sub1 = {
            let b = w.bind(0, T::LONG);
            let one = w.long(1);
            w.call("SUB_LONG", T::LONG, &[b, one])
        };
        let mul1 = {
            let ten = w.long(10);
            w.call("MUL_LONG", T::LONG, &[sub1, ten])
        };
        let c1 = {
            let z = w.long(0);
            w.call_flags("LT_LONG", flags::NEGATED, T::BOOLEAN, &[mul1, z])
        };
        let sub2 = {
            let b = w.bind(0, T::LONG);
            let one = w.long(1);
            w.call("SUB_LONG", T::LONG, &[b, one])
        };
        let c2 = {
            let two = w.long(2);
            w.call_flags("LT_LONG", flags::NEGATED, T::BOOLEAN, &[sub2, two])
        };
        let held_and = w.call("AND", T::BOOLEAN, &[c1, c2]);
        let root = w.call("AND", T::BOOLEAN, &[col_gt, held_and]);
        w.root(root);

        for tier in tiers() {
            let mut st = SlottedState::new(state_on(&w, tier, &tas));
            for (bind_val, matches) in [
                (Some(5i64), true),
                (Some(2), false),
                (Some(3), true),
                (None, false),
            ] {
                let bytes = bind_val.map(|v| v.to_le_bytes());
                st.bind_value(0, bytes.as_ref().map(|b| &b[..]));
                for &share in &SHARES {
                    let mut target = vec![u32::MAX; n];
                    // SAFETY: `cols` stays live for the filter call.
                    let count =
                        unsafe { st.filter(&cols, n, share, 0, None, &mut target) }.unwrap();
                    let exp = if matches { col_oracle.as_slice() } else { &[] };
                    assert_eq!(
                        &target[..count],
                        exp,
                        "shared held AND bind={bind_val:?} share={share} {tier:?}"
                    );
                }
            }
        }
    }

    // 2. Column-free COALESCE inside held AND subtree:
    //    `col > 0 AND (COALESCE(:lim, 100) > 0 AND :lim IS NULL)`
    {
        let mut w = Writer::default();
        let col_gt = {
            let a = w.long(0);
            let b = w.column(0, T::LONG);
            w.call("LT_LONG", T::BOOLEAN, &[a, b])
        };
        let coal = {
            let b = w.bind(0, T::LONG);
            let fallback = w.long(100);
            w.call("COALESCE", T::LONG, &[b, fallback])
        };
        let c1 = {
            let z = w.long(0);
            w.call("LT_LONG", T::BOOLEAN, &[z, coal])
        };
        let c2 = {
            let b = w.bind(0, T::LONG);
            let null_l = w.long(LONG_NULL);
            w.call("EQ_LONG", T::BOOLEAN, &[b, null_l])
        };
        let held_and = w.call("AND", T::BOOLEAN, &[c1, c2]);
        let root = w.call("AND", T::BOOLEAN, &[col_gt, held_and]);
        w.root(root);

        for tier in tiers() {
            let mut st = SlottedState::new(state_on(&w, tier, &tas));
            for (bind_val, matches) in [(None, true), (Some(5i64), false), (None, true)] {
                let bytes = bind_val.map(|v| v.to_le_bytes());
                st.bind_value(0, bytes.as_ref().map(|b| &b[..]));
                let mut target = vec![u32::MAX; n];
                // SAFETY: `cols` stays live for the filter call.
                let count =
                    unsafe { st.filter(&cols, n, usize::MAX, 0, None, &mut target) }.unwrap();
                let exp = if matches { col_oracle.as_slice() } else { &[] };
                assert_eq!(
                    &target[..count],
                    exp,
                    "coalesce held AND bind={bind_val:?} {tier:?}"
                );
            }
        }
    }

    // 3. Column-free CASE inside held AND subtree:
    //    `col > 0 AND (CASE WHEN :h < 12 THEN 'am' ELSE 'pm' END = 'am' AND :h >= 0)`
    {
        let mut w = Writer::default();
        let col_gt = {
            let a = w.long(0);
            let b = w.column(0, T::LONG);
            w.call("LT_LONG", T::BOOLEAN, &[a, b])
        };
        let cond = {
            let b = w.bind(0, T::LONG);
            let twelve = w.long(12);
            w.call("LT_LONG", T::BOOLEAN, &[b, twelve])
        };
        let am = w.constant(T::VARCHAR, b"am");
        let pm = w.constant(T::VARCHAR, b"pm");
        let case_expr = w.call("CASE", T::VARCHAR, &[cond, am, pm]);
        let am2 = w.constant(T::VARCHAR, b"am");
        let c1 = w.call("EQ_VARCHAR", T::BOOLEAN, &[case_expr, am2]);
        let c2 = {
            let b = w.bind(0, T::LONG);
            let z = w.long(0);
            w.call_flags("LT_LONG", flags::NEGATED, T::BOOLEAN, &[b, z])
        };
        let held_and = w.call("AND", T::BOOLEAN, &[c1, c2]);
        let root = w.call("AND", T::BOOLEAN, &[col_gt, held_and]);
        w.root(root);

        for tier in tiers() {
            let mut st = SlottedState::new(state_on(&w, tier, &tas));
            for (bind_val, matches) in [(Some(10i64), true), (Some(15), false), (Some(-1), false)] {
                let bytes = bind_val.map(|v| v.to_le_bytes());
                st.bind_value(0, bytes.as_ref().map(|b| &b[..]));
                let mut target = vec![u32::MAX; n];
                // SAFETY: `cols` stays live for the filter call.
                let count =
                    unsafe { st.filter(&cols, n, usize::MAX, 0, None, &mut target) }.unwrap();
                let exp = if matches { col_oracle.as_slice() } else { &[] };
                assert_eq!(
                    &target[..count],
                    exp,
                    "case held AND bind={bind_val:?} {tier:?}"
                );
            }
        }
    }
}
