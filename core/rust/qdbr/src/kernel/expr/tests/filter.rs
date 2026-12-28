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
