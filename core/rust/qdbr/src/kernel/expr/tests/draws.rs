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

//! Several random calls of a row draw in the order in which Java evaluates them:
//! against a reading of the expression row by row, with the sequence of Java.

use super::layouts::Column;
use super::*;
use crate::kernel::expr::errors::{CellError, ErrorKind};
use crate::kernel::expr::random::{Rnd, Sequence};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::cmp::Ordering;

/// A BOOLEAN expression.
enum Node {
    /// Whether the INT column is below a number.
    RowBelow(i32),
    /// Whether the text of the row, that of the INT, is the one of a number.
    TextIs(i32),
    /// Whether what a call draws is below a number.
    DrawnBelow(Drawn, i32),
    /// Whether it is below the value of slot 0.
    DrawnBelowSlot(Drawn),
    /// Whether it, or a number in the place of a NULL, is below another number.
    DrawnOrBelow(Drawn, i32, i32),
    /// Whether it is below the INT of the row, which no place of the sequence tells.
    DrawnBelowRow(Drawn),
    /// Whether a random BOOLEAN is that of [`Node::TextIs`].
    TextIsDrawn(i32),
    /// Whether the value of a slot, or what a call draws where that is NULL, is below a
    /// number: slot 0 has one, slot 1 has none.
    SlotOrDrawnBelow(u32, Drawn, i32),
    /// Whether what a call draws where the INT is below a number, and 0 elsewhere, is below
    /// another number.
    ChosenBelow(i32, Drawn, i32),
    And(Box<Node>, Box<Node>),
    Or(Box<Node>, Box<Node>),
    Case(Box<Node>, Box<Node>, Box<Node>),
}

#[derive(Copy, Clone, Debug, PartialEq)]
enum Drawn {
    /// Any INT: one number.
    Any,
    /// `rnd_int(-9, 9, 0)`: two numbers.
    Range,
    /// `rnd_double()`, cast to an INT behind a factor: two numbers.
    Double,
    /// `rnd_int(-9, 9, 1)`: one number for a NULL, two for any other.
    RangeOrNull,
}

/// The INT that slot 0 has.
const SLOT: i32 = 2;

/// The leaves whose calls every row makes that comes to them, and which read either the row or
/// one call: rows find their numbers ahead of the evaluation.
const STEADY: usize = 9;
const LEAVES: usize = STEADY + 5;

const DRAWN: [Drawn; 4] = [Drawn::Any, Drawn::Range, Drawn::Double, Drawn::RangeOrNull];

impl Drawn {
    fn write(self, w: &mut Writer) -> u16 {
        let rate = match self {
            Drawn::Any => return w.call("RND_NUMBER", SqlType::INT, &[]),
            Drawn::Double => {
                let args = [w.int(0)];
                return w.call("RND_FLOATING", SqlType::DOUBLE, &args);
            }
            Drawn::Range => 0,
            Drawn::RangeOrNull => 1,
        };
        let args = [w.long(-9), w.long(9), w.int(rate)];
        w.call("RND_RANGE", SqlType::INT, &args)
    }

    /// The INT that Java draws, for all but a DOUBLE.
    fn next(self, rnd: &mut Rnd) -> i32 {
        if self == Drawn::Any {
            return rnd.next_int();
        }
        if rnd.next_int() % (1 + (self == Drawn::RangeOrNull) as i32) == 1 {
            return INT_NULL;
        }
        -9 + rnd.next_positive_int() % 19
    }

    /// Whether the value is below `limit`, as Java draws and compares it.
    fn is_below(self, limit: i32, rnd: &mut Rnd) -> bool {
        if self == Drawn::Double {
            rnd.next_int();
            return rnd.next_double() < limit as f64;
        }
        is_below(self.next(rnd), limit)
    }

    /// This one, or an INT in the place of a DOUBLE.
    fn int(self) -> Self {
        if self == Drawn::Double {
            Drawn::Any
        } else {
            self
        }
    }
}

fn is_below(value: i32, limit: i32) -> bool {
    value != INT_NULL && limit != INT_NULL && value.cmp(&limit) == Ordering::Less
}

impl Node {
    /// `calls`: how many calls the tree may still have, any number of which draw as `drawn` does.
    fn random(rng: &mut StdRng, depth: usize, drawn: &[Drawn], mixed: bool) -> Self {
        let call = |rng: &mut StdRng| drawn[rng.random_range(0..drawn.len())];
        if depth == 0 || rng.random_range(0..4) == 0 {
            let number = |rng: &mut StdRng| rng.random_range(-9..9);
            return match rng.random_range(0..if mixed { LEAVES } else { STEADY }) {
                0 | 1 => Node::RowBelow(number(rng)),
                2 => Node::TextIs(number(rng)),
                3 => Node::DrawnBelowSlot(call(rng).int()),
                4 => Node::DrawnOrBelow(call(rng).int(), number(rng), number(rng)),
                9 => Node::DrawnBelowRow(call(rng).int()),
                10 => Node::TextIsDrawn(number(rng)),
                11 => Node::SlotOrDrawnBelow(0, call(rng).int(), number(rng)),
                12 => Node::SlotOrDrawnBelow(1, call(rng).int(), number(rng)),
                13 => Node::ChosenBelow(number(rng), call(rng).int(), number(rng)),
                _ => {
                    let drawn = call(rng);
                    let limit = if drawn == Drawn::Double {
                        1
                    } else {
                        rng.random_range(-9..9)
                    };
                    Node::DrawnBelow(drawn, limit)
                }
            };
        }
        let mut child = || Box::new(Node::random(rng, depth - 1, drawn, mixed));
        let (a, b, c) = (child(), child(), child());
        match rng.random_range(0..5) {
            0 | 1 => Node::And(a, b),
            2 | 3 => Node::Or(a, b),
            _ => Node::Case(a, b, c),
        }
    }

    fn write(&self, w: &mut Writer) -> u16 {
        let below = |w: &mut Writer, value: u16, limit: u16| {
            w.call("LT_INT", SqlType::BOOLEAN, &[value, limit])
        };
        match self {
            Node::RowBelow(limit) => {
                let (value, limit) = (w.column(0, SqlType::INT), w.int(*limit));
                below(w, value, limit)
            }
            Node::DrawnBelow(Drawn::Double, limit) => {
                let value = Drawn::Double.write(w);
                let limit = w.constant(SqlType::DOUBLE, &(*limit as f64).to_le_bytes());
                w.call("LT_DOUBLE", SqlType::BOOLEAN, &[value, limit])
            }
            Node::DrawnBelow(drawn, limit) => {
                let (value, limit) = (drawn.write(w), w.int(*limit));
                below(w, value, limit)
            }
            Node::TextIs(number) => {
                let text = w.column(1, SqlType::VARCHAR);
                let args = [text, w.constant(SqlType::STRING, &utf16(*number))];
                w.call("EQ_VARCHAR_STR", SqlType::BOOLEAN, &args)
            }
            Node::DrawnBelowSlot(drawn) => {
                let (value, limit) = (drawn.write(w), w.bind(0, SqlType::INT));
                below(w, value, limit)
            }
            Node::DrawnOrBelow(drawn, other, limit) => {
                let args = [drawn.write(w), w.int(*other)];
                let (value, limit) = (w.call("COALESCE", SqlType::INT, &args), w.int(*limit));
                below(w, value, limit)
            }
            Node::DrawnBelowRow(drawn) => {
                let (value, limit) = (drawn.write(w), w.column(0, SqlType::INT));
                below(w, value, limit)
            }
            Node::TextIsDrawn(number) => {
                let args = [
                    Node::TextIs(*number).write(w),
                    w.call("RND_BOOLEAN", SqlType::BOOLEAN, &[]),
                ];
                w.call("EQ_BOOLEAN", SqlType::BOOLEAN, &args)
            }
            Node::SlotOrDrawnBelow(slot, drawn, limit) => {
                let args = [w.bind(*slot, SqlType::INT), drawn.write(w)];
                let (value, limit) = (w.call("COALESCE", SqlType::INT, &args), w.int(*limit));
                below(w, value, limit)
            }
            Node::ChosenBelow(row, drawn, limit) => {
                let args = [Node::RowBelow(*row).write(w), drawn.write(w), w.int(0)];
                let (value, limit) = (w.call("CASE", SqlType::INT, &args), w.int(*limit));
                below(w, value, limit)
            }
            Node::And(a, b) => {
                let args = [a.write(w), b.write(w)];
                w.call("AND", SqlType::BOOLEAN, &args)
            }
            Node::Or(a, b) => {
                let args = [a.write(w), b.write(w)];
                w.call("OR", SqlType::BOOLEAN, &args)
            }
            Node::Case(condition, a, b) => {
                let args = [condition.write(w), a.write(w), b.write(w)];
                w.call("CASE", SqlType::BOOLEAN, &args)
            }
        }
    }

    fn holds(&self, row: i32, rnd: &mut Rnd) -> bool {
        match self {
            Node::RowBelow(limit) => is_below(row, *limit),
            Node::TextIs(number) => row == *number,
            Node::DrawnBelow(drawn, limit) => drawn.is_below(*limit, rnd),
            Node::DrawnBelowSlot(drawn) => drawn.is_below(SLOT, rnd),
            Node::DrawnOrBelow(drawn, other, limit) => match drawn.next(rnd) {
                INT_NULL => is_below(*other, *limit),
                value => is_below(value, *limit),
            },
            Node::DrawnBelowRow(drawn) => drawn.is_below(row, rnd),
            Node::TextIsDrawn(number) => rnd.next_boolean() == (row == *number),
            Node::SlotOrDrawnBelow(0, _, limit) => is_below(SLOT, *limit),
            Node::SlotOrDrawnBelow(_, drawn, limit) => drawn.is_below(*limit, rnd),
            Node::ChosenBelow(below, drawn, limit) => {
                if is_below(row, *below) {
                    drawn.is_below(*limit, rnd)
                } else {
                    is_below(0, *limit)
                }
            }
            Node::And(a, b) => a.holds(row, rnd) && b.holds(row, rnd),
            Node::Or(a, b) => a.holds(row, rnd) || b.holds(row, rnd),
            Node::Case(condition, a, b) => {
                if condition.holds(row, rnd) {
                    a.holds(row, rnd)
                } else {
                    b.holds(row, rnd)
                }
            }
        }
    }
}

fn utf16(number: i32) -> Vec<u8> {
    let text = number.to_string();
    text.encode_utf16().flat_map(u16::to_le_bytes).collect()
}

/// Whatever decides which calls a row makes, each call draws what it draws where one row
/// evaluates after another, and the next batch goes on behind the last number.
#[test]
fn rows_draw_what_a_reading_by_row_does() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let tas = TestAllocatorState::new();
    let (mut walks, mut by_row) = (0, 0);
    for round in 0..400 {
        let drawn = match round % 4 {
            0 => &DRAWN[..1],
            1 => &DRAWN[1..3],
            2 => &DRAWN[..3],
            _ => &DRAWN[..],
        };
        let is_mixed = round % 5 == 0;
        let roots: Vec<Node> = (0..1 + round % 3)
            .map(|_| Node::random(&mut rng, 3, drawn, is_mixed))
            .collect();
        let mut w = Writer::default();
        for root in &roots {
            let root = root.write(&mut w);
            w.root(root);
        }
        let mut s = slotted(&w, &tas);
        s.bind_value(0, Some(&SLOT.to_le_bytes()));
        s.bind_value(1, None);
        s.set_random(Rnd::new(round, -7));
        s.open().unwrap();
        let order = s.program().order();
        let has_walk = order.walk().is_some();
        walks += has_walk as usize;
        by_row += (order.has_conditions() && !has_walk) as usize;
        assert!(
            is_mixed || has_walk || !order.has_conditions(),
            "round {round}"
        );
        let mut reference = Rnd::new(round, -7);
        for rows in [1, 3, 200, 0, 1_500, 700] {
            let column: Vec<i32> = (0..rows)
                .map(|_| match rng.random_range(-10..10) {
                    -10 => INT_NULL,
                    value => value,
                })
                .collect();
            let texts: Vec<_> = column
                .iter()
                .map(|&value| (value != INT_NULL).then(|| value.to_string().into_bytes()))
                .collect();
            let texts = Column::varchar(&texts);
            let columns = [fixed(SqlType::INT, &column), texts.desc()];
            let expected: Vec<Vec<bool>> = column
                .iter()
                .map(|&row| {
                    roots
                        .iter()
                        .map(|root| root.holds(row, &mut reference))
                        .collect()
                })
                .collect();
            if roots.len() == 1 && !s.program().conjuncts().is_empty() {
                let mut kept = vec![0; rows];
                // pieces of a row take long to evaluate
                let share = if rows > 200 {
                    0
                } else {
                    [0, 1, 500][rng.random_range(0..3)]
                };
                // SAFETY: the columns outlive the evaluation.
                let count = unsafe { s.filter(&columns, rows, share, 0, None, &mut kept) }.unwrap();
                let expected: Vec<u32> = (0..rows)
                    .filter(|&row| expected[row][0])
                    .map(|row| row as u32)
                    .collect();
                assert_eq!(kept[..count], expected, "round {round}, {rows} rows");
            } else {
                for (root, actual) in evaluate::<u8>(&mut s, &columns, rows).iter().enumerate() {
                    let expected: Vec<u8> = expected.iter().map(|row| row[root] as u8).collect();
                    assert_eq!(*actual, expected, "round {round}, root {root}, {rows} rows");
                }
            }
            // SAFETY: the state lives.
            assert_eq!(
                unsafe { *s.random_ptr() },
                reference,
                "round {round}, {rows} rows"
            );
        }
    }
    assert!(walks > 100 && by_row > 20, "{walks} walks, {by_row} by row");
}

/// A condition reads a cell that failed below the program only at the rows that come to it, and
/// the numbers go to the same rows as without the cell: in the batch that has it and in the
/// next one, which has none.
#[test]
fn a_condition_that_no_row_evaluates_does_not_fail() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    // CASE WHEN a < 0 THEN 0 WHEN b < 5 THEN rnd ELSE rnd END
    let zero = w.int(0);
    let first = [w.column(0, SqlType::INT), w.int(0)];
    let first = w.call("LT_INT", SqlType::BOOLEAN, &first);
    let second = [w.column(1, SqlType::INT), w.int(5)];
    let second = w.call("LT_INT", SqlType::BOOLEAN, &second);
    let (then, other) = (Drawn::Any.write(&mut w), Drawn::Range.write(&mut w));
    let root = w.call("CASE", SqlType::INT, &[first, zero, second, then, other]);
    w.root(root);
    let mut s = state(&w, &tas);
    s.open().unwrap();
    assert!(s.program().order().walk().is_some());
    s.set_random(Rnd::new(3, 4));
    let mut reference = Rnd::new(3, 4);
    let (a, b) = ([-1, 1, 1, -2, 7], [4, 4, 9, 4, 5]);
    let failed = |row| CellError {
        row,
        kind: ErrorKind::InconvertibleLong as u16,
        ..CellError::default()
    };
    for errors in [vec![0, 3], vec![], vec![0, 2]] {
        let cells: Vec<_> = errors.iter().map(|&row| failed(row)).collect();
        let b_column = ColumnDesc {
            errors: cells.as_ptr() as u64,
            error_count: cells.len() as u64,
            ..fixed(SqlType::INT, &b)
        };
        let values = evaluate::<i32>(&mut s, &[fixed(SqlType::INT, &a), b_column], a.len());
        let failures: Vec<u32> = s.errors().iter().map(|error| error.row).collect();
        let expected: Vec<u32> = errors
            .iter()
            .copied()
            .filter(|&row| a[row as usize] > 0)
            .collect();
        assert_eq!(failures, expected);
        for (row, value) in values[0].iter().enumerate() {
            if a[row] < 0 {
                assert_eq!(*value, 0, "row {row}");
            } else if !failures.contains(&(row as u32)) {
                let drawn = if b[row] < 5 { Drawn::Any } else { Drawn::Range };
                assert_eq!(*value, drawn.next(&mut reference), "row {row}");
            }
        }
    }
}

/// A prepared kernel whose bind value skips evaluating its operands (e.g. LIKE with a NULL or
/// empty pattern) must not advance the random sequence ahead of evaluation, while a non-empty
/// pattern still uses the vectorized walk.
#[test]
fn prepared_kernel_skipping_operands_preserves_random_sequence() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    // CASE WHEN CAST(rnd_int() AS VARCHAR) LIKE $0 THEN rnd_int() ELSE rnd_int(-9, 9, 0) END
    let first_rnd = Drawn::Any.write(&mut w);
    let as_text = w.call("CAST", SqlType::VARCHAR, &[first_rnd]);
    let pattern = w.bind(0, SqlType::VARCHAR);
    let cond = w.call("LIKE", SqlType::BOOLEAN, &[as_text, pattern]);
    let then_rnd = Drawn::Any.write(&mut w);
    let else_rnd = Drawn::Range.write(&mut w);
    let root = w.call("CASE", SqlType::INT, &[cond, then_rnd, else_rnd]);
    w.root(root);

    let mut s = slotted(&w, &tas);
    let dummy = [0i32; 8];
    let cols = [fixed(SqlType::INT, &dummy)];

    // NULL pattern: LIKE skips its operand so `first_rnd` never draws; every row takes ELSE.
    s.bind_value(0, None);
    s.set_random(Rnd::new(11, 22));
    s.open().unwrap();
    let values = evaluate::<i32>(&mut s, &cols, dummy.len());
    assert!(s.is_by_row());
    let mut reference = Rnd::new(11, 22);
    for (row, &val) in values[0].iter().enumerate() {
        assert_eq!(val, Drawn::Range.next(&mut reference), "NULL row {row}");
    }
    // SAFETY: state is alive.
    assert_eq!(unsafe { *s.random_ptr() }, reference);

    // Empty pattern: LIKE skips its operand (`reads_operands() == false`), so `first_rnd`
    // never draws and every row takes ELSE.
    s.bind_value(0, Some(b""));
    s.set_random(Rnd::new(11, 22));
    s.open().unwrap();
    let values = evaluate::<i32>(&mut s, &cols, dummy.len());
    assert!(s.is_by_row());
    let mut reference = Rnd::new(11, 22);
    for (row, &val) in values[0].iter().enumerate() {
        assert_eq!(
            val,
            Drawn::Range.next(&mut reference),
            "empty pattern row {row}"
        );
    }
    // SAFETY: state is alive.
    assert_eq!(unsafe { *s.random_ptr() }, reference);

    // Non-empty pattern: LIKE reads its operand, so vectorized walk runs and matches row-by-row.
    s.bind_value(0, Some(b"%0%"));
    s.set_random(Rnd::new(11, 22));
    s.open().unwrap();
    let values = evaluate::<i32>(&mut s, &cols, dummy.len());
    assert!(!s.is_by_row());
    let mut reference = Rnd::new(11, 22);
    for (row, &val) in values[0].iter().enumerate() {
        let drawn = Drawn::Any.next(&mut reference);
        let expected = if drawn.to_string().contains('0') {
            Drawn::Any.next(&mut reference)
        } else {
            Drawn::Range.next(&mut reference)
        };
        assert_eq!(val, expected, "pattern row {row}");
    }
    // SAFETY: state is alive.
    assert_eq!(unsafe { *s.random_ptr() }, reference);
    drop(s);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// A prepared kernel skipping a non-random operand (e.g. `col LIKE NULL`) must not force
/// unrelated random roots into row-by-row mode.
#[test]
fn prepared_kernel_without_ordered_operand_stays_vectorized() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let col = w.column(0, SqlType::VARCHAR);
    let pat = w.bind(0, SqlType::VARCHAR);
    let liked = w.call("LIKE", SqlType::BOOLEAN, &[col, pat]);
    let r1 = Drawn::Any.write(&mut w);
    let r2 = Drawn::Range.write(&mut w);
    let sum = w.call("ADD_INT", SqlType::INT, &[r1, r2]);
    w.root(liked);
    w.root(sum);

    let texts = Column::varchar(&[
        Some(b"abc".to_vec()),
        Some(b"".to_vec()),
        None,
        Some(b"z".to_vec()),
    ]);
    let cols = [texts.desc()];
    let mut s = slotted(&w, &tas);
    for bind in [None, Some(&b""[..])] {
        s.bind_value(0, bind);
        s.set_random(Rnd::new(7, 13));
        s.open().unwrap();
        // SAFETY: `cols` stays alive for the evaluation.
        unsafe { s.evaluate(&cols, 4) }.unwrap();
        assert!(!s.is_by_row(), "bind {bind:?} should remain vectorized");
        let sums = values::<i32>(&s.outputs()[1], 4);
        let mut reference = Rnd::new(7, 13);
        for (row, &val) in sums.iter().enumerate() {
            let expected = Drawn::Any
                .next(&mut reference)
                .wrapping_add(Drawn::Range.next(&mut reference));
            assert_eq!(val, expected, "bind {bind:?} row {row}");
        }
        // SAFETY: state is alive.
        assert_eq!(unsafe { *s.random_ptr() }, reference);
    }
    drop((s, texts));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// `Walker::condition` keeps pure-column CASE expressions as a single condition, handles
/// no-ELSE, multi-arm, nested, and random-condition CASEs in vectorized walk mode, and falls back
/// to row-by-row when an arm can fail.
#[test]
fn case_conditions_preserve_random_sequence() {
    let tas = TestAllocatorState::new();
    let a = [-2i32, -1, 0, 1, 2, 3, -3, 4];
    let b = [1i32, -1, 2, -2, 3, -3, 4, -4];
    let c = [
        b'1' as u16,
        b'2' as u16,
        b'x' as u16,
        b'4' as u16,
        b'5' as u16,
        b'6' as u16,
        b'7' as u16,
        b'8' as u16,
    ];
    let cols = [
        fixed(SqlType::INT, &a),
        fixed(SqlType::INT, &b),
        fixed(SqlType::CHAR, &c),
    ];

    // 1. Pure-column CASE as condition of an outer CASE with random branches: 1 walk condition.
    {
        let mut w = Writer::default();
        let z1 = w.int(0);
        let ca = w.column(0, SqlType::INT);
        let gt_a = w.call("LT_INT", SqlType::BOOLEAN, &[z1, ca]);
        let z2 = w.int(0);
        let cb1 = w.column(1, SqlType::INT);
        let gt_b = w.call("LT_INT", SqlType::BOOLEAN, &[z2, cb1]);
        let cb2 = w.column(1, SqlType::INT);
        let z3 = w.int(0);
        let lt_b = w.call("LT_INT", SqlType::BOOLEAN, &[cb2, z3]);
        let pure_case = w.call("CASE", SqlType::BOOLEAN, &[gt_a, gt_b, lt_b]);
        let t = Drawn::Any.write(&mut w);
        let f = Drawn::Range.write(&mut w);
        let root = w.call("CASE", SqlType::INT, &[pure_case, t, f]);
        w.root(root);

        let mut s = state(&w, &tas);
        assert_eq!(
            s.program()
                .order()
                .walk()
                .map(|walk| walk.conditions().len()),
            Some(1),
            "pure-column CASE must not expand into multiple walk conditions"
        );
        s.set_random(Rnd::new(3, 5));
        let vals = evaluate::<i32>(&mut s, &cols, a.len());
        assert!(!s.is_by_row());
        let mut reference = Rnd::new(3, 5);
        for (row, &val) in vals[0].iter().enumerate() {
            let cond = if a[row] > 0 { b[row] > 0 } else { b[row] < 0 };
            let expected = if cond {
                Drawn::Any.next(&mut reference)
            } else {
                Drawn::Range.next(&mut reference)
            };
            assert_eq!(val, expected, "pure CASE row {row}");
        }
        // SAFETY: state is alive.
        assert_eq!(unsafe { *s.random_ptr() }, reference);
    }

    // 2. No-ELSE, multi-arm, and nested CASE containing random calls.
    {
        let mut w = Writer::default();
        let one = w.int(1);
        let ca1 = w.column(0, SqlType::INT);
        let a_gt_1 = w.call("LT_INT", SqlType::BOOLEAN, &[one, ca1]);
        let z1 = w.int(0);
        let ca2 = w.column(0, SqlType::INT);
        let a_gt_0 = w.call("LT_INT", SqlType::BOOLEAN, &[z1, ca2]);
        let z2 = w.int(0);
        let cb = w.column(1, SqlType::INT);
        let b_gt_0 = w.call("LT_INT", SqlType::BOOLEAN, &[z2, cb]);
        let rb1 = w.call("RND_BOOLEAN", SqlType::BOOLEAN, &[]);
        let rb2 = w.call("RND_BOOLEAN", SqlType::BOOLEAN, &[]);
        // No-ELSE inner CASE: CASE WHEN b > 0 THEN rnd_boolean() END
        let no_else = w.call("CASE", SqlType::BOOLEAN, &[b_gt_0, rb1]);
        // Multi-arm nested CASE with random condition in second arm:
        // CASE WHEN a > 1 THEN (no_else) WHEN rnd_boolean() THEN a > 0 END
        let cond = w.call("CASE", SqlType::BOOLEAN, &[a_gt_1, no_else, rb2, a_gt_0]);
        let t = Drawn::Any.write(&mut w);
        let f = Drawn::Range.write(&mut w);
        let root = w.call("CASE", SqlType::INT, &[cond, t, f]);
        w.root(root);

        let mut s = state(&w, &tas);
        s.set_random(Rnd::new(19, 23));
        let vals = evaluate::<i32>(&mut s, &cols, a.len());
        assert!(!s.is_by_row());
        let mut reference = Rnd::new(19, 23);
        for (row, &val) in vals[0].iter().enumerate() {
            let cond = if a[row] > 1 {
                if b[row] > 0 {
                    reference.next_boolean()
                } else {
                    false
                }
            } else if reference.next_boolean() {
                a[row] > 0
            } else {
                false
            };
            let expected = if cond {
                Drawn::Any.next(&mut reference)
            } else {
                Drawn::Range.next(&mut reference)
            };
            assert_eq!(val, expected, "nested/no-ELSE CASE row {row}");
        }
        // SAFETY: state is alive.
        assert_eq!(unsafe { *s.random_ptr() }, reference);
    }

    // 3. CASE with a fallible arm alongside a random arm falls back to row-by-row safely.
    {
        let mut w = Writer::default();
        let z1 = w.int(0);
        let ca = w.column(0, SqlType::INT);
        let cc = w.column(2, SqlType::CHAR);
        let a_eq_0 = w.call("EQ_INT", SqlType::BOOLEAN, &[ca, z1]);
        let z2 = w.int(0);
        let parsed = w.call("CAST", SqlType::INT, &[cc]);
        let parsed_gt_0 = w.call("LT_INT", SqlType::BOOLEAN, &[z2, parsed]);
        let rb = w.call("RND_BOOLEAN", SqlType::BOOLEAN, &[]);
        // At row 2, `a[2] == 0` and `c[2] == 'x'` fails CAST; ELSE arm has random.
        let cond = w.call("CASE", SqlType::BOOLEAN, &[a_eq_0, parsed_gt_0, rb]);
        let t = Drawn::Any.write(&mut w);
        let f = Drawn::Range.write(&mut w);
        let root = w.call("CASE", SqlType::INT, &[cond, t, f]);
        w.root(root);

        let mut s = state(&w, &tas);
        s.set_random(Rnd::new(31, 37));
        let vals = evaluate::<i32>(&mut s, &cols, a.len());
        assert!(s.is_by_row());
        let failures: Vec<u32> = s.errors().iter().map(|e| e.row).collect();
        assert_eq!(failures, vec![2]);
        let mut reference = Rnd::new(31, 37);
        for (row, &val) in vals[0].iter().enumerate() {
            if row == 2 {
                continue;
            }
            let cond = if a[row] == 0 {
                true
            } else {
                reference.next_boolean()
            };
            let expected = if cond {
                Drawn::Any.next(&mut reference)
            } else {
                Drawn::Range.next(&mut reference)
            };
            assert_eq!(val, expected, "fallible CASE row {row}");
        }
    }

    assert_eq!(tas.rss_mem_used(), 0);
}
