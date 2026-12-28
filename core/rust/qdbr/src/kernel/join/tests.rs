/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

//! The joins against a nested loop over the same rows.

mod block;
#[cfg(feature = "jni-exports")]
mod calls;
mod dict_cache;
mod either;
mod hash;
mod memory;
mod steps;
mod symbols;
mod table;

use crate::allocator::TestAllocatorState;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::program::flags;
use crate::kernel::expr::state::State;
use crate::kernel::expr::tests::layouts::utf16;
use crate::kernel::expr::tests::{slow_truth, state, Writer};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::fixtures::*;
use crate::kernel::join::JoinKind;
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::BATCH_ROWS;
use rand::rngs::StdRng;
use rand::RngExt;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::ops::Range;

/// The LONG of a cell, or `None` for one that failed.
fn as_long(cell: &Cell) -> Option<i64> {
    let bytes = cell.as_ref().unwrap();
    (!is_failed(cell)).then(|| i64::from_le_bytes(bytes[..].try_into().unwrap()))
}

/// What a residual says of a pair.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Verdict {
    Passes,
    DoesNot,
    Fails,
}

/// A comparison, `probe OP build`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Op {
    Lt,
    Le,
    Gt,
    Ge,
    Ne,
}

impl Op {
    const ALL: [Self; 5] = [Self::Lt, Self::Le, Self::Gt, Self::Ge, Self::Ne];

    /// The comparison of numbers and times as SQL has it: NULL equals NULL, and has no order
    /// among the others. So do NaN and the infinities among themselves, and finite numbers
    /// that are close equal each other.
    fn passes(self, ty: SqlType, probe: &Cell, build: &Cell) -> bool {
        let order = match (is_null(ty, probe), is_null(ty, build)) {
            (true, true) => Some(Ordering::Equal),
            _ if matches!(ty.tag(), tag::FLOAT | tag::DOUBLE) => {
                let (probe, build) = (as_double(probe), as_double(build));
                let has_value = probe.is_finite() || build.is_finite();
                if !has_value || (probe - build).abs() <= 1e-10 {
                    Some(Ordering::Equal)
                } else {
                    probe.partial_cmp(&build)
                }
            }
            (false, false) => Some(as_integer(probe).cmp(&as_integer(build))),
            _ => None,
        };
        match self {
            Op::Lt => order == Some(Ordering::Less),
            Op::Le => order.is_some_and(Ordering::is_le),
            Op::Gt => order == Some(Ordering::Greater),
            Op::Ge => order.is_some_and(Ordering::is_ge),
            Op::Ne => order != Some(Ordering::Equal),
        }
    }
}

fn as_double(cell: &Cell) -> f64 {
    let bytes = &cell.as_ref().unwrap()[..];
    match bytes.len() {
        4 => f32::from_le_bytes(bytes.try_into().unwrap()) as f64,
        _ => f64::from_le_bytes(bytes.try_into().unwrap()),
    }
}

/// The integer of up to 8 bytes in a cell.
fn as_integer(cell: &Cell) -> i64 {
    let bytes = cell.as_ref().unwrap();
    let is_negative = bytes.last().is_some_and(|&byte| byte >= 0x80);
    let mut all = [if is_negative { 0xFF } else { 0 }; 8];
    all[..bytes.len()].copy_from_slice(bytes);
    i64::from_le_bytes(all)
}

/// A residual that compares two columns, or tells whether the LONG of one is even.
#[derive(Copy, Clone, Debug)]
struct Residual {
    probe: Option<usize>,
    build: Option<usize>,
    op: Op,
    ty: SqlType,
    /// It fails where the sum of what it reads is a multiple of this, unless that is 0.
    fails_at: i64,
    /// Whether its state takes so long for a pair that a call has the time for few of them.
    is_slow: bool,
}

impl Residual {
    /// The residual `probe < build` over LONG columns, or over one of them.
    fn new(probe: Option<usize>, build: Option<usize>, fails_at: i64) -> Self {
        Self {
            probe,
            build,
            op: Op::Lt,
            ty: SqlType::LONG,
            fails_at,
            is_slow: false,
        }
    }

    /// Whether it only compares a build column with one of the probing side.
    fn is_comparison(&self) -> bool {
        self.probe.is_some() && self.build.is_some() && self.fails_at == 0
    }

    /// Tests the cells of the columns that the residual reads.
    fn test(&self, probe: Option<&Cell>, build: Option<&Cell>) -> Verdict {
        if [probe, build].into_iter().flatten().any(is_failed) {
            return Verdict::Fails;
        }
        let of = |cell: Option<&Cell>| cell.map_or(0, as_integer);
        let sum = of(probe).wrapping_add(of(build));
        if self.fails_at != 0 && sum % self.fails_at == 0 {
            return Verdict::Fails;
        }
        let is_passed = match (probe, build) {
            (Some(probe), Some(build)) => self.op.passes(self.ty, probe, build),
            _ => sum & 1 == 0,
        };
        if is_passed {
            Verdict::Passes
        } else {
            Verdict::DoesNot
        }
    }

    fn of_rows(&self, probe: &Row, build: &Row) -> Verdict {
        self.test(
            self.probe.map(|at| &probe[at]),
            self.build.map(|at| &build[at]),
        )
    }

    /// The positions of the pairs that pass, and the errors of those that fail, as the
    /// caller of a join tells them.
    fn evaluate(&self, pairs: &RowBatch) -> (Vec<u32>, Vec<CellError>) {
        assert!(pairs.rows() <= BATCH_ROWS);
        let pairs = read(pairs.columns(), pairs.rows());
        let mut passing = vec![];
        let mut errors = vec![];
        for (at, pair) in pairs.iter().enumerate() {
            let probe = self.probe.map(|_| &pair[0]);
            let build = self.build.map(|_| &pair[self.probe.is_some() as usize]);
            match self.test(probe, build) {
                Verdict::Passes => passing.push(at as u32),
                Verdict::DoesNot => {}
                Verdict::Fails => {
                    errors.push(CellError { row: at as u32, ..cell_error(at as i32) })
                }
            }
        }
        // an evaluation finds them in the order of its instructions
        errors.reverse();
        (passing, errors)
    }

    /// The state of the residual's program, for one that never fails and compares numbers
    /// that a kernel takes as they are.
    fn state(&self, tas: &TestAllocatorState) -> Option<State> {
        if !self.is_comparison() {
            return None;
        }
        let ty = match self.ty {
            SqlType::INT => "INT",
            SqlType::LONG => "LONG",
            SqlType::DOUBLE => "DOUBLE",
            _ => return None,
        };
        let mut w = Writer::default();
        let a = w.column(0, self.ty);
        let b = w.column(1, self.ty);
        let (op, flags, operands) = match self.op {
            Op::Lt => ("LT", 0, [a, b]),
            Op::Le => ("LT", flags::NEGATED, [b, a]),
            Op::Gt => ("LT", 0, [b, a]),
            Op::Ge => ("LT", flags::NEGATED, [a, b]),
            Op::Ne => ("EQ", flags::NEGATED, [a, b]),
        };
        let name = format!("{op}_{ty}");
        let mut root = w.call_flags(&name, flags, SqlType::BOOLEAN, &operands);
        if self.is_slow {
            let value = w.column(0, self.ty);
            let truth = slow_truth(&mut w, value);
            root = w.call("AND", SqlType::BOOLEAN, &[truth, root]);
        }
        w.root(root);
        let mut state = state(&w, tas);
        state.open().unwrap();
        Some(state)
    }
}

/// What a join returned.
#[derive(Default, Debug)]
struct Returned {
    rows: Vec<Row>,
    count: u64,
    is_failed: bool,
}

/// The result of a nested loop over the rows of both sides.
struct Expected {
    rows: Vec<Row>,
    /// Whether some row fails in every order of the build rows, and whether one fails in
    /// some.
    must_fail: bool,
    may_fail: bool,
}

/// The rows a join returns, but for those that fail: those of `probe` and `build`, whose columns `output` picks,
/// that `meets` pairs and `test` lets pass.
struct NestedLoop<'a> {
    kind: JoinKind,
    probe: &'a Relation,
    build: &'a Relation,
    output: Vec<(usize, SqlType)>,
    is_marked: bool,
    /// Whether a join of pairs returns the row of either side when it matches none.
    returns_probe: &'a dyn Fn(usize) -> bool,
    returns_build: &'a dyn Fn(usize) -> bool,
    /// Whether a row of the probing side fails whatever it meets.
    fails: &'a dyn Fn(usize) -> bool,
}

impl NestedLoop<'_> {
    fn run(
        &self,
        candidates: &dyn Fn(usize) -> Vec<usize>,
        test: &dyn Fn(&Row, &Row) -> Verdict,
    ) -> Expected {
        let (probe, build) = (&self.probe.rows, &self.build.rows);
        let mut expected = Expected { rows: vec![], must_fail: false, may_fail: false };
        let mut is_build_matched = vec![false; build.len()];
        let mut is_build_failed = vec![false; build.len()];
        let marks_build = matches!(self.kind, JoinKind::BuildSemi | JoinKind::BuildAnti);
        let null_probe: Row = self.probe.types.iter().map(|&ty| null_of(ty)).collect();
        let null_build: Row = self.output.iter().map(|&(_, ty)| null_of(ty)).collect();
        let picked = |row: &Row| -> Row {
            let columns = self.output.iter();
            columns.map(|&(column, _)| row[column].clone()).collect()
        };
        let mark = |is_marked: bool| Some(vec![is_marked as u8]);
        let mut add = |probe: &Row, build: Row, has_build: bool| {
            let mut row = probe.clone();
            row.extend(build);
            if self.is_marked {
                row.push(mark(has_build));
            }
            expected.rows.push(row);
        };
        for (i, probe_row) in probe.iter().enumerate() {
            let (mut is_matched, mut is_failed) = (false, (self.fails)(i));
            expected.must_fail |= is_failed;
            for j in candidates(i) {
                let build_row = &build[j];
                match test(probe_row, build_row) {
                    Verdict::Fails => {
                        is_failed = true;
                        is_build_failed[j] = true;
                    }
                    Verdict::DoesNot => {}
                    Verdict::Passes => {
                        is_matched = true;
                        is_build_matched[j] = true;
                        if matches!(self.kind, JoinKind::Pairs { .. }) {
                            add(probe_row, picked(build_row), true);
                        }
                    }
                }
            }
            let is_filter = matches!(self.kind, JoinKind::Semi | JoinKind::Anti);
            expected.may_fail |= is_failed;
            expected.must_fail |= is_failed && !(is_filter && is_matched) && !marks_build;
            match self.kind {
                JoinKind::Pairs { .. } => {
                    if !is_matched && !is_failed && (self.returns_probe)(i) {
                        add(probe_row, null_build.clone(), false);
                    }
                }
                JoinKind::Semi if is_matched => add(probe_row, vec![], true),
                JoinKind::Anti if !is_matched && !is_failed => add(probe_row, vec![], false),
                _ => {}
            }
        }
        for (j, row) in build.iter().enumerate() {
            // one match decides a build row, and no pair after it counts
            expected.must_fail |= marks_build && is_build_failed[j] && !is_build_matched[j];
            let is_returned = match self.kind {
                JoinKind::Pairs { .. } => !is_build_matched[j] && (self.returns_build)(j),
                JoinKind::BuildSemi => is_build_matched[j],
                JoinKind::BuildAnti => !is_build_matched[j],
                _ => false,
            };
            if is_returned {
                add(&null_probe, picked(row), true);
            }
        }
        expected
    }
}

/// Compares what a join returned with the nested loop.
fn check(returned: Returned, expected: Expected, is_counting: bool, what: &str) {
    if returned.is_failed {
        assert!(expected.may_fail, "{what}: failed without a reason");
        // what came out before the error is part of the result
        let (mut actual, mut expected) = (returned.rows, expected.rows);
        actual.sort();
        expected.sort();
        let mut left = expected.iter();
        for row in &actual {
            assert!(left.any(|other| other == row), "{what}: {row:?}");
        }
        return;
    }
    assert!(!expected.must_fail, "{what}: did not fail");
    if is_counting {
        assert_eq!(returned.count, expected.rows.len() as u64, "{what}: count");
        return;
    }
    let (mut actual, mut expected) = (returned.rows, expected.rows);
    actual.sort();
    expected.sort();
    if actual.len() != expected.len() {
        // the first row that one of them lacks
        let pairs = actual.iter().zip(&expected);
        let same = pairs
            .take_while(|(actual, expected)| actual == expected)
            .count();
        let sizes = (actual.len(), expected.len());
        let (actual, expected) = (actual.get(same), expected.get(same));
        panic!("{what}: {sizes:?} rows, then {actual:?} instead of {expected:?}");
    }
    for (actual, expected) in actual.iter().zip(&expected) {
        assert_eq!(actual, expected, "{what}");
    }
}
