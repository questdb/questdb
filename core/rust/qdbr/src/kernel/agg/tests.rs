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

//! The aggregates against references that the tests write out: each family over the
//! special values of its types, over any selection and split of the rows, with
//! scalar arguments and with groups that no row reached.

mod decimals;
mod growing;
mod numbers;
mod shared;

use crate::allocator::{AcVec, TestAllocatorState};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::{Aggregate, Finish, SharedStates, State, States};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{OwnedVector, Sel, Value, Vector};
use crate::kernel::expr::view::View;
use crate::kernel::simd::{Isa, Tier};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::fmt::Debug;
use std::sync::Barrier;

/// The numbers of rows that a check runs over.
pub const ROWS: [usize; 7] = [0, 1, 2, 31, 65, 700, 3000];

/// The SIMD tiers of the CPU.
pub fn tiers() -> impl Iterator<Item = Tier> {
    Isa::ALL
        .iter()
        .filter(|isa| isa.is_supported())
        .map(|&isa| Tier::new(isa).unwrap())
}

/// An argument: the bytes of a value per row.
#[derive(Clone)]
pub struct Column {
    width: usize,
    words: Vec<u64>,
    rows: usize,
}

impl Column {
    pub fn of<T: Value>(values: &[T]) -> Self {
        let mut words = vec![0u64; size_of_val(values).div_ceil(8) + 1];
        // SAFETY: the words hold the bytes of the values.
        unsafe {
            std::ptr::copy_nonoverlapping(
                values.as_ptr() as *const u8,
                words.as_mut_ptr() as *mut u8,
                size_of_val(values),
            )
        };
        Self { width: size_of::<T>(), words, rows: values.len() }
    }

    fn pick(&self, rows: &[usize]) -> Self {
        let bytes = self.words.as_ptr() as *const u8;
        let mut picked = Self {
            width: self.width,
            words: vec![0; (rows.len() * self.width).div_ceil(8) + 1],
            rows: rows.len(),
        };
        let to = picked.words.as_mut_ptr() as *mut u8;
        for (index, &row) in rows.iter().enumerate() {
            assert!(row < self.rows);
            // SAFETY: both rows are within their words.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    bytes.add(row * self.width),
                    to.add(index * self.width),
                    self.width,
                )
            };
        }
        picked
    }
}

/// The states of `groups` groups in one block, at an odd distance, as a caller packs
/// them.
struct Groups {
    bytes: Vec<u8>,
    stride: usize,
}

impl Groups {
    fn new(aggregate: &dyn Aggregate, groups: usize, stride: usize) -> Self {
        let stride = stride.max(aggregate.state_size() + 3);
        let mut this = Self { bytes: vec![0xA5; stride * groups + 8], stride };
        let all: Vec<usize> = (0..groups).collect();
        let bases = this.bases(&all);
        aggregate.init(this.states(&bases));
        this
    }

    fn bases(&mut self, groups: &[usize]) -> Vec<u64> {
        let start = self.bytes.as_mut_ptr() as u64;
        groups
            .iter()
            .map(|group| start + (group * self.stride) as u64)
            .collect()
    }

    fn states<'a>(&self, bases: &'a [u64]) -> States<'a> {
        // SAFETY: each group has room for its state behind the offset.
        unsafe { States::new(bases, 3) }
    }

    fn state(&mut self, group: usize) -> State {
        let base = self.bases(&[group])[0];
        // SAFETY: as for `states`.
        unsafe { State::at((base + 3) as *mut u8) }
    }
}

/// One aggregate and the rows it is tested over.
pub struct Checks<'a> {
    pub name: String,
    pub aggregate: &'a dyn Aggregate,
    pub columns: Vec<Column>,
    /// The type of the result.
    pub result: SqlType,
    /// Whether the rows of a group come in ascending order in every part, and the
    /// parts merge in order.
    pub is_ordered: bool,
    pub merges: bool,
}

/// The result of a group: its bytes, `None` for NULL text or array, or its error.
#[derive(Clone, PartialEq)]
pub enum Outcome {
    Bytes(Vec<u8>),
    Null,
    Failed(String),
}

impl Debug for Outcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Outcome::Bytes(bytes) if bytes.len() == 8 => {
                let bits = u64::from_le_bytes(bytes.as_slice().try_into().unwrap());
                write!(
                    f,
                    "{bits:#x} = {} = {:?}",
                    bits as i64,
                    f64::from_bits(bits)
                )
            }
            Outcome::Bytes(bytes) => write!(f, "{bytes:x?}"),
            Outcome::Null => write!(f, "null"),
            Outcome::Failed(message) => write!(f, "failed: {message}"),
        }
    }
}

impl Outcome {
    pub fn of<T: Value>(value: T) -> Self {
        let mut bytes = vec![0u8; size_of::<T>()];
        // SAFETY: a value is its bytes.
        unsafe {
            std::ptr::copy_nonoverlapping(
                &raw const value as *const u8,
                bytes.as_mut_ptr(),
                bytes.len(),
            )
        };
        Self::Bytes(bytes)
    }
}

pub struct Bench {
    pub tas: TestAllocatorState,
    pub rng: StdRng,
}

impl Bench {
    pub fn new() -> Self {
        Self {
            tas: TestAllocatorState::new(),
            rng: StdRng::seed_from_u64(crate::kernel::test_seed()),
        }
    }

    pub fn vectors(&self, columns: &[Column]) -> Vec<Vector> {
        columns
            .iter()
            .map(|column| {
                let mut vector = Vector::new(column.width);
                // SAFETY: the column outlives the vector's use in every caller.
                unsafe { vector.borrow(column.words.as_ptr() as *const u8, column.rows, false) };
                vector
            })
            .collect()
    }

    pub fn results(&self, checks: &Checks, states: States, heap: &mut Heap) -> Vec<Outcome> {
        self.try_results(checks, states, heap).unwrap()
    }

    /// The results, or the error that fails the query.
    pub fn try_results(
        &self,
        checks: &Checks,
        states: States,
        heap: &mut Heap,
    ) -> KernelResult<Vec<Outcome>> {
        self.outcomes(checks.aggregate, checks.result, states, heap)
    }

    /// What `finish` makes of the states, values of the type `ty`.
    fn outcomes(
        &self,
        finish: &dyn Finish,
        ty: SqlType,
        states: States,
        heap: &mut Heap,
    ) -> KernelResult<Vec<Outcome>> {
        let width = ty.vector_width().unwrap();
        let mut out = OwnedVector::new(width, self.tas.allocator());
        let mut errors = CellErrors::new(self.tas.allocator());
        finish.finish(states, &mut out, heap, &mut errors)?;
        let mut outcomes: Vec<Outcome> = if ty.is_variable() {
            out.values::<View>()
                .unwrap()
                .iter()
                .map(|view| match view.is_null() {
                    true => Outcome::Null,
                    // SAFETY: the view points into the vector or the heap.
                    false => Outcome::Bytes(unsafe { view.bytes(ty) }.to_vec()),
                })
                .collect()
        } else {
            out.bytes()
                .chunks(width)
                .map(|bytes| Outcome::Bytes(bytes.to_vec()))
                .collect()
        };
        assert_eq!(outcomes.len(), states.len());
        for error in errors.records() {
            // SAFETY: the errors live on.
            let data = unsafe { error.data() };
            let units: Vec<u16> = data
                .as_chunks::<2>()
                .0
                .iter()
                .map(|&unit| u16::from_le_bytes(unit))
                .collect();
            outcomes[error.row as usize] = Outcome::Failed(format!(
                "[{}] {}",
                error.position,
                String::from_utf16_lossy(&units)
            ));
        }
        Ok(outcomes)
    }

    /// Runs the aggregate over the rows in every way a caller can, and compares each
    /// result with `expected` of the rows of its group.
    pub fn check(
        &mut self,
        checks: &Checks,
        expected: &dyn Fn(&[usize]) -> Outcome,
        same: &dyn Fn(&Outcome, &Outcome, &[usize]) -> bool,
    ) {
        let shared: Vec<usize> = (0..checks.columns.len()).collect();
        self.check_shared(checks, expected, same, &shared);
    }

    /// As [`Bench::check`], with the arguments that all rows may share.
    pub fn check_shared(
        &mut self,
        checks: &Checks,
        expected: &dyn Fn(&[usize]) -> Outcome,
        same: &dyn Fn(&Outcome, &Outcome, &[usize]) -> bool,
        shared: &[usize],
    ) {
        let name = &checks.name;
        let aggregate = checks.aggregate;
        let rows = checks.columns[0].rows;
        let all: Vec<usize> = (0..rows).collect();
        let args = self.vectors(&checks.columns);
        let mut heap = Heap::new(self.tas.allocator());
        let assert = |what: &str, group_rows: &[usize], actual: &Outcome| {
            let expected = expected(group_rows);
            assert!(
                same(&expected, actual, group_rows),
                "{name}, {what}: expected {expected:?} but got {actual:?} over rows {:?}",
                &group_rows[..group_rows.len().min(40)],
            );
        };

        // a group without rows, and all rows in one call and row by row
        let mut groups = Groups::new(aggregate, 3, 0);
        aggregate
            .update_all(&args, Sel::All(rows), groups.state(1), &mut heap)
            .unwrap();
        for row in 0..rows.min(300) {
            aggregate
                .update_all(&args, Sel::Rows(&[row as u32]), groups.state(2), &mut heap)
                .unwrap();
        }
        let bases = groups.bases(&[0, 1, 2]);
        let results = self.results(checks, groups.states(&bases), &mut heap);
        assert("no rows", &[], &results[0]);
        assert("one call", &all, &results[1]);
        assert("row by row", &all[..rows.min(300)], &results[2]);

        // groups of random rows, by selections, near and far, and of neighbours
        for (stride, run) in [(0, 1), (1 << 17, 1), (0, 90), (1 << 17, 20)] {
            let count = 1 + self.rng.random_range(0..9usize);
            let mut groups = Groups::new(aggregate, count, stride);
            let of_run: Vec<usize> = (0..rows).map(|_| self.rng.random_range(0..count)).collect();
            let of_row: Vec<usize> = (0..rows).map(|row| of_run[row / run]).collect();
            let is_selected: Vec<bool> = (0..rows)
                .map(|_| stride == 0 || self.rng.random_range(0..3) > 0)
                .collect();
            let mut from = 0;
            while from < rows {
                let to = (from + self.rng.random_range(1..700)).min(rows);
                let batch: Vec<Column> = checks
                    .columns
                    .iter()
                    .map(|column| column.pick(&all[from..to]))
                    .collect();
                let args = self.vectors(&batch);
                let selected: Vec<u32> = (from..to)
                    .filter(|&row| is_selected[row])
                    .map(|row| (row - from) as u32)
                    .collect();
                let places: Vec<usize> = selected
                    .iter()
                    .map(|&row| of_row[from + row as usize])
                    .collect();
                let sel = match stride {
                    0 => Sel::All(to - from),
                    _ => Sel::Rows(&selected),
                };
                let bases = groups.bases(&places);
                aggregate
                    .update(&args, sel, groups.states(&bases), &mut heap)
                    .unwrap();
                from = to;
            }
            let places: Vec<usize> = (0..count).collect();
            let bases = groups.bases(&places);
            let results = self.results(checks, groups.states(&bases), &mut heap);
            for (group, result) in results.iter().enumerate() {
                let rows: Vec<usize> = (0..rows)
                    .filter(|&row| is_selected[row] && of_row[row] == group)
                    .collect();
                assert(
                    &format!("grouped, stride {stride}, runs of {run}"),
                    &rows,
                    result,
                );
            }
        }

        // ranges of the rows, which rise or not
        if let Some(ranges) = aggregate.over_ranges() {
            // so many short ones that integers add up as differences of running sums
            let many = (rows / 2 + 1, 9);
            for (count, most) in [(1, rows), (7, 9), (60, 5), (40, rows), many] {
                let mut bounds = [vec![], vec![]];
                for _ in 0..count {
                    let first = self.rng.random_range(0..=rows);
                    let end = (first + self.rng.random_range(0..=most)).min(rows);
                    bounds[0].push(first);
                    bounds[1].push(end);
                }
                for is_rising in [false, true].into_iter().filter(|_| checks.merges) {
                    if is_rising {
                        bounds.iter_mut().for_each(|bounds| bounds.sort());
                    }
                    let [first, end] = &bounds;
                    let own: Vec<_> = first.iter().zip(end).map(|(&a, &b)| a..b).collect();
                    let mut groups = Groups::new(aggregate, count, 0);
                    let bases = groups.bases(&(0..count).collect::<Vec<_>>());
                    let states = groups.states(&bases);
                    let mut front = AcVec::new_in(self.tas.allocator());
                    match is_rising {
                        false => ranges.add_each(&args, rows, &own, states),
                        true => ranges.add_rising(&args, rows, &own, states, &mut front),
                    }
                    .unwrap();
                    let results = self.results(checks, groups.states(&bases), &mut heap);
                    for (range, result) in own.iter().zip(&results) {
                        let what = format!("{range:?}, rising: {is_rising}");
                        assert(&what, &all[range.clone()], result);
                    }
                }
            }
        }

        // the states of any split of the rows, over several heaps, merged one after the other in any
        // order, or all of them into one state by one call
        for is_at_once in [false, true].into_iter().filter(|_| checks.merges) {
            let parts = 2 + self.rng.random_range(0..40usize);
            let mut heaps: Vec<Heap> = (0..parts)
                .map(|_| Heap::new(self.tas.allocator()))
                .collect();
            let mut groups = Groups::new(aggregate, parts, 0);
            let mut split: Vec<Vec<usize>> = vec![Vec::new(); parts];
            for row in 0..rows {
                let part = match checks.is_ordered {
                    true => row * parts / rows,
                    false => self.rng.random_range(0..parts),
                };
                split[part].push(row);
            }
            for (part, rows) in split.iter().enumerate() {
                let batch: Vec<Column> = checks
                    .columns
                    .iter()
                    .map(|column| column.pick(rows))
                    .collect();
                let args = self.vectors(&batch);
                aggregate
                    .update_all(
                        &args,
                        Sel::All(rows.len()),
                        groups.state(part),
                        &mut heaps[part],
                    )
                    .unwrap();
            }
            let mut left: Vec<usize> = (0..parts).collect();
            if is_at_once {
                let into = groups.bases(&vec![0; parts - 1]);
                let from = groups.bases(&left[1..]);
                aggregate
                    .merge(
                        groups.states(&into),
                        groups.states(&from).shared(),
                        &mut heaps[0],
                    )
                    .unwrap();
                left.truncate(1);
            }
            while left.len() > 1 {
                let into = if checks.is_ordered {
                    0
                } else {
                    self.rng.random_range(0..left.len())
                };
                let from = match checks.is_ordered {
                    true => 1,
                    false => (into + self.rng.random_range(1..left.len())) % left.len(),
                };
                let (into_base, from_base) =
                    (groups.bases(&[left[into]]), groups.bases(&[left[from]]));
                aggregate
                    .merge(
                        groups.states(&into_base),
                        groups.states(&from_base).shared(),
                        &mut heaps[left[into]],
                    )
                    .unwrap();
                left.remove(from);
            }
            let bases = groups.bases(&[left[0]]);
            let results = self.results(checks, groups.states(&bases), &mut heaps[left[0]]);
            let how = if is_at_once { ", at once" } else { "" };
            assert(
                &format!("merged from {parts} parts{how}"),
                &all,
                &results[0],
            );
        }

        // two threads merge the same state of a fixed size at the same time, and it stays
        if checks.merges && !aggregate.grows() {
            let mut groups = Groups::new(aggregate, 3, 0);
            aggregate
                .update_all(&args, Sel::All(rows), groups.state(0), &mut heap)
                .unwrap();
            let state_of = |groups: &Groups| groups.bytes[3..3 + aggregate.state_size()].to_vec();
            let before = state_of(&groups);
            let from = groups.bases(&[0]);
            let start = Barrier::new(2);
            std::thread::scope(|scope| {
                for into in 1..3 {
                    let (into, from, start) = (groups.bases(&[into]), &from, &start);
                    scope.spawn(move || {
                        let tas = TestAllocatorState::new();
                        let mut heap = Heap::new(tas.allocator());
                        // SAFETY: each thread has a state of its own, and both only read
                        // the other one.
                        let (into, from) =
                            unsafe { (States::new(&into, 3), SharedStates::new(from, 3)) };
                        start.wait();
                        aggregate.merge(into, from, &mut heap).unwrap();
                    });
                }
            });
            assert_eq!(
                before,
                state_of(&groups),
                "{name}: a merge wrote its source"
            );
            let bases = groups.bases(&[0, 1, 2]);
            for result in self.results(checks, groups.states(&bases), &mut heap) {
                assert("merged by two threads", &all, &result);
            }
        }

        // an argument every row shares
        if rows > 0 {
            for &shared in shared {
                let row = self.rng.random_range(0..rows);
                let mut picked: Vec<Column> = checks.columns.clone();
                picked[shared] = picked[shared].pick(&vec![row; rows]);
                let mut one = checks.columns[shared].pick(&[row]);
                let mut dense = self.vectors(&picked);
                let mut scalar = self.vectors(&picked);
                // SAFETY: `one` outlives the calls.
                unsafe { scalar[shared].borrow(one.words.as_mut_ptr() as *const u8, 1, true) };
                let mut groups = Groups::new(aggregate, 4, 0);
                let odd: Vec<u32> = (0..rows as u32).filter(|row| row % 2 == 1).collect();
                for (group, args) in [(0, &mut dense), (1, &mut scalar)] {
                    aggregate
                        .update_all(args, Sel::All(rows), groups.state(group), &mut heap)
                        .unwrap();
                    let bases = groups.bases(&vec![2 + group; odd.len()]);
                    aggregate
                        .update(args, Sel::Rows(&odd), groups.states(&bases), &mut heap)
                        .unwrap();
                }
                let bases = groups.bases(&[0, 1, 2, 3]);
                let results = self.results(checks, groups.states(&bases), &mut heap);
                assert!(
                    same(&results[0], &results[1], &all),
                    "{name}, argument {shared} shared: {:?} {:?}",
                    results[0],
                    results[1]
                );
                assert!(
                    same(&results[2], &results[3], &all),
                    "{name}, argument {shared} shared"
                );
            }
        }
    }
}

pub fn is_equal(a: &Outcome, b: &Outcome, _rows: &[usize]) -> bool {
    a == b
}

/// Rows of the special values of a type, each often enough to meet each other, and
/// random values between.
pub fn mixed<T: Copy>(
    rng: &mut StdRng,
    rows: usize,
    specials: &[T],
    random: impl Fn(&mut StdRng) -> T,
) -> Vec<T> {
    (0..rows)
        .map(|_| match rng.random_range(0..3) {
            0 => specials[rng.random_range(0..specials.len())],
            _ => random(rng),
        })
        .collect()
}

/// A loop that loads states ahead passes each row once, in order, with its own state.
#[test]
fn rows_ahead_keep_their_states() {
    for len in [0u64, 1, 23, 24, 25, 48, 100] {
        let bases: Vec<u64> = (0..len).map(|row| 1_000 * row).collect();
        // SAFETY: nobody reads or writes the states, and a hint may have any address.
        let states = unsafe { States::new(&bases, 8) };
        for is_back in [false, true] {
            let mut seen = Vec::new();
            states.each_ahead(is_back, |index, state| {
                seen.push((index, state.0 as usize));
            });
            let mut expected: Vec<(usize, usize)> = (0..len as usize)
                .map(|row| (row, 1_000 * row + 8))
                .collect();
            if is_back {
                expected.reverse();
            }
            assert_eq!(seen, expected, "{len} rows, is_back {is_back}");
        }
    }
}
