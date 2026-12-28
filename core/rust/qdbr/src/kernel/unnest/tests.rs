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

//! UNNEST of arrays against a model that walks the rows. For JSON arrays see [`json`].

use super::*;
use crate::allocator::TestAllocatorState;
use crate::kernel::expr::tests::layouts::{Column, Shaped};
use crate::kernel::fixtures::{breach_everywhere, cell_error, long, Outputs, Row};
use crate::kernel::test_seed;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

mod json;

/// The lists of the rows, one after the other, a column with the number of each row, and the
/// cells of the lists that failed.
struct Case {
    rows: usize,
    dims: Vec<usize>,
    lists: Vec<Vec<Shaped>>,
    failed: Vec<(usize, usize)>,
    has_ordinality: bool,
    is_from_tail: bool,
}

/// A row of the output, or the error of one.
#[derive(Debug, PartialEq)]
enum Out {
    Row(Row),
    Failed(i32),
}

impl Case {
    fn random(rows: usize, longest: usize, rng: &mut StdRng) -> Self {
        let dims: Vec<usize> = (0..rng.random_range(1..4))
            .map(|_| rng.random_range(1..=2))
            .collect();
        let mut list = |dims: usize| -> Vec<Shaped> {
            let row = |_| {
                if rng.random_range(0..5) == 0 {
                    return None;
                }
                let length = match rng.random_range(0..4) {
                    0 => 0,
                    1 => rng.random_range(0..=longest),
                    _ => rng.random_range(0..=3),
                };
                let mut shape = vec![length as i32];
                if dims == 2 {
                    shape.push(rng.random_range(1..=3));
                }
                let count = shape.iter().product::<i32>();
                let values = (0..count).map(|_| rng.random_range(-9..9) as f64 / 4.0);
                Some((shape, values.collect()))
            };
            (0..rows).map(row).collect()
        };
        let lists = dims.iter().map(|&dims| list(dims)).collect();
        Self {
            rows,
            dims,
            lists,
            failed: vec![],
            has_ordinality: rng.random(),
            is_from_tail: false,
        }
    }

    fn types(&self) -> impl Iterator<Item = SqlType> + '_ {
        let dims = self.dims.iter();
        dims.map(|&dims| SqlType::DOUBLE.with_array_dims(dims))
    }

    /// The rows of the output as the model has them.
    fn expected(&self) -> Vec<Out> {
        let mut out = vec![];
        let failed: Vec<usize> = self.failed.iter().map(|&(row, _)| row).collect();
        let error = |row: usize| Out::Failed(row as i32);
        let mut rows = 0..self.rows;
        if self.is_from_tail {
            if let Some(&last) = failed.iter().max() {
                out.push(error(last));
                rows = last + 1..self.rows;
            }
        }
        for row in rows {
            if failed.contains(&row) {
                out.push(error(row));
                break;
            }
            let length = |list: &Vec<Shaped>| match &list[row] {
                Some((shape, values)) if !values.is_empty() => shape[0] as usize,
                _ => 0,
            };
            for element in 0..self.lists.iter().map(length).max().unwrap() {
                let mut cells = vec![long(row as i64)];
                for (list, dims) in self.lists.iter().zip(&self.dims) {
                    let value = list[row].as_ref().filter(|_| element < length(list));
                    let part = value.map(|(shape, values)| {
                        // an array has its length before its elements
                        let length = (*dims == 2).then(|| shape[1] as i64);
                        let size = length.unwrap_or(1) as usize;
                        let mut cell: Vec<u8> =
                            length.map_or(vec![], |length| length.to_le_bytes().to_vec());
                        let part = values[element * size..][..size].iter();
                        cell.extend(part.flat_map(|value| value.to_le_bytes()));
                        cell
                    });
                    cells.push(match dims {
                        1 => part.or(Some(f64::NAN.to_le_bytes().to_vec())),
                        _ => part,
                    });
                }
                if self.has_ordinality {
                    cells.push(long(element as i64 + 1));
                }
                out.push(Out::Row(cells));
            }
        }
        out
    }

    /// The output of the operator, whose batches have at most as many rows as `limit` returns.
    fn run(
        &self,
        unnest: &mut Unnest,
        outputs: &mut Outputs,
        rng: &mut StdRng,
        mut limit: impl FnMut(&mut StdRng) -> usize,
    ) -> KernelResult<Vec<Out>> {
        // the physical rows are in another order than those of the batch, for half of the inputs
        let mut index: Vec<i32> = (0..self.rows as i32).collect();
        let is_reversed = rng.random();
        if is_reversed {
            index.reverse();
        }
        let physical = |list: &Vec<Shaped>| -> Vec<Shaped> {
            index
                .iter()
                .map(|&row| list[row as usize].clone())
                .collect()
        };
        let numbers: Vec<_> = index.iter().map(|&row| long(row as i64)).collect();
        let mut memory = vec![Column::fixed(SqlType::LONG, &numbers)];
        for (list, ty) in self.lists.iter().zip(self.types()) {
            memory.push(Column::shaped_arrays(&physical(list), ty));
        }
        let mut errors = vec![vec![]; memory.len()];
        for &(row, list) in &self.failed {
            let place = index[row] as u32;
            errors[list + 1].push(CellError { row: place, ..cell_error(row as i32) });
        }
        let mut descs = vec![];
        for (column, errors) in memory.iter().zip(&mut errors) {
            errors.sort_by_key(|error| error.row);
            let mut desc = column.desc();
            if is_reversed {
                desc.index = index.as_ptr() as u64;
            }
            (desc.errors, desc.error_count) = (errors.as_ptr() as u64, errors.len() as u64);
            descs.push(desc);
        }
        // SAFETY: the columns stay until the end of the call.
        unsafe { unnest.begin(&descs, self.rows, self.is_from_tail) }?;
        let mut out = vec![];
        loop {
            let limit = limit(rng);
            let progress = unnest.next(outputs.batch(), limit)?;
            let failure = outputs.batch().failure().map(|failure| failure.position);
            let rows = outputs.take();
            assert!(rows.len() <= limit.clamp(1, BATCH_ROWS));
            assert_eq!(progress == Progress::Failed, failure.is_some());
            assert!(progress != Progress::HasOutput || !rows.is_empty());
            out.extend(rows.into_iter().map(Out::Row));
            out.extend(failure.map(Out::Failed));
            let is_done = match progress {
                Progress::NeedsInput => true,
                Progress::Failed => !self.is_from_tail,
                _ => false,
            };
            if is_done {
                outputs.end();
                return Ok(out);
            }
        }
    }

    fn unnest(&self, allocator: &QdbAllocator) -> KernelResult<Unnest> {
        let types = self.types().zip(1..);
        let lists: Vec<_> = types
            .map(|(ty, column)| ListSpec::Array { column, ty })
            .collect();
        Unnest::new(1, &lists, self.has_ordinality, allocator)
    }

    fn check(&self, rng: &mut StdRng, limit: impl FnMut(&mut StdRng) -> usize) {
        let tas = TestAllocatorState::new();
        let mut unnest = self.unnest(&tas.allocator()).unwrap();
        let mut outputs = Outputs::new(&tas.allocator());
        let out = self.run(&mut unnest, &mut outputs, rng, limit).unwrap();
        assert_eq!(out, self.expected());
        drop((unnest, outputs));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn every_row_goes_out_with_each_of_its_elements() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for case in 0..200 {
        let rows = [0, 1, 2, 50, 700][case % 5];
        let longest = [0, 1, 5, 40, 3_000][rng.random_range(0..5)];
        let longest = if rows > 50 { longest.min(40) } else { longest };
        Case::random(rows, longest, rng).check(rng, |rng| match rng.random_range(0..4) {
            0 => rng.random_range(0..20),
            1 => usize::MAX,
            _ => BATCH_ROWS,
        });
    }
}

#[test]
fn the_error_of_a_list_comes_between_the_rows_around_it() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for case in 0..200 {
        let rows = rng.random_range(1..60);
        let mut one = Case::random(rows, 20, rng);
        for _ in 0..rng.random_range(1..4) {
            let cell = (
                rng.random_range(0..rows),
                rng.random_range(0..one.lists.len()),
            );
            if !one.failed.contains(&cell) {
                one.failed.push(cell);
            }
        }
        one.is_from_tail = case % 2 == 0;
        one.check(rng, |rng| rng.random_range(1..30));
    }
}

#[test]
fn an_operator_reads_one_batch_after_the_other() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let mut one = Case::random(300, 30, rng);
    let tas = TestAllocatorState::new();
    let mut unnest = one.unnest(&tas.allocator()).unwrap();
    let mut outputs = Outputs::new(&tas.allocator());
    let mut run = |one: &Case, rng: &mut StdRng| {
        let out = one.run(&mut unnest, &mut outputs, rng, |_| BATCH_ROWS);
        assert_eq!(out.unwrap(), one.expected());
    };
    run(&one, rng);
    // the rows behind an error are no longer there for the next batch
    one.failed.push((7, 0));
    run(&one, rng);
    one.failed.clear();
    run(&one, rng);
    one.rows = 3;
    one.lists.iter_mut().for_each(|list| list.truncate(3));
    run(&one, rng);
}

/// The operator and its reader take their memory from different allocators and swap lists. None that
/// stays keeps those of the other.
#[test]
fn a_renewed_operator_keeps_its_own_memory() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let one = Case::random(300, 30, rng);
    let [own, of_reader] = [(); 2].map(|_| TestAllocatorState::new());
    let mut unnest = one.unnest(&own.allocator()).unwrap();
    let mut execute = |excess: usize| {
        let mut outputs = Outputs::new(&of_reader.allocator());
        let out = one.run(&mut unnest, &mut outputs, rng, |_| BATCH_ROWS);
        assert_eq!(out.unwrap(), one.expected());
        unnest.renew(&mut Excess::new(excess));
        drop(outputs);
        assert_eq!(of_reader.rss_mem_used(), 0);
        own.rss_mem_used()
    };
    let kept = execute(0);
    assert_eq!(execute(0), kept);
    assert!(execute(usize::MAX) < kept);
    assert_eq!(execute(0), kept);
}

#[test]
fn a_batch_past_the_memory_limit_fails() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let mut one = Case::random(100, 3_000, rng);
    one.failed.push((99, 0));
    let seed = rng.random();
    breach_everywhere(|tas| {
        let mut unnest = one.unnest(&tas.allocator())?;
        let mut outputs = Outputs::new(&tas.allocator());
        let rng = &mut StdRng::seed_from_u64(seed);
        let out = one.run(&mut unnest, &mut outputs, rng, |_| BATCH_ROWS)?;
        assert_eq!(out, one.expected());
        Ok(())
    });
}

#[test]
fn an_unknown_column_or_type_is_an_error() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let of = |ty| Unnest::new(0, &[ListSpec::Array { column: 0, ty }], false, allocator);
    for ty in [SqlType::DOUBLE, SqlType::VARCHAR] {
        assert!(of(ty).is_err());
    }
    let mut unnest = of(SqlType::DOUBLE.with_array_dims(1)).unwrap();
    // SAFETY: there is no column.
    let result = unsafe { unnest.begin(&[], 1, false) };
    assert_eq!(result.unwrap_err().message(), "no such column");
}

#[test]
fn begin_failure_and_oom_leave_unnest_cleanly_reset() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    let allocator = &tas.allocator();
    let ty = SqlType::DOUBLE.with_array_dims(1);
    let mut unnest =
        Unnest::new(1, &[ListSpec::Array { column: 1, ty }], false, allocator).unwrap();
    let mut outputs = Outputs::new(allocator);

    // Start a real batch and consume only 1 element so internal cursors (row, end, element) are non-zero.
    let numbers = [long(1), long(2)];
    let arrays: Vec<Shaped> = vec![
        Some((vec![3], vec![1.0, 2.0, 3.0])),
        Some((vec![2], vec![4.0, 5.0])),
    ];
    let memory = [
        Column::fixed(SqlType::LONG, &numbers),
        Column::shaped_arrays(&arrays, ty),
    ];
    let descs: Vec<_> = memory.iter().map(Column::desc).collect();
    // SAFETY: memory outlives begin/next.
    unsafe { unnest.begin(&descs, 2, false) }.unwrap();
    assert_eq!(
        unnest.next(outputs.batch(), 1).unwrap(),
        Progress::HasOutput
    );
    assert_eq!(outputs.take().len(), 1);

    // Case 1: begin fails due to missing column; next() must immediately report NeedsInput, never stale state.
    // SAFETY: empty descriptors fail immediately.
    assert!(unsafe { unnest.begin(&[], 2, false) }.is_err());
    assert_eq!(
        unnest.next(outputs.batch(), BATCH_ROWS).unwrap(),
        Progress::NeedsInput
    );
    assert!(outputs.take().is_empty());

    // Case 2: begin fails under OOM during measure(); next() must report NeedsInput and recovery works.
    let big_len = 500;
    let big_numbers: Vec<_> = (0..big_len as i64).map(long).collect();
    let big_arrays: Vec<Shaped> = (0..big_len)
        .map(|_| Some((vec![2], vec![1.0, 2.0])))
        .collect();
    let big_mem = [
        Column::fixed(SqlType::LONG, &big_numbers),
        Column::shaped_arrays(&big_arrays, ty),
    ];
    let big_descs: Vec<_> = big_mem.iter().map(Column::desc).collect();
    tas.set_tracker_limit(tas.rss_mem_used() + 64);
    // SAFETY: big_mem lives across the call.
    let err = unsafe { unnest.begin(&big_descs, big_len, false) }.unwrap_err();
    assert!(err.is_out_of_memory(), "unexpected: {}", err.message());
    tas.set_tracker_limit(1 << 24);
    assert_eq!(
        unnest.next(outputs.batch(), BATCH_ROWS).unwrap(),
        Progress::NeedsInput
    );
    assert!(outputs.take().is_empty());

    // Subsequent valid begin succeeds cleanly.
    // SAFETY: memory is still alive.
    unsafe { unnest.begin(&descs, 2, false) }.unwrap();
    let mut total = 0;
    loop {
        let p = unnest.next(outputs.batch(), BATCH_ROWS).unwrap();
        total += outputs.take().len();
        if p == Progress::NeedsInput {
            outputs.end();
            break;
        }
    }
    assert_eq!(total, 5);
    drop((unnest, outputs));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn empty_inner_2d_array_yields_zero_rows_and_pads_with_null_when_zipped() {
    let rng = &mut StdRng::seed_from_u64(23);
    // Standalone [3, 0] 2D array matches QuestDB LEGACY ArrayUnnestSource: isEmpty() -> 0 rows.
    let standalone = Case {
        rows: 2,
        dims: vec![2],
        lists: vec![vec![
            Some((vec![3, 0], vec![])),
            Some((vec![2, 1], vec![7.5, 8.5])),
        ]],
        failed: vec![],
        has_ordinality: true,
        is_from_tail: false,
    };
    assert_eq!(standalone.expected().len(), 2);
    standalone.check(rng, |_| BATCH_ROWS);

    // Zipped [3, 0] 2D array with 1D array [1.0, 2.0]: emits 2 rows with NULL for the [3, 0] column.
    let zipped = Case {
        rows: 1,
        dims: vec![2, 1],
        lists: vec![
            vec![Some((vec![3, 0], vec![]))],
            vec![Some((vec![2], vec![1.0, 2.0]))],
        ],
        failed: vec![],
        has_ordinality: true,
        is_from_tail: false,
    };
    let expected = zipped.expected();
    assert_eq!(expected.len(), 2);
    assert_eq!(
        expected[0],
        Out::Row(vec![
            long(0),
            None,
            Some(1.0f64.to_le_bytes().to_vec()),
            long(1),
        ])
    );
    zipped.check(rng, |_| BATCH_ROWS);
}
