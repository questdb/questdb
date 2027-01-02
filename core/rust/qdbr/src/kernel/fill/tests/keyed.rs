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

//! The FILL with keys: every type, and every way to run it.

use super::*;
use crate::allocator::TestAllocatorState;
use crate::kernel::fill::{FillDriver, FillReader, Filling};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::{test_seed, BATCH_ROWS};
use rand::SeedableRng;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

impl Case {
    /// Fills the rows, or returns `None` after a key failed.
    pub(super) fn fill(
        &self,
        drivers: usize,
        has_threads: bool,
        rng: &mut StdRng,
        tas: &TestAllocatorState,
    ) -> KernelResult<Option<Vec<Row>>> {
        let allocator = &tas.allocator();
        let spec = self.spec(allocator)?;
        let constants = self
            .relation
            .batch(std::slice::from_ref(&self.constants), rng);
        // SAFETY: the constants are there for the call.
        let filling =
            unsafe { Filling::new(Arc::clone(&spec), &constants.descs, drivers, allocator) }?;
        constants.end();
        let mut inputs = vec![];
        for _ in 0..drivers {
            let driver = FillDriver::new(Arc::clone(&spec), allocator)?;
            inputs.push((driver, vec![]));
        }
        let rows = &self.relation.rows;
        // a batch whose columns point at no text and have no error may outlast the fill
        let is_kept = !self.types().iter().any(|ty| ty.is_variable())
            && !rows.iter().flatten().any(is_failed);
        for range in cut(rows.len(), BATCH_ROWS, rng) {
            let batch = self.relation.batch(&rows[range.clone()], rng);
            let driver = rng.random_range(0..drivers);
            inputs[driver].1.push((batch, range));
        }
        let is_failed = Mutex::new(false);
        let idle = Mutex::new(vec![]);
        for_each_driver(inputs, has_threads, |_, (mut driver, batches)| {
            for (batch, range) in batches {
                // SAFETY: the batch is there for the call.
                let progress = unsafe {
                    driver.push(&filling, &batch.descs, range.len(), range.start as u64)
                }?;
                batch.end();
                assert_eq!(progress == Progress::Failed, driver.failure().is_some());
                if progress == Progress::Failed {
                    *is_failed.lock().unwrap() = true;
                    return Ok(());
                }
            }
            filling.finish(&mut driver)?;
            idle.lock().unwrap().push(Passed(driver));
            Ok(())
        })?;
        if is_failed.into_inner().unwrap() {
            return Ok(None);
        }
        let first = rows.iter().map(|row| as_long(&row[0])).min();
        assert_eq!(filling.first_bucket(), first);
        filling.lay_grid(&self.grid())?;
        let steps = AtomicUsize::new(0);
        let step = || {
            if let Some((own, bytes)) = self.squeeze {
                let limit = match steps.fetch_add(1, Ordering::Relaxed) == own {
                    true => tas.tracker_used() + bytes,
                    false => usize::MAX,
                };
                tas.set_tracker_limit(limit);
            }
        };
        let mut idle: Vec<FillDriver> = idle
            .into_inner()
            .unwrap()
            .into_iter()
            .map(|driver| driver.0)
            .collect();
        run_rounds(
            &mut idle,
            has_threads,
            rng,
            || {
                step();
                filling.next_round(None)
            },
            |driver, task| {
                step();
                filling.merge(driver, task)
            },
        )?;
        let parts: Vec<u64> = (0..filling.parts()?).collect();
        let kept = Mutex::new(vec![]);
        let output = Mutex::new(vec![]);
        let mut readers = vec![];
        for reader in 0..drivers {
            let own: Vec<u64> = parts
                .iter()
                .copied()
                .skip(reader)
                .step_by(drivers)
                .collect();
            let symbols = self.relation.symbols();
            readers.push((FillReader::new(&spec, &symbols, allocator)?, own));
        }
        // others go on after a reader failed
        let failure = Mutex::new(None);
        let read = |reader: &mut FillReader, outputs: &mut Outputs, part| {
            step();
            reader.begin(&filling, part)?;
            let mut rows = vec![];
            loop {
                step();
                let progress = reader.next(&filling, outputs.batch())?;
                rows.extend(outputs.take());
                match progress {
                    Progress::HasOutput => (),
                    Progress::NeedsInput => return KernelResult::Ok(rows),
                    other => panic!("{other:?}"),
                }
            }
        };
        for_each_driver(readers, has_threads, |_, (mut reader, parts)| {
            let mut outputs = Outputs::new(allocator);
            for part in parts {
                match read(&mut reader, &mut outputs, part) {
                    Ok(rows) => output.lock().unwrap().push((part, rows)),
                    Err(error) => {
                        failure.lock().unwrap().get_or_insert(error);
                        break;
                    }
                }
            }
            match is_kept {
                true => kept.lock().unwrap().push(Passed(outputs)),
                false => outputs.end(),
            }
            Ok(())
        })?;
        drop((filling, idle));
        for mut outputs in kept.into_inner().unwrap() {
            outputs.0.end();
        }
        let mut output = output.into_inner().unwrap();
        output.sort_by_key(|part| part.0);
        let output = output.into_iter().flat_map(|part| part.1).collect();
        match failure.into_inner().unwrap() {
            Some(error) => {
                self.check_part(output);
                Err(error)
            }
            None => Ok(Some(output)),
        }
    }

    /// Compares rows that lie anywhere in the output.
    pub(super) fn check_part(&self, rows: Vec<Row>) {
        if self.fills.contains(&Fill::Way) {
            return self.check_ways(&rows);
        }
        let expected = self.expected().into_iter().flatten().collect();
        let expected: HashSet<Row> = self.plain(expected).into_iter().collect();
        for row in self.plain(rows) {
            assert!(expected.contains(&row), "{row:?}, {:?}", self.fills);
        }
    }

    /// Has each step of the merge and of the readers run out of memory.
    pub(super) fn breach_each_step(&mut self, rng: &mut StdRng) {
        let mut breaches = 0;
        for step in 0.. {
            let before = breaches;
            for bytes in [
                0,
                64,
                1 << rng.random_range(4..18),
                1 << rng.random_range(10..22),
            ] {
                self.squeeze = Some((step, bytes));
                let tas = TestAllocatorState::new().with_memory_tracker();
                if let Err(error) = self.fill(3, false, rng, &tas) {
                    assert!(error.is_out_of_memory(), "{}", error.message());
                    breaches += 1;
                }
                assert_eq!(tas.rss_mem_used(), 0);
            }
            // batches differ from run to run, and so does the number of steps
            if step > 20 && breaches == before {
                break;
            }
        }
        assert!(breaches > 5);
    }

    fn check_fill(&self, drivers: usize, rng: &mut StdRng) {
        let tas = TestAllocatorState::new();
        let actual = self.fill(drivers, drivers > 1, rng, &tas).unwrap().unwrap();
        assert_eq!(tas.rss_mem_used(), 0);
        let actual = self.plain(actual);
        let expected = self.expected();
        let keys = expected.iter().map(|line| line.len()).max().unwrap_or(0);
        // the keys of a batch or more have no order
        let has_order = keys < BATCH_ROWS;
        let mut from = 0;
        for (line, expected) in expected.into_iter().enumerate() {
            let mut expected = self.plain(expected);
            let to = from + expected.len();
            let mut actual = actual[from..to].to_vec();
            from = to;
            if !has_order {
                actual.sort();
                expected.sort();
            }
            for (actual, expected) in actual.iter().zip(&expected) {
                assert_eq!(actual, expected, "line {line}, {:?}", self.fills);
            }
        }
        assert_eq!(actual.len(), from);
    }
}

#[test]
fn every_key_has_a_row_in_every_bucket() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for ty in types() {
        for keys in [vec![ty], vec![ty, SqlType::INT]] {
            let mut columns: Vec<_> = keys.iter().map(|&ty| (ty, Fill::Key)).collect();
            columns.extend(random_columns(1 + columns.len(), rng));
            let groups = rng.random_range(1..30);
            let (lines, density) = (rng.random_range(1..60), rng.random_range(1..=100));
            let case = Case::new(&columns, keys.len(), groups, lines, density, rng);
            case.check_fill(rng.random_range(1..4), rng);
        }
    }
}

#[test]
fn a_bucket_of_many_keys_takes_several_batches() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [
        (SqlType::LONG, Fill::Key),
        (SqlType::LONG, Fill::Linear),
        (SqlType::VARCHAR, Fill::Previous(3)),
    ];
    for (groups, lines, density, drivers) in [
        (1_500, 20, 50, 2),
        (2_049, 10, 30, 1),
        (9_000, 12, 90, 4),
        // so many keys that several threads number them
        (40_000, 3, 80, 4),
        (30, 5_000, 70, 3),
    ] {
        Case::new(&columns, 1, groups, lines, density, rng).check_fill(drivers, rng);
    }
}

/// The grid has fewer buckets than lines where the clocks skip a day.
#[test]
fn a_bucket_is_as_long_as_the_calendar_says() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    for step in CALENDARS {
        let mut columns = vec![(SqlType::LONG, Fill::Key)];
        columns.extend(random_columns(2, rng));
        let case = Case::new(&columns, 1, 9, 120, 30, rng);
        case.on(step).check_fill(1, rng);
        let columns = [
            (SqlType::LONG, Fill::Key),
            (SqlType::LONG, Fill::Linear),
            (SqlType::VARCHAR, Fill::Previous(3)),
        ];
        // the rows take several ranges
        let case = Case::new(&columns, 1, 1_500, 30, 60, rng);
        case.on(step).check_fill(3, rng);
    }
}

/// That of their first rows, whether one thread numbers the keys or several do.
#[test]
fn keys_have_an_order_for_any_number_of_drivers() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [
        (SqlType::LONG, Fill::Key),
        (SqlType::LONG, Fill::Previous(2)),
    ];
    // so many drivers together meet more of these keys than one thread numbers
    let mut case = Case::new(&columns, 1, 2_000, 80, 90, rng);
    case.is_data_first = false;
    for drivers in [1, 64] {
        case.check_fill(drivers, rng);
    }
}

#[test]
fn a_batch_outlasts_the_fill() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [
        (SqlType::LONG, Fill::Key),
        (SqlType::SYMBOL, Fill::Key),
        (SqlType::LONG, Fill::Previous(3)),
        (SqlType::DOUBLE, Fill::Linear),
        (SqlType::INT, Fill::Constant),
    ];
    for drivers in [1, 3] {
        let mut case = Case::new(&columns, 2, 50, 100, 50, rng);
        let Relation { types, rows, .. } = &mut case.relation;
        for row in rows {
            for (cell, &ty) in row.iter_mut().zip(types.iter()) {
                if is_failed(cell) {
                    *cell = null_of(ty);
                }
            }
        }
        case.check_fill(drivers, rng);
    }
}

#[test]
fn a_fill_without_rows_is_empty() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [(SqlType::LONG, Fill::Key), (SqlType::LONG, Fill::Constant)];
    for lines in [None, Some(0), Some(100)] {
        let mut case = Case::new(&columns, 1, 0, 0, 0, rng);
        case.lines = lines;
        case.check_fill(2, rng);
    }
}

#[test]
fn a_key_that_fails_ends_the_fill() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [(SqlType::INT, Fill::Key), (SqlType::LONG, Fill::Linear)];
    for column in [0, 1] {
        let mut case = Case::new(&columns, 1, 10, 10, 100, rng);
        case.relation.rows[37][column] = failed(5);
        let tas = TestAllocatorState::new();
        assert_eq!(case.fill(1, false, rng, &tas).unwrap(), None);
    }
}

#[test]
fn a_row_between_two_buckets_is_an_error() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [(SqlType::INT, Fill::Key), (SqlType::LONG, Fill::Linear)];
    for groups in [1, 3_000] {
        let mut case = Case::new(&columns, 1, groups, 5, 100, rng);
        case.lines = None;
        let row = case.relation.rows.iter_mut().find(|row| line_of(row) == 3);
        row.unwrap()[0] = long(bucket(3) + 1);
        let tas = TestAllocatorState::new();
        let error = case.fill(1, false, rng, &tas).unwrap_err();
        let (from, to) = (bucket(3) + 1, bucket(4));
        assert_eq!(
            error.message(),
            format!("sample by fill: data row timestamp {from} precedes next bucket {to}")
        );
    }
}

#[test]
fn a_fill_keeps_to_its_memory_limit() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [
        (SqlType::VARCHAR, Fill::Key),
        (SqlType::STRING, Fill::Previous(2)),
        (SqlType::DOUBLE, Fill::Linear),
    ];
    let case = Case::new(&columns, 1, 40, 60, 50, rng);
    breach_everywhere(|tas| case.fill(2, false, rng, tas).map(|_| ()));
}

#[test]
fn a_step_that_runs_out_of_memory_ends_the_fill() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [
        (SqlType::VARCHAR, Fill::Key),
        (SqlType::STRING, Fill::Previous(2)),
        (SqlType::DOUBLE, Fill::Linear),
    ];
    // the rows take several ranges
    Case::new(&columns, 1, 40, 500, 80, rng).breach_each_step(rng);
}

/// Otherwise the tables of the drivers alone could take all memory of the query.
#[test]
fn the_tables_of_the_drivers_share_the_limit() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [
        (SqlType::LONG, Fill::Key),
        (SqlType::LONG, Fill::Previous(2)),
    ];
    let mut case = Case::new(&columns, 1, 2, 1, 100, rng);
    // an array of all keys between these would be large
    for (row, key) in case.relation.rows.iter_mut().zip([0, 1 << 16]) {
        row[1] = long(key);
    }
    let (drivers, limit) = (64, 1 << 25);
    let tas = TestAllocatorState::new().with_memory_tracker();
    tas.set_tracker_limit(limit);
    let allocator = &tas.allocator();
    let spec = case.spec(allocator).unwrap();
    let constants = case
        .relation
        .batch(std::slice::from_ref(&case.constants), rng);
    // SAFETY: the constants are there for the call.
    let filling =
        unsafe { Filling::new(Arc::clone(&spec), &constants.descs, drivers, allocator) }.unwrap();
    constants.end();
    let mut own = vec![];
    for _ in 0..drivers {
        let mut driver = FillDriver::new(Arc::clone(&spec), allocator).unwrap();
        let batch = case.relation.batch(&case.relation.rows, rng);
        // SAFETY: the batch is there for the call.
        unsafe { driver.push(&filling, &batch.descs, 2, 0) }.unwrap();
        batch.end();
        own.push(driver);
    }
    let used = tas.rss_mem_used();
    assert!(
        used <= limit / 8,
        "{drivers} drivers hold {used} of {limit}"
    );
}

/// A kept driver and reader of a keyed FILL leave nothing of the execution before in the next one.
#[test]
fn a_driver_runs_many_executions() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [
        (SqlType::LONG, Fill::Key),
        (SqlType::VARCHAR, Fill::Previous(2)),
        (SqlType::DOUBLE, Fill::Linear),
        (SqlType::LONG, Fill::Constant),
    ];
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let first = Case::new(&columns, 1, 1, 1, 100, rng);
    let spec = first.spec(allocator).unwrap();
    let mut driver = FillDriver::new(Arc::clone(&spec), allocator).unwrap();
    let mut reader = FillReader::new(&spec, &[], allocator).unwrap();
    let mut outputs = Outputs::new(allocator);
    for _ in 0..12 {
        let keys = rng.random_range(1..20);
        let lines = rng.random_range(1..40);
        let density = rng.random_range(0..=100);
        let mut case = Case::new(&columns, 1, keys, lines, density, rng);
        case.is_data_first = first.is_data_first;
        if !case.relation.rows.is_empty() && rng.random_ratio(1, 5) {
            let at = rng.random_range(0..case.relation.rows.len());
            case.relation.rows[at][1] = failed(7);
        }
        let constants = case
            .relation
            .batch(std::slice::from_ref(&case.constants), rng);
        // SAFETY: the constants are there for the call.
        let mut filling =
            unsafe { Filling::new(Arc::clone(&spec), &constants.descs, 1, allocator) }.unwrap();
        constants.end();
        let rows = &case.relation.rows;
        let mut is_failed = false;
        for range in cut(rows.len(), BATCH_ROWS, rng) {
            let batch = case.relation.batch(&rows[range.clone()], rng);
            // SAFETY: the batch is there for the call.
            let progress =
                unsafe { driver.push(&filling, &batch.descs, range.len(), range.start as u64) }
                    .unwrap();
            batch.end();
            if progress == Progress::Failed {
                is_failed = true;
                break;
            }
        }
        if !is_failed {
            filling.finish(&mut driver).unwrap();
            filling.lay_grid(&case.grid()).unwrap();
            assert_eq!(filling.next_round(Some(&mut driver)).unwrap(), 0);
            let mut actual = vec![];
            for part in 0..filling.parts().unwrap() {
                reader.begin(&filling, part).unwrap();
                loop {
                    let progress = reader.next(&filling, outputs.batch()).unwrap();
                    actual.extend(outputs.take());
                    if progress != Progress::HasOutput {
                        break;
                    }
                }
            }
            outputs.end();
            let expected: Vec<Row> = case.expected().into_iter().flatten().collect();
            assert_eq!(case.plain(actual), case.plain(expected));
        }
        driver.recycle(&mut filling);
        drop(filling);
        let excess = random_excess(rng);
        driver.renew(&mut Excess::new(excess));
        reader.renew(&mut Excess::new(excess));
    }
    drop((driver, reader, outputs, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// A kept filling, driver and reader of a keyed FILL reuse their memory on small executions
/// (including `Fill::Constant` without per-execution `ColumnReader` allocations).
#[test]
fn a_driver_that_stays_allocates_little() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [
        (SqlType::LONG, Fill::Key),
        (SqlType::VARCHAR, Fill::Previous(2)),
        (SqlType::DOUBLE, Fill::Linear),
        (SqlType::VARCHAR, Fill::Constant),
        (SqlType::LONG, Fill::Constant),
    ];
    let mut case = Case::new(&columns, 1, 5, 10, 60, rng);
    case.constants[4] = Some(b"keyed_const_val".to_vec());
    case.constants[5] = long(99);
    for row in &mut case.relation.rows {
        for (cell, &ty) in row.iter_mut().zip(case.relation.types.iter()) {
            if is_failed(cell) {
                *cell = null_of(ty);
            }
        }
    }
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let spec = case.spec(allocator).unwrap();
    let mut driver = FillDriver::new(Arc::clone(&spec), allocator).unwrap();
    let mut reader = FillReader::new(&spec, &[], allocator).unwrap();
    let mut outputs = Outputs::new(allocator);
    let init_consts = case
        .relation
        .batch(std::slice::from_ref(&case.constants), rng);
    // SAFETY: `init_consts` lives for the call.
    let mut filling =
        unsafe { Filling::new(Arc::clone(&spec), &init_consts.descs, 1, allocator) }.unwrap();
    init_consts.end();
    let expected: Vec<Row> = case.expected().into_iter().flatten().collect();
    let mut counts = vec![];
    for run in 0..4 {
        let batch_rng = &mut StdRng::seed_from_u64(1);
        let constants = case
            .relation
            .batch(std::slice::from_ref(&case.constants), batch_rng);
        let batch = case.relation.batch(&case.relation.rows, batch_rng);
        let before = tas.malloc_count() + tas.realloc_count();
        if run > 0 {
            let before_reopen = tas.malloc_count() + tas.realloc_count();
            // SAFETY: the constants are there for the call.
            unsafe { filling.reopen(&constants.descs, 1) }.unwrap();
            if run >= 2 {
                // Warm `reopen` with `Fill::Constant` (both VARCHAR and LONG) must reuse `Constants::reader`
                // and `Kept` arena with zero allocations.
                assert_eq!(tas.malloc_count() + tas.realloc_count() - before_reopen, 0);
            }
        }
        // SAFETY: the batch is there for the call.
        unsafe { driver.push(&filling, &batch.descs, case.relation.rows.len(), 0) }.unwrap();
        filling.finish(&mut driver).unwrap();
        filling.lay_grid(&case.grid()).unwrap();
        assert_eq!(filling.next_round(Some(&mut driver)).unwrap(), 0);
        let mut actual = vec![];
        for part in 0..filling.parts().unwrap() {
            reader.begin(&filling, part).unwrap();
            loop {
                let progress = reader.next(&filling, outputs.batch()).unwrap();
                actual.extend(outputs.take());
                if progress != Progress::HasOutput {
                    break;
                }
            }
        }
        assert_eq!(case.plain(actual), case.plain(expected.clone()));
        outputs.end();
        filling.recycle(Some(&mut driver));
        counts.push(tas.malloc_count() + tas.realloc_count() - before);
        constants.end();
        batch.end();
        filling.renew(&mut Excess::new(0));
        driver.renew(&mut Excess::new(0));
        reader.renew(&mut Excess::new(0));
    }
    assert!(counts[2] <= 75 && counts[2] == counts[3], "{counts:?}");
    assert_frees_the_excess(&tas, |excess| {
        let excess = &mut Excess::new(excess);
        filling.renew(excess);
        driver.renew(excess);
        reader.renew(excess);
    });
    drop((driver, reader, outputs, filling, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Fourteen keyed FILL drivers share the 1/64 array-index budget rather than collectively taking
/// ~22% of the query limit.
#[test]
fn fourteen_drivers_share_array_index_budget() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [
        (SqlType::LONG, Fill::Key),
        (SqlType::LONG, Fill::Previous(2)),
    ];
    let mut case = Case::new(&columns, 1, 2, 1, 100, rng);
    // Span that fits a single driver's 1/64 array (64K entries = 256 KiB) but exceeds each of 14
    // drivers' shared budget (4,096 entries = 16 KiB).
    for (row, key) in case.relation.rows.iter_mut().zip([0, 40_000]) {
        row[1] = long(key);
    }
    let (drivers, limit) = (14, 1 << 24);
    let tas = TestAllocatorState::new().with_memory_tracker();
    tas.set_tracker_limit(limit);
    let allocator = &tas.allocator();
    let spec = case.spec(allocator).unwrap();
    let constants = case
        .relation
        .batch(std::slice::from_ref(&case.constants), rng);
    // SAFETY: the constants are there for the call.
    let filling =
        unsafe { Filling::new(Arc::clone(&spec), &constants.descs, drivers, allocator) }.unwrap();
    constants.end();
    let mut own = vec![];
    for _ in 0..drivers {
        let mut driver = FillDriver::new(Arc::clone(&spec), allocator).unwrap();
        let batch = case.relation.batch(&case.relation.rows, rng);
        // SAFETY: the batch is there for the call.
        unsafe { driver.push(&filling, &batch.descs, 2, 0) }.unwrap();
        batch.end();
        own.push(driver);
    }
    let used = tas.rss_mem_used();
    assert!(
        used <= limit / 32,
        "{drivers} drivers hold {used} of {limit} bytes"
    );
    drop((own, filling, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// A keyed FILL spanning several ranges (> 512 KiB of rows) releases consumed ranges as parts
/// finish and enforces tight memory limits cleanly across ranges.
#[test]
fn a_multi_range_fill_frees_consumed_ranges_and_keeps_to_its_limit() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [
        (SqlType::LONG, Fill::Key),
        (SqlType::LONG, Fill::Previous(2)),
        (SqlType::DOUBLE, Fill::Linear),
    ];
    // 5 keys x 20,000 lines at 100% density = 100,000 rows (> 2.5 MiB -> >= 4 ranges).
    let mut case = Case::new(&columns, 1, 5, 20_000, 100, rng);
    case.lines = Some(20_000);
    for row in &mut case.relation.rows {
        for (cell, &ty) in row.iter_mut().zip(case.relation.types.iter()) {
            if is_failed(cell) {
                *cell = null_of(ty);
            }
        }
    }
    let tas = TestAllocatorState::new().with_memory_tracker();
    tas.set_tracker_limit(64 << 20);
    let allocator = &tas.allocator();
    let spec = case.spec(allocator).unwrap();
    let constants = case
        .relation
        .batch(std::slice::from_ref(&case.constants), rng);
    // SAFETY: the constants are there for the call.
    let filling =
        unsafe { Filling::new(Arc::clone(&spec), &constants.descs, 1, allocator) }.unwrap();
    constants.end();
    let mut driver = FillDriver::new(Arc::clone(&spec), allocator).unwrap();
    for chunk in case.relation.rows.chunks(BATCH_ROWS) {
        let batch = case.relation.batch(chunk, rng);
        // SAFETY: the batch is there for the call.
        unsafe { driver.push(&filling, &batch.descs, chunk.len(), 0) }.unwrap();
        batch.end();
    }
    filling.finish(&mut driver).unwrap();
    filling.lay_grid(&case.grid()).unwrap();
    loop {
        let tasks = filling.next_round(Some(&mut driver)).unwrap();
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            filling.merge(&mut driver, task).unwrap();
        }
    }
    let parts = filling.parts().unwrap();
    assert!(
        parts >= 4,
        "expected multiple ranges (> 512 KiB), got {parts} parts"
    );
    let mut reader = FillReader::new(&spec, &[], allocator).unwrap();
    let mut outputs = Outputs::new(allocator);
    let mut used_start = 0;
    let mut rows_out = 0;
    for part in 0..parts {
        reader.begin(&filling, part).unwrap();
        if part == 0 {
            used_start = tas.rss_mem_used();
        }
        loop {
            let progress = reader.next(&filling, outputs.batch()).unwrap();
            rows_out += outputs.take().len();
            if progress != Progress::HasOutput {
                break;
            }
        }
    }
    let used_end = tas.rss_mem_used();
    outputs.end();
    assert_eq!(rows_out, 5 * 20_000);
    assert!(
        used_end + (512 << 10) < used_start,
        "expected >= 512 KiB freed across consumed ranges: start={used_start}, end={used_end}"
    );
    drop((reader, outputs, driver, filling, spec));
    assert_eq!(tas.rss_mem_used(), 0);

    // Also verify a tight memory limit fails cleanly across multiple ranges without leaking.
    let breach = TestAllocatorState::new().with_memory_tracker();
    breach.set_tracker_limit(used_start / 2);
    let err = case.fill(2, false, rng, &breach).unwrap_err();
    assert!(err.is_out_of_memory(), "{}", err.message());
    assert_eq!(breach.rss_mem_used(), 0);
}

/// Regression test for `State::own_texts` when initial carried values are NULL (`taken() == 0`).
/// A saved snapshot in `Chain::left` must hold its `HeldTexts` across later `State::keep`
/// compaction (> 64 KiB text garbage) so out-of-order part reads never dereference freed memory.
#[test]
fn carried_texts_stay_alive_when_state_compacts_from_null_start() {
    let rng = &mut StdRng::seed_from_u64(42);
    let columns = [
        (SqlType::LONG, Fill::Key),
        (SqlType::VARCHAR, Fill::Previous(2)),
    ];
    let groups = 100u64;
    let lines = 6_000usize;
    let mut case = Case::new(&columns, 1, groups, lines, 0, rng);
    case.lines = Some(lines);
    let mut rows = Vec::with_capacity(groups as usize * (lines / 2));
    for line in 0..lines {
        if line >= 300 && line % 3 != 0 {
            // Gaps ensure every part starts by emitting carried `PREV` values from `Chain::left`.
            continue;
        }
        for group in 0..groups {
            // Leave the first 300 lines NULL so step 0 initializes `own_texts()` with `taken() == 0`,
            // while steps 1..N write 400-byte strings (~40 KiB/step) so compaction (> 64 KiB) triggers.
            let text = if line < 300 {
                None
            } else {
                let s = format!("k{group:03}-l{line:04}-{}", "x".repeat(390));
                Some(s.into_bytes())
            };
            rows.push(vec![long(bucket(line)), long(group as i64), text]);
        }
    }
    case.relation.rows = rows;
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let spec = case.spec(allocator).unwrap();
    let constants = case
        .relation
        .batch(std::slice::from_ref(&case.constants), rng);
    // SAFETY: constants live for the duration of the call.
    let filling =
        unsafe { Filling::new(Arc::clone(&spec), &constants.descs, 1, allocator) }.unwrap();
    constants.end();
    let mut driver = FillDriver::new(Arc::clone(&spec), allocator).unwrap();
    for chunk in case.relation.rows.chunks(BATCH_ROWS) {
        let batch = case.relation.batch(chunk, rng);
        // SAFETY: batch lives for the duration of the call.
        unsafe { driver.push(&filling, &batch.descs, chunk.len(), 0) }.unwrap();
        batch.end();
    }
    filling.finish(&mut driver).unwrap();
    filling.lay_grid(&case.grid()).unwrap();
    loop {
        let tasks = filling.next_round(Some(&mut driver)).unwrap();
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            filling.merge(&mut driver, task).unwrap();
        }
    }
    let parts = filling.parts().unwrap();
    assert!(
        parts >= 6,
        "expected >= 6 parts spanning multiple ranges, got {parts}"
    );
    // Read out of order: part 0 (initializes `own_texts` on all-NULL state), then jump to the
    // last part (populates `left` with earlier non-NULL states and compacts > 64 KiB of text
    // garbage), then read all skipped middle parts from `left`.
    let mut order = Vec::with_capacity(parts as usize);
    order.push(0);
    order.push(parts - 1);
    for p in 1..parts - 1 {
        order.push(p);
    }
    let mut reader = FillReader::new(&spec, &[], allocator).unwrap();
    let mut outputs = Outputs::new(allocator);
    let mut by_part: Vec<(u64, Vec<Row>)> = Vec::with_capacity(parts as usize);
    for part in order {
        reader.begin(&filling, part).unwrap();
        let mut part_rows = vec![];
        loop {
            let progress = reader.next(&filling, outputs.batch()).unwrap();
            part_rows.extend(outputs.take());
            if progress != Progress::HasOutput {
                break;
            }
        }
        by_part.push((part, part_rows));
    }
    outputs.end();
    by_part.sort_by_key(|(p, _)| *p);
    let actual = case.plain(by_part.into_iter().flat_map(|(_, r)| r).collect());
    let expected = case.plain(case.expected().into_iter().flatten().collect());
    assert_eq!(actual.len(), expected.len());
    for (i, (a, e)) in actual.iter().zip(&expected).enumerate() {
        assert_eq!(a, e, "row {i}");
    }
    drop((reader, outputs, driver, filling, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Edge cases for the specialized keyed `LINEAR` (`nexts` + `tail`) representation:
/// few dense keys, gaps at start/middle/end, all-NULL and interspersed NULLs, single-row keys,
/// multiple numeric types + `PREV`/`CONSTANT`/`NULL`/`VARCHAR`, and multi-range (> 512 KiB).
#[test]
fn linear_few_dense_keys_edge_cases() {
    let rng = &mut StdRng::seed_from_u64(test_seed());
    let columns = [
        (SqlType::LONG, Fill::Key),
        (SqlType::BYTE, Fill::Linear),
        (SqlType::SHORT, Fill::Linear),
        (SqlType::INT, Fill::Linear),
        (SqlType::LONG, Fill::Linear),
        (SqlType::FLOAT, Fill::Linear),
        (SqlType::DOUBLE, Fill::Linear),
        (SqlType::VARCHAR, Fill::Previous(8)),
        (SqlType::INT, Fill::Constant),
        (SqlType::DOUBLE, Fill::Null),
    ];
    for (groups, lines, density, drivers) in [
        (1, 50, 100, 1),
        (10, 80, 100, 1),
        (10, 80, 70, 4),
        (10, 80, 15, 2),
        (50, 200, 95, 1),
        (25, 1_500, 85, 3),
    ] {
        let mut case = Case::new(&columns, 1, groups, lines, density, rng);
        case.lines = Some(lines + 4);
        // Include a single-row key and an all-NULL key among the groups.
        if groups >= 3 {
            let mut kept_one = false;
            case.relation.rows.retain_mut(|row| {
                let k = as_long(&row[1]);
                if k == 0 {
                    if kept_one {
                        return false;
                    }
                    kept_one = true;
                } else if k == 1 {
                    for (cell, &ty) in row[2..].iter_mut().zip(&case.relation.types[2..]) {
                        *cell = null_of(ty);
                    }
                }
                true
            });
        }
        for row in &mut case.relation.rows {
            for (cell, &ty) in row.iter_mut().zip(&case.relation.types) {
                if is_failed(cell) {
                    *cell = null_of(ty);
                }
            }
        }
        case.check_fill(drivers, rng);
    }
}

/// Separate allocators for `Filling`, `FillDriver`, and `FillReader` never cross-leak or leave
/// dangling references after dropping `Filling`, both on normal multi-range runs and on OOM
/// inside `Orderer::end`.
#[test]
fn cross_allocator_filling_driver_reader_and_orderer_oom() {
    use rand::seq::SliceRandom;

    let rng = &mut StdRng::seed_from_u64(31);
    let columns = [
        (SqlType::LONG, Fill::Key),
        (SqlType::DOUBLE, Fill::Linear),
        (SqlType::VARCHAR, Fill::Previous(3)),
    ];
    // Part 1 case: >= 3 parts so reading out of order exercises BOTH `step < *next` (`State::copy_in`)
    // and `step >= *next` across distinct `tas_fill` and `tas_reader` allocators.
    let mut big_case = Case::new(&columns, 1, 60, 1_800, 35, rng);
    big_case.lines = Some(1_804);
    for row in &mut big_case.relation.rows {
        for (cell, &ty) in row.iter_mut().zip(&big_case.relation.types) {
            if is_failed(cell) {
                *cell = null_of(ty);
            }
        }
    }
    let big_expected: Vec<Row> = big_case.expected().into_iter().flatten().collect();

    // Part 2/3 case: shuffled rows force `Orderer::sort` -> `order.rs:479` -> `Orderer::end`.
    let mut case = Case::new(&columns, 1, 20, 400, 75, rng);
    case.lines = Some(404);
    for row in &mut case.relation.rows {
        for (cell, &ty) in row.iter_mut().zip(&case.relation.types) {
            if is_failed(cell) {
                *cell = null_of(ty);
            }
        }
    }
    let expected: Vec<Row> = case.expected().into_iter().flatten().collect();
    let mut shuffled_rows = case.relation.rows.clone();
    shuffled_rows.shuffle(rng);

    let tas_plan = TestAllocatorState::new();
    let tas_driver = TestAllocatorState::new();
    let tas_reader = TestAllocatorState::new();
    let spec = case.spec(&tas_plan.allocator()).unwrap();
    let mut driver = FillDriver::new(Arc::clone(&spec), &tas_driver.allocator()).unwrap();
    let mut reader = FillReader::new(&spec, &[], &tas_reader.allocator()).unwrap();
    let mut outputs = Outputs::new(&tas_reader.allocator());

    // 1. Multi-part out-of-order run across separate `tas_fill` and `tas_reader`: drop `Filling`
    //    while `driver` & `reader` stay kept (`renew(0)`).
    {
        let tas_fill = TestAllocatorState::new();
        let fill_alloc = tas_fill.allocator();
        let constants = big_case
            .relation
            .batch(std::slice::from_ref(&big_case.constants), rng);
        // SAFETY: `constants` lives for the call.
        let mut filling =
            unsafe { Filling::new(Arc::clone(&spec), &constants.descs, 1, &fill_alloc) }.unwrap();
        constants.end();
        for (idx, chunk) in big_case.relation.rows.chunks(BATCH_ROWS).enumerate() {
            let batch = big_case.relation.batch(chunk, rng);
            // SAFETY: `batch` lives for the call.
            unsafe {
                driver.push(
                    &filling,
                    &batch.descs,
                    chunk.len(),
                    (idx * BATCH_ROWS) as u64,
                )
            }
            .unwrap();
            batch.end();
        }
        filling.finish(&mut driver).unwrap();
        filling.lay_grid(&big_case.grid()).unwrap();
        loop {
            let tasks = filling.next_round(Some(&mut driver)).unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                filling.merge(&mut driver, task).unwrap();
            }
        }
        let parts = filling.parts().unwrap();
        assert!(parts >= 3, "expected >= 3 parts, got {parts}");
        let mut order = vec![0, parts - 1];
        order.extend(1..parts - 1);
        let mut by_part = vec![];
        for part in order {
            reader.begin(&filling, part).unwrap();
            let mut part_rows = vec![];
            loop {
                let p = reader.next(&filling, outputs.batch()).unwrap();
                part_rows.extend(outputs.take());
                if p != Progress::HasOutput {
                    break;
                }
            }
            by_part.push((part, part_rows));
        }
        outputs.end();
        by_part.sort_by_key(|(p, _)| *p);
        let actual: Vec<Row> = by_part.into_iter().flat_map(|(_, r)| r).collect();
        assert_eq!(big_case.plain(actual), big_case.plain(big_expected));
        filling.recycle(Some(&mut driver));
        drop(filling);
        driver.renew(&mut Excess::new(0));
        reader.renew(&mut Excess::new(0));
        assert_eq!(tas_fill.rss_mem_used(), 0);
    }

    // 2. Full OOM sweep across `Merge::new`, `Orderer::sort`, and `Orderer::end` (after
    //    `order.rs:479`): advance `headroom` through every distinct OOM breach until `Ok(())`,
    //    verifying 0 leaked bytes on `tas_fill` after every failing iteration.
    let number_after = |msg: &str, start: &str| -> usize {
        let rest = msg.split(start).nth(1).unwrap();
        let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
        digits.parse().unwrap()
    };
    let mut headroom = 0usize;
    let mut oom_steps = 0usize;
    loop {
        let tas_fill = TestAllocatorState::new().with_memory_tracker();
        let fill_alloc = tas_fill.allocator();
        let constants = case
            .relation
            .batch(std::slice::from_ref(&case.constants), rng);
        // SAFETY: `constants` lives for the call.
        let mut filling =
            unsafe { Filling::new(Arc::clone(&spec), &constants.descs, 1, &fill_alloc) }.unwrap();
        constants.end();
        for (idx, chunk) in shuffled_rows.chunks(BATCH_ROWS).enumerate() {
            let batch = case.relation.batch(chunk, rng);
            // SAFETY: `batch` lives for the call.
            unsafe {
                driver.push(
                    &filling,
                    &batch.descs,
                    chunk.len(),
                    (idx * BATCH_ROWS) as u64,
                )
            }
            .unwrap();
            batch.end();
        }
        filling.finish(&mut driver).unwrap();
        filling.lay_grid(&case.grid()).unwrap();
        let base_used = tas_fill.tracker_used();
        tas_fill.set_tracker_limit(base_used.saturating_add(headroom));
        let merge_res = (|| -> KernelResult<()> {
            loop {
                let tasks = filling.next_round(Some(&mut driver))?;
                if tasks == 0 {
                    break;
                }
                for task in 0..tasks {
                    filling.merge(&mut driver, task)?;
                }
            }
            Ok(())
        })();
        tas_fill.set_tracker_limit(usize::MAX);
        filling.recycle(Some(&mut driver));
        drop(filling);
        driver.renew(&mut Excess::new(0));
        reader.renew(&mut Excess::new(0));
        assert_eq!(
            tas_fill.rss_mem_used(),
            0,
            "filling allocator leaked bytes after headroom={headroom}"
        );
        match merge_res {
            Ok(()) => break,
            Err(err) => {
                assert!(err.is_out_of_memory(), "{}", err.message());
                oom_steps += 1;
                let needed =
                    number_after(err.message(), "used=") + number_after(err.message(), "size=");
                let next_headroom = needed.saturating_sub(base_used);
                assert!(
                    next_headroom > headroom,
                    "headroom stalled at {headroom} (needed={needed}, base={base_used})"
                );
                headroom = next_headroom;
            }
        }
    }
    assert!(
        oom_steps >= 5,
        "expected multiple distinct OOM steps through Orderer::sort/end, got {oom_steps}"
    );

    // 3. Subsequent clean execution on the kept `driver` and `reader` must produce exact rows.
    let tas_fill2 = TestAllocatorState::new();
    let constants = case
        .relation
        .batch(std::slice::from_ref(&case.constants), rng);
    // SAFETY: `constants` lives for the call.
    let filling2 = unsafe {
        Filling::new(
            Arc::clone(&spec),
            &constants.descs,
            1,
            &tas_fill2.allocator(),
        )
    }
    .unwrap();
    constants.end();
    for (idx, chunk) in case.relation.rows.chunks(BATCH_ROWS).enumerate() {
        let batch = case.relation.batch(chunk, rng);
        // SAFETY: `batch` lives for the call.
        unsafe {
            driver.push(
                &filling2,
                &batch.descs,
                chunk.len(),
                (idx * BATCH_ROWS) as u64,
            )
        }
        .unwrap();
        batch.end();
    }
    filling2.finish(&mut driver).unwrap();
    filling2.lay_grid(&case.grid()).unwrap();
    loop {
        let tasks = filling2.next_round(Some(&mut driver)).unwrap();
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            filling2.merge(&mut driver, task).unwrap();
        }
    }
    let mut actual2 = vec![];
    for part in 0..filling2.parts().unwrap() {
        reader.begin(&filling2, part).unwrap();
        loop {
            let p = reader.next(&filling2, outputs.batch()).unwrap();
            actual2.extend(outputs.take());
            if p != Progress::HasOutput {
                break;
            }
        }
    }
    outputs.end();
    assert_eq!(case.plain(actual2), case.plain(expected));
    drop((filling2, driver, reader, outputs, spec));
    assert_eq!(tas_fill2.rss_mem_used(), 0);
    assert_eq!(tas_driver.rss_mem_used(), 0);
    assert_eq!(tas_reader.rss_mem_used(), 0);
    assert_eq!(tas_plan.rss_mem_used(), 0);
}

/// Keyed `LINEAR` extreme values (`CHAR`, `NaN`/`±Inf`/`-0.0`, `INT`/`LONG` min/max, negative
/// `TIMESTAMP_NANO` spanning > `i64::MAX`), duplicate buckets in `!is_data_first`, failed cells
/// across multi-range `tail`, and batch > `BATCH_ROWS` error row offset.
#[test]
fn linear_extreme_values_and_errors_across_tail() {
    let rng = &mut StdRng::seed_from_u64(37);
    let columns = [
        (SqlType::LONG, Fill::Key),
        (SqlType::CHAR, Fill::Linear),
        (SqlType::INT, Fill::Linear),
        (SqlType::LONG, Fill::Linear),
        (SqlType::FLOAT, Fill::Linear),
        (SqlType::DOUBLE, Fill::Linear),
    ];
    let mut case = Case::new(&columns, 1, 4, 8, 0, rng);
    case.lines = Some(8);
    let ch = |c: u16| Some(c.to_le_bytes().to_vec());
    let i32c = |v: i32| Some(v.to_le_bytes().to_vec());
    let f32c = |v: f32| Some(v.to_le_bytes().to_vec());
    let f64c = |v: f64| Some(v.to_le_bytes().to_vec());
    case.relation.rows = vec![
        // key 0: normal + extreme integers & CHAR (0 == NULL) + -0.0
        vec![
            long(bucket(0)),
            long(0),
            ch(b'A' as u16),
            i32c(i32::MIN + 1),
            long(i64::MIN + 1),
            f32c(-0.0),
            f64c(-0.0),
        ],
        vec![
            long(bucket(4)),
            long(0),
            ch(b'E' as u16),
            i32c(i32::MAX),
            long(i64::MAX),
            f32c(10.0),
            f64c(100.0),
        ],
        // key 1: NULL CHAR ('\0'), INT_NULL, LONG_NULL, NaN
        vec![
            long(bucket(0)),
            long(1),
            ch(0),
            i32c(i32::MIN),
            long(i64::MIN),
            f32c(f32::NAN),
            f64c(f64::NAN),
        ],
        vec![
            long(bucket(3)),
            long(1),
            ch(b'Z' as u16),
            i32c(10),
            long(20),
            f32c(1.0),
            f64c(2.0),
        ],
        // key 2: +/-Infinity
        vec![
            long(bucket(0)),
            long(2),
            ch(b'a' as u16),
            i32c(-100),
            long(-1_000),
            f32c(f32::NEG_INFINITY),
            f64c(f64::INFINITY),
        ],
        vec![
            long(bucket(6)),
            long(2),
            ch(b'g' as u16),
            i32c(100),
            long(1_000),
            f32c(f32::INFINITY),
            f64c(f64::NEG_INFINITY),
        ],
    ];
    case.check_fill(1, rng);
    case.check_fill(2, rng);

    // Negative TIMESTAMP_NANO spanning > i64::MAX (tests i128 delta math in `weigh_into`).
    {
        let tas = TestAllocatorState::new();
        let alloc = &tas.allocator();
        let mut nano_case = Case::new(
            &[(SqlType::LONG, Fill::Key), (SqlType::DOUBLE, Fill::Linear)],
            1,
            1,
            3,
            0,
            rng,
        );
        nano_case.step = Step::NanoHours;
        nano_case.relation.types[0] = SqlType::TIMESTAMP_NANO;
        // Stride = 5e12 ms = 5e18 ns: bucket 0 = -5e18, bucket 1 = 0, bucket 2 = +5e18 (x2 - x1 = 1e19 > i64::MAX!)
        let stride_ns = 5_000_000_000_000_000_000i64;
        nano_case.relation.rows = vec![
            vec![long(-stride_ns), long(1), f64c(10.0)],
            vec![long(stride_ns), long(1), f64c(30.0)],
        ];
        let spec = nano_case.spec(alloc).unwrap();
        let consts = nano_case
            .relation
            .batch(std::slice::from_ref(&nano_case.constants), rng);
        // SAFETY: `consts` lives for the call.
        let filling = unsafe { Filling::new(Arc::clone(&spec), &consts.descs, 1, alloc) }.unwrap();
        consts.end();
        let mut driver = FillDriver::new(Arc::clone(&spec), alloc).unwrap();
        let batch = nano_case.relation.batch(&nano_case.relation.rows, rng);
        // SAFETY: `batch` lives for the call.
        unsafe { driver.push(&filling, &batch.descs, 2, 0) }.unwrap();
        batch.end();
        filling.finish(&mut driver).unwrap();
        let grid = GridSpec {
            is_nano: true,
            origin: -stride_ns,
            first: -stride_ns,
            end: stride_ns + 1,
            unit: b'T',
            stride: 5_000_000_000_000,
            clock: Clock::Ahead(0),
        };
        filling.lay_grid(&grid).unwrap();
        assert_eq!(filling.next_round(Some(&mut driver)).unwrap(), 0);
        let mut reader = FillReader::new(&spec, &[], alloc).unwrap();
        let mut outputs = Outputs::new(alloc);
        reader.begin(&filling, 0).unwrap();
        let _ = reader.next(&filling, outputs.batch()).unwrap();
        let out = outputs.take();
        outputs.end();
        assert_eq!(out.len(), 3);
        let mid = as_double(SqlType::DOUBLE, &out[1][2]);
        assert!(
            (mid - 20.0).abs() < 1e-6,
            "expected midpoint 20.0 across >i64::MAX span, got {mid}"
        );
        drop((reader, outputs, driver, filling, spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // Duplicate bucket timestamps for same key must error in BOTH `is_data_first = false` and `true`.
    for is_data_first in [false, true] {
        let mut dup = Case::new(
            &[
                (SqlType::LONG, Fill::Key),
                (SqlType::LONG, Fill::Previous(2)),
            ],
            1,
            2,
            4,
            0,
            rng,
        );
        dup.is_data_first = is_data_first;
        dup.lines = Some(4);
        dup.relation.rows = vec![
            vec![long(bucket(0)), long(0), long(10)],
            vec![long(bucket(0)), long(0), long(20)],
            vec![long(bucket(0)), long(1), long(30)],
        ];
        let tas = TestAllocatorState::new();
        let err = dup.fill(1, false, rng, &tas).unwrap_err();
        assert!(
            err.message().contains("twice in the bucket"),
            "is_data_first={is_data_first}: {}",
            err.message()
        );
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // Failed cells in `LINEAR` across multi-range `tail` (spanning multiple ranges).
    {
        let mut fail_case = Case::new(
            &[
                (SqlType::LONG, Fill::Key),
                (SqlType::DOUBLE, Fill::Linear),
                (SqlType::LONG, Fill::Previous(3)),
            ],
            1,
            20,
            600,
            60,
            rng,
        );
        fail_case.lines = Some(604);
        for at in (5..fail_case.relation.rows.len()).step_by(97) {
            fail_case.relation.rows[at][2] = failed((at % 17) as i32 + 1);
            fail_case.relation.rows[at][3] = failed((at % 13) as i32 + 1);
        }
        fail_case.check_fill(2, rng);
    }

    // Batch > BATCH_ROWS failing in a key column at `first > 0` reports `first + error.row`.
    {
        let tas = TestAllocatorState::new();
        let alloc = &tas.allocator();
        let mut big_fail = Case::new(
            &[
                (SqlType::LONG, Fill::Key),
                (SqlType::LONG, Fill::Previous(2)),
            ],
            1,
            1,
            BATCH_ROWS + 50,
            0,
            rng,
        );
        let fail_row = BATCH_ROWS + 17;
        big_fail.relation.rows = (0..BATCH_ROWS + 50)
            .map(|i| {
                let k = if i == fail_row {
                    failed(42)
                } else {
                    long(i as i64)
                };
                vec![long(bucket(i)), k, long(i as i64)]
            })
            .collect();
        let spec = big_fail.spec(alloc).unwrap();
        let consts = big_fail
            .relation
            .batch(std::slice::from_ref(&big_fail.constants), rng);
        // SAFETY: `consts` lives for the call.
        let filling = unsafe { Filling::new(Arc::clone(&spec), &consts.descs, 1, alloc) }.unwrap();
        consts.end();
        let mut driver = FillDriver::new(Arc::clone(&spec), alloc).unwrap();
        let batch = big_fail.relation.batch(&big_fail.relation.rows, rng);
        // SAFETY: `batch` lives for the call.
        let progress =
            unsafe { driver.push(&filling, &batch.descs, big_fail.relation.rows.len(), 0) }
                .unwrap();
        batch.end();
        assert_eq!(progress, Progress::Failed);
        let err = driver.failure().expect("expected key failure");
        assert_eq!((err.row as usize, err.position), (fail_row, 42));
        drop((driver, filling, spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

/// `State::own_texts` compaction from NULL across `STRING`, `BINARY`, `ARRAY`, and `""` `VARCHAR`.
#[test]
fn own_texts_compaction_from_null_all_varlen_types() {
    let rng = &mut StdRng::seed_from_u64(43);
    let columns = [
        (SqlType::LONG, Fill::Key),
        (SqlType::VARCHAR, Fill::Previous(2)),
        (SqlType::STRING, Fill::Previous(3)),
        (SqlType::BINARY, Fill::Previous(4)),
        (SqlType::double_array(1), Fill::Previous(5)),
    ];
    let groups = 80u64;
    let lines = 2_400usize;
    let mut case = Case::new(&columns, 1, groups, lines, 0, rng);
    case.lines = Some(lines);
    let mut rows = Vec::new();
    for line in 0..lines {
        if line >= 120 && line % 3 != 0 {
            continue;
        }
        for group in 0..groups {
            if line < 120 {
                rows.push(vec![
                    long(bucket(line)),
                    long(group as i64),
                    None,
                    None,
                    None,
                    None,
                ]);
            } else {
                let vc = if line % 6 == 0 {
                    Some(Vec::new()) // empty "" VARCHAR
                } else {
                    Some(format!("v{group:02}-{line:04}-{}", "a".repeat(200)).into_bytes())
                };
                let utf16: Vec<u8> = format!("s{group:02}-{line:04}-{}", "b".repeat(120))
                    .encode_utf16()
                    .flat_map(u16::to_le_bytes)
                    .collect();
                let bin = vec![(group as u8).wrapping_add(line as u8); 200];
                // 1D DOUBLE array with 4 elements: 4-byte shape (len=4) + 4-byte pad + 32 bytes data
                let mut arr = Vec::with_capacity(40);
                arr.extend_from_slice(&4u32.to_le_bytes());
                arr.extend_from_slice(&0u32.to_le_bytes());
                for j in 0..4 {
                    arr.extend_from_slice(&((line + j) as f64).to_le_bytes());
                }
                rows.push(vec![
                    long(bucket(line)),
                    long(group as i64),
                    vc,
                    Some(utf16),
                    Some(bin),
                    Some(arr),
                ]);
            }
        }
    }
    case.relation.rows = rows;
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let spec = case.spec(allocator).unwrap();
    let consts = case
        .relation
        .batch(std::slice::from_ref(&case.constants), rng);
    // SAFETY: `consts` lives for the call.
    let filling = unsafe { Filling::new(Arc::clone(&spec), &consts.descs, 1, allocator) }.unwrap();
    consts.end();
    let mut driver = FillDriver::new(Arc::clone(&spec), allocator).unwrap();
    for (idx, chunk) in case.relation.rows.chunks(BATCH_ROWS).enumerate() {
        let batch = case.relation.batch(chunk, rng);
        // SAFETY: `batch` lives for the call.
        unsafe {
            driver.push(
                &filling,
                &batch.descs,
                chunk.len(),
                (idx * BATCH_ROWS) as u64,
            )
        }
        .unwrap();
        batch.end();
    }
    filling.finish(&mut driver).unwrap();
    filling.lay_grid(&case.grid()).unwrap();
    loop {
        let tasks = filling.next_round(Some(&mut driver)).unwrap();
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            filling.merge(&mut driver, task).unwrap();
        }
    }
    let parts = filling.parts().unwrap();
    assert!(parts >= 4, "expected >= 4 parts, got {parts}");
    let mut reader = FillReader::new(&spec, &[], allocator).unwrap();
    let mut outputs = Outputs::new(allocator);
    let mut by_part = vec![];
    // Read out of order: part 0, last part (compacting from NULL start), then middle parts.
    let mut order = vec![0, parts - 1];
    order.extend(1..parts - 1);
    for part in order {
        reader.begin(&filling, part).unwrap();
        let mut part_rows = vec![];
        loop {
            let p = reader.next(&filling, outputs.batch()).unwrap();
            part_rows.extend(outputs.take());
            if p != Progress::HasOutput {
                break;
            }
        }
        by_part.push((part, part_rows));
    }
    outputs.end();
    by_part.sort_by_key(|(p, _)| *p);
    let actual = case.plain(by_part.into_iter().flat_map(|(_, r)| r).collect());
    let expected = case.plain(case.expected().into_iter().flatten().collect());
    assert_eq!(actual, expected);
    drop((reader, outputs, driver, filling, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn keyed_fill_preserves_i64_max_single_and_multi_key_rows() {
    let rng = &mut StdRng::seed_from_u64(0x7FFF_F111);
    for is_nano in [false, true] {
        let ts_ty = if is_nano {
            SqlType::TIMESTAMP_NANO
        } else {
            SqlType::TIMESTAMP_MICRO
        };
        let unit = if is_nano { b'n' } else { b'U' };

        // 1. Single row at `i64::MAX` (`ALIGN TO FIRST OBSERVATION`) must emit 1 row, not 0.
        for keys in [1usize, 2] {
            let tas = TestAllocatorState::new();
            let alloc = &tas.allocator();
            let mut case = Case::new(
                &[
                    (SqlType::LONG, Fill::Key),
                    (SqlType::LONG, Fill::Previous(2)),
                ],
                1,
                keys as u64,
                1,
                0,
                rng,
            );
            case.relation.types[0] = ts_ty;
            case.relation.rows = (0..keys as i64)
                .map(|k| vec![long(i64::MAX), long(k), long(100 + k)])
                .collect();
            let spec = case.spec(alloc).unwrap();
            let consts = case
                .relation
                .batch(std::slice::from_ref(&case.constants), rng);
            let filling =
                unsafe { Filling::new(Arc::clone(&spec), &consts.descs, 1, alloc) }.unwrap();
            consts.end();
            let mut driver = FillDriver::new(Arc::clone(&spec), alloc).unwrap();
            let batch = case.relation.batch(&case.relation.rows, rng);
            unsafe { driver.push(&filling, &batch.descs, case.relation.rows.len(), 0) }.unwrap();
            batch.end();
            filling.finish(&mut driver).unwrap();
            assert_eq!(filling.first_bucket(), Some(i64::MAX));
            let grid = GridSpec {
                is_nano,
                unit,
                stride: 1,
                clock: Clock::Ahead(0),
                origin: i64::MIN,
                first: i64::MAX,
                end: i64::MAX,
            };
            filling.lay_grid(&grid).unwrap();
            loop {
                let tasks = filling.next_round(Some(&mut driver)).unwrap();
                if tasks == 0 {
                    break;
                }
                for task in 0..tasks {
                    filling.merge(&mut driver, task).unwrap();
                }
            }
            let parts = filling.parts().unwrap();
            assert_eq!(parts, 1);
            let mut reader = FillReader::new(&spec, &[], alloc).unwrap();
            let mut outputs = Outputs::new(alloc);
            let mut out = vec![];
            for part in 0..parts {
                reader.begin(&filling, part).unwrap();
                loop {
                    let p = reader.next(&filling, outputs.batch()).unwrap();
                    out.extend(outputs.take());
                    if p != Progress::HasOutput {
                        break;
                    }
                }
            }
            outputs.end();
            assert_eq!(out.len(), keys, "is_nano={is_nano} keys={keys}");
            for row in &out {
                assert_eq!(row[0], long(i64::MAX));
            }
            drop((reader, outputs, driver, filling, spec));
            assert_eq!(tas.rss_mem_used(), 0);
        }

        // 2. Multi-bucket range ending at `i64::MAX` with 2 keys and a gap before `i64::MAX`.
        {
            let tas = TestAllocatorState::new();
            let alloc = &tas.allocator();
            let mut case = Case::new(
                &[
                    (SqlType::LONG, Fill::Key),
                    (SqlType::LONG, Fill::Previous(2)),
                ],
                1,
                2,
                3,
                0,
                rng,
            );
            case.relation.types[0] = ts_ty;
            case.relation.rows = vec![
                vec![long(i64::MAX - 2), long(0), long(10)],
                vec![long(i64::MAX - 2), long(1), long(20)],
                vec![long(i64::MAX), long(0), long(30)],
            ];
            let spec = case.spec(alloc).unwrap();
            let consts = case
                .relation
                .batch(std::slice::from_ref(&case.constants), rng);
            let filling =
                unsafe { Filling::new(Arc::clone(&spec), &consts.descs, 1, alloc) }.unwrap();
            consts.end();
            let mut driver = FillDriver::new(Arc::clone(&spec), alloc).unwrap();
            let batch = case.relation.batch(&case.relation.rows, rng);
            unsafe { driver.push(&filling, &batch.descs, case.relation.rows.len(), 0) }.unwrap();
            batch.end();
            filling.finish(&mut driver).unwrap();
            let grid = GridSpec {
                is_nano,
                unit,
                stride: 1,
                clock: Clock::Ahead(0),
                origin: i64::MIN,
                first: i64::MAX - 2,
                end: i64::MAX,
            };
            filling.lay_grid(&grid).unwrap();
            loop {
                let tasks = filling.next_round(Some(&mut driver)).unwrap();
                if tasks == 0 {
                    break;
                }
                for task in 0..tasks {
                    filling.merge(&mut driver, task).unwrap();
                }
            }
            let parts = filling.parts().unwrap();
            let mut reader = FillReader::new(&spec, &[], alloc).unwrap();
            let mut outputs = Outputs::new(alloc);
            let mut out = vec![];
            for part in 0..parts {
                reader.begin(&filling, part).unwrap();
                loop {
                    let p = reader.next(&filling, outputs.batch()).unwrap();
                    out.extend(outputs.take());
                    if p != Progress::HasOutput {
                        break;
                    }
                }
            }
            outputs.end();
            // 3 buckets (`i64::MAX - 2`, `i64::MAX - 1`, `i64::MAX`) x 2 keys = 6 rows.
            assert_eq!(out.len(), 6, "is_nano={is_nano}");
            assert_eq!(out[4][0], long(i64::MAX));
            assert_eq!(out[5][0], long(i64::MAX));
            drop((reader, outputs, driver, filling, spec));
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }
}

#[test]
fn unordered_keyed_fill_orders_i64_max_keys_by_first_token() {
    let rng = &mut StdRng::seed_from_u64(0x7FFF_F222);
    for is_nano in [false, true] {
        let ts_ty = if is_nano {
            SqlType::TIMESTAMP_NANO
        } else {
            SqlType::TIMESTAMP_MICRO
        };
        let unit = if is_nano { b'n' } else { b'U' };

        // 1. Single unordered driver: key 200 arrives first with token 10, then key 100 arrives
        //    with token 0 in bucket `i64::MAX`. Key 100 must sort before key 200.
        {
            let tas = TestAllocatorState::new();
            let alloc = &tas.allocator();
            let mut case = Case::new(
                &[
                    (SqlType::LONG, Fill::Key),
                    (SqlType::LONG, Fill::Previous(2)),
                ],
                1,
                2,
                1,
                0,
                rng,
            );
            case.is_data_first = false;
            case.relation.types[0] = ts_ty;
            let spec = case.spec(alloc).unwrap();
            let consts = case
                .relation
                .batch(std::slice::from_ref(&case.constants), rng);
            // SAFETY: `consts` lives for the call.
            let filling =
                unsafe { Filling::new(Arc::clone(&spec), &consts.descs, 1, alloc) }.unwrap();
            consts.end();
            let mut driver = FillDriver::new(Arc::clone(&spec), alloc).unwrap();
            let batch_late = case
                .relation
                .batch(&[vec![long(i64::MAX), long(200), long(2)]], rng);
            // SAFETY: `batch_late` lives for the call.
            unsafe { driver.push(&filling, &batch_late.descs, 1, 10) }.unwrap();
            batch_late.end();
            let batch_early = case
                .relation
                .batch(&[vec![long(i64::MAX), long(100), long(1)]], rng);
            // SAFETY: `batch_early` lives for the call.
            unsafe { driver.push(&filling, &batch_early.descs, 1, 0) }.unwrap();
            batch_early.end();
            filling.finish(&mut driver).unwrap();
            assert_eq!(filling.first_bucket(), Some(i64::MAX));
            let grid = GridSpec {
                is_nano,
                unit,
                stride: 1,
                clock: Clock::Ahead(0),
                origin: i64::MIN,
                first: i64::MAX,
                end: i64::MAX,
            };
            filling.lay_grid(&grid).unwrap();
            loop {
                let tasks = filling.next_round(Some(&mut driver)).unwrap();
                if tasks == 0 {
                    break;
                }
                for task in 0..tasks {
                    filling.merge(&mut driver, task).unwrap();
                }
            }
            let parts = filling.parts().unwrap();
            let mut reader = FillReader::new(&spec, &[], alloc).unwrap();
            let mut outputs = Outputs::new(alloc);
            let mut out = vec![];
            for part in 0..parts {
                reader.begin(&filling, part).unwrap();
                loop {
                    let p = reader.next(&filling, outputs.batch()).unwrap();
                    out.extend(outputs.take());
                    if p != Progress::HasOutput {
                        break;
                    }
                }
            }
            outputs.end();
            assert_eq!(
                out,
                vec![
                    vec![long(i64::MAX), long(100), long(1)],
                    vec![long(i64::MAX), long(200), long(2)],
                ],
                "is_nano={is_nano}"
            );
            drop((reader, outputs, driver, filling, spec));
            assert_eq!(tas.rss_mem_used(), 0);
        }

        // 2. Multi-driver fill where driver 0 becomes unordered while seeing key 20's only row
        //    at `(i64::MAX, token 1)` and driver 1 sees key 40 at `(i64::MAX, token 3)`.
        //    Exact deterministic key order across both buckets must be `[10, 20, 30, 40]`.
        {
            let tas = TestAllocatorState::new();
            let alloc = &tas.allocator();
            let mut case = Case::new(
                &[
                    (SqlType::LONG, Fill::Key),
                    (SqlType::LONG, Fill::Previous(2)),
                ],
                1,
                4,
                2,
                0,
                rng,
            );
            case.is_data_first = false;
            case.relation.types[0] = ts_ty;
            let spec = case.spec(alloc).unwrap();
            let consts = case
                .relation
                .batch(std::slice::from_ref(&case.constants), rng);
            // SAFETY: `consts` lives for the call.
            let filling =
                unsafe { Filling::new(Arc::clone(&spec), &consts.descs, 2, alloc) }.unwrap();
            consts.end();
            let mut d0 = FillDriver::new(Arc::clone(&spec), alloc).unwrap();
            let mut d1 = FillDriver::new(Arc::clone(&spec), alloc).unwrap();

            // Driver 0: push token 2 first, then tokens 0..2 so driver 0 switches to unordered.
            let b0_late = case
                .relation
                .batch(&[vec![long(i64::MAX), long(30), long(300)]], rng);
            // SAFETY: `b0_late` lives for the call.
            unsafe { d0.push(&filling, &b0_late.descs, 1, 2) }.unwrap();
            b0_late.end();
            let b0_early = case.relation.batch(
                &[
                    vec![long(i64::MAX - 1), long(10), long(100)],
                    vec![long(i64::MAX), long(20), long(200)],
                ],
                rng,
            );
            // SAFETY: `b0_early` lives for the call.
            unsafe { d0.push(&filling, &b0_early.descs, 2, 0) }.unwrap();
            b0_early.end();
            filling.finish(&mut d0).unwrap();

            // Driver 1: ordered push at `(i64::MAX, token 3)`.
            let b1 = case
                .relation
                .batch(&[vec![long(i64::MAX), long(40), long(400)]], rng);
            // SAFETY: `b1` lives for the call.
            unsafe { d1.push(&filling, &b1.descs, 1, 3) }.unwrap();
            b1.end();
            filling.finish(&mut d1).unwrap();

            assert_eq!(filling.first_bucket(), Some(i64::MAX - 1));
            let grid = GridSpec {
                is_nano,
                unit,
                stride: 1,
                clock: Clock::Ahead(0),
                origin: i64::MIN,
                first: i64::MAX - 1,
                end: i64::MAX,
            };
            filling.lay_grid(&grid).unwrap();
            let mut drivers = [d0, d1];
            loop {
                let tasks = filling.next_round(None).unwrap();
                if tasks == 0 {
                    break;
                }
                for task in 0..tasks {
                    filling
                        .merge(&mut drivers[task % drivers.len()], task)
                        .unwrap();
                }
            }
            let parts = filling.parts().unwrap();
            let mut reader = FillReader::new(&spec, &[], alloc).unwrap();
            let mut outputs = Outputs::new(alloc);
            let mut out = vec![];
            for part in 0..parts {
                reader.begin(&filling, part).unwrap();
                loop {
                    let p = reader.next(&filling, outputs.batch()).unwrap();
                    out.extend(outputs.take());
                    if p != Progress::HasOutput {
                        break;
                    }
                }
            }
            outputs.end();
            let null_long = null_of(SqlType::LONG);
            assert_eq!(
                out,
                vec![
                    vec![long(i64::MAX - 1), long(10), long(100)],
                    vec![long(i64::MAX - 1), long(20), null_long.clone()],
                    vec![long(i64::MAX - 1), long(30), null_long.clone()],
                    vec![long(i64::MAX - 1), long(40), null_long],
                    vec![long(i64::MAX), long(10), long(100)],
                    vec![long(i64::MAX), long(20), long(200)],
                    vec![long(i64::MAX), long(30), long(300)],
                    vec![long(i64::MAX), long(40), long(400)],
                ],
                "is_nano={is_nano}"
            );
            drop((reader, outputs, drivers, filling, spec));
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }
}
