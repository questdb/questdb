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

//! The hash join: every kind, key type and way to run it.

use super::*;
use crate::allocator::QdbAllocator;
use crate::kernel::hash::hash_word;
use crate::kernel::join::{
    index::Index, Build, BuildDriver, BuildReader, Deferred, Extension, JoinSpec, KeyColumn,
    NumberedReader, PairColumn, ProbeDriver, ResidualReads, SpecParts,
};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::ColumnReader;
use crate::kernel::simd::Tier;
use crate::kernel::test_seed;
use rand::SeedableRng;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Arc, Mutex};

/// A join and its inputs.
pub(super) struct HashCase {
    pub kind: JoinKind,
    pub keys: Vec<KeyColumn>,
    pub probe: Relation,
    pub build: Relation,
    /// The build columns that the table keeps, and those of them in the output.
    pub stored: Vec<u32>,
    pub output: Vec<u32>,
    /// How many of the last ones the join may leave to a [`NumberedReader`], if it numbers its
    /// rows.
    pub deferred: Option<usize>,
    pub numbers_near_keys: bool,
    pub residual: Option<Residual>,
    pub extension: Extension,
    pub is_marked: bool,
    pub is_counting: bool,
    /// Whether the table keeps the rows with the extremes of what the residual compares.
    pub has_extremes: bool,
}

/// How a test runs a join.
#[derive(Copy, Clone, Debug)]
pub(super) struct Way {
    pub drivers: usize,
    /// How many of them collect rows of the build side.
    pub collectors: usize,
    pub has_threads: bool,
    pub expected_rows: u64,
    /// The parts in which both inputs come, by the key.
    pub parts: usize,
    /// The top bits of the join's own hash that make the parts, or 0 for another hash.
    pub prior_bits: u32,
    /// Whether the memory of the texts of the build side lasts.
    pub is_lasting: bool,
    /// Whether the join evaluates the residual, or its caller.
    pub has_state: bool,
    /// The rows with which the consumer has enough. Once it has them, it asks for as many again.
    pub wanted: usize,
    /// Whether others observe the tests of a caller that evaluates the residual. It hands over no
    /// more rows of the probing side at once than the consumer wants.
    pub is_observed: bool,
    /// Whether the probing side comes in batches of random lengths, or in full ones.
    pub is_cut: bool,
    /// Whether each driver and each build but the first is one that an execution left, and the
    /// whole runs twice.
    pub is_renewed: bool,
}

impl Way {
    pub const SERIAL: Self = Self {
        drivers: 1,
        collectors: usize::MAX,
        has_threads: false,
        expected_rows: 0,
        parts: 1,
        prior_bits: 0,
        is_lasting: false,
        has_state: true,
        wanted: usize::MAX,
        is_observed: false,
        is_cut: true,
        is_renewed: false,
    };
}

/// What an observer of the tests knows of the probing row that it saw last.
#[derive(Debug, Default)]
struct LastTest {
    row: Option<usize>,
    /// How many of its pairs passed, and whether the last one did.
    passed: usize,
    has_passed: bool,
}

impl LastTest {
    /// Notes the tests of pairs with `rows`, which count from `first`, of which `passing` passed.
    fn add(&mut self, first: usize, rows: &[u32], passing: &[u32]) {
        let row = rows.last().map(|&row| first + row as usize);
        if self.row != row {
            *self = Self { row, ..Self::default() };
        }
        let is_own = |&&at: &&u32| Some(first + rows[at as usize] as usize) == row;
        self.passed += passing.iter().filter(is_own).count();
        self.has_passed = passing
            .last()
            .is_some_and(|&at| at as usize + 1 == rows.len());
    }

    /// Expects no test behind the last row that the consumer wanted: that of the probing row `row`
    /// which came out as its number `count`.
    fn check(&self, row: usize, count: usize) {
        let is_last = self.passed == 0 || self.has_passed && self.passed == count;
        let is_needed = self.row < Some(row) || self.row == Some(row) && is_last;
        assert!(is_needed, "{self:?}: {row}, {count}");
    }
}

impl HashCase {
    pub fn spec(&self, allocator: &QdbAllocator) -> KernelResult<Arc<JoinSpec, QdbAllocator>> {
        let own = self.stored.iter();
        let stored: Vec<_> = own.map(|&at| (at, self.build.types[at as usize])).collect();
        let index = |at: usize| {
            let mut stored = self.stored.iter();
            stored.position(|&own| own as usize == at).unwrap() as u32
        };
        let columns: Option<Vec<PairColumn>> = self.residual.map(|residual| {
            let probe = residual.probe.map(|at| PairColumn::Probe(at as u32));
            let build = residual.build.map(|at| PairColumn::Build(index(at)));
            probe.into_iter().chain(build).collect()
        });
        let compared = self.residual.and_then(|residual| residual.build);
        let first = self.output.len() - self.deferred.unwrap_or(0);
        let (output, deferred) = self.output.split_at(first);
        let spec = JoinSpec::new(
            SpecParts {
                kind: self.kind,
                keys: &self.keys,
                stored: &stored,
                output,
                deferred: self.deferred.map(|_| Deferred {
                    columns: deferred,
                    numbers_near_keys: self.numbers_near_keys,
                }),
                residual: columns.as_deref(),
                extension: self.extension,
                is_marked: self.is_marked,
                is_counting: self.is_counting,
                extremes: compared.filter(|_| self.has_extremes).map(index),
            },
            allocator,
        )?;
        Ok(Arc::try_new_in(spec, allocator.clone())?)
    }

    fn cells_of_key<'a>(&'a self, row: &'a Row, is_build: bool) -> impl Iterator<Item = &'a Cell> {
        self.keys
            .iter()
            .map(move |key| &row[if is_build { key.build } else { key.probe } as usize])
    }

    /// The values of the key of a row in the types of the key, or `None` for a key that
    /// equals none.
    fn key_of(&self, row: &Row, is_build: bool) -> Option<Vec<Cell>> {
        let types = if is_build {
            &self.build.types
        } else {
            &self.probe.types
        };
        let mut cells = self
            .cells_of_key(row, is_build)
            .cloned()
            .collect::<Vec<_>>();
        for (key, cell) in self.keys.iter().zip(&mut cells) {
            let column = if is_build { key.build } else { key.probe };
            let is_finer = key.ty == SqlType::TIMESTAMP_MICRO && types[column as usize] != key.ty;
            let nanos = if is_finer { as_long(cell) } else { None };
            if let Some(nanos) = nanos.filter(|&nanos| nanos != i64::MIN) {
                if nanos % 1_000 != 0 {
                    return None;
                }
                *cell = long(nanos / 1_000);
            }
            if !key.is_null_equal && is_null(key.ty, cell) {
                return None;
            }
            if let Some(bytes) = cell.as_mut() {
                match key.ty.tag() {
                    tag::FLOAT => {
                        let v = f32::from_le_bytes(bytes[..].try_into().unwrap());
                        let c = if v.is_nan() {
                            f32::NAN
                        } else if v == 0.0 {
                            0.0f32
                        } else {
                            v
                        };
                        bytes.copy_from_slice(&c.to_le_bytes());
                    }
                    tag::DOUBLE => {
                        let v = f64::from_le_bytes(bytes[..].try_into().unwrap());
                        let c = if v.is_nan() {
                            f64::NAN
                        } else if v == 0.0 {
                            0.0f64
                        } else {
                            v
                        };
                        bytes.copy_from_slice(&c.to_le_bytes());
                    }
                    _ => {}
                }
            }
        }
        Some(cells)
    }

    /// The rows of a side by the part of their key.
    fn parts(&self, is_build: bool, way: Way) -> Vec<Vec<usize>> {
        let rows = if is_build {
            &self.build.rows
        } else {
            &self.probe.rows
        };
        let count = way.parts << way.prior_bits;
        let mut parts = vec![vec![]; count];
        for (at, row) in rows.iter().enumerate() {
            if way.prior_bits > 0 {
                // the key is a LONG
                let key = self.cells_of_key(row, is_build).next().unwrap();
                let hash = hash_word(u64::from_le_bytes(
                    key.as_ref().unwrap()[..].try_into().unwrap(),
                ));
                parts[(hash >> (64 - way.prior_bits)) as usize].push(at);
                continue;
            }
            let mut hasher = DefaultHasher::new();
            self.key_of(row, is_build).hash(&mut hasher);
            parts[hasher.finish() as usize % count].push(at);
        }
        parts
    }

    pub fn run(
        &self,
        way: Way,
        rng: &mut StdRng,
        tas: &TestAllocatorState,
    ) -> KernelResult<Returned> {
        let allocator = &tas.allocator();
        let spec = self.spec(allocator)?;
        let mut returned = Mutex::new(Returned::default());
        let mut last: Option<Build> = None;
        let mut builders = vec![];
        let mut probers = vec![];
        for _ in 0..way.drivers {
            builders.push(BuildDriver::new(Arc::clone(&spec), allocator)?);
            probers.push(ProbeDriver::new(Arc::clone(&spec), allocator)?);
        }
        let build_parts = self.parts(true, way);
        let probe_parts = self.parts(false, way);
        let parts = build_parts.iter().zip(&probe_parts).enumerate();
        let executions = if way.is_renewed { 2 } else { 1 };
        for (part, (build_rows, probe_rows)) in std::iter::repeat_n(parts, executions).flatten() {
            if part == 0 {
                returned = Mutex::default();
            }
            let build = match last.take() {
                Some(mut build) => {
                    let excess = [0, 1, 5_000, usize::MAX][rng.random_range(0..4)];
                    let mut excess = Excess::new(excess);
                    build.renew(way.expected_rows, &mut excess)?;
                    for driver in &mut builders {
                        driver.renew(&mut build, &mut excess);
                    }
                    for driver in &mut probers {
                        driver.renew(&mut excess);
                    }
                    build
                }
                None => {
                    let (rows, bits) = (way.expected_rows, way.prior_bits);
                    Build::new(Arc::clone(&spec), rows, bits, allocator)?
                }
            };
            self.build(&build, &mut builders, build_rows, way, rng)?;
            if self.deferred.is_some() && rng.random_range(0..3) == 0 {
                build.drop_row_numbers()?;
                assert_eq!(build.row_numbers()?, None);
            }
            let is_failed = self.probe(
                &spec,
                &build,
                &mut probers,
                probe_rows,
                way,
                rng,
                allocator,
                &returned,
            )?;
            if is_failed {
                returned.lock().unwrap().is_failed = true;
                break;
            }
            if self.marks_build() {
                self.read_build(&spec, &build, way, allocator, &returned)?;
            }
            last = way.is_renewed.then_some(build);
        }
        Ok(returned.into_inner().unwrap())
    }

    /// The build rows that the table keeps.
    pub fn kept_rows(&self, way: Way, rng: &mut StdRng) -> usize {
        self.build_alone(way, rng).1
    }

    /// Builds the table, and returns the number of tasks of each round and of the rows kept.
    pub fn build_alone(&self, way: Way, rng: &mut StdRng) -> (Vec<usize>, usize) {
        self.with_build(way, rng, |rounds, build| {
            let runs = build.table().unwrap().runs.iter();
            (rounds, runs.map(|run| run.rows).sum())
        })
    }

    /// See [`Build::row_numbers`], whether the table finds its rows by the distance of their
    /// keys, and [`Build::has_unique_keys`].
    pub fn row_numbers(&self, way: Way, rng: &mut StdRng) -> (Option<u32>, bool, bool) {
        self.with_build(way, rng, |_, build| {
            let is_near = matches!(build.table().unwrap().index, Index::Ordered(_));
            let numbers = build.row_numbers().unwrap();
            (numbers, is_near, build.has_unique_keys().unwrap())
        })
    }

    /// Calls `read` with the number of tasks of each round of the build, and the table.
    pub fn with_build<T>(
        &self,
        way: Way,
        rng: &mut StdRng,
        read: impl FnOnce(Vec<usize>, &Build) -> T,
    ) -> T {
        let tas = TestAllocatorState::new();
        self.try_build(way, rng, &tas, read).unwrap()
    }

    /// As [`HashCase::with_build`], with the memory of `tas`.
    pub fn try_build<T>(
        &self,
        way: Way,
        rng: &mut StdRng,
        tas: &TestAllocatorState,
        read: impl FnOnce(Vec<usize>, &Build) -> T,
    ) -> KernelResult<T> {
        let allocator = &tas.allocator();
        let spec = self.spec(allocator)?;
        let mut drivers = vec![];
        for _ in 0..way.drivers {
            drivers.push(BuildDriver::new(Arc::clone(&spec), allocator)?);
        }
        let build = Build::new(Arc::clone(&spec), way.expected_rows, 0, allocator)?;
        let rows: Vec<usize> = (0..self.build.rows.len()).collect();
        let rounds = self.build(&build, &mut drivers, &rows, way, rng)?;
        Ok(read(rounds, &build))
    }

    /// Takes the rows of `outputs`, with the values of the columns that the join left out in
    /// their places, and without the number that tells them. The output of the build side
    /// follows `before` other columns. The reader has all columns of the output.
    fn take_rows(
        &self,
        reader: &mut NumberedReader,
        build: &Build,
        before: usize,
        outputs: &mut Outputs,
    ) -> KernelResult<Vec<Row>> {
        let is_empty = outputs.batch().rows() == 0;
        let Some(deferred) = self.deferred.filter(|_| !is_empty) else {
            return Ok(outputs.take());
        };
        let number = before + self.output.len();
        let has_numbers = build.row_numbers()?.is_some();
        if has_numbers {
            // SAFETY: the texts of the build side are still there.
            unsafe { reader.read(build, outputs.batch(), number) }?;
        }
        let null = |&at: &u32| null_of(self.build.types[self.stored[at as usize] as usize]);
        let nulls: Row = self.output.iter().map(null).collect();
        let first = self.output.len() - deferred;
        let mut rows = outputs.take();
        for row in &mut rows {
            if has_numbers {
                let values = row.split_off(row.len() - self.output.len());
                assert_eq!(row[before..before + first], values[..first]);
                assert_eq!(row[before + first..number], nulls[first..]);
                row.splice(before..number, values);
            }
            let is_null = row.remove(number) == null_of(SqlType::INT);
            assert_eq!(is_null, !has_numbers);
        }
        Ok(rows)
    }

    fn marks_build(&self) -> bool {
        matches!(
            self.kind,
            JoinKind::Pairs { keeps_build: true, .. } | JoinKind::BuildSemi | JoinKind::BuildAnti
        )
    }

    fn pick(relation: &Relation, rows: &[usize], range: Range<usize>, rng: &mut StdRng) -> Batch {
        let rows = rows[range].iter().map(|&at| relation.rows[at].clone());
        relation.batch(&rows.collect::<Vec<_>>(), rng)
    }

    fn build(
        &self,
        build: &Build,
        drivers: &mut [BuildDriver],
        rows: &[usize],
        way: Way,
        rng: &mut StdRng,
    ) -> KernelResult<Vec<usize>> {
        let mut batches: Vec<Vec<(Batch, usize)>> = drivers.iter().map(|_| vec![]).collect();
        for range in cut(rows.len(), 5_000, rng) {
            let len = range.len();
            let driver = rng.random_range(0..drivers.len().min(way.collectors));
            batches[driver].push((Self::pick(&self.build, rows, range, rng), len));
        }
        let lasting = vec![way.is_lasting as u8; self.build.types.len()];
        let kept = Mutex::new(vec![]);
        let inputs = drivers.iter_mut().zip(batches).collect();
        for_each_driver(inputs, way.has_threads, |_, (driver, batches)| {
            if batches.is_empty() {
                // the engine makes a driver for its first rows
                return Ok(());
            }
            for (batch, rows) in batches {
                // SAFETY: the batch is there for the call, and with `lasting` for longer.
                let is_kept =
                    unsafe { driver.push(build.partitioning(), &batch.descs, rows, &lasting) }?;
                assert!(is_kept);
                if way.is_lasting {
                    kept.lock().unwrap().push(Passed(batch));
                } else {
                    batch.end();
                }
            }
            build.finish(driver)
        })?;
        let count = drivers.len();
        let rounds = run_rounds(
            drivers,
            way.has_threads,
            rng,
            // SAFETY: the dictionaries of the relation last.
            || unsafe { build.next_round(&self.build.symbols(), count) },
            |driver, task| build.merge(driver, task),
        )?;
        // the texts of a build whose memory lasts are read until the end of the test
        std::mem::forget(kept);
        Ok(rounds)
    }

    #[allow(clippy::too_many_arguments)]
    fn probe(
        &self,
        spec: &Arc<JoinSpec, QdbAllocator>,
        build: &Build,
        drivers: &mut [ProbeDriver],
        rows: &[usize],
        way: Way,
        rng: &mut StdRng,
        allocator: &QdbAllocator,
        returned: &Mutex<Returned>,
    ) -> KernelResult<bool> {
        // the tests of a state have no observer
        let is_observed = way.is_observed && !way.has_state;
        let most = if is_observed {
            way.wanted.clamp(1, BATCH_ROWS)
        } else {
            BATCH_ROWS
        };
        let mut batches: Vec<Vec<(Batch, Range<usize>)>> = drivers.iter().map(|_| vec![]).collect();
        let ranges = if way.is_cut {
            cut(rows.len(), most, rng)
        } else {
            let starts = (0..rows.len()).step_by(most);
            let ranges = starts.map(|start| start..(start + most).min(rows.len()));
            ranges.collect()
        };
        for range in ranges {
            let driver = rng.random_range(0..drivers.len());
            let mut batch = Self::pick(&self.probe, rows, range.clone(), rng);
            batch.add_row_ids(range.clone(), rng);
            batches[driver].push((batch, range));
        }
        let is_failed = Mutex::new(false);
        let inputs = drivers.iter_mut().zip(batches).collect();
        for_each_driver(inputs, way.has_threads, |_, (driver, batches)| {
            let residual = self.residual.filter(|_| way.has_state);
            // the memory of the residual is not that of the join
            let own = TestAllocatorState::new();
            let mut state = residual.and_then(|residual| residual.state(&own));
            if is_observed {
                driver.limit_tests();
            }
            let is_checked = is_observed && matches!(self.kind, JoinKind::Pairs { .. });
            let mut outputs = Outputs::new(allocator);
            let mut reader = NumberedReader::new(Arc::clone(spec), &self.output, allocator)?;
            for (batch, range) in batches {
                // the row of the last output
                let mut last = range.start as i64;
                // how many rows it has brought, and those that the consumer wants yet
                let (mut count, mut left) = (0, way.wanted);
                let mut last_test = LastTest::default();
                // SAFETY: the batch outlives its probe.
                unsafe { driver.begin(build, &batch.descs, range.len()) }?;
                loop {
                    // SAFETY: as above, in this block.
                    let progress =
                        unsafe { driver.next(build, state.as_mut(), left, outputs.batch()) }?;
                    if progress == Progress::Evaluate {
                        // it waits for the test
                        let again = unsafe { driver.next(build, None, left, outputs.batch()) }?;
                        assert_eq!((again, outputs.batch().rows()), (Progress::Evaluate, 0));
                        if is_checked {
                            assert!(driver.pairs().rows() <= left);
                        }
                        let (passing, errors) = self.residual.unwrap().evaluate(driver.pairs());
                        last_test.add(range.start, driver.tested_rows(), &passing);
                        unsafe { driver.resolve(build, &passing, &errors) }?;
                        continue;
                    }
                    let failure = outputs.batch().failure();
                    assert_eq!(progress == Progress::Failed, failure.is_some());
                    if progress == Progress::Failed {
                        *is_failed.lock().unwrap() = true;
                        return Ok(());
                    }
                    let columns = self.probe.types.len();
                    let mut output =
                        self.take_rows(&mut reader, build, columns + 1, &mut outputs)?;
                    assert!(progress != Progress::HasOutput || !output.is_empty());
                    for (index, row) in output.iter_mut().enumerate() {
                        let at = as_long(&row.remove(columns)).unwrap();
                        assert!(last <= at, "{:?}: {at} after {last}", self.kind);
                        assert_eq!(row[..columns], self.probe.rows[rows[at as usize]]);
                        count = if at == last { count + 1 } else { 1 };
                        last = at;
                        if is_checked && index + 1 == left {
                            last_test.check(at as usize, count);
                        }
                    }
                    left = left.saturating_sub(output.len());
                    if left == 0 {
                        left = way.wanted;
                    }
                    returned.lock().unwrap().rows.extend(output);
                    if progress == Progress::NeedsInput {
                        break;
                    }
                }
                outputs.end();
                batch.end();
            }
            returned.lock().unwrap().count += driver.take_count();
            Ok(())
        })?;
        Ok(is_failed.into_inner().unwrap())
    }

    fn read_build(
        &self,
        spec: &Arc<JoinSpec, QdbAllocator>,
        build: &Build,
        way: Way,
        allocator: &QdbAllocator,
        returned: &Mutex<Returned>,
    ) -> KernelResult<()> {
        let units = Mutex::new(0..build.units()?);
        let mut readers = vec![];
        for _ in 0..way.drivers {
            readers.push(BuildReader::new(Arc::clone(spec), allocator)?);
        }
        let nulls: Row = self.probe.types.iter().map(|&ty| null_of(ty)).collect();
        for_each_driver(readers, way.has_threads, |_, mut reader| {
            let mut outputs = Outputs::new(allocator);
            let mut by_number = NumberedReader::new(Arc::clone(spec), &self.output, allocator)?;
            loop {
                let Some(unit) = units.lock().unwrap().next() else {
                    returned.lock().unwrap().count += reader.take_count();
                    return Ok(());
                };
                reader.begin(build, unit)?;
                loop {
                    // SAFETY: the probes ended.
                    let progress = unsafe { reader.next(build, outputs.batch()) }?;
                    let mut rows = self.take_rows(&mut by_number, build, 0, &mut outputs)?;
                    for row in rows.iter_mut() {
                        row.splice(0..0, nulls.iter().cloned());
                        if self.is_marked {
                            row.push(Some(vec![1]));
                        }
                    }
                    returned.lock().unwrap().rows.extend(rows);
                    if progress == Progress::NeedsInput {
                        break;
                    }
                }
            }
        })
    }

    /// The result of a nested loop.
    pub fn expected(&self) -> Expected {
        // the key of each row as a number, or `None` for one that equals no key
        let mut numbers: HashMap<Vec<Cell>, usize> = HashMap::new();
        let mut number = |row: &Row, is_build: bool| {
            let key = self.key_of(row, is_build)?;
            let next = numbers.len();
            Some(*numbers.entry(key).or_insert(next))
        };
        let probe: Vec<_> = self
            .probe
            .rows
            .iter()
            .map(|row| number(row, false))
            .collect();
        let build: Vec<_> = self
            .build
            .rows
            .iter()
            .map(|row| number(row, true))
            .collect();
        let mut groups: HashMap<usize, Vec<usize>> = HashMap::new();
        let is_large = probe.len() * build.len() > 10_000_000;
        for (j, number) in build.iter().enumerate().filter(|_| is_large) {
            if let Some(number) = number {
                groups.entry(*number).or_default().push(j);
            }
        }
        let candidates = |i: usize| -> Vec<usize> {
            let Some(number) = probe[i] else {
                return vec![];
            };
            if is_large {
                return groups.get(&number).cloned().unwrap_or_default();
            }
            let rows = build.iter().enumerate();
            rows.filter(|&(_, &other)| other == Some(number))
                .map(|(j, _)| j)
                .collect()
        };
        let fails =
            |i: usize| is_failed_row(&self.probe.rows[i], self.keys.iter().map(|key| key.probe));
        let test = |probe: &Row, build: &Row| match self.residual {
            Some(residual) => residual.of_rows(probe, build),
            None => Verdict::Passes,
        };
        let is_by_residual = self.extension != Extension::ByKeys;
        let has_null_key = |row: &Row, is_build: bool| {
            let key = self.key_of(row, is_build).unwrap_or_default();
            let mut cells = key.iter().zip(&self.keys);
            !key.is_empty() && cells.all(|(cell, key)| *cell == null_of(key.ty))
        };
        let (keeps_probe, keeps_build) = match self.kind {
            JoinKind::Pairs { keeps_probe, keeps_build } => (keeps_probe, keeps_build),
            _ => (false, false),
        };
        let returns_probe = |i: usize| {
            let row = &self.probe.rows[i];
            let passes = |build: &Row| test(row, build) == Verdict::Passes;
            let is_open = || has_null_key(row, false) && !self.build.rows.iter().any(passes);
            keeps_probe && (!is_by_residual || is_open())
        };
        let returns_build = |j: usize| {
            let row = &self.build.rows[j];
            let passes = |probe: &Row| test(probe, row) == Verdict::Passes;
            let is_open = || has_null_key(row, true) && !self.probe.rows.iter().any(passes);
            keeps_build && (!is_by_residual || is_open())
        };
        let output = self.output.iter().map(|&at| {
            let column = self.stored[at as usize] as usize;
            (column, self.build.types[column])
        });
        let mut expected = NestedLoop {
            kind: self.kind,
            probe: &self.probe,
            build: &self.build,
            output: output.collect(),
            is_marked: self.is_marked,
            returns_probe: &returns_probe,
            returns_build: &returns_build,
            fails: &fails,
        }
        .run(&candidates, &test);
        // Stored build columns that are also join keys are read from the canonicalized key row.
        if matches!(
            self.kind,
            JoinKind::Pairs { .. } | JoinKind::BuildSemi | JoinKind::BuildAnti
        ) {
            let build_offset = self.probe.types.len();
            let canonical_cols: Vec<(usize, SqlType)> = self
                .output
                .iter()
                .enumerate()
                .filter_map(|(out_idx, &at)| {
                    let col = self.stored[at as usize];
                    let ty = self.build.types[col as usize];
                    (matches!(ty.tag(), tag::FLOAT | tag::DOUBLE)
                        && self.keys.iter().any(|k| k.build == col && k.ty == ty))
                    .then_some((build_offset + out_idx, ty))
                })
                .collect();
            if !canonical_cols.is_empty() {
                for row in &mut expected.rows {
                    for &(idx, ty) in &canonical_cols {
                        if let Some(bytes) = row[idx].as_mut() {
                            match ty.tag() {
                                tag::FLOAT => {
                                    let v = f32::from_le_bytes(bytes[..].try_into().unwrap());
                                    let c = if v.is_nan() {
                                        f32::NAN
                                    } else if v == 0.0 {
                                        0.0f32
                                    } else {
                                        v
                                    };
                                    bytes.copy_from_slice(&c.to_le_bytes());
                                }
                                tag::DOUBLE => {
                                    let v = f64::from_le_bytes(bytes[..].try_into().unwrap());
                                    let c = if v.is_nan() {
                                        f64::NAN
                                    } else if v == 0.0 {
                                        0.0f64
                                    } else {
                                        v
                                    };
                                    bytes.copy_from_slice(&c.to_le_bytes());
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
        }
        if is_by_residual {
            // a row with a NULL key that the join keeps meets each row of the other side,
            // until one passes
            let mut note = |verdicts: Vec<Verdict>| {
                let is_failed = verdicts.contains(&Verdict::Fails);
                expected.may_fail |= is_failed;
                expected.must_fail |= is_failed && !verdicts.contains(&Verdict::Passes);
            };
            let (probe, build) = (&self.probe.rows, &self.build.rows);
            for row in probe
                .iter()
                .filter(|row| keeps_probe && has_null_key(row, false))
            {
                note(build.iter().map(|build| test(row, build)).collect());
            }
            for row in build
                .iter()
                .filter(|row| keeps_build && has_null_key(row, true))
            {
                note(probe.iter().map(|probe| test(probe, row)).collect());
            }
        }
        expected
    }

    pub fn check(&self, way: Way, rng: &mut StdRng) {
        self.check_in(&TestAllocatorState::new(), way, rng);
    }

    /// As [`HashCase::check`], with the memory of `tas`.
    pub fn check_in(&self, tas: &TestAllocatorState, way: Way, rng: &mut StdRng) {
        let returned = self
            .run(way, rng, tas)
            .unwrap_or_else(|e| panic!("{}", e.message()));
        let types: Vec<_> = self.keys.iter().map(|key| key.ty).collect();
        let sizes = (self.probe.rows.len(), self.build.rows.len());
        let null_equal: Vec<_> = self.keys.iter().map(|key| key.is_null_equal).collect();
        let what = format!(
            "{:?} {:?} of {types:?} with NULL = NULL {null_equal:?}, {way:?}, {:?}, rows {sizes:?}",
            self.kind, self.extension, self.residual
        );
        check(returned, self.expected(), self.is_counting, &what);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

pub(super) const KINDS: [JoinKind; 8] = [
    JoinKind::INNER,
    JoinKind::Pairs { keeps_probe: true, keeps_build: false },
    JoinKind::Pairs { keeps_probe: false, keeps_build: true },
    JoinKind::Pairs { keeps_probe: true, keeps_build: true },
    JoinKind::Semi,
    JoinKind::Anti,
    JoinKind::BuildSemi,
    JoinKind::BuildAnti,
];

/// Rows whose first columns are keys of `domain` values, then a LONG, then `payload`.
pub(super) fn random_rows(
    types: &[SqlType],
    keys: usize,
    rows: usize,
    domain: u64,
    is_sparse: bool,
    rng: &mut StdRng,
) -> Vec<Row> {
    let mut result = vec![];
    for _ in 0..rows {
        let mut row = vec![];
        for (at, &ty) in types.iter().enumerate() {
            let n = if at >= keys {
                rng.random_range(0..200)
            } else if rng.random_range(0..4) == 0 {
                // one key more often than the others
                domain / 2
            } else {
                rng.random_range(0..domain)
            };
            row.push(value(ty, n, is_sparse && at < keys));
        }
        result.push(row);
    }
    result
}

/// A join that `rng` picks but for its kind.
pub(super) fn random_case(
    kind: JoinKind,
    key_types: &[SqlType],
    most: usize,
    rng: &mut StdRng,
) -> HashCase {
    let all = types();
    let any = |rng: &mut StdRng| all[rng.random_range(0..all.len())];
    let keys = key_types.len();
    let mut build_types = key_types.to_vec();
    let mut probe_types = key_types.to_vec();
    build_types.push(SqlType::LONG);
    probe_types.push(SqlType::LONG);
    for _ in 0..rng.random_range(0..5) {
        build_types.push(any(rng));
    }
    probe_types.push(any(rng));
    let is_sparse = rng.random();
    let domain = [2, 8, 50, 1_000][rng.random_range(0..4)];
    let rows = |rng: &mut StdRng| match rng.random_range(0..12) {
        0 => 0,
        1 => 1,
        _ => rng.random_range(0..most),
    };
    // each combination of several keys is rarer
    let domain = if keys > 1 {
        (domain / 10).max(2)
    } else {
        domain
    };
    let (build_rows, probe_rows) = (rows(rng), rows(rng));
    let mut build = random_rows(&build_types, keys, build_rows, domain, is_sparse, rng);
    let mut probe = random_rows(&probe_types, keys, probe_rows, domain, is_sparse, rng);
    if rng.random_range(0..3) == 0 {
        // cells of any column but a key, rarely those that the residual reads
        for (at, row) in build.iter_mut().chain(&mut probe).enumerate() {
            let column = rng.random_range(keys..row.len());
            if rng.random_range(0..if column == keys { 2_000 } else { 10 }) == 0 {
                row[column] = failed(at as i32);
            }
        }
    }
    let returns_build = !matches!(kind, JoinKind::Semi | JoinKind::Anti);
    let is_counting = matches!(kind, JoinKind::Pairs { .. }) && rng.random_range(0..5) == 0;
    let residual = (!is_counting && rng.random_range(0..3) > 0).then(|| {
        let mut read = || (rng.random_range(0..5) > 0).then_some(keys);
        let (probe, build) = (read(), read());
        let fails_at = if rng.random_range(0..4) == 0 { 97 } else { 0 };
        Residual::new(probe, build, fails_at)
    });
    let residual = residual.filter(|residual| residual.probe.is_some() || residual.build.is_some());
    let is_comparison = residual.is_some_and(|residual| residual.is_comparison());
    let is_by_residual =
        residual.is_some() && matches!(kind, JoinKind::Pairs { .. }) && rng.random_range(0..3) == 0;
    let extension = match residual {
        Some(residual) if is_by_residual => {
            Extension::ByResidual(match (residual.probe, residual.build) {
                (Some(_), None) => ResidualReads::Probe,
                (None, Some(_)) => ResidualReads::Build,
                _ => ResidualReads::Both,
            })
        }
        _ => Extension::ByKeys,
    };
    let mut stored: Vec<u32> = (0..build_types.len() as u32).collect();
    if rng.random() {
        // a table without its key columns, and rows of any width
        let own = residual.and_then(|residual| residual.build);
        stored.retain(|&at| {
            Some(at as usize) == own || at as usize >= keys && rng.random_range(0..3) > 0
        });
    }
    let output = if is_counting || !returns_build {
        vec![]
    } else {
        (0..stored.len() as u32)
            .filter(|_| rng.random_range(0..4) > 0)
            .collect()
    };
    let deferred = match kind {
        JoinKind::Pairs { .. } if !is_counting => rng
            .random::<bool>()
            .then(|| rng.random_range(0..=output.len())),
        _ => None,
    };
    HashCase {
        kind,
        keys: key_types
            .iter()
            .enumerate()
            .map(|(at, &ty)| KeyColumn {
                ty,
                build: at as u32,
                probe: at as u32,
                is_null_equal: is_by_residual || rng.random(),
            })
            .collect(),
        probe: Relation::new(probe_types, probe, 1, rng),
        build: Relation::new(build_types, build, 2, rng),
        stored,
        output,
        deferred,
        numbers_near_keys: rng.random(),
        residual,
        extension,
        is_marked: matches!(kind, JoinKind::Pairs { .. }) && !is_counting && rng.random(),
        is_counting,
        has_extremes: !returns_build && is_comparison && rng.random(),
    }
}

fn random_way(case: &HashCase, rng: &mut StdRng) -> Way {
    let is_whole = case.extension != Extension::ByKeys;
    Way {
        drivers: rng.random_range(1..5),
        collectors: usize::MAX,
        has_threads: rng.random_range(0..4) == 0,
        expected_rows: [0, 1, 1_000_000][rng.random_range(0..3)],
        parts: if !is_whole && rng.random_range(0..5) == 0 {
            4
        } else {
            1
        },
        prior_bits: 0,
        is_lasting: rng.random(),
        has_state: rng.random(),
        wanted: [usize::MAX, 5_000, 7, 1][rng.random_range(0..4)],
        is_observed: rng.random(),
        is_cut: true,
        is_renewed: rng.random(),
    }
}

#[test]
fn a_join_on_one_key_of_each_type_returns_what_a_nested_loop_does() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for ty in types() {
        for kind in KINDS {
            for _ in 0..2 {
                let case = random_case(kind, &[ty], 300, &mut rng);
                case.check(random_way(&case, &mut rng), &mut rng);
            }
        }
    }
}

#[test]
fn a_join_on_several_keys_returns_what_a_nested_loop_does() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let all = types();
    for _ in 0..60 {
        for kind in KINDS {
            let count = rng.random_range(2..5);
            let keys: Vec<_> = (0..count)
                .map(|_| all[rng.random_range(0..all.len())])
                .collect();
            let case = random_case(kind, &keys, 300, &mut rng);
            case.check(random_way(&case, &mut rng), &mut rng);
        }
    }
}

#[test]
fn a_join_of_many_rows_per_key_returns_its_output_in_batches() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for kind in KINDS {
        for ty in [SqlType::INT, SqlType::LONG, SqlType::VARCHAR] {
            let case = random_case(kind, &[ty], 2_500, &mut rng);
            case.check(random_way(&case, &mut rng), &mut rng);
        }
    }
}

/// A key of microseconds of which one side brings nanoseconds, alone and among others.
#[test]
fn a_key_of_microseconds_meets_a_column_of_nanoseconds() {
    const LAST: i64 = i64::MAX / 1_000;
    let mut rng = StdRng::seed_from_u64(test_seed());
    for run in 0..12 {
        let others = [
            &[][..],
            &[SqlType::INT],
            &[SqlType::VARCHAR, SqlType::SYMBOL],
        ][run % 3];
        let types = [&[SqlType::TIMESTAMP_MICRO], others].concat();
        for kind in KINDS {
            let mut case = random_case(kind, &types, 300, &mut rng);
            let [is_dense, is_build]: [bool; 2] = rng.random();
            let mut time = |is_nano: bool| {
                let micros = if is_dense {
                    rng.random_range(-20..20)
                } else {
                    let time = [0, 1, 1_700_000_000_000_001, LAST][rng.random_range(0..4)];
                    time * [1, -1][rng.random_range(0..2)]
                };
                let part = [1, -1, 8, -8, 125, -500, 999][rng.random_range(0..7)];
                // those of the second arms are no times of the other unit
                long(match (rng.random_range(0..8), is_nano) {
                    (0, _) => i64::MIN,
                    (1, true) => (micros * 1_000).saturating_add(part),
                    (1, false) => [LAST + 1, -LAST - 1][rng.random_range(0..2)],
                    (2, _) => [i64::MAX, i64::MIN + 1][rng.random_range(0..2)],
                    (_, true) => micros * 1_000,
                    (_, false) => micros,
                })
            };
            for (relation, is_nano) in [(&mut case.probe, !is_build), (&mut case.build, is_build)] {
                if is_nano {
                    relation.types[0] = SqlType::TIMESTAMP_NANO;
                }
                for row in &mut relation.rows {
                    row[0] = time(is_nano);
                }
            }
            case.check(random_way(&case, &mut rng), &mut rng);
        }
    }
}

/// A residual that compares one build column, of each type and by each operator, with the
/// rows of a key that decide it.
#[test]
fn the_extremes_of_a_key_stand_for_its_rows() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let numbers = [
        SqlType::BYTE,
        SqlType::SHORT,
        SqlType::INT,
        SqlType::LONG,
        SqlType::DATE,
        SqlType::TIMESTAMP_MICRO,
        SqlType::TIMESTAMP_NANO,
        SqlType::FLOAT,
        SqlType::DOUBLE,
    ];
    let keys = [SqlType::INT, SqlType::LONG, SqlType::VARCHAR, SqlType::UUID];
    for (run, (ty, op)) in numbers
        .into_iter()
        .flat_map(|ty| Op::ALL.map(|op| (ty, op)))
        .enumerate()
    {
        for kind in [JoinKind::Semi, JoinKind::Anti] {
            let types = vec![keys[run % keys.len()], ty];
            let mut rows = |count, values| {
                let mut rows = random_rows(&types, 1, count, 60, rng.random(), &mut rng);
                for row in rows.iter_mut() {
                    // NULL and both zeros among them, and few others with the infinities
                    row[1] = match (rng.random_range(0..values), ty) {
                        (1, SqlType::DOUBLE) => Some(f64::NEG_INFINITY.to_le_bytes().to_vec()),
                        (1, SqlType::FLOAT) => Some(f32::NEG_INFINITY.to_le_bytes().to_vec()),
                        (n, _) => value(ty, n, true),
                    };
                }
                rows
            };
            let (probe, build) = (rows(300, 12), rows(250, 12));
            let residual = Residual { op, ty, ..Residual::new(Some(1), Some(1), 0) };
            let case = HashCase {
                kind,
                keys: vec![KeyColumn {
                    ty: types[0],
                    build: 0,
                    probe: 0,
                    is_null_equal: rng.random(),
                }],
                probe: Relation::new(types.clone(), probe, 1, &mut rng),
                build: Relation::new(types, build, 2, &mut rng),
                stored: vec![1],
                output: vec![],
                deferred: None,
                numbers_near_keys: false,
                residual: Some(residual),
                extension: Extension::ByKeys,
                is_marked: false,
                is_counting: false,
                has_extremes: true,
            };
            case.check(random_way(&case, &mut rng), &mut rng);
        }
    }
}

/// Many rows with a NULL key, which a join that extends by its residual tests against all
/// rows of the other side.
#[test]
fn rows_with_a_null_key_meet_every_row_of_the_other_side() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for kind in KINDS
        .into_iter()
        .filter(|kind| matches!(kind, JoinKind::Pairs { .. }))
    {
        for (probe, build, reads, sum) in [
            (Some(1), Some(1), ResidualReads::Both, 3_503),
            (Some(1), None, ResidualReads::Probe, 2_502),
            (None, Some(1), ResidualReads::Build, 2_002),
        ] {
            for (ty, fails_at) in [
                (SqlType::LONG, 0),
                (SqlType::VARCHAR, 0),
                (SqlType::LONG, sum),
            ] {
                let mut case = random_case(kind, &[ty], 100, &mut rng);
                let mut rows = |types: &[SqlType], count, first: i64| -> Vec<Row> {
                    let mut rows = random_rows(types, 1, count, 60, false, &mut rng);
                    for (at, row) in rows.iter_mut().enumerate() {
                        // few pairs pass or fail, so that most rows see many others
                        let is_late = at % 1_000 == 999;
                        row[1] = long(first + 1_001 * is_late as i64);
                    }
                    rows
                };
                let (left, right) = (case.probe.types.clone(), case.build.types.clone());
                let (left_rows, right_rows) =
                    (rows(&left, 2_500, 1_501), rows(&right, 5_000, 1_001));
                case.probe = Relation::new(left, left_rows, 1, &mut rng);
                case.build = Relation::new(right, right_rows, 2, &mut rng);
                (case.is_counting, case.extension) = (false, Extension::ByResidual(reads));
                case.keys[0].is_null_equal = true;
                case.stored = (0..case.build.types.len() as u32).collect();
                (case.output, case.deferred) =
                    (vec![0, 1], case.deferred.map(|count| count.min(2)));
                case.residual = Some(Residual::new(probe, build, fails_at));
                case.check(random_way(&case, &mut rng), &mut rng);
            }
        }
    }
}

#[test]
fn drivers_serve_one_table_after_another() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for kind in KINDS {
        // the SYMBOL keys of each part need their own translation
        let mut case = random_case(kind, &[SqlType::SYMBOL], 1_000, &mut rng);
        case.extension = Extension::ByKeys;
        case.check(Way { parts: 16, drivers: 2, ..Way::SERIAL }, &mut rng);
    }
}

#[test]
fn inputs_partitioned_by_the_hash_of_the_join_use_its_other_bits() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for kind in KINDS {
        for prior_bits in [1, 4, 8] {
            let mut case = random_case(kind, &[SqlType::LONG], 2_000, &mut rng);
            case.extension = Extension::ByKeys;
            case.check(Way { prior_bits, drivers: 2, ..Way::SERIAL }, &mut rng);
        }
    }
}

#[test]
fn a_key_that_fails_ends_the_join() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    for kind in KINDS {
        for ty in [SqlType::INT, SqlType::VARCHAR, SqlType::SYMBOL] {
            let mut case = random_case(kind, &[ty, SqlType::LONG], 300, &mut rng);
            let (at, key) = (rng.random_range(0..500), rng.random_range(0..2));
            if case.probe.rows.len() > at {
                case.probe.rows[at][key] = failed(77);
                case.probe.rows[at][1 - key] = failed(79);
                case.check(random_way(&case, &mut rng), &mut rng);
                case.probe.rows.clear();
            }
            // the build side raises it at once
            if case.build.rows.len() > at {
                case.build.rows[at][key] = failed(78);
                // the first one counts, whatever its column
                if let Some(later) = case.build.rows.get_mut(at + 1) {
                    later[1 - key] = failed(79);
                }
                let spec = case.spec(&tas.allocator()).unwrap();
                let build = Build::new(Arc::clone(&spec), 0, 0, &tas.allocator()).unwrap();
                let mut driver = BuildDriver::new(spec, &tas.allocator()).unwrap();
                let batch = case.build.batch(&case.build.rows, &mut rng);
                let lasting = vec![0; case.build.types.len()];
                // SAFETY: the batch is there.
                let is_kept = unsafe {
                    driver.push(
                        build.partitioning(),
                        &batch.descs,
                        case.build.rows.len(),
                        &lasting,
                    )
                };
                assert!(!is_kept.unwrap());
                let failure = driver.failure().unwrap();
                assert_eq!((failure.row, failure.position), (at as u32, 78));
            }
        }
    }
}

/// Limited Hash SEMI, ANTI, MARK, and outer joins test at most one pair at a time in strict
/// probe-row order, emit leading unmatched rows before testing later key-matched rows, stop at
/// `wanted`, and deliver earlier rows before a failing row.
#[test]
fn limited_hash_filter_and_outer_joins_stop_at_wanted_rows() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let mut rng = StdRng::seed_from_u64(test_seed());
    // Probe rows: (key, id). Keys 99 & 98 have no match in build; keys 1 & 2 have 2 build rows each.
    let probe = Relation::new(
        vec![SqlType::LONG, SqlType::LONG],
        vec![
            vec![long(99), long(10)],
            vec![long(1), long(11)],
            vec![long(2), long(12)],
            vec![long(98), long(13)],
            vec![long(1), long(14)],
        ],
        1,
        &mut rng,
    );
    let build = Relation::new(
        vec![SqlType::LONG, SqlType::LONG],
        vec![
            vec![long(1), long(100)],
            vec![long(1), long(101)],
            vec![long(2), long(200)],
            vec![long(2), long(201)],
        ],
        2,
        &mut rng,
    );
    let pbatch = probe.batch(&probe.rows, &mut rng);
    let bbatch = build.batch(&build.rows, &mut rng);
    let build_spec_and_table = |kind: JoinKind, is_marked: bool, output: &[u32]| {
        let keys = [KeyColumn {
            ty: SqlType::LONG,
            build: 0,
            probe: 0,
            is_null_equal: false,
        }];
        let residual = [PairColumn::Probe(1), PairColumn::Build(1)];
        let parts = SpecParts {
            kind,
            keys: &keys,
            stored: &[(0, SqlType::LONG), (1, SqlType::LONG)],
            output,
            deferred: None,
            residual: Some(&residual),
            extension: Extension::ByKeys,
            is_marked,
            is_counting: false,
            extremes: None,
        };
        let spec = Arc::new_in(JoinSpec::new(parts, allocator).unwrap(), allocator.clone());
        let tbl = Build::new(Arc::clone(&spec), 0, 0, allocator).unwrap();
        let mut bd = BuildDriver::new(Arc::clone(&spec), allocator).unwrap();
        let lasting = [0u8; 2];
        // SAFETY: `bbatch` outlives the build.
        unsafe {
            assert!(bd
                .push(
                    tbl.partitioning(),
                    &bbatch.descs,
                    build.rows.len(),
                    &lasting
                )
                .unwrap());
            tbl.finish(&mut bd).unwrap();
            loop {
                let tasks = tbl.next_round(&[0, 0], 1).unwrap();
                if tasks == 0 {
                    break;
                }
                for task in 0..tasks {
                    tbl.merge(&mut bd, task).unwrap();
                }
            }
        }
        (spec, tbl)
    };

    // 1. SEMI (wanted = 1, stateful counter passing on every 2nd call):
    // Row 0 (key=99) skipped with 0 tests; row 1 (key=1) tested against build rows 0 and 1
    // (2nd call passes) -> returns row 1 after exactly 2 tests without touching row 2!
    {
        let (spec, tbl) = build_spec_and_table(JoinKind::Semi, false, &[]);
        let mut driver = ProbeDriver::new(spec, allocator).unwrap();
        driver.limit_tests();
        let mut out = RowBatch::new(allocator);
        let mut tests = 0usize;
        // SAFETY: `tbl` and `pbatch` stay alive.
        unsafe {
            driver.begin(&tbl, &pbatch.descs, probe.rows.len()).unwrap();
            loop {
                match driver.next(&tbl, None, 1, &mut out).unwrap() {
                    Progress::Evaluate => {
                        assert_eq!(driver.pairs().rows(), 1);
                        tests += 1;
                        let passing: &[u32] = if tests.is_multiple_of(2) { &[0] } else { &[] };
                        driver.resolve(&tbl, passing, &[]).unwrap();
                    }
                    Progress::HasOutput => break,
                    Progress::NotDone => {}
                    other => panic!("unexpected progress {other:?}"),
                }
            }
        }
        assert_eq!(tests, 2);
        assert_eq!(out.rows(), 1);
        let mut col = ColumnReader::new(SqlType::LONG, allocator).unwrap();
        // SAFETY: `out` holds valid descriptors.
        unsafe { col.read(&out.columns()[1], 0, 1, Tier::detect()) }.unwrap();
        assert_eq!(col.vector().values::<i64>().unwrap(), &[11]);
    }

    // 2. ANTI (wanted = 1): row 0 (key=99) is unmatched -> emitted with 0 residual tests!
    // Next call (wanted = 1, residual always false): row 1 exhausts 2 build rows -> emitted with 2 tests.
    {
        let (spec, tbl) = build_spec_and_table(JoinKind::Anti, false, &[]);
        let mut driver = ProbeDriver::new(spec, allocator).unwrap();
        driver.limit_tests();
        let mut out = RowBatch::new(allocator);
        let mut tests = 0usize;
        // SAFETY: `tbl` and `pbatch` stay alive.
        unsafe {
            driver.begin(&tbl, &pbatch.descs, probe.rows.len()).unwrap();
            let p1 = driver.next(&tbl, None, 1, &mut out).unwrap();
            assert_eq!(p1, Progress::HasOutput);
            assert_eq!(tests, 0);
            assert_eq!(out.rows(), 1);
            let mut col = ColumnReader::new(SqlType::LONG, allocator).unwrap();
            col.read(&out.columns()[1], 0, 1, Tier::detect()).unwrap();
            assert_eq!(col.vector().values::<i64>().unwrap(), &[10]);

            loop {
                match driver.next(&tbl, None, 1, &mut out).unwrap() {
                    Progress::Evaluate => {
                        assert_eq!(driver.pairs().rows(), 1);
                        tests += 1;
                        driver.resolve(&tbl, &[], &[]).unwrap();
                    }
                    Progress::HasOutput => break,
                    Progress::NotDone => {}
                    other => panic!("unexpected progress {other:?}"),
                }
            }
            assert_eq!(tests, 2);
            assert_eq!(out.rows(), 1);
            col.read(&out.columns()[1], 0, 1, Tier::detect()).unwrap();
            assert_eq!(col.vector().values::<i64>().unwrap(), &[11]);
        }
    }

    // 3. SEMI with failure on row 2 after row 1 matched: delivers row 1 first, then Failed.
    {
        let (spec, tbl) = build_spec_and_table(JoinKind::Semi, false, &[]);
        let mut driver = ProbeDriver::new(spec, allocator).unwrap();
        driver.limit_tests();
        let mut out = RowBatch::new(allocator);
        let msg = b"boom";
        let err = CellError {
            row: 0,
            kind: 1,
            data_size: msg.len() as u32,
            data: msg.as_ptr() as u64,
            ..CellError::default()
        };
        let mut step = 0usize;
        let mut got_row1 = false;
        // SAFETY: `tbl`, `pbatch`, and `msg` stay alive.
        unsafe {
            driver.begin(&tbl, &pbatch.descs, probe.rows.len()).unwrap();
            loop {
                match driver.next(&tbl, None, 2, &mut out).unwrap() {
                    Progress::Evaluate => {
                        step += 1;
                        if step == 1 {
                            driver.resolve(&tbl, &[0], &[]).unwrap();
                        } else {
                            driver.resolve(&tbl, &[], &[err]).unwrap();
                        }
                    }
                    Progress::HasOutput => {
                        assert_eq!(out.rows(), 1);
                        got_row1 = true;
                    }
                    Progress::Failed => break,
                    Progress::NotDone => {}
                    other => panic!("unexpected progress {other:?}"),
                }
            }
        }
        assert!(got_row1);
    }

    // 5. Hash LEFT & FULL joins with leading unmatched probe rows >= wanted (in one full batch):
    // must emit the leading unmatched rows with 0 residual tests.
    let leading_probe = Relation::new(
        vec![SqlType::LONG, SqlType::LONG],
        vec![
            vec![long(99), long(1)],
            vec![long(98), long(2)],
            vec![long(97), long(3)],
            vec![long(1), long(4)],
        ],
        3,
        &mut rng,
    );
    let lpbatch = leading_probe.batch(&leading_probe.rows, &mut rng);
    for keeps_build in [false, true] {
        let kind = JoinKind::Pairs { keeps_probe: true, keeps_build };
        let (spec, tbl) = build_spec_and_table(kind, keeps_build, &[1]);
        let mut driver = ProbeDriver::new(spec, allocator).unwrap();
        driver.limit_tests();
        let mut out = RowBatch::new(allocator);
        // SAFETY: `tbl` and `lpbatch` stay alive.
        unsafe {
            driver
                .begin(&tbl, &lpbatch.descs, leading_probe.rows.len())
                .unwrap();
            let progress = driver.next(&tbl, None, 2, &mut out).unwrap();
            assert_eq!(progress, Progress::HasOutput);
            assert_eq!(out.rows(), 2);
            let mut id_col = ColumnReader::new(SqlType::LONG, allocator).unwrap();
            id_col
                .read(&out.columns()[1], 0, 2, Tier::detect())
                .unwrap();
            assert_eq!(id_col.vector().values::<i64>().unwrap(), &[1, 2]);
        }
    }

    drop((lpbatch, leading_probe, pbatch, bbatch, probe, build));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn wide_build_rows_link_values_across_kinds_nulls_errors_and_numbers() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let probe_types = vec![SqlType::LONG, SqlType::LONG];
    // 1 key (8B) + 1 inline residual col (8B) + 18 payload cols (>160B, mix of fixed, VARCHAR, STRING, SYMBOL)
    let mut build_types = vec![
        SqlType::LONG,
        SqlType::LONG,
        SqlType::VARCHAR,
        SqlType::STRING,
        SqlType::SYMBOL,
        SqlType::INT,
    ];
    for _ in 0..14 {
        build_types.push(SqlType::LONG);
    }
    let make_rows = |types: &[SqlType], count: usize, keys_mod: u64, rng: &mut StdRng| {
        (0..count)
            .map(|row| {
                let is_null_key = row % 29 == 0;
                types
                    .iter()
                    .enumerate()
                    .map(|(col, &ty)| {
                        if col == 0 && is_null_key {
                            value(ty, 0, false)
                        } else if col == 0 {
                            let k = (row as u64 % keys_mod) * 1_000_003 + 1;
                            value(ty, k, true)
                        } else {
                            value(ty, (row * 17 + col * 31) as u64 % 500, rng.random())
                        }
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>()
    };
    let tas = TestAllocatorState::new();
    for kind in [
        JoinKind::INNER,
        JoinKind::Pairs { keeps_probe: true, keeps_build: false },
        JoinKind::Pairs { keeps_probe: false, keeps_build: true },
        JoinKind::Pairs { keeps_probe: true, keeps_build: true },
        JoinKind::BuildSemi,
        JoinKind::BuildAnti,
    ] {
        for (with_residual, with_deferred) in [(false, false), (true, false), (false, true)] {
            if with_deferred && !matches!(kind, JoinKind::Pairs { .. }) {
                continue;
            }
            let probe_rows = make_rows(&probe_types, 600, 300, &mut rng);
            let mut build_rows = make_rows(&build_types, 450, 350, &mut rng);
            // Inject failed payload cells (in VARCHAR col 2 and LONG col 10) unless testing NumberedReader
            if !with_deferred {
                build_rows[7][2] = failed(42);
                build_rows[29][10] = failed(43); // row 29 has a NULL key -> tests apart + values_failed
            }
            let probe = Relation::new(probe_types.clone(), probe_rows, 1, &mut rng);
            let build = Relation::new(build_types.clone(), build_rows, 2, &mut rng);
            let stored: Vec<u32> = (0..build_types.len() as u32).collect();
            let output: Vec<u32> = (0..build_types.len() as u32).collect();
            let case = HashCase {
                kind,
                keys: vec![KeyColumn {
                    ty: SqlType::LONG,
                    build: 0,
                    probe: 0,
                    is_null_equal: false,
                }],
                probe,
                build,
                stored,
                output,
                deferred: with_deferred.then_some(6),
                numbers_near_keys: true,
                residual: with_residual.then(|| Residual::new(Some(1), Some(1), 0)),
                extension: Extension::ByKeys,
                is_marked: matches!(kind, JoinKind::Pairs { keeps_probe: true, .. })
                    && !with_deferred,
                is_counting: false,
                has_extremes: false,
            };
            let spec = case.spec(&tas.allocator()).unwrap();
            assert!(
                spec.is_linked(),
                "{kind:?} residual={with_residual} deferred={with_deferred}"
            );
            let way = Way {
                drivers: 2,
                has_threads: true,
                is_renewed: true,
                ..Way::SERIAL
            };
            case.check(way, &mut rng);
        }
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Covers remaining linked wide-build-row (>128 B) matrix dimensions:
/// - `BINARY`, `ARRAY`, `DECIMAL128`, `DECIMAL256`, `LONG256`, `UUID` payload columns;
/// - `lasting[col] == 1` vs `0`;
/// - `Extension::ByResidual`;
/// - `Semi`, `Anti` with residual;
/// - combined `with_residual && with_deferred`;
/// - `> 64` linked output columns (`RUN_CAP = 64` boundary);
/// - heavy-key sifting (`rows >= HEAVY_ROWS`) with linked wide payload.
#[test]
fn wide_build_rows_cover_complex_types_lasting_residual_semi_run_cap_and_heavy_keys() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();

    // 1. Complex types (`BINARY`, `ARRAY`, `DECIMAL128`, `DECIMAL256`, `LONG256`, `UUID`, texts)
    //    across `is_lasting` true/false, `Extension::ByResidual`, `Semi`/`Anti`, and
    //    combined `with_residual && with_deferred`.
    let probe_types = vec![SqlType::LONG, SqlType::LONG];
    let complex_build_types = vec![
        SqlType::LONG,            // 0: key
        SqlType::LONG,            // 1: inline residual column
        SqlType::BINARY,          // 2
        SqlType::double_array(1), // 3
        SqlType::decimal(38, 2),  // 4: DECIMAL128 (16B)
        SqlType::decimal(76, 4),  // 5: DECIMAL256 (32B)
        SqlType::LONG256,         // 6: 32B
        SqlType::UUID,            // 7: 16B
        SqlType::VARCHAR,         // 8
        SqlType::STRING,          // 9
        SqlType::SYMBOL,          // 10
        SqlType::LONG,            // 11
    ];
    let make_rows = |types: &[SqlType], count: usize, keys_mod: u64, rng: &mut StdRng| {
        (0..count)
            .map(|row| {
                let is_null_key = row % 23 == 0;
                types
                    .iter()
                    .enumerate()
                    .map(|(col, &ty)| {
                        if col == 0 && is_null_key {
                            value(ty, 0, false)
                        } else if col == 0 {
                            value(ty, (row as u64 % keys_mod) * 1_000_003 + 1, true)
                        } else {
                            value(ty, (row * 13 + col * 29) as u64 % 300, rng.random())
                        }
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>()
    };

    // 1a. Both `is_lasting == false` and `is_lasting == true`, plus `with_residual && with_deferred`
    for (is_lasting, extension, with_deferred) in [
        (false, Extension::ByKeys, false),
        (true, Extension::ByKeys, false),
        (false, Extension::ByKeys, true),
        (false, Extension::ByResidual(ResidualReads::Both), false),
    ] {
        let probe_rows = make_rows(&probe_types, 350, 200, &mut rng);
        let build_rows = make_rows(&complex_build_types, 280, 220, &mut rng);
        let stored: Vec<u32> = (0..complex_build_types.len() as u32).collect();
        let output: Vec<u32> = (0..complex_build_types.len() as u32).collect();
        let case = HashCase {
            kind: JoinKind::Pairs { keeps_probe: true, keeps_build: true },
            keys: vec![KeyColumn {
                ty: SqlType::LONG,
                build: 0,
                probe: 0,
                is_null_equal: matches!(extension, Extension::ByResidual(_)),
            }],
            probe: Relation::new(probe_types.clone(), probe_rows, 1, &mut rng),
            build: Relation::new(complex_build_types.clone(), build_rows, 2, &mut rng),
            stored,
            output,
            deferred: with_deferred.then_some(5),
            numbers_near_keys: true,
            residual: Some(Residual::new(Some(1), Some(1), 0)),
            extension,
            is_marked: false,
            is_counting: false,
            has_extremes: false,
        };
        let spec = case.spec(&tas.allocator()).unwrap();
        assert!(spec.is_linked());
        let way = Way {
            drivers: 2,
            has_threads: true,
            is_lasting,
            is_renewed: true,
            ..Way::SERIAL
        };
        case.check(way, &mut rng);
    }

    // 1b. `Semi`, `Anti` with wide linked rows & residual on a non-key column
    for kind in [JoinKind::Semi, JoinKind::Anti] {
        let probe_rows = make_rows(&probe_types, 300, 150, &mut rng);
        let build_rows = make_rows(&complex_build_types, 240, 180, &mut rng);
        let stored: Vec<u32> = (0..complex_build_types.len() as u32).collect();
        let case = HashCase {
            kind,
            keys: vec![KeyColumn {
                ty: SqlType::LONG,
                build: 0,
                probe: 0,
                is_null_equal: false,
            }],
            probe: Relation::new(probe_types.clone(), probe_rows, 1, &mut rng),
            build: Relation::new(complex_build_types.clone(), build_rows, 2, &mut rng),
            stored,
            output: vec![],
            deferred: None,
            numbers_near_keys: false,
            residual: Some(Residual::new(Some(1), Some(1), 0)),
            extension: Extension::ByKeys,
            is_marked: false,
            is_counting: false,
            has_extremes: false,
        };
        // Semi/Anti store only residual columns unless extra columns are kept; verify check passes.
        case.check(
            Way { drivers: 2, has_threads: true, ..Way::SERIAL },
            &mut rng,
        );
    }

    // 2. `> 64` linked output columns (`RUN_CAP = 64` boundary: 70 build columns total!)
    {
        let wide_types: Vec<SqlType> = (0..70)
            .map(|c| match c {
                0 => SqlType::LONG,
                c if c % 17 == 0 => SqlType::VARCHAR,
                c if c % 19 == 0 => SqlType::BINARY,
                _ => SqlType::LONG,
            })
            .collect();
        let probe_rows = make_rows(&probe_types, 200, 120, &mut rng);
        let build_rows = make_rows(&wide_types, 180, 140, &mut rng);
        let stored: Vec<u32> = (0..wide_types.len() as u32).collect();
        let output: Vec<u32> = (0..wide_types.len() as u32).collect();
        let case = HashCase {
            kind: JoinKind::Pairs { keeps_probe: true, keeps_build: true },
            keys: vec![KeyColumn {
                ty: SqlType::LONG,
                build: 0,
                probe: 0,
                is_null_equal: false,
            }],
            probe: Relation::new(probe_types.clone(), probe_rows, 1, &mut rng),
            build: Relation::new(wide_types, build_rows, 2, &mut rng),
            stored,
            output,
            deferred: None,
            numbers_near_keys: false,
            residual: None,
            extension: Extension::ByKeys,
            is_marked: false,
            is_counting: false,
            has_extremes: false,
        };
        let spec = case.spec(&tas.allocator()).unwrap();
        assert!(spec.is_linked());
        case.check(
            Way {
                drivers: 2,
                has_threads: true,
                is_renewed: true,
                ..Way::SERIAL
            },
            &mut rng,
        );
    }

    // 3. Heavy-key sifting (`rows >= HEAVY_ROWS = 262_144`) with linked wide build rows (>128 B).
    {
        let heavy_build_types = vec![SqlType::LONG; 18]; // 144 B > 128 B
        let heavy_rows = 290_000usize;
        let heavy_key = 42i64;
        // Interleave non-heavy wide-range keys evenly (27 heavy + 2 wide per 29 rows = 270_000
        // heavy + 20_000 wide) so every parallel driver sees a wide key range and partitions
        // upfront instead of deferring to an extra Spread round depending on batch RNG.
        let is_heavy = |i: usize| i % 29 < 27;
        let build_rows: Vec<Row> = (0..heavy_rows)
            .map(|i| {
                let k = if is_heavy(i) {
                    heavy_key
                } else {
                    (i as i64) * 1_000_003 + 7
                };
                let mut row = Vec::with_capacity(18);
                row.push(long(k));
                for c in 1..18 {
                    row.push(long((i + c) as i64));
                }
                row
            })
            .collect();
        // Probe hits the heavy key once and 30 non-heavy keys so output stays compact while build sifts.
        let probed_non_heavy: Vec<usize> =
            (0..heavy_rows).filter(|&i| !is_heavy(i)).take(30).collect();
        let mut probe_rows: Vec<Row> = probed_non_heavy
            .iter()
            .map(|&i| vec![long((i as i64) * 1_000_003 + 7), long(i as i64)])
            .collect();
        probe_rows.push(vec![long(heavy_key), long(1)]);
        probe_rows.push(vec![long(-999), long(2)]);

        let stored: Vec<u32> = (0..18).collect();
        let output: Vec<u32> = vec![0, 1, 9, 17];
        let case = HashCase {
            kind: JoinKind::Pairs { keeps_probe: true, keeps_build: false },
            keys: vec![KeyColumn {
                ty: SqlType::LONG,
                build: 0,
                probe: 0,
                is_null_equal: false,
            }],
            probe: Relation::new(probe_types, probe_rows, 1, &mut rng),
            build: Relation::new(heavy_build_types, build_rows, 2, &mut rng),
            stored,
            output,
            deferred: None,
            numbers_near_keys: false,
            residual: None,
            extension: Extension::ByKeys,
            is_marked: false,
            is_counting: false,
            has_extremes: false,
        };
        let spec = case.spec(&tas.allocator()).unwrap();
        assert!(spec.is_linked());
        let way = Way { drivers: 4, has_threads: true, ..Way::SERIAL };
        let (rounds, kept) = case.build_alone(way, &mut rng);
        // Heavy partition was sifted into a second round (same invariant as `table.rs`): a round of
        // 128 partitions, of 2,048 rows or more each, and the tasks that sift the heavy one.
        assert_eq!(rounds.len(), 2, "{rounds:?}");
        assert!(rounds[0] > 128, "{rounds:?}");
        assert_eq!(kept, heavy_rows);

        // Verify probe returns exact match count (270_000 heavy matches + 30 normal + 1 unmatched LEFT)
        let tas_run = TestAllocatorState::new();
        let allocator = tas_run.allocator();
        let spec_run = case.spec(&allocator).unwrap();
        let build = Build::new(Arc::clone(&spec_run), heavy_rows as u64, 0, &allocator).unwrap();
        let mut drivers: Vec<_> = (0..4)
            .map(|_| BuildDriver::new(Arc::clone(&spec_run), &allocator).unwrap())
            .collect();
        let chunk = heavy_rows / 4;
        for (d, driver) in drivers.iter_mut().enumerate() {
            let lo = d * chunk;
            let hi = if d == 3 { heavy_rows } else { (d + 1) * chunk };
            let batch = case.build.batch(&case.build.rows[lo..hi], &mut rng);
            let lasting = vec![0u8; 18];
            // SAFETY: `batch` lives through `push`.
            assert!(
                unsafe { driver.push(build.partitioning(), &batch.descs, hi - lo, &lasting) }
                    .unwrap()
            );
            build.finish(driver).unwrap();
            batch.end();
        }
        let syms = case.build.symbols();
        loop {
            // SAFETY: `syms` outlives `build`.
            let tasks = unsafe { build.next_round(&syms, 4) }.unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                build.merge(&mut drivers[task % 4], task).unwrap();
            }
        }
        let mut probe_driver = ProbeDriver::new(Arc::clone(&spec_run), &allocator).unwrap();
        let probe_batch = case.probe.batch(&case.probe.rows, &mut rng);
        let mut out = RowBatch::new(&allocator);
        let mut total_rows = 0usize;
        let mut sum_col17 = 0i128;
        // SAFETY: `probe_batch` outlives probe.
        unsafe {
            probe_driver
                .begin(&build, &probe_batch.descs, case.probe.rows.len())
                .unwrap();
            loop {
                let p = probe_driver
                    .next(&build, None, usize::MAX, &mut out)
                    .unwrap();
                for row in read(out.columns(), out.rows()) {
                    total_rows += 1;
                    if let Some(bytes) = row[5].as_ref() {
                        let v = i64::from_le_bytes(bytes[..8].try_into().unwrap());
                        if v != i64::MIN {
                            sum_col17 += v as i128;
                        }
                    }
                }
                if p == Progress::NeedsInput {
                    break;
                }
            }
        }
        assert_eq!(total_rows, 270_000 + 30 + 1);
        let expected_sum: i128 = (0..heavy_rows)
            .filter(|&i| is_heavy(i))
            .chain(probed_non_heavy.iter().copied())
            .map(|i| i as i128 + 17)
            .sum();
        assert_eq!(sum_col17, expected_sum);
        drop(out);
        drop(probe_driver);
        drop(drivers);
        drop(build);
        drop(spec_run);
        assert_eq!(tas_run.rss_mem_used(), 0);
    }
    assert_eq!(tas.rss_mem_used(), 0);
}
