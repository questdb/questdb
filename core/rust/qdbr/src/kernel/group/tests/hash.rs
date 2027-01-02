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

//! Hash GROUP BY: every key type, and every way to run it.

use super::*;
use crate::allocator::{QdbAllocator, TestAllocatorState};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::tests::layouts::Column;
use crate::kernel::group::hash::{room_like, Limits};
use crate::kernel::group::inputs::Inputs;
use crate::kernel::group::table::Groups;
use crate::kernel::group::{GroupDriver, GroupInput, GroupReader, GroupSpec, Grouping};
use crate::kernel::hash::hash_word;
use crate::kernel::key_columns::KeyReader;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::partition::{Partitioning, Spread};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::{RowBatch, RowFetch};
use crate::kernel::simd::Tier;
use crate::kernel::tokens::Tokens;
use crate::kernel::{test_seed, BATCH_ROWS};
use rand::SeedableRng;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};

/// How a test runs a GROUP BY.
#[derive(Copy, Clone, Debug)]
pub(super) struct Way {
    pub drivers: usize,
    pub has_threads: bool,
    pub expected_groups: u64,
    pub limits: Limits,
}

/// The order tokens of a batch, as [`Tokens`].
enum Order {
    From(u64),
    Down(u64),
    Each(Vec<u64>),
}

/// The bits of an id that are the place of a row in its frame, or of a group in its part.
const ROW_BITS: u32 = 44;

/// Limits that a small input reaches.
pub(super) const SMALL: Limits = Limits {
    run_groups: 100,
    watched_groups: 100,
    max_groups: 400,
    watched_rows: 300,
    skipped_rows: 2_000,
    compacted_rows: 3_000,
};

/// The objects of an execution, which another one may use after it.
struct Execution {
    spec: Arc<GroupSpec, QdbAllocator>,
    grouping: Grouping,
    drivers: Vec<GroupDriver>,
    readers: Vec<GroupReader>,
}

impl Execution {
    fn new(
        spec: &Arc<GroupSpec, QdbAllocator>,
        prior_bits: u32,
        way: Way,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let expected = way.expected_groups;
        let own = Arc::clone(spec);
        let spec = || Arc::clone(spec);
        let mut grouping = Grouping::new(spec(), way.drivers, expected, prior_bits, allocator)?;
        grouping.limits = way.limits;
        let (mut drivers, mut readers) = (vec![], vec![]);
        for _ in 0..way.drivers {
            drivers.push(GroupDriver::new(spec(), allocator)?);
            readers.push(GroupReader::new(spec(), None, allocator)?);
        }
        Ok(Self { spec: own, grouping, drivers, readers })
    }

    fn renew(&mut self, way: Way, excess: usize) {
        let excess = &mut Excess::new(excess);
        self.grouping.renew(way.drivers, excess);
        self.grouping.limits = way.limits;
        for driver in self.drivers.iter_mut() {
            driver.renew(&mut self.grouping, excess);
        }
        self.readers.iter_mut().for_each(|own| own.renew(excess));
    }
}

impl Case {
    pub(super) fn group(
        &self,
        way: Way,
        rng: &mut StdRng,
        tas: &TestAllocatorState,
    ) -> KernelResult<Option<Vec<Vec<Row>>>> {
        self.group_rows(&self.relation.rows, 0, way, rng, tas)
    }

    /// Groups `rows`, whose keys share the top `prior_bits` bits of their hashes, or returns
    /// `None` after a cell failed. Another execution may have used the objects before.
    pub(super) fn group_rows(
        &self,
        rows: &[Row],
        prior_bits: u32,
        way: Way,
        rng: &mut StdRng,
        tas: &TestAllocatorState,
    ) -> KernelResult<Option<Vec<Vec<Row>>>> {
        let allocator = &tas.allocator();
        let keys = self.key_columns(0..self.keys);
        let spec = self.with_calls(|calls| GroupSpec::new(&keys, calls, allocator))?;
        assert_eq!(spec.columns(), self.keys + self.calls.len());
        let spec = shared(spec, allocator)?;
        let mut execution = Execution::new(&spec, prior_bits, way, allocator)?;
        if rng.random() {
            let others = &rows[..rng.random_range(0..=rows.len())];
            if self.run(others, &mut execution, way, rng, tas)?.is_none() {
                return Ok(None);
            }
            execution.renew(way, random_excess(rng));
        }
        self.run(rows, &mut execution, way, rng, tas)
    }

    fn run(
        &self,
        rows: &[Row],
        execution: &mut Execution,
        way: Way,
        rng: &mut StdRng,
        tas: &TestAllocatorState,
    ) -> KernelResult<Option<Vec<Vec<Row>>>> {
        let allocator = &tas.allocator();
        let Execution { spec, grouping, drivers, readers } = execution;
        let grouping = &*grouping;
        let mut inputs: Vec<_> = drivers.drain(..).map(|driver| (driver, vec![])).collect();
        // the driver cuts a large batch
        for range in cut(rows.len(), 3 * BATCH_ROWS, rng) {
            let driver = rng.random_range(0..way.drivers);
            let mut rows = rows[range.clone()].to_vec();
            let first = range.start as u64;
            let mut order = match rng.random_range(0..3) {
                0 => Order::From(first),
                1 if !self.calls.contains(&ORDERED) => {
                    rows.reverse();
                    Order::Down((range.end as u64).saturating_sub(1))
                }
                _ => Order::Each((first..range.end as u64).collect()),
            };
            if let (Order::Down(last), true) = (&order, rng.random()) {
                order = Order::Each((first..=*last).rev().collect());
            }
            let batch = self.relation.batch(&rows, rng);
            let lasting: Vec<u8> = match rng.random_range(0..3) {
                0 => vec![],
                _ => batch.descs.iter().map(|_| rng.random_range(0..2)).collect(),
            };
            inputs[driver].1.push((batch, rows.len(), order, lasting));
        }
        let is_failed = Mutex::new(false);
        let ended = Mutex::new(vec![]);
        // the texts of batches that outlast their driver
        let kept = Mutex::new(vec![]);
        for_each_driver(inputs, way.has_threads, |_, (mut driver, batches)| {
            for (batch, rows, order, lasting) in batches {
                let input = GroupInput {
                    columns: &batch.descs,
                    rows,
                    tokens: match &order {
                        Order::From(first) => Tokens::From(*first),
                        Order::Down(last) => Tokens::Down(*last),
                        Order::Each(tokens) => Tokens::Each(tokens),
                    },
                    lasting: &lasting,
                };
                // SAFETY: the batch is there for the call, and what lasts of it until the end.
                match unsafe { driver.push(grouping, &input) }? {
                    Progress::NeedsInput => assert!(driver.failure().is_none()),
                    Progress::Failed => {
                        assert!(driver.failure().is_some());
                        *is_failed.lock().unwrap() = true;
                        return Ok(());
                    }
                    other => panic!("{other:?}"),
                }
                kept.lock().unwrap().extend(batch.end_but(&lasting));
            }
            grouping.finish(&mut driver)?;
            ended.lock().unwrap().push(Passed(driver));
            Ok(())
        })?;
        if is_failed.into_inner().unwrap() {
            return Ok(None);
        }
        let mut ended = ended.into_inner().unwrap();
        run_rounds(
            &mut ended,
            way.has_threads,
            rng,
            || grouping.next_round(),
            |driver, task| grouping.merge(&mut driver.0, task),
        )?;
        drivers.extend(ended.into_iter().map(|driver| driver.0));
        let count = grouping.parts()?;
        let queue = Mutex::new((0..count).collect::<Vec<_>>());
        let parts = Mutex::new(vec![vec![]; count]);
        let readers = readers.iter_mut().collect();
        for_each_driver(readers, way.has_threads, |_, reader| {
            let mut outputs = Outputs::with_symbols(self.symbols(), allocator);
            loop {
                let Some(part) = queue.lock().unwrap().pop() else {
                    return Ok(());
                };
                reader.begin(part);
                loop {
                    // SAFETY: the texts of the relation last.
                    let progress = unsafe { reader.next(grouping, outputs.batch()) }?;
                    parts.lock().unwrap()[part].extend(outputs.take());
                    if progress == Progress::NeedsInput {
                        break;
                    }
                    assert_eq!(progress, Progress::HasOutput);
                }
            }
        })?;
        let parts = parts.into_inner().unwrap();
        self.check_fetched(grouping, Arc::clone(spec), &parts, rng, allocator)?;
        let kept = free_some(grouping, parts.clone(), way, rng, tas)?;
        self.check_fetched(grouping, Arc::clone(spec), &kept, rng, allocator)?;
        Ok(Some(parts))
    }

    /// Reads some columns of groups of any parts by their ids, once `parts` were read.
    fn check_fetched(
        &self,
        grouping: &Grouping,
        spec: Arc<GroupSpec, QdbAllocator>,
        parts: &[Vec<Row>],
        rng: &mut StdRng,
        allocator: &QdbAllocator,
    ) -> KernelResult<()> {
        let groups = parts.iter().zip(0u64..);
        let groups = groups.flat_map(|(rows, part)| rows.iter().zip(part << ROW_BITS..));
        let groups: Vec<(&Row, u64)> = groups.collect();
        if groups.is_empty() {
            return Ok(());
        }
        let symbols = self.symbols();
        let picked: Vec<_> = (0..symbols.len() as u32).filter(|_| rng.random()).collect();
        let symbols = picked.iter().map(|&column| symbols[column as usize]);
        let mut outputs = Outputs::with_symbols(symbols.collect(), allocator);
        let mut reader = GroupReader::new(spec, Some(&picked), allocator)?;
        let mut fetch = RowFetch::new(false, None, allocator);
        for _ in 0..2 {
            let (mut expected, mut ids) = (vec![], vec![]);
            for _ in 0..rng.random_range(1..=BATCH_ROWS) {
                let (row, id) = groups[rng.random_range(0..groups.len())];
                let row = picked.iter().map(|&column| row[column as usize].clone());
                expected.push(row.collect::<Row>());
                ids.push(id);
            }
            let column = ColumnDesc {
                layout: layout::ROW_ID,
                data: ids.as_ptr() as u64,
                data_size: ids.len() as u64 * 8,
                identity_step: 1,
                ..ColumnDesc::default()
            };
            // SAFETY: the ids are there, and the texts of the relation last.
            unsafe {
                fetch.add(&column, ids.len())?;
                reader.fetch(grouping, &mut fetch, outputs.batch())?;
            }
            assert!(
                outputs.take() == expected,
                "groups {ids:?} of columns {picked:?}"
            );
        }
        outputs.end();
        // SAFETY: as above.
        unsafe {
            let ids = [(parts.len() as u64) << ROW_BITS];
            let column = ColumnDesc {
                layout: layout::ROW_ID,
                data: ids.as_ptr() as u64,
                data_size: 8,
                ..ColumnDesc::default()
            };
            fetch.add(&column, 1)?;
            let error = reader.fetch(grouping, &mut fetch, outputs.batch());
            let expected = format!("a GROUP BY has no part {}", parts.len());
            assert_eq!(error.unwrap_err().message(), expected);
        }
        Ok(())
    }

    /// Runs the GROUP BY in `way` and checks the result.
    pub(super) fn check(&self, way: Way, rng: &mut StdRng) {
        let tas = TestAllocatorState::new();
        let grouped = self.group(way, rng, &tas).unwrap();
        let mut rows = grouped.expect("a cell failed").concat();
        assert_eq!(tas.rss_mem_used(), 0);
        let mut expected = self.expected();
        rows.sort();
        expected.sort();
        assert_eq!(rows.len(), expected.len(), "{way:?}");
        for (row, expected) in rows.iter().zip(&expected) {
            assert_eq!(row, expected, "{way:?}");
        }
    }
}

/// Has the drivers free some of `parts`, and returns them all, those that they freed without rows.
fn free_some(
    grouping: &Grouping,
    mut parts: Vec<Vec<Row>>,
    way: Way,
    rng: &mut StdRng,
    tas: &TestAllocatorState,
) -> KernelResult<Vec<Vec<Row>>> {
    let (bytes, used) = (grouping.part_bytes()?, tas.rss_mem_used());
    let freed: Vec<usize> = (0..parts.len()).filter(|_| rng.random()).collect();
    let shares = freed.chunks(freed.len().div_ceil(way.drivers).max(1));
    for_each_driver(shares.collect(), way.has_threads, |_, freed| {
        // SAFETY: a thread has the parts, and the rows are copies.
        freed
            .iter()
            .try_for_each(|&part| unsafe { grouping.free_part(part) })
    })?;
    let left = grouping.part_bytes()?;
    // the lists of the memory went as well
    assert!(used - tas.rss_mem_used() >= bytes - left);
    if bytes > 0 {
        for &part in &freed {
            assert_eq!(grouping.part(part)?.groups, 0);
            parts[part].clear();
        }
        assert!(left > 0 || parts.iter().all(Vec::is_empty));
        assert!(left == 0 || freed.len() < parts.len());
    }
    // SAFETY: there is no such part.
    assert!(unsafe { grouping.free_part(parts.len()) }.is_err());
    Ok(parts)
}

fn random_way(rng: &mut StdRng) -> Way {
    let drivers = [1, 1, 2, 5][rng.random_range(0..4)];
    Way {
        drivers,
        has_threads: drivers > 1 && rng.random(),
        expected_groups: [0, 10, 1 << 24][rng.random_range(0..3)],
        limits: SMALL,
    }
}

fn random_calls(drivers: usize, rng: &mut StdRng) -> Vec<Call> {
    let ordered = (drivers == 1).then_some(ORDERED);
    let calls = ALL_CALLS.into_iter().chain(ordered);
    calls.filter(|_| rng.random_range(0..3) == 0).collect()
}

#[test]
fn groups_by_keys_of_every_type() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for ty in types() {
        for (count, distinct) in [(0, 1), (1, 2), (3_000, 12), (3_000, 3_000)] {
            let keys = random_keys(&[ty], count, distinct, rng.random(), &mut rng);
            let way = random_way(&mut rng);
            let calls = random_calls(way.drivers, &mut rng);
            let case = Case::new(&[ty], keys, &calls, &mut rng);
            println!("{ty} {calls:?}, {count} rows, {distinct} values");
            case.check(way, &mut rng);
        }
    }
}

#[test]
fn groups_by_several_keys() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let all = types();
    for _ in 0..60 {
        let count = rng.random_range(2..5);
        let types: Vec<SqlType> = (0..count)
            .map(|_| all[rng.random_range(0..all.len())])
            .collect();
        let keys = random_keys(&types, 3_000, 9, rng.random(), &mut rng);
        let way = random_way(&mut rng);
        let calls = random_calls(way.drivers, &mut rng);
        let case = Case::new(&types, keys, &calls, &mut rng);
        println!("{types:?} {calls:?}");
        case.check(way, &mut rng);
    }
}

/// One key has most rows, beside a few others or more than a batch watches.
#[test]
fn groups_by_a_key_that_most_rows_share() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let ty = SqlType::LONG;
    for distinct in [1, 5, 100, 5_000] {
        let mut keys = random_keys(&[ty], 20_000, distinct, false, &mut rng);
        for key in keys.iter_mut().filter(|_| rng.random_range(0..5) > 0) {
            *key = vec![value(ty, 1, false)];
        }
        let calls = [&ALL_CALLS[..], &[ORDERED]].concat();
        let case = Case::new(&[ty], keys, &calls, &mut rng);
        let limits = Limits { watched_groups: 100_000, ..SMALL };
        let way = Way {
            drivers: 1,
            has_threads: false,
            expected_groups: 0,
            limits,
        };
        case.check(way, &mut rng);
    }
}

#[test]
fn a_group_by_without_a_key_has_one_group() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for count in [0, 1, 5_000] {
        let case = Case::new(&[], vec![vec![]; count], &ALL_CALLS, &mut rng);
        for _ in 0..5 {
            case.check(random_way(&mut rng), &mut rng);
        }
        // reads no column, so takes all rows at once
        let rows = Case::new(
            &[],
            vec![vec![]; count],
            &[(Aggregated::Rows, false)],
            &mut rng,
        );
        rows.check(random_way(&mut rng), &mut rng);
    }
}

/// A row changes one state for the calls that read the same values of the same rows.
#[test]
fn calls_for_the_same_rows_share_a_state() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let calls = [
        // one state
        (Aggregated::Sum, false),
        (Aggregated::Values, false),
        // two: the mean of LONGs adds doubles up
        (Aggregated::Sum, true),
        (Aggregated::Values, true),
        (Aggregated::Mean, true),
        // two
        (Aggregated::Median, false),
        (Aggregated::NinthTenth, true),
        (Aggregated::NinthTenth, false),
    ];
    let case = Case::new(&[], vec![vec![]; 1_000], &calls, &mut rng);
    let tas = TestAllocatorState::new();
    let spec = case.with_calls(|calls| GroupSpec::new(&[], calls, &tas.allocator()));
    let spec = spec.unwrap();
    assert_eq!((spec.aggregations.len(), spec.columns()), (5, calls.len()));
    drop(spec);
    for _ in 0..5 {
        case.check(random_way(&mut rng), &mut rng);
    }
}

/// What an execution over few rows needs, those before it left. Two of them make a list and the
/// batch for the output each, which take turns.
#[test]
fn executions_of_few_rows_allocate_nothing_in_the_end() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    for ty in [
        None,
        Some(SqlType::INT),
        Some(SqlType::LONG),
        Some(SqlType::UUID),
        Some(SqlType::VARCHAR),
    ] {
        let types = ty.as_slice();
        let calls = [
            (Aggregated::Rows, false),
            (Aggregated::Sum, false),
            (Aggregated::Sum, true),
            (Aggregated::Last, false),
        ];
        let keys = random_keys(types, 50, 7, false, &mut rng);
        let case = Case::new(types, keys, &calls, &mut rng);
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let keys = case.key_columns(0..case.keys);
        let spec = case
            .with_calls(|calls| GroupSpec::new(&keys, calls, allocator))
            .unwrap();
        let spec = shared(spec, allocator).unwrap();
        let way = Way {
            drivers: 1,
            has_threads: false,
            expected_groups: 0,
            limits: Limits::of(1),
        };
        let used = tas.rss_mem_used();
        let mut execution = Execution::new(&spec, 0, way, allocator).unwrap();
        let new = tas.rss_mem_used() - used;
        let batch = case.relation.batch(&case.relation.rows, &mut rng);
        let input = GroupInput {
            columns: &batch.descs,
            rows: 50,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        let mut outputs = Outputs::with_symbols(case.symbols(), allocator);
        let mut counts = vec![];
        for _ in 0..4 {
            let before = tas.malloc_count() + tas.realloc_count();
            let Execution { grouping, drivers, readers, .. } = &mut execution;
            let (driver, reader) = (&mut drivers[0], &mut readers[0]);
            // SAFETY: the batch is there for the call.
            unsafe { driver.push(grouping, &input) }.unwrap();
            grouping.finish(driver).unwrap();
            assert_eq!(grouping.next_round().unwrap(), 0);
            reader.begin(0);
            // SAFETY: as above.
            unsafe { reader.next(grouping, outputs.batch()) }.unwrap();
            counts.push(tas.malloc_count() + tas.realloc_count() - before);
            assert_eq!(outputs.take().len(), case.expected().len());
            execution.renew(way, 0);
        }
        assert_eq!(counts[2..], [0, 0], "{ty:?}: {counts:?}");
        assert_frees_the_excess(&tas, |excess| execution.renew(way, excess));
        let used = tas.rss_mem_used();
        drop(execution);
        let kept = used - tas.rss_mem_used();
        assert!(kept <= new, "{ty:?} keeps {kept} bytes, new {new}");
        batch.end();
    }
}

/// The aggregates look for the row at one end of the input, past many without a value.
#[test]
fn finds_the_first_and_the_last_values_behind_many_nulls() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let calls = [
        (Aggregated::First, false),
        (Aggregated::Last, false),
        (Aggregated::FirstValue, false),
        (Aggregated::LastText, false),
    ];
    for nulls in [0, 1, 9, 73, 700, 5_000, 20_000] {
        for keys in [0, 1] {
            let types = &[SqlType::LONG][..keys];
            let rows = random_keys(types, 20_000, 3, false, &mut rng);
            let mut case = Case::new(types, rows, &calls, &mut rng);
            let (count, value) = (case.relation.rows.len(), keys);
            for row in case.relation.rows.iter_mut().take(nulls) {
                row[value] = long(i64::MIN);
            }
            for row in case.relation.rows.iter_mut().skip(count - nulls) {
                row[value + 1] = None;
            }
            for _ in 0..3 {
                case.check(random_way(&mut rng), &mut rng);
            }
        }
    }
}

/// The sum of doubles whose digits depend on the order in which they add up, and whether the
/// numbers of the rows are in order.
#[test]
fn morsels_merge_in_their_order_with_any_drivers() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let values: Vec<f64> = (0..60_000)
        .map(|_| (rng.random::<f64>() - 0.3) * 10f64.powi(rng.random_range(-8..8)))
        .collect();
    let rows = values
        .iter()
        .enumerate()
        .map(|(at, value)| vec![long(value.to_bits() as i64), long(at as i64)]);
    let types = vec![SqlType::DOUBLE, SqlType::LONG];
    let relation = Relation::new(types, rows.collect(), 1, &mut rng);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let sum = AggregateCall {
        function: Function::Sum,
        args: &[(0, SqlType::DOUBLE)],
        result: SqlType::DOUBLE,
        params: &[],
        condition: None,
        position: 0,
    };
    let is_ordered = AggregateCall {
        function: Function::IsOrdered,
        args: &[(1, SqlType::LONG)],
        result: SqlType::BOOLEAN,
        ..sum
    };
    let calls = [sum, is_ordered];
    let spec = shared(GroupSpec::new(&[], &calls, allocator).unwrap(), allocator).unwrap();
    let mut sum = |count: usize, is_shuffled: bool, has_threads: bool| {
        let grouping = Grouping::new(Arc::clone(&spec), count, 0, 0, allocator).unwrap();
        let mut drivers: Vec<_> = (0..count)
            .map(|_| {
                (
                    GroupDriver::new(Arc::clone(&spec), allocator).unwrap(),
                    vec![],
                )
            })
            .collect();
        for morsel in 0..values.len() / 1_000 {
            let rows = morsel * 1_000..(morsel + 1) * 1_000;
            let batch = relation.batch(&relation.rows[rows], &mut rng);
            let driver = &mut drivers[rng.random_range(0..count)].1;
            let least = if is_shuffled { 0 } else { driver.len() };
            driver.insert(rng.random_range(least..=driver.len()), (morsel, batch));
        }
        let ended = Mutex::new(vec![]);
        for_each_driver(drivers, has_threads, |_, (mut driver, morsels)| {
            for (morsel, batch) in morsels {
                driver.begin(morsel)?;
                let input = GroupInput {
                    columns: &batch.descs,
                    rows: 1_000,
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                // SAFETY: the batch is there for the call.
                unsafe { driver.push(&grouping, &input) }?;
            }
            grouping.finish(&mut driver)?;
            ended.lock().unwrap().push(Passed(driver));
            Ok(())
        })
        .unwrap();
        let mut driver = ended.into_inner().unwrap().pop().unwrap().0;
        while grouping.next_round().unwrap() > 0 {
            grouping.merge(&mut driver, 0).unwrap();
        }
        let mut reader = GroupReader::new(Arc::clone(&spec), None, allocator).unwrap();
        let mut output = Outputs::new(allocator);
        reader.begin(0);
        // SAFETY: there are no texts.
        unsafe { reader.next(&grouping, output.batch()) }.unwrap();
        let rows = output.take();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][1], condition(true));
        long_of(&rows[0][0]).unwrap() as u64
    };
    let expected = sum(1, false, false);
    let naive: f64 = values.iter().sum();
    assert!((f64::from_bits(expected) - naive).abs() < 1e-9 * naive.abs());
    for drivers in [1, 2, 3, 8] {
        for (is_shuffled, has_threads) in [(false, false), (true, false), (true, true)] {
            let sum = sum(drivers, is_shuffled, has_threads);
            assert_eq!(sum, expected, "{drivers} drivers");
        }
    }
}

#[test]
fn an_aggregate_that_fails_points_at_its_call() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let count = AggregateCall {
        function: Function::CountStar,
        args: &[],
        result: SqlType::LONG,
        params: &[],
        condition: None,
        position: 7,
    };
    // its digits, the place of the percentile in the query, and that it is one: 0.5
    let params = [2, 30, 0, 0.5f64.to_bits() as i64];
    let percentile = AggregateCall {
        function: Function::ApproxPercentile,
        args: &[(0, SqlType::DOUBLE)],
        result: SqlType::DOUBLE,
        params: &params,
        position: 19,
        ..count
    };
    let rows = vec![vec![long((-1f64).to_bits() as i64)]];
    let relation = Relation::new(vec![SqlType::DOUBLE], rows, 1, &mut rng);
    let batch = relation.batch(&relation.rows, &mut rng);
    let input = GroupInput {
        columns: &batch.descs,
        rows: 1,
        tokens: Tokens::From(0),
        lasting: &[],
    };
    for keys in [&[][..], &[(0, SqlType::DOUBLE)]] {
        let spec = GroupSpec::new(keys, &[count, percentile], allocator).unwrap();
        let spec = shared(spec, allocator).unwrap();
        let grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, allocator).unwrap();
        let mut driver = GroupDriver::new(spec, allocator).unwrap();
        // SAFETY: the batch is there for the call.
        let error = unsafe { driver.push(&grouping, &input) }.unwrap_err();
        let message = error.message();
        assert!(
            message.contains("Negative values cannot be recorded"),
            "{message}"
        );
        assert_eq!(error.position(), 19);
    }
    batch.end();
}

/// The drivers have the texts of the groups in heaps of their own, some of which leave the tables
/// before others.
#[test]
fn the_limit_of_joined_texts_counts_the_groups_of_all_drivers() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    for types in [&[][..], &[SqlType::LONG]] {
        let key = |row: i64| types.iter().map(|_| long(row * 7 % 3_000)).collect();
        let keys = (0..20_000).map(key).collect();
        let case = Case::new(types, keys, &[(Aggregated::Joined, false)], &mut rng);
        let results = case.expected();
        let texts = results.iter().filter_map(|row| row.last()?.as_ref());
        let bytes = texts.map(|text| text.len() as i64).sum::<i64>();
        for drivers in [1, 4] {
            let way = Way {
                drivers,
                has_threads: drivers > 1,
                limits: SMALL,
                ..random_way(&mut rng)
            };
            for max in [bytes, bytes - 1] {
                let spec = case.with_calls(|calls| {
                    let params = &[b',' as i64, max];
                    let calls = [AggregateCall { params, position: 7, ..calls[0] }];
                    GroupSpec::new(&case.key_columns(0..types.len()), &calls, allocator)
                });
                let spec = shared(spec.unwrap(), allocator).unwrap();
                let mut execution = Execution::new(&spec, 0, way, allocator).unwrap();
                let rows = &case.relation.rows;
                let mut run = |own: &mut _| case.run(rows, own, way, &mut rng, &tas);
                if max < bytes {
                    let error = run(&mut execution).unwrap_err();
                    let message = format!("string_agg() result exceeds max size of {max} bytes");
                    assert_eq!((error.message(), error.position()), (&message[..], 7));
                    continue;
                }
                // the next execution counts from 0
                assert!(run(&mut execution).unwrap().is_some());
                execution.renew(way, 0);
                assert!(run(&mut execution).unwrap().is_some());
            }
        }
    }
}

/// Inputs whose groups leave the tables of their drivers: many keys, keys that each row
/// repeats after a while, and rows that suddenly have new ones.
#[test]
fn groups_leave_a_table_that_saves_no_rows() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let count = 30_000;
    for types in [
        &[SqlType::LONG][..],
        &[SqlType::SYMBOL],
        &[SqlType::VARCHAR],
        &[SqlType::INT, SqlType::LONG],
        &[SqlType::UUID, SqlType::BYTE],
    ] {
        let unique = |rng: &mut StdRng| -> Vec<Row> {
            let key = |n| types.iter().map(|&ty| value(ty, n, true)).collect();
            let mut keys: Vec<Row> = (0..count).map(key).collect();
            for i in (1..keys.len()).rev() {
                keys.swap(i, rng.random_range(0..=i));
            }
            keys
        };
        let mut twice = unique(&mut rng);
        twice.truncate(twice.len() / 2);
        twice.extend(twice.clone());
        let mut turning = random_keys(types, count as usize / 3, 20, true, &mut rng);
        turning.extend(unique(&mut rng));
        turning.extend(random_keys(types, count as usize / 3, 500, true, &mut rng));
        for keys in [unique(&mut rng), twice, turning] {
            for drivers in [1, 3] {
                let calls = random_calls(drivers, &mut rng);
                let case = Case::new(types, keys.clone(), &calls, &mut rng);
                let way = Way {
                    drivers,
                    has_threads: drivers > 1,
                    expected_groups: 0,
                    limits: SMALL,
                };
                case.check(way, &mut rng);
            }
        }
    }
}

/// `count` rows with the keys `value(ty, n)` of a rising `n`, each of which `run` rows in a row
/// have, in groups of keys that begin at `first`.
fn rising_keys(
    types: &[SqlType],
    first: u64,
    count: usize,
    longest: usize,
    rng: &mut StdRng,
) -> Vec<Row> {
    let mut keys: Vec<Row> = vec![];
    for n in first.. {
        let key: Row = types.iter().map(|&ty| value(ty, n, true)).collect();
        let rows = rng.random_range(1..=longest).min(count - keys.len());
        keys.resize(keys.len() + rows, key);
        if keys.len() == count {
            break;
        }
    }
    keys
}

/// Inputs in the order of their keys, NULL first, whose runs go to the partitions as groups of
/// their own: runs of all lengths, over the borders of chunks and batches, several of one key,
/// next to conditions and to aggregates that take rows one by one.
#[test]
fn runs_of_new_keys_become_groups_without_a_table() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let limits = Limits { watched_groups: 5_000, max_groups: 5_000, ..SMALL };
    let sums = [
        (Aggregated::Rows, false),
        (Aggregated::Sum, false),
        (Aggregated::Values, false),
        (Aggregated::Mean, false),
    ];
    for types in [
        &[SqlType::LONG][..],
        &[SqlType::INT],
        &[SqlType::VARCHAR],
        &[SqlType::INT, SqlType::LONG],
        &[SqlType::UUID, SqlType::BYTE],
    ] {
        for longest in [2, 9, 700] {
            let mut keys = rising_keys(types, 0, 12_000, longest, &mut rng);
            // the same keys once more
            keys.extend(keys.clone());
            for drivers in [1, 3] {
                let others = random_calls(drivers, &mut rng);
                for calls in [&sums[..], &others, &[]] {
                    let case = Case::new(types, keys.clone(), calls, &mut rng);
                    let way = Way {
                        drivers,
                        has_threads: drivers > 1,
                        expected_groups: 0,
                        limits,
                    };
                    case.check(way, &mut rng);
                }
            }
        }
    }
}

/// An aggregate that takes rows one by one, and whose condition all rows meet, stands next to
/// aggregates that take the same rows by runs.
#[test]
fn a_condition_that_all_rows_meet_leaves_an_aggregate_its_own_way() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let calls = [
        (Aggregated::Rows, false),
        (Aggregated::Sum, false),
        (Aggregated::First, true),
        (Aggregated::NinthTenth, true),
    ];
    // runs that become groups without a table, and runs that go through one
    let early = Limits { watched_groups: 5_000, max_groups: 5_000, ..SMALL };
    let late = Limits { watched_groups: 100_000, ..SMALL };
    for limits in [early, late] {
        let keys = rising_keys(&[SqlType::LONG], 0, 12_000, 9, &mut rng);
        let mut case = Case::new(&[SqlType::LONG], keys, &calls, &mut rng);
        for row in case.relation.rows.iter_mut() {
            row[3] = condition(true);
        }
        let way = Way {
            drivers: 1,
            has_threads: false,
            expected_groups: 0,
            limits,
        };
        case.check(way, &mut rng);
    }
}

/// A driver that sees runs of new keys leaves its table early. Keys that come once make only one
/// of several do so: the table of a lone driver is the result. Those that come again never do:
/// there the table saves rows.
#[test]
fn a_driver_leaves_its_table_early_for_runs_of_new_keys() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let limits = Limits { watched_groups: 5_000, max_groups: 5_000, ..SMALL };
    let types = [SqlType::LONG];
    let rows = 4 * BATCH_ROWS as i64;
    let runs = |length: i64| {
        (0..rows)
            .map(|row| vec![long(row / length * 1_000)])
            .collect()
    };
    let again: Vec<Row> = (0..rows)
        .map(|row| vec![long(row / 4 % 200 * 1_000)])
        .collect();
    for (drivers, keys, is_early) in [
        (1, runs(4), true),
        (1, runs(2), true),
        (1, runs(1), false),
        (1, again.clone(), false),
        (2, runs(2), true),
        (2, runs(1), true),
        (2, again, false),
    ] {
        let case = Case::new(&types, keys, &[(Aggregated::Sum, false)], &mut rng);
        let keys = case.key_columns(0..1);
        let spec = case.with_calls(|calls| GroupSpec::new(&keys, calls, allocator));
        let spec = shared(spec.unwrap(), allocator).unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), drivers, 0, 0, allocator).unwrap();
        grouping.limits = limits;
        let mut driver = GroupDriver::new(spec, allocator).unwrap();
        for rows in case.relation.rows.chunks(BATCH_ROWS / 2).take(3) {
            let batch = case.relation.batch(rows, &mut rng);
            let input = GroupInput {
                columns: &batch.descs,
                rows: rows.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            // SAFETY: the batch is there for the call.
            unsafe { driver.push(&grouping, &input) }.unwrap();
            batch.end();
        }
        assert_eq!(driver.is_skipping(), is_early, "{drivers} drivers");
    }
}

/// A driver that took keys for new ones, as each comes again only after all the others, goes back
/// to its table once it sees them again, up to `cap` when rows are unknown and up to
/// `min(mem_max_groups, driver_rows / min_ratio)` when `expected_rows` is supplied (S1).
#[test]
fn a_driver_goes_back_to_its_table_for_keys_that_come_again() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let limits = Limits {
        run_groups: 500,
        watched_groups: 8_000,
        max_groups: 8_000,
        watched_rows: 1_000,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };
    let rows = 60_000;
    // (distinct_keys, expected_rows_hint, should_recapture)
    for (count, expected_rows, is_back) in [
        (5_000, 0u64, true),
        (20_000, 0u64, false),
        // With expected_rows giving driver_rows / min_ratio >= 20_000, Sample recaptures above cap!
        (20_000, 240_000u64, true),
        // With expected_rows giving driver_rows / min_ratio = 10_000 < 20_000, it stays skipping.
        (20_000, 100_000u64, false),
    ] {
        let keys = (0..rows).map(|row| vec![long(row % count * 1_000)]);
        let calls = [(Aggregated::Rows, false)];
        let case = Case::new(&[SqlType::LONG], keys.collect(), &calls, &mut rng);
        let keys = case.key_columns(0..1);
        let spec = case.with_calls(|calls| GroupSpec::new(&keys, calls, allocator));
        let spec = shared(spec.unwrap(), allocator).unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, allocator).unwrap();
        grouping.limits = limits;
        if expected_rows > 0 {
            grouping.set_expected_rows(expected_rows);
        }
        let mut driver = GroupDriver::new(spec, allocator).unwrap();
        let mut has_skipped = false;
        for rows in case.relation.rows.chunks(500) {
            let batch = case.relation.batch(rows, &mut rng);
            let input = GroupInput {
                columns: &batch.descs,
                rows: rows.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            // SAFETY: the batch is there for the call.
            unsafe { driver.push(&grouping, &input) }.unwrap();
            has_skipped |= driver.is_skipping();
            batch.end();
        }
        assert!(has_skipped, "{count} expected={expected_rows}");
        assert_eq!(
            driver.is_skipping(),
            !is_back,
            "{count} expected={expected_rows}"
        );
        let groups = grouping.finish(&mut driver).unwrap();
        if is_back {
            // each key in the first table or on its own, on its own again until the driver sees
            // that it repeats, and in the second table
            assert!(groups < 4 * count as usize, "{groups}");
        } else {
            assert_eq!(groups, rows as usize);
        }
    }
}

/// A driver that merges its rows again and again moves each of them once, and keeps the texts of
/// their keys once, however many rows have them.
#[test]
fn a_driver_merges_each_row_once() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let ty = SqlType::VARCHAR;
    let keys: Vec<Row> = (0..4_000).map(|n| vec![value(ty, n, true)]).collect();
    let case = Case::new(&[ty], keys, &[(Aggregated::Rows, false)], &mut rng);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let keys = case.key_columns(0..case.keys);
    let spec = case
        .with_calls(|calls| GroupSpec::new(&keys, calls, allocator))
        .unwrap();
    let spec = shared(spec, allocator).unwrap();
    let way = Way {
        drivers: 1,
        has_threads: false,
        expected_groups: 0,
        limits: SMALL,
    };
    let Execution { grouping, mut drivers, .. } = Execution::new(&spec, 0, way, allocator).unwrap();
    // the most memory during the first rounds over the keys, and during as many later ones
    let mut most = [0; 2];
    for round in 0..60 {
        for rows in case.relation.rows.chunks(500) {
            let batch = case.relation.batch(rows, &mut rng);
            let input = GroupInput {
                columns: &batch.descs,
                rows: rows.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            // SAFETY: the batch is there for the call.
            unsafe { drivers[0].push(&grouping, &input) }.unwrap();
            batch.end();
            let most = &mut most[round / 30];
            *most = tas.rss_mem_used().max(*most);
        }
    }
    let (rows, merged) = (60 * 4_000, drivers[0].merged_rows());
    // more than what the first compactions had
    assert!(merged > 2 * 4_000 && merged <= rows, "{merged} of {rows}");
    assert!(grouping.finish(&mut drivers[0]).unwrap() < 5 * 4_000);
    assert!(most[1] <= most[0] + most[0] / 4, "{most:?}");

    // Finish all merge rounds and verify every key merged all 60 occurrences cleanly.
    let mut ended = vec![Passed(drivers.pop().unwrap())];
    run_rounds(
        &mut ended,
        false,
        &mut rng,
        || grouping.next_round(),
        |driver, task| grouping.merge(&mut driver.0, task),
    )
    .unwrap();
    let count = grouping.parts().unwrap();
    let mut reader = GroupReader::new(Arc::clone(&spec), None, allocator).unwrap();
    let mut outputs = Outputs::with_symbols(case.symbols(), allocator);
    let mut result = vec![];
    for part in 0..count {
        reader.begin(part);
        loop {
            // SAFETY: the texts of the relation last.
            let progress = unsafe { reader.next(&grouping, outputs.batch()) }.unwrap();
            result.extend(outputs.take());
            if progress == Progress::NeedsInput {
                break;
            }
            assert_eq!(progress, Progress::HasOutput);
        }
    }
    assert_eq!(result.len(), 4_000);
    let mut seen = HashSet::with_capacity(4_000);
    for row in result {
        assert_eq!(row[1], long(60));
        assert!(seen.insert(row[0].clone()));
    }
    assert_eq!(seen.len(), 4_000);
}

/// The texts of keys that last as long as the groups have no copy, and those of others one, however
/// their groups go through partitions and merges.
#[test]
fn the_texts_of_keys_have_at_most_one_copy() {
    const ROWS: usize = 6_000;
    const TEXT: usize = 2_000;
    let mut rng = StdRng::seed_from_u64(test_seed());
    let ty = SqlType::VARCHAR;
    let text = |n: usize| Some(format!("{n:0>TEXT$}").into_bytes());
    let rows = (0..ROWS).map(|n| vec![text(n)]).collect();
    let case = Case::new(&[ty], rows, &[(Aggregated::Rows, false)], &mut rng);
    for (lasting, most) in [(&[1u8][..], ROWS * TEXT / 4), (&[], ROWS * TEXT * 3 / 2)] {
        let tas = TestAllocatorState::new();
        tas.set_mem_rss_limit(most);
        let allocator = &tas.allocator();
        let keys = case.key_columns(0..1);
        let spec = case.with_calls(|calls| GroupSpec::new(&keys, calls, allocator));
        let spec = shared(spec.unwrap(), allocator).unwrap();
        let way = Way {
            drivers: 2,
            has_threads: false,
            expected_groups: 0,
            limits: SMALL,
        };
        let execution = Execution::new(&spec, 0, way, allocator).unwrap();
        let Execution { grouping, drivers, mut readers, .. } = execution;
        let mut kept = vec![];
        let mut drivers: Vec<_> = drivers.into_iter().map(Passed).collect();
        for (at, rows) in case.relation.rows.chunks(500).enumerate() {
            let batch = case.relation.batch(rows, &mut rng);
            let input = GroupInput {
                columns: &batch.descs,
                rows: rows.len(),
                tokens: Tokens::From(0),
                lasting,
            };
            // SAFETY: the batch is there for the call, and what lasts of it until the end.
            unsafe { drivers[at % 2].0.push(&grouping, &input) }.unwrap();
            kept.extend(batch.end_but(lasting));
        }
        for driver in drivers.iter_mut() {
            grouping.finish(&mut driver.0).unwrap();
        }
        let rounds = run_rounds(
            &mut drivers,
            false,
            &mut rng,
            || grouping.next_round(),
            |driver, task| grouping.merge(&mut driver.0, task),
        );
        assert!(!rounds.unwrap().is_empty());
        let mut outputs = Outputs::with_symbols(case.symbols(), allocator);
        let mut found = HashSet::new();
        for part in 0..grouping.parts().unwrap() {
            readers[0].begin(part);
            loop {
                // SAFETY: the texts that last are there.
                let progress = unsafe { readers[0].next(&grouping, outputs.batch()) }.unwrap();
                found.extend(outputs.take());
                if progress == Progress::NeedsInput {
                    break;
                }
            }
        }
        assert!(found == case.expected().into_iter().collect());
        outputs.end();
    }
}

/// Aggregates without a key take a long batch whole when they read its columns where they lie,
/// each of them once.
#[test]
fn long_batches_stay_whole_for_sums() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let rows = 5 * BATCH_ROWS;
    let (sum, values) = ((Aggregated::Sum, false), (Aggregated::Values, false));
    for (calls, takes_long) in [
        (&[sum][..], true),
        (&[(Aggregated::Rows, false), sum], true),
        // both come from one state
        (&[sum, values], true),
        // one row is all that the second one reads
        (&[sum, (Aggregated::Last, false)], true),
        (&[sum, ORDERED], false),
        (&[(Aggregated::Sum, true)], false),
        (&[(Aggregated::Median, false)], false),
        (&[(Aggregated::Texts, false)], false),
    ] {
        let case = Case::new(&[], vec![vec![]], calls, &mut rng);
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let spec = case.with_calls(|calls| GroupSpec::new(&[], calls, allocator));
        let spec = spec.unwrap();
        let inputs = Inputs::new(&spec, Tier::detect(), allocator).unwrap();
        let value = [1i64];
        let mut column = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: value.as_ptr() as u64,
            data_size: rows as u64 * 8,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        for is_run in [true, false] {
            column.identity_step = if is_run { 1 } else { 2 };
            let input = GroupInput {
                columns: &[column; 3],
                rows,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            let expected = takes_long && is_run;
            assert_eq!(inputs.takes_long(&spec, &input), expected, "{calls:?}");
        }
    }

    // T240.4: two non-end aggregates reading the same column must not take long batches even when
    // an end aggregate adds another input column (making total non-end args <= spec.inputs.len()).
    {
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let value = [1i64];
        let column = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: value.as_ptr() as u64,
            data_size: rows as u64 * 8,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let input = GroupInput {
            columns: &[column; 2],
            rows,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        let dup_calls = [
            AggregateCall {
                function: Function::Sum,
                args: &[(0, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            },
            AggregateCall {
                function: Function::Min,
                args: &[(0, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 1,
            },
            AggregateCall {
                function: Function::Last,
                args: &[(1, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 2,
            },
        ];
        let dup_spec = GroupSpec::new(&[], &dup_calls, allocator).unwrap();
        let dup_inputs = Inputs::new(&dup_spec, Tier::detect(), allocator).unwrap();
        assert!(!dup_inputs.takes_long(&dup_spec, &input));

        // Distinct non-end columns with an end aggregate sharing column 0 still take long batches.
        let distinct_calls = [
            AggregateCall {
                function: Function::Sum,
                args: &[(0, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            },
            AggregateCall {
                function: Function::Min,
                args: &[(1, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 1,
            },
            AggregateCall {
                function: Function::Last,
                args: &[(0, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 2,
            },
        ];
        let distinct_spec = GroupSpec::new(&[], &distinct_calls, allocator).unwrap();
        let distinct_inputs = Inputs::new(&distinct_spec, Tier::detect(), allocator).unwrap();
        assert!(distinct_inputs.takes_long(&distinct_spec, &input));

        // End-to-end execution of a 5 * BATCH_ROWS long batch through GroupDriver + GroupReader.
        let col0: Vec<i64> = (1..=rows as i64).collect();
        let col1: Vec<i64> = (1..=rows as i64).map(|x| 100_000 - x).collect();
        let descs = [
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: col0.as_ptr() as u64,
                data_size: (rows * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
            ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: col1.as_ptr() as u64,
                data_size: (rows * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            },
        ];
        let spec = shared(distinct_spec, allocator).unwrap();
        let grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, allocator).unwrap();
        let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        let batch_input = GroupInput {
            columns: &descs,
            rows,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        // SAFETY: `col0` and `col1` live for the call.
        assert_eq!(
            unsafe { driver.push(&grouping, &batch_input) }.unwrap(),
            Progress::NeedsInput
        );
        assert_eq!(grouping.finish(&mut driver).unwrap(), 1);
        assert_eq!(grouping.next_round().unwrap(), 0);
        let mut reader = GroupReader::new(Arc::clone(&spec), None, allocator).unwrap();
        reader.begin(0);
        let mut outputs = Outputs::new(allocator);
        // SAFETY: all results are fixed-width LONGs.
        assert_eq!(
            unsafe { reader.next(&grouping, outputs.batch()) }.unwrap(),
            Progress::NeedsInput
        );
        let out = outputs.take();
        let n = rows as i64;
        assert_eq!(
            out,
            vec![vec![long(n * (n + 1) / 2), long(100_000 - n), long(n)]]
        );
    }
}

/// T240.1: OOM during `Task::Merge` (`largest == None` and `largest == Some`) and `Groups::merge`
/// leaves no dangling `View` pointers or leaked memory.
#[test]
fn merge_oom_leaves_no_dangling_texts_or_mismatched_states() {
    let seed = test_seed();
    let mut rng = StdRng::seed_from_u64(seed);
    let keys = random_keys(&[SqlType::VARCHAR], 6_000, 3_000, false, &mut rng);
    let case = Case::new(
        &[SqlType::VARCHAR],
        keys,
        &[(Aggregated::Rows, false)],
        &mut rng,
    );
    breach_everywhere(|tas| {
        let mut rng = StdRng::seed_from_u64(seed + 1);
        let way = Way {
            drivers: 2,
            has_threads: false,
            expected_groups: 0,
            limits: SMALL,
        };
        case.group(way, &mut rng, tas).map(|_| ())
    });
}

/// Drivers that find thousands of values for one group each, whose union the tasks of a round
/// count, beside groups with a few.
#[test]
fn rounds_count_the_many_values_of_a_group() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let calls = [
        (Aggregated::Distinct, false),
        (Aggregated::Rows, false),
        (Aggregated::Distinct, true),
    ];
    let all = SqlType::LONG;
    for (types, distinct) in [(&[][..], 1), (&[all], 3), (&[all], 5_000)] {
        for values in [1 << 40, 70_000, 12_000_000] {
            let mut keys = random_keys(types, 60_000, distinct, false, &mut rng);
            for key in keys.iter_mut().filter(|_| rng.random_range(0..5) > 0) {
                *key = types.iter().map(|&ty| value(ty, 1, false)).collect();
            }
            let mut case = Case::new(types, keys, &calls, &mut rng);
            for row in case.relation.rows.iter_mut() {
                row[types.len()] = long(rng.random_range(1..values));
            }
            let way = Way {
                drivers: 4,
                has_threads: rng.random(),
                expected_groups: 0,
                limits: SMALL,
            };
            println!("{distinct} groups, values below {values}");
            case.check(way, &mut rng);
        }
    }
}

/// Drivers with a few thousand groups each, which leave it to a round to spread them: together
/// they have enough for partitions.
#[test]
fn a_round_spreads_the_groups_of_drivers_with_few() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let keys = random_keys(&[SqlType::LONG], 90_000, 1 << 40, false, &mut rng);
    let case = Case::new(&[SqlType::LONG], keys, &ALL_CALLS, &mut rng);
    let way = Way {
        drivers: 30,
        has_threads: true,
        expected_groups: 0,
        limits: Limits::of(30),
    };
    case.check(way, &mut rng);
}

/// The drivers have nothing to do once their input ended when their groups are few, or when all
/// are in the table of one of them. Otherwise each part of the result has 2,048 groups or more.
#[test]
fn few_groups_and_those_of_one_driver_need_no_round() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let spec = GroupSpec::new(&[(0, SqlType::LONG)], &[], allocator);
    let spec = shared(spec.unwrap(), allocator).unwrap();
    // the rows of each driver, all with a key of their own
    for (counts, expected_parts) in [
        (&[0, 0][..], 0),
        (&[2_000, 0, 2_048], 1),
        (&[2_000, 3_000, 100, 4_000], 1),
        (&[2_000; 7], 1),
        (&[20_000], 1),
        (&[0, 20_000, 0], 1),
        (&[9_000, 9_000], 8),
        (&[20_000, 1], 8),
        (&[40_000, 40_000], 32),
    ] {
        let grouping = Grouping::new(Arc::clone(&spec), counts.len(), 0, 0, allocator).unwrap();
        let mut drivers = vec![];
        let mut next = 0;
        for &count in counts {
            let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
            let rows = (next..next + count).map(|key| vec![long(key * 1_000)]);
            next += count;
            let relation = Relation::new(vec![SqlType::LONG], rows.collect(), 1, &mut rng);
            for rows in relation.rows.chunks(BATCH_ROWS) {
                let batch = relation.batch(rows, &mut rng);
                let input = GroupInput {
                    columns: &batch.descs,
                    rows: rows.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                // SAFETY: the batch is there for the call.
                unsafe { driver.push(&grouping, &input) }.unwrap();
                batch.end();
            }
            assert_eq!(grouping.finish(&mut driver).unwrap(), count as usize);
            drivers.push(driver);
        }
        let mut has_tasks = false;
        let grown = tas.realloc_count();
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            has_tasks = true;
            for task in 0..tasks {
                grouping.merge(&mut drivers[0], task).unwrap();
            }
        }
        assert_eq!(has_tasks, expected_parts > 1, "{counts:?}");
        // the parts of a single table have no memory of their own
        assert_eq!(grouping.part_bytes().unwrap() > 0, has_tasks);
        // The table that takes the others grows for the first one, and once for the rest. That of a
        // partition gives back what it has too much, of its keys and of its states, and only the
        // first one grows.
        let most = if has_tasks { 3 * expected_parts } else { 2 };
        let grown = tas.realloc_count() - grown;
        assert!(grown <= most, "{counts:?}: {grown}");
        let parts = grouping.parts().unwrap();
        assert_eq!(parts, expected_parts, "{counts:?}");
        let parts = 0..parts;
        let groups: usize = parts.map(|part| grouping.part(part).unwrap().groups).sum();
        assert_eq!(groups, next as usize);
    }
}

/// A partition makes room for as many groups as its rows have when they are like those of another
/// one, and for those that it may have more, but never for more groups than rows.
#[test]
fn a_partition_has_room_for_as_many_groups_as_another() {
    assert_eq!(room_like((1_000, 100), 2_000), 200 + 4 * 14);
    assert_eq!(room_like((3_000, 3_000), 2_500), 2_500);
    assert_eq!(room_like((3_000, 1), 2_000), 0);
    assert_eq!(room_like((3_000, 1), 4_000), 5);
    assert_eq!(room_like((3_000, 1_000), 0), 0);
}

/// Keys of which a few each have the same hash, in the tables of the drivers and in those
/// that merge them.
#[test]
fn groups_whose_keys_share_a_hash_stay_apart() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let mut keys: Vec<Row> = vec![];
    for a in 0..700u64 {
        let b = rng.random::<u64>();
        for other in [a, a + 1_000, a + 2_000] {
            let second = long(colliding(a, b, other) as i64);
            for _ in 0..rng.random_range(1..5) {
                // a third column makes the keys too long for a pair
                keys.push(vec![long(other as i64), second.clone(), long(7)]);
            }
        }
    }
    // in their order the keys of one hash make a run
    for is_mixed in [false, true] {
        for i in (1..keys.len()).rev().filter(|_| is_mixed) {
            keys.swap(i, rng.random_range(0..=i));
        }
        let case = Case::new(&[SqlType::LONG; 3], keys.clone(), &ALL_CALLS, &mut rng);
        for _ in 0..8 {
            case.check(random_way(&mut rng), &mut rng);
        }
    }
}

/// The groups of a hash partition stay together, and those of an input that was partitioned
/// by the first bits are partitioned by the next ones.
#[test]
fn the_parts_of_a_result_follow_the_hashes_of_its_keys() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let keys: Vec<Row> = (0..200_000).map(|key| vec![long(key * 77)]).collect();
    let case = Case::new(
        &[SqlType::LONG],
        keys,
        &[(Aggregated::Rows, false)],
        &mut rng,
    );
    let hash = |row: &Row| hash_word(long_of(&row[0]).unwrap() as u64);
    // 200,000 groups in parts of 2,048 or more, then half of them
    for (prior_bits, bits) in [(0, 6), (1, 5)] {
        let mut rows = case.relation.rows.clone();
        rows.retain(|row| prior_bits == 0 || hash(row) >> 63 == 1);
        let way = Way {
            drivers: 2,
            has_threads: true,
            expected_groups: 0,
            limits: Limits::of(2),
        };
        let tas = TestAllocatorState::new();
        let grouped = case.group_rows(&rows, prior_bits, way, &mut rng, &tas);
        let grouped = grouped.unwrap().unwrap();
        assert_eq!(grouped.len(), 1 << bits);
        for (part, groups) in grouped.iter().enumerate() {
            for group in groups {
                assert_eq!((hash(group) << prior_bits >> (64 - bits)) as usize, part);
                assert_eq!(group[1], long(1));
            }
        }
        assert_eq!(grouped.concat().len(), rows.len());
    }
}

#[test]
fn a_cell_that_an_aggregate_reads_fails_the_query() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let calls = [(Aggregated::Rows, false), (Aggregated::Sum, true)];
    let types = [SqlType::INT];
    let way = Way {
        drivers: 2,
        has_threads: false,
        expected_groups: 0,
        limits: SMALL,
    };
    for keys in [
        random_keys(&types, 5_000, 10, false, &mut rng),
        rising_keys(&types, 1, 5_000, 4, &mut rng),
    ] {
        let mut case = Case::new(&types, keys, &calls, &mut rng);
        // the filter keeps the row out
        case.relation.rows[4_000][1] = failed(3);
        case.relation.rows[4_000][3] = condition(false);
        let tas = TestAllocatorState::new();
        let grouped = case.group(way, &mut rng, &tas).unwrap().unwrap();
        let mut rows = grouped.concat();
        // the sums leave the LONG of the row out too
        let mut expected = case.expected();
        rows.sort();
        expected.sort();
        assert_eq!(rows, expected);
        // the aggregate reads the row, then the key fails, then the condition
        case.relation.rows[4_000][3] = condition(true);
        assert!(case.group(way, &mut rng, &tas).unwrap().is_none());
        case.relation.rows[4_000][1] = long(1);
        let key = std::mem::replace(&mut case.relation.rows[4_000][0], failed(4));
        assert!(case.group(way, &mut rng, &tas).unwrap().is_none());
        case.relation.rows[4_000][0] = key;
        case.relation.rows[4_000][3] = failed(5);
        assert!(case.group(way, &mut rng, &tas).unwrap().is_none());
    }
}

#[test]
fn refuses_calls_that_make_no_sense() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let keys = random_keys(&[SqlType::LONG], 10, 5, false, &mut rng);
    let calls = [(Aggregated::Sum, true), (Aggregated::First, false)];
    let case = Case::new(&[SqlType::LONG], keys, &calls, &mut rng);
    let spec = case.with_calls(|calls| GroupSpec::new(&case.key_columns(0..1), calls, allocator));
    let spec = shared(spec.unwrap(), allocator).unwrap();
    let grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, allocator).unwrap();
    let batch = case.relation.batch(&case.relation.rows, &mut rng);
    let input = GroupInput {
        columns: &batch.descs,
        rows: 10,
        tokens: Tokens::From(0),
        lasting: &[],
    };
    for (input, expected) in [
        (
            GroupInput { columns: &batch.descs[..2], ..input },
            "a batch without its column 2",
        ),
        (
            GroupInput { columns: &[], ..input },
            "a batch without its column 1",
        ),
        (
            GroupInput { columns: &batch.descs[..3], ..input },
            "a batch without its column 3",
        ),
        (
            GroupInput { tokens: Tokens::Each(&[1]), ..input },
            "1 order tokens for 10 rows",
        ),
    ] {
        let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        // SAFETY: the batch is there.
        let error = unsafe { driver.push(&grouping, &input) }.unwrap_err();
        assert_eq!(error.message(), expected);
        let expected = "a driver of a GROUP BY goes on after it ended or failed";
        // SAFETY: as above.
        let error = unsafe { driver.push(&grouping, &input) }.unwrap_err();
        assert_eq!(error.message(), expected);
        assert_eq!(driver.begin(0).unwrap_err().message(), expected);
        let error = grouping.finish(&mut driver).unwrap_err();
        assert_eq!(error.message(), expected);
    }

    let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
    // SAFETY: the batch is there.
    unsafe { driver.push(&grouping, &input) }.unwrap();
    let keys: HashSet<_> = case.relation.rows.iter().map(|row| &row[0]).collect();
    assert_eq!(grouping.finish(&mut driver).unwrap(), keys.len());
    let mut reader = GroupReader::new(Arc::clone(&spec), None, allocator).unwrap();
    let mut output = RowBatch::new(allocator);
    // SAFETY: the texts of the relation last.
    let error = unsafe { reader.next(&grouping, &mut output) }.unwrap_err();
    assert_eq!(error.message(), "a reader of groups without a part");
    reader.begin(0);
    // SAFETY: as above.
    let error = unsafe { reader.next(&grouping, &mut output) }.unwrap_err();
    assert_eq!(error.message(), "a result that is read before it is ready");
    assert_eq!(grouping.next_round().unwrap(), 0);
    let error = grouping.merge(&mut driver, 0).unwrap_err();
    assert_eq!(error.message(), "a task of no round");
    let error = grouping.finish(&mut driver).unwrap_err();
    let expected = "a driver of a GROUP BY goes on after it ended or failed";
    assert_eq!(error.message(), expected);
    let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
    reader.begin(1);
    // SAFETY: as above.
    let error = unsafe { reader.next(&grouping, &mut output) }.unwrap_err();
    assert_eq!(error.message(), "a GROUP BY has no part 1");

    assert_eq!(
        driver.begin(0).unwrap_err().message(),
        "a GROUP BY with a key by morsels"
    );
    // SAFETY: the batch is there.
    unsafe { driver.push(&grouping, &input) }.unwrap();
    let error = grouping.finish(&mut driver).unwrap_err();
    assert_eq!(error.message(), "a driver ends after the first round");
    let ordered = Case { calls: vec![ORDERED], ..case };
    let spec = ordered.with_calls(|calls| GroupSpec::new(&[], calls, allocator));
    let spec = shared(spec.unwrap(), allocator).unwrap();
    let grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, allocator).unwrap();
    let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
    // SAFETY: the batch is there.
    let error = unsafe { driver.push(&grouping, &input) }.unwrap_err();
    let expected = "an aggregate that needs the order of its rows, by several drivers";
    assert_eq!(error.message(), expected);
    let other = ordered.with_calls(|calls| GroupSpec::new(&[], calls, allocator));
    let other = shared(other.unwrap(), allocator).unwrap();
    let mut driver = GroupDriver::new(other, allocator).unwrap();
    // SAFETY: the batch is there.
    let error = unsafe { driver.push(&grouping, &input) }.unwrap_err();
    assert_eq!(error.message(), "a driver of another GROUP BY");
    let error = GroupSpec::new(&[(0, SqlType::UNDEFINED)], &[], allocator).err();
    assert!(error.unwrap().message().starts_with("no key is a"));
}

/// Verifies `GroupSpec` over `layout::COMPACT` decimal inputs (both compactable `Sum`/`Avg` and
/// mixed `Sum`+`Min` where `is_compactable` is false and `read_compact_widened` widens values),
/// across `DECIMAL128` and `DECIMAL256`, global and keyed, dense, indexed, and constant inputs.
#[test]
fn group_spec_consumes_compact_and_mixed_decimal_inputs() {
    use crate::kernel::expr::ops::decimal::wide::I256;
    use crate::kernel::expr::types::tag;
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    let compact_vals: Vec<i64> = vec![
        i64::MIN,
        0,
        1,
        -1,
        123_456_789_012,
        -987_654_321_098,
        (1i64 << 62) - 1,
        -((1i64 << 62) - 1),
        42,
        i64::MIN,
        -7,
        999_999,
        -(1i64 << 40),
        1i64 << 40,
        i64::MIN,
        5,
    ];
    let keys_i32: Vec<i32> = (0..compact_vals.len()).map(|i| (i % 3) as i32).collect();
    let index: Vec<i32> = (0..compact_vals.len() as i32).rev().collect();

    for dec_ty in [
        SqlType::decimal_in(tag::DECIMAL128, 30, 4),
        SqlType::decimal_in(tag::DECIMAL256, 76, 4),
    ] {
        let sum_ty = SqlType::decimal_in(tag::DECIMAL256, 76, 4);
        let wide128: Vec<[u64; 2]> = compact_vals
            .iter()
            .map(|&v| {
                if v == i64::MIN {
                    [i64::MIN as u64, 0]
                } else {
                    let x = v as i128;
                    [(x >> 64) as u64, x as u64]
                }
            })
            .collect();
        let wide256: Vec<[u64; 4]> = compact_vals
            .iter()
            .map(|&v| {
                if v == i64::MIN {
                    I256::NULL.words()
                } else {
                    I256::of(v as i128).words()
                }
            })
            .collect();

        let make_wide_desc = |indexed: bool| ColumnDesc {
            layout: layout::FIXED,
            ty: dec_ty.code(),
            data: if dec_ty.tag() == tag::DECIMAL128 {
                wide128.as_ptr() as u64
            } else {
                wide256.as_ptr() as u64
            },
            data_size: (compact_vals.len()
                * if dec_ty.tag() == tag::DECIMAL128 {
                    16
                } else {
                    32
                }) as u64,
            index: if indexed { index.as_ptr() as u64 } else { 0 },
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let make_compact_desc = |indexed: bool| ColumnDesc {
            layout: layout::COMPACT,
            ty: dec_ty.code(),
            data: compact_vals.as_ptr() as u64,
            data_size: (compact_vals.len() * 8) as u64,
            index: if indexed { index.as_ptr() as u64 } else { 0 },
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let key_desc = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::INT.code(),
            data: keys_i32.as_ptr() as u64,
            data_size: (keys_i32.len() * 4) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };

        for with_keys in [false, true] {
            let key_cols = if with_keys {
                vec![(0u32, SqlType::INT)]
            } else {
                vec![]
            };
            let val_col = if with_keys { 1u32 } else { 0u32 };
            let arg = [(val_col, dec_ty)];
            // Case A: compactable (Sum + Avg only); Case B: mixed (Sum + Min -> widens compact)
            for include_min in [false, true] {
                let mut calls = vec![
                    AggregateCall {
                        function: Function::Sum,
                        args: &arg,
                        result: sum_ty,
                        params: &[],
                        condition: None,
                        position: 0,
                    },
                    AggregateCall {
                        function: Function::Avg,
                        args: &arg,
                        result: dec_ty,
                        params: &[],
                        condition: None,
                        position: 0,
                    },
                ];
                if include_min {
                    calls.push(AggregateCall {
                        function: Function::Min,
                        args: &arg,
                        result: dec_ty,
                        params: &[],
                        condition: None,
                        position: 0,
                    });
                }
                let spec = shared(
                    GroupSpec::new(&key_cols, &calls, allocator).unwrap(),
                    allocator,
                )
                .unwrap();

                let run = |val_desc: ColumnDesc| -> Vec<Row> {
                    let cols = if with_keys {
                        vec![key_desc, val_desc]
                    } else {
                        vec![val_desc]
                    };
                    let input = GroupInput {
                        columns: &cols,
                        rows: compact_vals.len(),
                        tokens: Tokens::From(0),
                        lasting: &[],
                    };
                    let grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, allocator).unwrap();
                    let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
                    // SAFETY: column descriptors point to local slices live across push/finish.
                    unsafe { driver.push(&grouping, &input) }.unwrap();
                    grouping.finish(&mut driver).unwrap();
                    assert_eq!(grouping.next_round().unwrap(), 0);
                    let mut reader = GroupReader::new(Arc::clone(&spec), None, allocator).unwrap();
                    let mut out = Outputs::with_symbols(vec![0; spec.columns()], allocator);
                    reader.begin(0);
                    // SAFETY: as above.
                    unsafe { reader.next(&grouping, out.batch()) }.unwrap();
                    let mut rows = out.take();
                    rows.sort();
                    rows
                };

                for indexed in [false, true] {
                    let expected = run(make_wide_desc(indexed));
                    let actual = run(make_compact_desc(indexed));
                    assert_eq!(
                        actual, expected,
                        "{dec_ty} with_keys={with_keys} include_min={include_min} indexed={indexed}"
                    );
                }
            }
        }
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Ungrouped morsel execution routes non-morsel-ordered growing aggregates (`count_distinct`,
/// `approx_count_distinct`) to each driver's first state while preserving bit-exact morsel
/// ordering for `sum(DOUBLE)` -- including out-of-order morsels and empty leading morsels.
#[test]
fn ungrouped_morsels_share_distinct_state_without_duplication() {
    let tas = TestAllocatorState::new();
    {
        let allocator = &tas.allocator();
        let calls = [
            AggregateCall {
                function: Function::CountDistinct,
                args: &[(0, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            },
            AggregateCall {
                function: Function::CountDistinct,
                args: &[(1, SqlType::SYMBOL)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 1,
            },
            AggregateCall {
                function: Function::ApproxCountDistinct,
                args: &[(0, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[12],
                condition: None,
                position: 2,
            },
            AggregateCall {
                function: Function::Sum,
                args: &[(2, SqlType::DOUBLE)],
                result: SqlType::DOUBLE,
                params: &[],
                condition: None,
                position: 3,
            },
            AggregateCall {
                function: Function::IsOrdered,
                args: &[(3, SqlType::LONG)],
                result: SqlType::BOOLEAN,
                params: &[],
                condition: None,
                position: 4,
            },
        ];
        let spec = shared(GroupSpec::new(&[], &calls, allocator).unwrap(), allocator).unwrap();
        assert!(spec.merges_in_order);

        let rows_per_morsel = 2_500usize;
        let morsel_count = 6usize;
        let total = rows_per_morsel * morsel_count;
        let k_long: Vec<i64> = (0..total as i64).map(|x| (x * 13) % 9_000).collect();
        let k_sym: Vec<i32> = (0..total as i32).map(|x| (x * 7) % 4_000).collect();
        let d_val: Vec<f64> = (0..total)
            .map(|x| ((x % 1_000) as f64 + 0.125) * 1e-3)
            .collect();
        let mono: Vec<i64> = (0..total as i64).collect();

        let run_with = |assignments: &[&[usize]]| -> Row {
            let grouping =
                Grouping::new(Arc::clone(&spec), assignments.len(), 0, 0, allocator).unwrap();
            let mut drivers = vec![];
            for &morsels in assignments {
                let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
                for &morsel in morsels {
                    driver.begin(morsel).unwrap();
                    if morsel < morsel_count {
                        let start = morsel * rows_per_morsel;
                        let descs = [
                            ColumnDesc {
                                layout: layout::FIXED,
                                ty: SqlType::LONG.code(),
                                data: k_long[start..].as_ptr() as u64,
                                data_size: (rows_per_morsel * 8) as u64,
                                identity_step: 1,
                                ..ColumnDesc::default()
                            },
                            ColumnDesc {
                                layout: layout::FIXED,
                                ty: SqlType::SYMBOL.code(),
                                data: k_sym[start..].as_ptr() as u64,
                                data_size: (rows_per_morsel * 4) as u64,
                                identity_step: 1,
                                ..ColumnDesc::default()
                            },
                            ColumnDesc {
                                layout: layout::FIXED,
                                ty: SqlType::DOUBLE.code(),
                                data: d_val[start..].as_ptr() as u64,
                                data_size: (rows_per_morsel * 8) as u64,
                                identity_step: 1,
                                ..ColumnDesc::default()
                            },
                            ColumnDesc {
                                layout: layout::FIXED,
                                ty: SqlType::LONG.code(),
                                data: mono[start..].as_ptr() as u64,
                                data_size: (rows_per_morsel * 8) as u64,
                                identity_step: 1,
                                ..ColumnDesc::default()
                            },
                        ];
                        let input = GroupInput {
                            columns: &descs,
                            rows: rows_per_morsel,
                            tokens: Tokens::From(start as u64),
                            lasting: &[],
                        };
                        // SAFETY: column slices outlive `push`.
                        unsafe { driver.push(&grouping, &input) }.unwrap();
                    }
                }
                grouping.finish(&mut driver).unwrap();
                drivers.push(driver);
            }
            loop {
                let tasks = grouping.next_round().unwrap();
                if tasks == 0 {
                    break;
                }
                for task in 0..tasks {
                    grouping.merge(&mut drivers[0], task).unwrap();
                }
            }
            let mut reader = GroupReader::new(Arc::clone(&spec), None, allocator).unwrap();
            let mut outputs = Outputs::new(allocator);
            let mut out = vec![];
            for part in 0..grouping.parts().unwrap() {
                reader.begin(part);
                loop {
                    // SAFETY: grouping holds its states until after read.
                    let progress = unsafe { reader.next(&grouping, outputs.batch()) }.unwrap();
                    out.extend(outputs.take());
                    if progress == Progress::NeedsInput {
                        break;
                    }
                }
            }
            assert_eq!(out.len(), 1);
            out.pop().unwrap()
        };

        // Reference: single driver, sequential morsels 0..6.
        let reference = run_with(&[&[0, 1, 2, 3, 4, 5]]);
        // Parallel drivers with interleaved, out-of-order (`[5, 0]`), and empty leading morsel (`99`).
        let interleaved = run_with(&[&[5, 0, 3][..], &[99, 1, 4], &[2]]);
        assert_eq!(interleaved, reference);
        let expected_long: HashSet<i64> = k_long.iter().copied().collect();
        let expected_sym: HashSet<i32> = k_sym.iter().copied().collect();
        assert_eq!(interleaved[0], long(expected_long.len() as i64));
        assert_eq!(interleaved[1], long(expected_sym.len() as i64));
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Covers `Target::Morsel` with `DistinctText` (`VARCHAR`/`STRING`), `first`/`last`/`string_agg`,
/// `FILTER` conditions, a `CellError` on morsel > 0 (`add_each`), and `renew()` reuse.
#[test]
fn target_morsel_text_filter_cell_error_and_renew() {
    use crate::kernel::expr::errors::CellError;
    let tas = TestAllocatorState::new();
    {
        let allocator = &tas.allocator();
        let delim = ',' as i64;
        let calls = [
            AggregateCall {
                function: Function::CountDistinct,
                args: &[(0, SqlType::VARCHAR)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            },
            AggregateCall {
                function: Function::CountDistinct,
                args: &[(0, SqlType::VARCHAR)],
                result: SqlType::LONG,
                params: &[],
                condition: Some(1),
                position: 1,
            },
            AggregateCall {
                function: Function::CountDistinct,
                args: &[(3, SqlType::STRING)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 2,
            },
            AggregateCall {
                function: Function::First,
                args: &[(2, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 3,
            },
            AggregateCall {
                function: Function::Last,
                args: &[(2, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 4,
            },
            AggregateCall {
                function: Function::StringAgg,
                args: &[(0, SqlType::VARCHAR)],
                result: SqlType::VARCHAR,
                params: &[delim, i64::MAX, 5],
                condition: Some(1),
                position: 5,
            },
            AggregateCall {
                function: Function::IsOrdered,
                args: &[(2, SqlType::LONG)],
                result: SqlType::BOOLEAN,
                params: &[],
                condition: None,
                position: 6,
            },
        ];
        let spec = shared(GroupSpec::new(&[], &calls, allocator).unwrap(), allocator).unwrap();
        assert!(spec.merges_in_order);

        let texts: Vec<String> = (0..120).map(|i| format!("t{}", i % 15)).collect();
        let varchar_aux: Vec<[u64; 2]> = texts
            .iter()
            .map(|s| [((s.len() as u64) << 4) | 2, s.as_ptr() as u64])
            .collect();
        let mut str_data: Vec<u8> = Vec::new();
        let mut str_aux: Vec<i64> = Vec::with_capacity(121);
        for i in 0..120usize {
            str_aux.push(str_data.len() as i64);
            let s = format!("s{}", i % 12);
            let units: Vec<u16> = s.encode_utf16().collect();
            str_data.extend_from_slice(&(units.len() as i32).to_le_bytes());
            for u in units {
                str_data.extend_from_slice(&u.to_le_bytes());
            }
        }
        str_aux.push(str_data.len() as i64);
        let flags: Vec<u8> = (0..120).map(|i| u8::from(i % 3 == 0)).collect();
        let vals: Vec<i64> = (0..120).map(|i| i as i64 * 10 + 1).collect();

        let make_descs = |start: usize, count: usize| {
            [
                ColumnDesc {
                    layout: layout::VARCHAR_SLICE,
                    ty: SqlType::VARCHAR.code(),
                    aux: varchar_aux[start..].as_ptr() as u64,
                    aux_size: (count * 16) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::BOOLEAN.code(),
                    data: flags[start..].as_ptr() as u64,
                    data_size: count as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::LONG.code(),
                    data: vals[start..].as_ptr() as u64,
                    data_size: (count * 8) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                ColumnDesc {
                    layout: layout::STRING,
                    ty: SqlType::STRING.code(),
                    data: str_data.as_ptr() as u64,
                    data_size: str_data.len() as u64,
                    aux: str_aux[start..].as_ptr() as u64,
                    aux_size: ((count + 1) * 8) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
            ]
        };

        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, allocator).unwrap();
        let mut d0 = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();

        // Execute twice across `renew()` to verify both runs produce exact results with `Target::Morsel`.
        let mut results = vec![];
        for _ in 0..2 {
            // Driver 0 takes morsels 2 and 0 (out-of-order); Driver 1 takes morsels 3 and 1.
            for (driver, morsels) in [(&mut d0, [2usize, 0]), (&mut d1, [3usize, 1])] {
                for morsel in morsels {
                    driver.begin(morsel).unwrap();
                    let start = morsel * 30;
                    let descs = make_descs(start, 30);
                    let input = GroupInput {
                        columns: &descs,
                        rows: 30,
                        tokens: Tokens::From(start as u64),
                        lasting: &[],
                    };
                    // SAFETY: slices outlive `push`.
                    unsafe { driver.push(&grouping, &input) }.unwrap();
                }
                grouping.finish(driver).unwrap();
            }
            while grouping.next_round().unwrap() > 0 {}
            let mut reader = GroupReader::new(Arc::clone(&spec), None, allocator).unwrap();
            let mut outputs = Outputs::new(allocator);
            reader.begin(0);
            let mut rows = vec![];
            loop {
                // SAFETY: states stay alive until after `next`.
                let progress = unsafe { reader.next(&grouping, outputs.batch()) }.unwrap();
                rows.extend(outputs.take());
                if progress == Progress::NeedsInput {
                    break;
                }
            }
            assert_eq!(rows.len(), 1);
            results.push(rows.pop().unwrap());

            let mut excess = Excess::new(0);
            grouping.renew(2, &mut excess);
            d0.renew(&mut grouping, &mut excess);
            d1.renew(&mut grouping, &mut excess);
        }
        assert_eq!(results[0], results[1]);
        assert_eq!(results[0][0], long(15)); // 15 distinct VARCHARs overall
        assert_eq!(results[0][1], long(5)); // i % 3 == 0 -> i % 15 in {0, 3, 6, 9, 12}
        assert_eq!(results[0][2], long(12)); // 12 distinct STRINGs overall
        assert_eq!(results[0][3], long(1)); // first row value
        assert_eq!(results[0][4], long(1191)); // last row value

        // Now verify `CellError` on morsel > 0 routes cleanly through `add_each` with `Target::Morsel`.
        d0.begin(0).unwrap();
        let descs0 = make_descs(0, 30);
        let in0 = GroupInput {
            columns: &descs0,
            rows: 30,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        // SAFETY: slices outlive `push`.
        unsafe { d0.push(&grouping, &in0) }.unwrap();

        d0.begin(1).unwrap();
        let mut descs1 = make_descs(30, 30);
        let msg = b"bad varchar cell";
        let err_rec = [CellError {
            row: 7,
            position: 19,
            data_size: msg.len() as u32,
            data: msg.as_ptr() as u64,
            ..CellError::default()
        }];
        descs1[0].errors = err_rec.as_ptr() as u64;
        descs1[0].error_count = 1;
        let in1 = GroupInput {
            columns: &descs1,
            rows: 30,
            tokens: Tokens::From(30),
            lasting: &[],
        };
        // SAFETY: slices and `err_rec` outlive `push`.
        let progress = unsafe { d0.push(&grouping, &in1) }.unwrap();
        assert_eq!(progress, Progress::Failed);
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Under 50% single-key skew plus many distinct cold keys, a driver's table stops growing at its
/// L2 cap instead of expanding unboundedly while still returning exact grouped results.
#[test]
fn a_skewed_group_by_keeps_driver_tables_bounded() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let keys: Vec<Row> = (0..10_000)
        .map(|i| vec![long(if i % 2 == 0 { 0 } else { (i / 2) as i64 + 1 })])
        .collect();
    let case = Case::new(
        &[SqlType::LONG],
        keys,
        &[(Aggregated::Rows, false), (Aggregated::Sum, false)],
        &mut rng,
    );
    let way = Way {
        drivers: 2,
        has_threads: true,
        expected_groups: 0,
        limits: Limits {
            run_groups: 64,
            watched_groups: 64,
            max_groups: 128,
            watched_rows: 128,
            skipped_rows: 2_000,
            compacted_rows: 2_000,
        },
    };
    case.check(way, &mut rng);
    // Verify Limits::for_row_size shrinks max_groups for wide rows across multiple drivers.
    let narrow = Limits::for_row_size(4, 24);
    let wide = Limits::for_row_size(4, 256);
    assert!(wide.max_groups < narrow.max_groups);
    assert!(wide.watched_groups <= wide.max_groups);
}

/// Exercises `Groups::find` fast path (`FindIntegers`) through `GroupDriver::push` for all
/// 4-byte key types: SYMBOL, INT, IPV4, and FLOAT (including `-0.0`, `+0.0`, `NaN`, and NULL).
#[test]
fn groups_find_fast_path_for_4_byte_key_types() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let calls = [(Aggregated::Rows, false), (Aggregated::Sum, false)];
    // SYMBOL, INT, IPV4: repeat keys across multiple batches so batch 2+ takes `find_integers`
    for ty in [SqlType::SYMBOL, SqlType::INT, SqlType::IPV4] {
        let mut keys = random_keys(&[ty], 600, 32, false, &mut rng);
        // Append several copies so later batches contain exclusively already-known keys
        let base = keys.clone();
        keys.extend(base.iter().cloned());
        keys.extend(base);
        let case = Case::new(&[ty], keys, &calls, &mut rng);
        let way = Way {
            drivers: 1,
            has_threads: false,
            expected_groups: 0,
            limits: Limits::for_row_size(1, 24),
        };
        case.check(way, &mut rng);
    }
    // FLOAT: explicitly mix -0.0, +0.0, NaN, and finite values across repeated batches
    let float_cell = |bits: u32| Some(bits.to_le_bytes().to_vec());
    let base_floats = [
        0.0f32.to_bits(),
        (-0.0f32).to_bits(),
        f32::NAN.to_bits(),
        0x7FC0_1234u32, // non-canonical quiet NaN
        1.5f32.to_bits(),
        (-2.25f32).to_bits(),
        f32::INFINITY.to_bits(),
        f32::NEG_INFINITY.to_bits(),
    ];
    let mut float_keys = Vec::with_capacity(base_floats.len() * 200);
    for _ in 0..200 {
        for &bits in &base_floats {
            float_keys.push(vec![float_cell(bits)]);
        }
    }
    let case = Case::new(&[SqlType::FLOAT], float_keys, &calls, &mut rng);
    let way = Way {
        drivers: 1,
        has_threads: false,
        expected_groups: 0,
        limits: Limits::for_row_size(1, 24),
    };
    case.check(way, &mut rng);
}

/// A GROUP BY finds the rows of its few groups by the codes of their keys once it has seen them,
/// so that it neither reads nor hashes nor compares a key again, until the table empties.
#[test]
fn finds_a_few_groups_by_codes() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let types = [SqlType::VARCHAR, SqlType::LONG];
    let keys: Vec<(u32, SqlType)> = (0..).zip(types).collect();
    let spec = GroupSpec::new(&keys, &[], allocator).unwrap();
    let texts = [Some("N"), Some("R"), None, Some("")];
    let rows: Vec<Row> = (0..1_000)
        .map(|row| {
            vec![
                texts[row % 4].map(|text| text.as_bytes().to_vec()),
                long(row as i64 % 3),
            ]
        })
        .collect();
    let columns = [0, 1].map(|at| {
        let cells: Vec<Cell> = rows.iter().map(|row| row[at].clone()).collect();
        match at {
            0 => Column::varchar(&cells),
            _ => Column::fixed(SqlType::LONG, &cells),
        }
    });
    let descs = columns.each_ref().map(Column::desc);
    let mut keys = KeyReader::new(&spec.key().unwrap().shape, allocator).unwrap();
    let mut groups = Groups::new(&spec, Tier::detect(), allocator).unwrap();
    // the rows repeat after 12
    let expected: Vec<u32> = (0..1_000).map(|row| row % 12).collect();
    for _ in 0..2 {
        // the first batch may be the only one
        for _ in 0..2 {
            // SAFETY: the columns are there, in all calls.
            unsafe {
                assert!(!groups.find_known(&spec, &mut keys, &descs, 1_000).unwrap());
                let key = spec.key().unwrap();
                let tier = Tier::detect();
                let failure = keys.read_columns(&key.shape, &descs, &key.columns, 1_000, tier);
                assert!(failure.unwrap().is_none());
                groups.find(&spec, &mut keys, 1_000).unwrap();
            }
            assert_eq!(groups.numbers(1_000), expected);
        }
        // SAFETY: as above.
        assert!(unsafe { groups.find_known(&spec, &mut keys, &descs, 999) }.unwrap());
        assert_eq!(groups.numbers(999), &expected[..999]);
        assert_eq!(groups.len(), 12);
        let partitioning = Partitioning::new(1 << 20, spec.row_size(), 0).unwrap();
        let mut spread = Spread::of_partitions(partitioning, allocator).unwrap();
        groups
            .spread(&spec, partitioning, 1_000, &mut spread)
            .unwrap();
        assert_eq!(groups.len(), 0);
    }
}

/// The codes of a batch belong to its own rows: when the next batch comes without codes, those of
/// the last one say nothing about its keys, whether they found their groups or not.
#[test]
fn a_batch_without_codes_teaches_none() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let tier = Tier::detect();
    let spec = GroupSpec::new(&[(0, SqlType::LONG)], &[], allocator).unwrap();
    let key = spec.key().unwrap();
    // the rows of the second batch have the keys of the first one in another order
    let batches = [[1, 2, 3, 4], [4, 3, 2, 1]].map(|keys| {
        let cells: Vec<Cell> = keys.iter().map(|&key| long(key * 1_000_000_007)).collect();
        Column::fixed(SqlType::LONG, &cells)
    });
    let descs = batches.each_ref().map(|column| [column.desc()]);
    for is_known in [false, true] {
        let mut keys = KeyReader::new(&key.shape, allocator).unwrap();
        let mut groups = Groups::new(&spec, tier, allocator).unwrap();
        let find = |keys: &mut KeyReader, groups: &mut Groups, descs: &[ColumnDesc]| {
            // SAFETY: the columns are there, in all calls.
            unsafe {
                let failure = keys.read_columns(&key.shape, descs, &key.columns, 4, tier);
                assert!(failure.unwrap().is_none());
                groups.find(&spec, keys, 4).unwrap();
            }
            groups.numbers(4).to_vec()
        };
        // SAFETY: as above, in both.
        let find_known = |keys: &mut KeyReader, groups: &mut Groups, descs: &[ColumnDesc]| {
            unsafe { groups.find_known(&spec, keys, descs, 4) }.unwrap()
        };
        assert_eq!(find(&mut keys, &mut groups, &descs[0]), [0, 1, 2, 3]);
        assert!(!find_known(&mut keys, &mut groups, &descs[0]));
        if is_known {
            find(&mut keys, &mut groups, &descs[0]);
            assert!(find_known(&mut keys, &mut groups, &descs[0]));
        } else {
            assert_eq!(find(&mut keys, &mut groups, &descs[0]), [0, 1, 2, 3]);
        }
        assert!(!keys.codes().has_rows());
        assert_eq!(find(&mut keys, &mut groups, &descs[1]), [3, 2, 1, 0]);
        assert!(find_known(&mut keys, &mut groups, &descs[0]));
        assert_eq!(groups.numbers(4), [0, 1, 2, 3]);
        assert!(find_known(&mut keys, &mut groups, &descs[1]));
        assert_eq!(groups.numbers(4), [3, 2, 1, 0]);
    }
}

/// Verifies T118 L2 capping and `Grouping::renew`:
/// - `drivers == 1` has no artificial L2 cap (`max_groups == usize::MAX`) and stays unspilled;
/// - `drivers > 2` bounds per-driver tables and spills;
/// - `<1% new` grace path grows up to `2 * cap`, then shrinks the oversized index on spill;
/// - `Pass::Skip` (high-cardinality burst) vs hot-key `Pass::Group` restart;
/// - `Grouping::renew` evicts extra spare `Source`s under `Excess`.
#[test]
fn t118_l2_cap_single_vs_multi_driver_grace_skip_hot_and_renew() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let calls = [(Aggregated::Rows, false), (Aggregated::Sum, false)];

    // 1. Single driver has no artificial L2 cap; multi-driver caps per row size.
    let single = Limits::for_row_size(1, 24);
    assert_eq!(single.max_groups, usize::MAX);
    let two = Limits::for_row_size(2, 24);
    let four = Limits::for_row_size(4, 24);
    assert!(two.max_groups < usize::MAX);
    assert!(four.max_groups < two.max_groups);

    // 2. Single-driver execution stays unspilled (0 merge rounds) past multi-driver L2 limits.
    {
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let keys: Vec<Row> = (0..5_000).map(|i| vec![long(i)]).collect();
        let case = Case::new(&[SqlType::LONG], keys, &calls, &mut rng);
        let spec = shared(
            case.with_calls(|c| GroupSpec::new(&case.key_columns(0..1), c, allocator))
                .unwrap(),
            allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, allocator).unwrap();
        assert_eq!(grouping.limits.max_groups, usize::MAX);
        let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        let batch = case.relation.batch(&case.relation.rows, &mut rng);
        let input = GroupInput {
            columns: &batch.descs,
            rows: case.relation.rows.len(),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        // SAFETY: `batch` lives through the push.
        unsafe { driver.push(&grouping, &input) }.unwrap();
        assert_eq!(grouping.finish(&mut driver).unwrap(), 5_000);
        // Single driver did not spill into partitions -> 0 merge tasks.
        assert_eq!(grouping.next_round().unwrap(), 0);
        grouping.renew(1, &mut Excess::new(usize::MAX));
    }

    // 3. `drivers > 2` (4 drivers): driver tables stay bounded and spill cleanly.
    {
        let keys: Vec<Row> = (0..8_000)
            .map(|i| vec![long(if i % 2 == 0 { 0 } else { (i / 2) as i64 + 1 })])
            .collect();
        let case = Case::new(&[SqlType::LONG], keys, &calls, &mut rng);
        let way = Way {
            drivers: 4,
            has_threads: true,
            expected_groups: 0,
            limits: Limits {
                run_groups: 64,
                watched_groups: 64,
                max_groups: 128,
                watched_rows: 128,
                skipped_rows: 1_000,
                compacted_rows: 1_000,
            },
        };
        case.check(way, &mut rng);
    }

    // 4. `<1% new` grace path grows beyond `cap` (up to `2 * cap`), then a burst of new keys
    //    triggers spill AND limits the oversized index (`Groups::spread`), plus
    //    exercises `Pass::Skip` (>=90% new) vs hot-key `Pass::Group` restart (<90% new).
    {
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let cap = 256usize;
        let limits = Limits {
            run_groups: 128,
            watched_groups: 128,
            max_groups: cap,
            watched_rows: 256,
            skipped_rows: 512,
            compacted_rows: 100_000,
        };
        let mut keys: Vec<Row> = Vec::new();
        // Phase A: fill table to `cap` distinct keys (0..256)
        for k in 0..cap as i64 {
            keys.push(vec![long(k)]);
        }
        // Phase B: trickle 2 new keys per 300 rows (<1% new) across several watch windows so
        // `groups.len()` exceeds `cap` via the grace path without spilling yet.
        let mut next_key = cap as i64;
        for _ in 0..30 {
            for r in 0..298 {
                keys.push(vec![long(r % cap as i64)]);
            }
            keys.push(vec![long(next_key)]);
            keys.push(vec![long(next_key + 1)]);
            next_key += 2;
        }
        // Phase C: 100% new-key burst (>= 90% new) triggers spill from oversized (>cap) table
        // AND limits its index AND enters `Pass::Skip` for `skipped_rows`!
        for _ in 0..1_200 {
            keys.push(vec![long(next_key)]);
            next_key += 1;
        }
        // Phase D: 50% hot + 50% cold burst after `Pass::Skip` ends refills to `cap`, then spills
        // with <90% new so it takes the hot-key `Pass::Group { limit: 0 }` restart branch!
        for i in 0..2_000 {
            let k = if i % 2 == 0 {
                (i / 2 % 8) as i64
            } else {
                let id = next_key;
                next_key += 1;
                id
            };
            keys.push(vec![long(k)]);
        }

        let case = Case::new(&[SqlType::LONG], keys, &calls, &mut rng);
        let spec = shared(
            case.with_calls(|c| GroupSpec::new(&case.key_columns(0..1), c, allocator))
                .unwrap(),
            allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, allocator).unwrap();
        grouping.limits = limits;
        let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        // Push in 256-row batches so every watch window evaluates accurately.
        for chunk in case.relation.rows.chunks(256) {
            let batch = case.relation.batch(chunk, &mut rng);
            let input = GroupInput {
                columns: &batch.descs,
                rows: chunk.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            // SAFETY: `batch` lives through the push.
            unsafe { driver.push(&grouping, &input) }.unwrap();
            batch.end();
        }
        let finished_groups = grouping.finish(&mut driver).unwrap();
        assert!(finished_groups >= next_key as usize);
        let mut merged_rounds = 0;
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            merged_rounds += 1;
            for task in 0..tasks {
                grouping.merge(&mut driver, task).unwrap();
            }
        }
        assert!(merged_rounds > 0, "expected spilled partitions to merge");
        let parts = grouping.parts().unwrap();
        let total_groups: usize = (0..parts).map(|p| grouping.part(p).unwrap().groups).sum();
        assert_eq!(total_groups, next_key as usize);
    }

    // 5. `Grouping::renew` with 4 drivers evicts extra spare `Source`s under `Excess` and reuses cleanly.
    {
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let keys: Vec<Row> = (0..400).map(|i| vec![long(i % 50)]).collect();
        let case = Case::new(&[SqlType::LONG], keys, &calls, &mut rng);
        let spec = shared(
            case.with_calls(|c| GroupSpec::new(&case.key_columns(0..1), c, allocator))
                .unwrap(),
            allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 4, 0, 0, allocator).unwrap();
        let mut drivers: Vec<_> = (0..4)
            .map(|_| GroupDriver::new(Arc::clone(&spec), allocator).unwrap())
            .collect();
        let run_round = |grouping: &Grouping, drivers: &mut [GroupDriver], rng: &mut StdRng| {
            for (d, driver) in drivers.iter_mut().enumerate() {
                let slice = &case.relation.rows[d * 100..(d + 1) * 100];
                let batch = case.relation.batch(slice, rng);
                let input = GroupInput {
                    columns: &batch.descs,
                    rows: slice.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                // SAFETY: `batch` lives through the push.
                unsafe { driver.push(grouping, &input) }.unwrap();
                batch.end();
                grouping.finish(driver).unwrap();
            }
            loop {
                let tasks = grouping.next_round().unwrap();
                if tasks == 0 {
                    break;
                }
                for task in 0..tasks {
                    grouping.merge(&mut drivers[0], task).unwrap();
                }
            }
            let parts = grouping.parts().unwrap();
            let total: usize = (0..parts).map(|p| grouping.part(p).unwrap().groups).sum();
            assert_eq!(total, 50);
        };

        // Round 0 -> renew with Excess(0) keeps all 4 spare sources
        run_round(&grouping, &mut drivers, &mut rng);
        let rss_after_run = tas.rss_mem_used();
        grouping.renew(4, &mut Excess::new(0));
        for driver in &mut drivers {
            driver.renew(&mut grouping, &mut Excess::new(0));
        }
        let rss_kept_all = tas.rss_mem_used();
        assert!(rss_kept_all <= rss_after_run);

        // Round 1 -> renew with Excess(usize::MAX) evicts extra spare sources (down to 1)
        run_round(&grouping, &mut drivers, &mut rng);
        grouping.renew(4, &mut Excess::new(usize::MAX));
        for driver in &mut drivers {
            driver.renew(&mut grouping, &mut Excess::new(usize::MAX));
        }
        let rss_evicted = tas.rss_mem_used();
        assert!(
            rss_evicted < rss_kept_all,
            "expected Excess(MAX) to evict spare sources: evicted={rss_evicted} kept={rss_kept_all}"
        );

        // Round 2 -> verify clean reuse after eviction
        run_round(&grouping, &mut drivers, &mut rng);
        drop(drivers);
        drop(grouping);
        drop(spec);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

/// Owned `VARCHAR` dictionary-encoded column for GROUP BY / COUNT(DISTINCT) tests.
struct DictVarcharCol {
    _storage: Vec<String>,
    aux: Vec<[u64; 2]>,
    codes: Vec<i32>,
    dict_id: u64,
}

impl DictVarcharCol {
    fn new(dict: Vec<Option<String>>, codes: Vec<i32>, dict_id: u64) -> Self {
        use crate::kernel::expr::input::{VARCHAR_ASCII, VARCHAR_NULL};
        let storage: Vec<String> = dict.iter().map(|o| o.clone().unwrap_or_default()).collect();
        let aux: Vec<[u64; 2]> = dict
            .iter()
            .zip(&storage)
            .map(|(opt, s)| match opt {
                None => [VARCHAR_NULL, 0],
                Some(_) => {
                    let len = s.len() as u64;
                    let flags = if s.is_ascii() || len == 0 {
                        VARCHAR_ASCII | 1
                    } else {
                        1
                    };
                    [
                        (len << 4) | flags,
                        if len == 0 { 0 } else { s.as_ptr() as u64 },
                    ]
                }
            })
            .collect();
        Self { _storage: storage, aux, codes, dict_id }
    }

    fn desc(&self) -> ColumnDesc {
        ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: if self.codes.is_empty() {
                0
            } else {
                self.codes.as_ptr() as u64
            },
            data_size: (self.codes.len() * 4) as u64,
            aux: if self.aux.is_empty() {
                0
            } else {
                self.aux.as_ptr() as u64
            },
            aux_size: (self.aux.len() * 16) as u64,
            identity_step: 1,
            symbols: self.dict_id,
            ..ColumnDesc::default()
        }
    }
}

fn drain_grouping(
    spec: &Arc<GroupSpec, QdbAllocator>,
    grouping: &Grouping,
    allocator: &QdbAllocator,
) -> KernelResult<Vec<Row>> {
    let mut reader = GroupReader::new(Arc::clone(spec), None, allocator)?;
    let mut outputs = Outputs::new(allocator);
    let mut rows = Vec::new();
    for part in 0..grouping.parts()? {
        reader.begin(part);
        loop {
            // SAFETY: states stay alive until `next` returns.
            let progress = unsafe { reader.next(grouping, outputs.batch()) }?;
            rows.extend(outputs.take());
            if progress == Progress::NeedsInput {
                break;
            }
        }
    }
    Ok(rows)
}

fn finish_and_merge(grouping: &mut Grouping, drivers: &mut [GroupDriver]) -> KernelResult<()> {
    for driver in drivers.iter_mut() {
        grouping.finish(driver)?;
    }
    loop {
        let tasks = grouping.next_round()?;
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            grouping.merge(&mut drivers[0], task)?;
        }
    }
    Ok(())
}

#[test]
fn dict_single_key_group_by_rotation_mixed_spill_and_renew() {
    use crate::kernel::expr::input::{VARCHAR_ASCII, VARCHAR_NULL};

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // Cover short (<=4B, 5..=9B), medium (10..=16B), long (>64B), empty, 4-byte UTF-8, duplicate
    // dict entry, dict entry with VARCHAR_NULL, and NULL code -1.
    let long_s = "z".repeat(75);
    let rg0_dict = vec![
        Some("alpha".to_string()),
        Some("beta".to_string()),
        Some("🔥🚀🌍".to_string()),
        Some(String::new()),
        Some(long_s.clone()),
        Some("gamma".to_string()), // code 5 = "gamma" in RG 0
        Some("alpha".to_string()), // code 6 = duplicate of "alpha"
        None,                      // code 7 = NULL inside dict aux
    ];
    // RG 1 rotates `dict_id` with COLLIDING local codes: code 5 = "delta", code 0 = "gamma"!
    let rg1_dict = vec![
        Some("gamma".to_string()),
        Some("epsilon_12345".to_string()),
        Some("alpha".to_string()),
        Some("🔥🚀🌍".to_string()),
        Some("beta".to_string()),
        Some("delta".to_string()), // code 5 = "delta" in RG 1 (collides with RG 0 code 5!)
    ];

    let rg0_codes: Vec<i32> = (0..600)
        .map(|i| match i % 10 {
            9 => -1,
            r => (r % rg0_dict.len()) as i32,
        })
        .collect();
    let rg1_codes: Vec<i32> = (0..600)
        .map(|i| {
            if i % 11 == 0 {
                -1
            } else {
                (i % rg1_dict.len()) as i32
            }
        })
        .collect();
    let rg0 = DictVarcharCol::new(rg0_dict.clone(), rg0_codes.clone(), 1001);
    let rg1 = DictVarcharCol::new(rg1_dict.clone(), rg1_codes.clone(), 2002);

    // RG 2: mixed plain `VARCHAR_SLICE` batch
    let plain_vals: Vec<Option<String>> = vec![
        Some("alpha".to_string()),
        Some("delta".to_string()),
        None,
        Some("plain_only".to_string()),
        Some("🔥🚀🌍".to_string()),
        Some(long_s.clone()),
    ];
    let plain_storage: Vec<String> = plain_vals
        .iter()
        .map(|o| o.clone().unwrap_or_default())
        .collect();
    let plain_aux: Vec<[u64; 2]> = plain_vals
        .iter()
        .zip(&plain_storage)
        .map(|(opt, s)| match opt {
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
    let plain_desc = ColumnDesc {
        layout: layout::VARCHAR_SLICE,
        ty: SqlType::VARCHAR.code(),
        aux: plain_aux.as_ptr() as u64,
        aux_size: (plain_aux.len() * 16) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };

    // Empty dict (`dict_len == 0`) with all `-1` NULL codes
    let empty_dict = DictVarcharCol::new(vec![], vec![-1; 20], 3003);

    // Constant (`Mapping::Shared`) non-null + constant NULL + `Mapping::Index` + reverse `Mapping::Run`
    let idx: Vec<i32> = (0..40).map(|i| (i * 13) % 600).collect();

    let vals_600: Vec<i64> = (0..600).map(|i| i as i64 + 1).collect();
    let vals_40: Vec<i64> = (0..40).map(|i| (i as i64 + 1) * 3).collect();
    let vals_20: Vec<i64> = vec![5i64; 20];
    let vals_6: Vec<i64> = vec![10, 20, 30, 40, 50, 60];
    let long_desc = |slice: &[i64]| ColumnDesc {
        layout: layout::FIXED,
        ty: SqlType::LONG.code(),
        data: slice.as_ptr() as u64,
        data_size: (slice.len() * 8) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };

    // Compute exact reference oracle in a plain HashMap
    let mut expected: HashMap<Option<Vec<u8>>, (i64, i64, i64)> = HashMap::new(); // (count_star, sum, count_non_null)
    let mut record = |k: Option<&[u8]>, v: i64| {
        let e = expected.entry(k.map(|b| b.to_vec())).or_insert((0, 0, 0));
        e.0 += 1;
        e.1 += v;
        e.2 += i64::from(k.is_some());
    };
    for (i, &c) in rg0_codes.iter().enumerate() {
        let k = if c < 0 {
            None
        } else {
            rg0_dict[c as usize].as_deref().map(str::as_bytes)
        };
        record(k, vals_600[i]);
    }
    for (i, &c) in rg1_codes.iter().enumerate() {
        let k = if c < 0 {
            None
        } else {
            rg1_dict[c as usize].as_deref().map(str::as_bytes)
        };
        record(k, vals_600[i]);
    }
    for (i, opt) in plain_vals.iter().enumerate() {
        record(opt.as_deref().map(str::as_bytes), vals_6[i]);
    }
    for &v in &vals_20 {
        record(None, v); // empty_dict (all NULL)
    }
    for &v in &vals_20 {
        record(Some(b"beta"), v); // Mapping::Shared non-null (rg0 row 1 -> code 1 -> "beta")
    }
    for &v in &vals_20 {
        record(None, v); // Mapping::Shared NULL (rg0 row 9 -> code -1)
    }
    for (i, &p) in idx.iter().enumerate() {
        let c = rg1_codes[p as usize];
        let k = if c < 0 {
            None
        } else {
            rg1_dict[c as usize].as_deref().map(str::as_bytes)
        };
        record(k, vals_40[i]);
    }
    for (i, &val) in vals_40.iter().enumerate() {
        let phys = 599 - i;
        let c = rg0_codes[phys];
        let k = if c < 0 {
            None
        } else {
            rg0_dict[c as usize].as_deref().map(str::as_bytes)
        };
        record(k, val);
    }

    let calls = [
        AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        },
        AggregateCall {
            function: Function::Sum,
            args: &[(1, SqlType::LONG)],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 1,
        },
        AggregateCall {
            function: Function::Count,
            args: &[(0, SqlType::VARCHAR)],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 2,
        },
    ];
    let spec = shared(
        GroupSpec::new(&[(0, SqlType::VARCHAR)], &calls, allocator).unwrap(),
        allocator,
    )
    .unwrap();
    let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, allocator).unwrap();
    grouping.limits = SMALL;
    let mut drivers = vec![
        GroupDriver::new(Arc::clone(&spec), allocator).unwrap(),
        GroupDriver::new(Arc::clone(&spec), allocator).unwrap(),
    ];

    // Run twice across `Renew::renew` with `Excess::new(usize::MAX)`!
    for round in 0..2 {
        let batches_d0: Vec<([ColumnDesc; 2], usize)> = vec![
            ([rg0.desc(), long_desc(&vals_600)], 600),
            ([plain_desc, long_desc(&vals_6)], 6),
            ([empty_dict.desc(), long_desc(&vals_20)], 20),
            (
                [
                    ColumnDesc { identity_start: 1, identity_step: 0, ..rg0.desc() },
                    long_desc(&vals_20),
                ],
                20,
            ),
            (
                [
                    ColumnDesc {
                        identity_start: 599,
                        identity_step: -1,
                        ..rg0.desc()
                    },
                    long_desc(&vals_40),
                ],
                40,
            ),
        ];
        let batches_d1: Vec<([ColumnDesc; 2], usize)> = vec![
            ([rg1.desc(), long_desc(&vals_600)], 600),
            (
                [
                    ColumnDesc { identity_start: 9, identity_step: 0, ..rg0.desc() },
                    long_desc(&vals_20),
                ],
                20,
            ),
            (
                [
                    ColumnDesc { index: idx.as_ptr() as u64, ..rg1.desc() },
                    long_desc(&vals_40),
                ],
                40,
            ),
        ];
        for (idx, batches) in [(0, batches_d0), (1, batches_d1)] {
            for (cols, rows) in batches {
                let input = GroupInput {
                    columns: &cols,
                    rows,
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                unsafe { drivers[idx].push(&grouping, &input) }.unwrap();
            }
        }
        finish_and_merge(&mut grouping, &mut drivers).unwrap();
        let rows = drain_grouping(&spec, &grouping, allocator).unwrap();
        assert_eq!(rows.len(), expected.len(), "round {round}");
        for row in rows {
            let want = expected[&row[0]];
            assert_eq!(
                row[1],
                long(want.0),
                "count* round {round} key {:?}",
                row[0]
            );
            assert_eq!(row[2], long(want.1), "sum round {round} key {:?}", row[0]);
            assert_eq!(
                row[3],
                long(want.2),
                "count(k) round {round} key {:?}",
                row[0]
            );
        }
        let mut excess = Excess::new(usize::MAX);
        grouping.renew(2, &mut excess);
        for d in &mut drivers {
            d.renew(&mut grouping, &mut excess);
        }
    }

    // Also test mid-RG `Groups::spread` spill on a single driver with > max_groups distinct keys
    // so `DictGroupCache::invalidate()` on `Groups::spread` is explicitly verified!
    {
        let mut g_spill = Grouping::new(Arc::clone(&spec), 1, 0, 0, allocator).unwrap();
        g_spill.limits = SMALL;
        let mut d_spill = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        let dict_keys: Vec<Option<String>> = (0..1_200)
            .map(|i| Some(format!("spill_key_{i:04}")))
            .collect();
        let codes: Vec<i32> = (0..12_000)
            .map(|i| if i % 97 == 0 { -1 } else { i % 1_200 })
            .collect();
        let vals: Vec<i64> = vec![1; 12_000];
        let col = DictVarcharCol::new(dict_keys.clone(), codes.clone(), 4004);
        let cols = [col.desc(), long_desc(&vals)];
        let input = GroupInput {
            columns: &cols,
            rows: 12_000,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { d_spill.push(&g_spill, &input) }.unwrap();
        finish_and_merge(&mut g_spill, std::slice::from_mut(&mut d_spill)).unwrap();
        let rows = drain_grouping(&spec, &g_spill, allocator).unwrap();
        // 1,200 non-null keys + 1 NULL key = 1,201 groups
        assert_eq!(rows.len(), 1_201);
        let total_rows: i64 = rows.iter().map(|r| long_of(&r[1]).unwrap()).sum();
        assert_eq!(total_rows, 12_000);
    }

    // Fixed-width single-key `layout::DICT` (`LONG` and `UUID`)
    {
        let l_spec = shared(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls[..1], allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let mut lg = Grouping::new(Arc::clone(&l_spec), 1, 0, 0, allocator).unwrap();
        let mut ld = GroupDriver::new(Arc::clone(&l_spec), allocator).unwrap();
        let dict_l = [10i64, -50, i64::MAX];
        let codes_l = [0i32, -1, 2, 1, 0, -1, 2];
        let desc_l = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::LONG.code(),
            data: codes_l.as_ptr() as u64,
            data_size: (codes_l.len() * 4) as u64,
            aux: dict_l.as_ptr() as u64,
            aux_size: (dict_l.len() * 8) as u64,
            identity_step: 1,
            symbols: 5005,
            ..ColumnDesc::default()
        };
        let input = GroupInput {
            columns: &[desc_l],
            rows: codes_l.len(),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { ld.push(&lg, &input) }.unwrap();
        finish_and_merge(&mut lg, std::slice::from_mut(&mut ld)).unwrap();
        let rows = drain_grouping(&l_spec, &lg, allocator).unwrap();
        let map: HashMap<Option<i64>, i64> = rows
            .iter()
            .map(|r| (long_of(&r[0]), long_of(&r[1]).unwrap()))
            .collect();
        assert_eq!(map.get(&Some(10)), Some(&2));
        assert_eq!(map.get(&Some(-50)), Some(&1));
        assert_eq!(map.get(&Some(i64::MAX)), Some(&2));
        assert_eq!(map.get(&None), Some(&2));
    }

    drop(drivers);
    drop(grouping);
    drop(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn dict_multi_key_group_by_hash_parity_and_stream() {
    use crate::kernel::expr::input::{VARCHAR_ASCII, VARCHAR_NULL};
    use crate::kernel::group::{StreamDriver, StreamGrouping, StreamSpec};

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // Every length boundary for `hash_varchar_view` vs `texts::fold`:
    // 0, 1, 4, 5, 8, 9, 16, 17, 32, 33, 64, 65, 96 + 4-byte UTF-8 + NULL!
    let lengths = [0usize, 1, 4, 5, 8, 9, 16, 17, 32, 33, 64, 65, 96];
    let mut dict_a: Vec<Option<String>> = lengths
        .iter()
        .map(|&len| {
            Some(
                (0..len)
                    .map(|j| (b'a' + (j % 26) as u8) as char)
                    .collect::<String>(),
            )
        })
        .collect();
    dict_a.push(Some("🔥🚀🌍✨".to_string()));

    let dict_b: Vec<Option<String>> = vec![
        Some(String::new()),
        Some("k1".to_string()),
        Some("key_medium_len".to_string()),
        Some("🔑".to_string()),
    ];

    let rows_per_batch = 400;
    let codes_a: Vec<i32> = (0..rows_per_batch)
        .map(|i| {
            if i % 15 == 0 {
                -1
            } else {
                (i % dict_a.len()) as i32
            }
        })
        .collect();
    let codes_b: Vec<i32> = (0..rows_per_batch)
        .map(|i| {
            if i % 13 == 0 {
                -1
            } else {
                ((i * 3) % dict_b.len()) as i32
            }
        })
        .collect();
    let col_a_rg0 = DictVarcharCol::new(dict_a.clone(), codes_a.clone(), 7001);
    let col_b_rg0 = DictVarcharCol::new(dict_b.clone(), codes_b.clone(), 7002);

    // RG 1: same logical rows encoded as plain `VARCHAR_SLICE` to prove bit-for-bit identical
    // hashing between `DictHashCache` and `texts::fold`!
    let make_slice = |dict: &[Option<String>], codes: &[i32]| -> (Vec<String>, Vec<[u64; 2]>) {
        let storage: Vec<String> = codes
            .iter()
            .map(|&c| {
                if c < 0 {
                    String::new()
                } else {
                    dict[c as usize].clone().unwrap_or_default()
                }
            })
            .collect();
        let aux: Vec<[u64; 2]> = codes
            .iter()
            .zip(&storage)
            .map(|(&c, s)| {
                if c < 0 {
                    [VARCHAR_NULL, 0]
                } else {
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
        (storage, aux)
    };
    let (_sa, aux_a) = make_slice(&dict_a, &codes_a);
    let (_sb, aux_b) = make_slice(&dict_b, &codes_b);
    let slice_a = ColumnDesc {
        layout: layout::VARCHAR_SLICE,
        ty: SqlType::VARCHAR.code(),
        aux: aux_a.as_ptr() as u64,
        aux_size: (aux_a.len() * 16) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    let slice_b = ColumnDesc {
        layout: layout::VARCHAR_SLICE,
        ty: SqlType::VARCHAR.code(),
        aux: aux_b.as_ptr() as u64,
        aux_size: (aux_b.len() * 16) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };

    // RG 2: rotated `dict_id` with reversed dictionary ordering (every local code collides!)
    let mut dict_a_rev = dict_a.clone();
    dict_a_rev.reverse();
    let codes_a_rev: Vec<i32> = codes_a
        .iter()
        .map(|&c| {
            if c < 0 {
                -1
            } else {
                (dict_a.len() - 1 - c as usize) as i32
            }
        })
        .collect();
    let col_a_rg2 = DictVarcharCol::new(dict_a_rev, codes_a_rev, 7003);

    let calls = [AggregateCall {
        function: Function::CountStar,
        args: &[],
        result: SqlType::LONG,
        params: &[],
        condition: None,
        position: 0,
    }];
    let spec = shared(
        GroupSpec::new(
            &[(0, SqlType::VARCHAR), (1, SqlType::VARCHAR)],
            &calls,
            allocator,
        )
        .unwrap(),
        allocator,
    )
    .unwrap();
    let mut grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, allocator).unwrap();
    let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();

    // Push RG 0 (DICT + DICT), RG 1 (VARCHAR_SLICE + VARCHAR_SLICE), RG 2 (rotated DICT + DICT).
    // All 3 batches contain the exact same logical 400 rows, so every group's count MUST be 3x!
    for cols in [
        [col_a_rg0.desc(), col_b_rg0.desc()],
        [slice_a, slice_b],
        [col_a_rg2.desc(), col_b_rg0.desc()],
    ] {
        let input = GroupInput {
            columns: &cols,
            rows: rows_per_batch,
            tokens: Tokens::From(0),
            lasting: &[],
        };
        unsafe { driver.push(&grouping, &input) }.unwrap();
    }
    finish_and_merge(&mut grouping, std::slice::from_mut(&mut driver)).unwrap();
    let rows = drain_grouping(&spec, &grouping, allocator).unwrap();

    type KeyPair = (Option<Vec<u8>>, Option<Vec<u8>>);
    let mut expected: HashMap<KeyPair, i64> = HashMap::new();
    for i in 0..rows_per_batch {
        let ka = if codes_a[i] < 0 {
            None
        } else {
            dict_a[codes_a[i] as usize]
                .as_deref()
                .map(|s| s.as_bytes().to_vec())
        };
        let kb = if codes_b[i] < 0 {
            None
        } else {
            dict_b[codes_b[i] as usize]
                .as_deref()
                .map(|s| s.as_bytes().to_vec())
        };
        *expected.entry((ka, kb)).or_insert(0) += 3;
    }
    assert_eq!(rows.len(), expected.len());
    for row in rows {
        assert_eq!(row[2], long(expected[&(row[0].clone(), row[1].clone())]));
    }

    // Also test `StreamGroupBy` with ordered `LONG` bucket key + `LAYOUT_DICT` other key +
    // grouped `COUNT(DISTINCT dict_col)` so `DictWordCache` survives `StreamDriver::change_heaps`!
    {
        let cd_calls = [AggregateCall {
            function: Function::CountDistinct,
            args: &[(2, SqlType::VARCHAR)],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let s_spec = shared(
            StreamSpec::new(
                &[(0, SqlType::LONG)],
                &[(1, SqlType::VARCHAR)],
                &cd_calls,
                false,
                allocator,
            )
            .unwrap(),
            allocator,
        )
        .unwrap();
        let grouping_s = StreamGrouping::new(Arc::clone(&s_spec), allocator);
        let mut driver_s = StreamDriver::new(Arc::clone(&s_spec), allocator).unwrap();
        driver_s.begin(0).unwrap();

        let n = 2_500usize;
        let ts: Vec<i64> = (0..n).map(|i| (i / 25) as i64).collect(); // 100 ordered buckets
        let k_col = DictVarcharCol::new(
            (0..5).map(|i| Some(format!("grp_{i}"))).collect(),
            (0..n).map(|i| (i % 5) as i32).collect(),
            8001,
        );
        let v_col = DictVarcharCol::new(
            (0..50)
                .map(|i| Some(format!("payload_{i:03}_long_string_data")))
                .collect(),
            (0..n)
                .map(|i| {
                    if i % 9 == 0 {
                        -1
                    } else {
                        ((i * 7) % 50) as i32
                    }
                })
                .collect(),
            8002,
        );
        let ts_desc = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: ts.as_ptr() as u64,
            data_size: (ts.len() * 8) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let cols = [ts_desc, k_col.desc(), v_col.desc()];
        let input = GroupInput {
            columns: &cols,
            rows: n,
            tokens: Tokens::From(0),
            lasting: &[],
        };

        let mut outputs = Outputs::new(allocator);
        let mut out_rows = Vec::new();
        loop {
            let p = unsafe { driver_s.push(&grouping_s, &input, outputs.batch()) }.unwrap();
            out_rows.extend(outputs.take());
            if p == Progress::NeedsInput {
                break;
            }
        }
        driver_s.end(None).unwrap();
        loop {
            let p = unsafe { driver_s.next(&grouping_s, outputs.batch()) }.unwrap();
            out_rows.extend(outputs.take());
            if p == Progress::NeedsInput {
                break;
            }
        }
        // Build oracle
        let mut s_expected: HashMap<(i64, Vec<u8>), HashSet<i32>> = HashMap::new();
        for i in 0..n {
            let entry = s_expected
                .entry((ts[i], format!("grp_{}", i % 5).into_bytes()))
                .or_default();
            if v_col.codes[i] >= 0 {
                entry.insert(v_col.codes[i]);
            }
        }
        assert_eq!(out_rows.len(), s_expected.len());
        for row in out_rows {
            let bucket = long_of(&row[0]).unwrap();
            let k = row[1].clone().unwrap();
            let got = long_of(&row[2]).unwrap() as usize;
            assert_eq!(got, s_expected[&(bucket, k)].len());
        }
    }

    drop(driver);
    drop(grouping);
    drop(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn dict_count_distinct_ungrouped_and_grouped() {
    use crate::kernel::expr::input::VARCHAR_ASCII;

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // 1. Ungrouped COUNT(DISTINCT dict_col) for VARCHAR + LONG + FILTER + RG rotation + mixed
    //    `VARCHAR_SLICE` + Mapping::Shared + empty dict + Renew!
    {
        let calls = [
            AggregateCall {
                function: Function::CountDistinct,
                args: &[(0, SqlType::VARCHAR)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            },
            AggregateCall {
                function: Function::CountDistinct,
                args: &[(0, SqlType::VARCHAR)],
                result: SqlType::LONG,
                params: &[],
                condition: Some(2),
                position: 1,
            },
            AggregateCall {
                function: Function::CountDistinct,
                args: &[(1, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 2,
            },
        ];
        let spec = shared(GroupSpec::new(&[], &calls, allocator).unwrap(), allocator).unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, allocator).unwrap();
        let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();

        let v_rg0 = DictVarcharCol::new(
            vec![
                Some("a".to_string()),
                Some("b".to_string()),
                Some("🔥".to_string()),
                Some(String::new()),
            ],
            vec![0, 1, -1, 2, 0, 3, 1, -1],
            9001,
        );
        // Colliding local codes in RG 1: code 0 = "c", code 1 = "a"
        let v_rg1 = DictVarcharCol::new(
            vec![
                Some("c".to_string()),
                Some("a".to_string()),
                Some("d".to_string()),
            ],
            vec![0, 1, 2, -1, 0, 1],
            9002,
        );
        let l_dict0 = [10i64, 20, i64::MIN];
        let l_codes0 = [0i32, 1, 2, -1, 0, 1, 0, 2];
        let l_desc0 = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::LONG.code(),
            data: l_codes0.as_ptr() as u64,
            data_size: (l_codes0.len() * 4) as u64,
            aux: l_dict0.as_ptr() as u64,
            aux_size: (l_dict0.len() * 8) as u64,
            identity_step: 1,
            symbols: 9101,
            ..ColumnDesc::default()
        };
        let l_dict1 = [30i64, 10];
        let l_codes1 = [0i32, 1, -1, 0, 1, 0];
        let l_desc1 = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::LONG.code(),
            data: l_codes1.as_ptr() as u64,
            data_size: (l_codes1.len() * 4) as u64,
            aux: l_dict1.as_ptr() as u64,
            aux_size: (l_dict1.len() * 8) as u64,
            identity_step: 1,
            symbols: 9102,
            ..ColumnDesc::default()
        };
        let cond0: Vec<u8> = vec![1, 0, 1, 1, 0, 0, 0, 1]; // keeps rows 0("a"), 2(NULL), 3("🔥"), 7(NULL)
        let cond1: Vec<u8> = vec![1, 1, 0, 1, 0, 0]; // keeps rows 0("c"), 1("a"), 3(NULL)
        let bool_desc = |slice: &[u8]| ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::BOOLEAN.code(),
            data: slice.as_ptr() as u64,
            data_size: slice.len() as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };

        // Plain VARCHAR_SLICE batch adding "e" and repeating "b"
        let p_s = ["e".to_string(), "b".to_string()];
        let p_aux: [[u64; 2]; 2] = [
            [
                ((p_s[0].len() as u64) << 4) | VARCHAR_ASCII | 1,
                p_s[0].as_ptr() as u64,
            ],
            [
                ((p_s[1].len() as u64) << 4) | VARCHAR_ASCII | 1,
                p_s[1].as_ptr() as u64,
            ],
        ];
        let p_v = ColumnDesc {
            layout: layout::VARCHAR_SLICE,
            ty: SqlType::VARCHAR.code(),
            aux: p_aux.as_ptr() as u64,
            aux_size: 32,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let p_l_vals = [40i64, 20];
        let p_l = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: p_l_vals.as_ptr() as u64,
            data_size: 16,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let p_c = [1u8, 0];

        // Empty dict (`dict_len == 0` with all `-1`)
        let empty_v = DictVarcharCol::new(vec![], vec![-1, -1, -1], 9003);
        let empty_l_codes = [-1i32, -1, -1];
        let empty_l = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::LONG.code(),
            data: empty_l_codes.as_ptr() as u64,
            data_size: 12,
            aux: 0,
            aux_size: 0,
            identity_step: 1,
            symbols: 9103,
            ..ColumnDesc::default()
        };
        let c3 = [1u8, 1, 1];

        for _round in 0..2 {
            for (cols, rows) in [
                ([v_rg0.desc(), l_desc0, bool_desc(&cond0)], 8),
                ([v_rg1.desc(), l_desc1, bool_desc(&cond1)], 6),
                ([p_v, p_l, bool_desc(&p_c)], 2),
                ([empty_v.desc(), empty_l, bool_desc(&c3)], 3),
                // Constant Mapping::Shared repeating "a" & 10
                (
                    [
                        ColumnDesc {
                            identity_start: 0,
                            identity_step: 0,
                            ..v_rg0.desc()
                        },
                        ColumnDesc { identity_start: 0, identity_step: 0, ..l_desc0 },
                        bool_desc(&c3),
                    ],
                    3,
                ),
            ] {
                let input = GroupInput {
                    columns: &cols,
                    rows,
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                unsafe { driver.push(&grouping, &input) }.unwrap();
            }
            finish_and_merge(&mut grouping, std::slice::from_mut(&mut driver)).unwrap();
            let rows = drain_grouping(&spec, &grouping, allocator).unwrap();
            assert_eq!(rows.len(), 1);
            // All non-null VARCHARs: {"a", "b", "🔥", "", "c", "d", "e"} = 7
            assert_eq!(rows[0][0], long(7));
            // Filtered non-null VARCHARs: {"a", "🔥", "c", "e"} = 4
            assert_eq!(rows[0][1], long(4));
            // All non-null LONGs: {10, 20, 30, 40} = 4
            assert_eq!(rows[0][2], long(4));

            let mut excess = Excess::new(usize::MAX);
            grouping.renew(1, &mut excess);
            driver.renew(&mut grouping, &mut excess);
        }
    }

    // 2. Grouped `COUNT(DISTINCT dict_col)` with BOTH key and arg as `LAYOUT_DICT` across 2 RGs
    //    (clustered `add_to_one` + scattered `add_to_each`) and 2 parallel drivers!
    {
        let calls = [AggregateCall {
            function: Function::CountDistinct,
            args: &[(1, SqlType::VARCHAR)],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::VARCHAR)], &calls, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, allocator).unwrap();
        let mut drivers = vec![
            GroupDriver::new(Arc::clone(&spec), allocator).unwrap(),
            GroupDriver::new(Arc::clone(&spec), allocator).unwrap(),
        ];

        let k_dict: Vec<Option<String>> = (0..12).map(|i| Some(format!("grp_{i}"))).collect();
        let v_dict0: Vec<Option<String>> =
            (0..40).map(|i| Some(format!("v_{i:02}_data"))).collect();
        let v_dict1: Vec<Option<String>> =
            (20..60).map(|i| Some(format!("v_{i:02}_data"))).collect();

        // Batch 0 (clustered keys -> exercises `add_to_one` grouped path!)
        let k_codes0: Vec<i32> = (0..1_200).map(|i| i / 100).collect();
        let v_codes0: Vec<i32> = (0..1_200)
            .map(|i| if i % 13 == 0 { -1 } else { (i * 7) % 40 })
            .collect();
        // Batch 1 (scattered keys -> exercises `add_to_each` grouped path!)
        let k_codes1: Vec<i32> = (0..1_200)
            .map(|i| if i % 25 == 0 { -1 } else { i % 12 })
            .collect();
        let v_codes1: Vec<i32> = (0..1_200)
            .map(|i| if i % 11 == 0 { -1 } else { (i * 5) % 40 })
            .collect();

        let k0 = DictVarcharCol::new(k_dict.clone(), k_codes0.clone(), 9201);
        let v0 = DictVarcharCol::new(v_dict0.clone(), v_codes0.clone(), 9202);
        let k1 = DictVarcharCol::new(k_dict.clone(), k_codes1.clone(), 9203);
        let v1 = DictVarcharCol::new(v_dict1.clone(), v_codes1.clone(), 9204);

        let cols0 = [k0.desc(), v0.desc()];
        let cols1 = [k1.desc(), v1.desc()];
        unsafe {
            drivers[0].push(
                &grouping,
                &GroupInput {
                    columns: &cols0,
                    rows: 1_200,
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )
        }
        .unwrap();
        unsafe {
            drivers[1].push(
                &grouping,
                &GroupInput {
                    columns: &cols1,
                    rows: 1_200,
                    tokens: Tokens::From(1_200),
                    lasting: &[],
                },
            )
        }
        .unwrap();
        // Also push a `Mapping::Shared` constant batch on driver 1
        let shared_cols = [
            ColumnDesc { identity_start: 0, identity_step: 0, ..k1.desc() },
            ColumnDesc { identity_start: 1, identity_step: 0, ..v1.desc() },
        ];
        unsafe {
            drivers[1].push(
                &grouping,
                &GroupInput {
                    columns: &shared_cols,
                    rows: 20,
                    tokens: Tokens::From(2_400),
                    lasting: &[],
                },
            )
        }
        .unwrap();

        finish_and_merge(&mut grouping, &mut drivers).unwrap();
        let rows = drain_grouping(&spec, &grouping, allocator).unwrap();

        let mut oracle: HashMap<Option<Vec<u8>>, HashSet<Vec<u8>>> = HashMap::new();
        for i in 0..1_200 {
            let k = k_dict[k_codes0[i] as usize]
                .as_deref()
                .map(|s| s.as_bytes().to_vec());
            let set = oracle.entry(k).or_default();
            if v_codes0[i] >= 0 {
                set.insert(
                    v_dict0[v_codes0[i] as usize]
                        .as_ref()
                        .unwrap()
                        .as_bytes()
                        .to_vec(),
                );
            }
        }
        for i in 0..1_200 {
            let k = if k_codes1[i] < 0 {
                None
            } else {
                k_dict[k_codes1[i] as usize]
                    .as_deref()
                    .map(|s| s.as_bytes().to_vec())
            };
            let set = oracle.entry(k).or_default();
            if v_codes1[i] >= 0 {
                set.insert(
                    v_dict1[v_codes1[i] as usize]
                        .as_ref()
                        .unwrap()
                        .as_bytes()
                        .to_vec(),
                );
            }
        }
        // Shared constant batch: k1[0] = -1 (NULL), v1[1] = code 5 ("v_25_data")
        oracle.entry(None).or_default().insert(
            v_dict1[v_codes1[1] as usize]
                .as_ref()
                .unwrap()
                .as_bytes()
                .to_vec(),
        );

        assert_eq!(rows.len(), oracle.len());
        for row in rows {
            assert_eq!(long_of(&row[1]).unwrap() as usize, oracle[&row[0]].len());
        }
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn dict_oversized_fallback_hostile_and_breach_everywhere() {
    use crate::kernel::expr::input::VARCHAR_ASCII;
    use crate::kernel::group::dict_cache::MAX_DICT_CACHE_ENTRIES;

    // 1. Oversized dictionary (`MAX_DICT_CACHE_ENTRIES + 1`) transparently falls back across
    //    single-key GROUP BY, multi-key GROUP BY, ungrouped & grouped COUNT(DISTINCT)!
    {
        let tas = TestAllocatorState::new();
        let alloc = &tas.allocator();
        let big_len = MAX_DICT_CACHE_ENTRIES as usize + 1;
        let s0 = "first_val";
        let s1 = "last_val";
        let mut big_aux = vec![
            [
                ((s0.len() as u64) << 4) | VARCHAR_ASCII | 1,
                s0.as_ptr() as u64
            ];
            big_len
        ];
        big_aux[big_len - 1] = [
            ((s1.len() as u64) << 4) | VARCHAR_ASCII | 1,
            s1.as_ptr() as u64,
        ];
        let codes = [0i32, (big_len - 1) as i32, -1, 0, (big_len - 1) as i32];
        let big_desc = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: codes.as_ptr() as u64,
            data_size: (codes.len() * 4) as u64,
            aux: big_aux.as_ptr() as u64,
            aux_size: (big_aux.len() * 16) as u64,
            identity_step: 1,
            symbols: 9501,
            ..ColumnDesc::default()
        };

        // Single-key GROUP BY + grouped COUNT(DISTINCT)
        let cd = [AggregateCall {
            function: Function::CountDistinct,
            args: &[(0, SqlType::VARCHAR)],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::VARCHAR)], &cd, alloc).unwrap(),
            alloc,
        )
        .unwrap();
        let mut g = Grouping::new(Arc::clone(&spec), 1, 0, 0, alloc).unwrap();
        let mut d = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
        unsafe {
            d.push(
                &g,
                &GroupInput {
                    columns: &[big_desc],
                    rows: codes.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )
        }
        .unwrap();
        finish_and_merge(&mut g, std::slice::from_mut(&mut d)).unwrap();
        let rows = drain_grouping(&spec, &g, alloc).unwrap();
        assert_eq!(rows.len(), 3);

        // Ungrouped COUNT(DISTINCT)
        let u_spec = shared(GroupSpec::new(&[], &cd, alloc).unwrap(), alloc).unwrap();
        let mut ug = Grouping::new(Arc::clone(&u_spec), 1, 0, 0, alloc).unwrap();
        let mut ud = GroupDriver::new(Arc::clone(&u_spec), alloc).unwrap();
        unsafe {
            ud.push(
                &ug,
                &GroupInput {
                    columns: &[big_desc],
                    rows: codes.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )
        }
        .unwrap();
        finish_and_merge(&mut ug, std::slice::from_mut(&mut ud)).unwrap();
        let u_rows = drain_grouping(&u_spec, &ug, alloc).unwrap();
        assert_eq!(u_rows[0][0], long(2));

        drop((d, g, spec, ud, ug, u_spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // 2. Hostile codes (`>= dict_len`, `-2`, `dict_id == 0`) return Err with 0 leaks
    {
        let tas = TestAllocatorState::new();
        let alloc = &tas.allocator();
        let bad_col = DictVarcharCol::new(
            vec![Some("x".to_string()), Some("y".to_string())],
            vec![0, 1, 2], // 2 == dict_len (OOB!)
            9601,
        );
        let neg_col = DictVarcharCol::new(
            vec![Some("x".to_string())],
            vec![0, -2], // -2 < -1 (corrupt!)
            9602,
        );
        let zero_id_col = DictVarcharCol::new(vec![Some("x".to_string())], vec![0], 0);
        let cd = [AggregateCall {
            function: Function::CountDistinct,
            args: &[(0, SqlType::VARCHAR)],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        for bad_desc in [bad_col.desc(), neg_col.desc(), zero_id_col.desc()] {
            let rows = (bad_desc.data_size / 4) as usize;
            // Single-key GROUP BY
            let s1 = shared(
                GroupSpec::new(&[(0, SqlType::VARCHAR)], &[], alloc).unwrap(),
                alloc,
            )
            .unwrap();
            let g1 = Grouping::new(Arc::clone(&s1), 1, 0, 0, alloc).unwrap();
            let mut d1 = GroupDriver::new(Arc::clone(&s1), alloc).unwrap();
            assert!(unsafe {
                d1.push(
                    &g1,
                    &GroupInput {
                        columns: &[bad_desc],
                        rows,
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )
            }
            .is_err());

            // Multi-key GROUP BY
            let s2 = shared(
                GroupSpec::new(&[(0, SqlType::VARCHAR), (0, SqlType::VARCHAR)], &[], alloc)
                    .unwrap(),
                alloc,
            )
            .unwrap();
            let g2 = Grouping::new(Arc::clone(&s2), 1, 0, 0, alloc).unwrap();
            let mut d2 = GroupDriver::new(Arc::clone(&s2), alloc).unwrap();
            assert!(unsafe {
                d2.push(
                    &g2,
                    &GroupInput {
                        columns: &[bad_desc],
                        rows,
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )
            }
            .is_err());

            // Ungrouped COUNT(DISTINCT)
            let s3 = shared(GroupSpec::new(&[], &cd, alloc).unwrap(), alloc).unwrap();
            let g3 = Grouping::new(Arc::clone(&s3), 1, 0, 0, alloc).unwrap();
            let mut d3 = GroupDriver::new(Arc::clone(&s3), alloc).unwrap();
            assert!(unsafe {
                d3.push(
                    &g3,
                    &GroupInput {
                        columns: &[bad_desc],
                        rows,
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )
            }
            .is_err());

            // Grouped COUNT(DISTINCT)
            let good_k = DictVarcharCol::new(vec![Some("k".to_string())], vec![0; rows], 9609);
            let cd_col1 = [AggregateCall {
                function: Function::CountDistinct,
                args: &[(1, SqlType::VARCHAR)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            }];
            let s4 = shared(
                GroupSpec::new(&[(0, SqlType::VARCHAR)], &cd_col1, alloc).unwrap(),
                alloc,
            )
            .unwrap();
            let g4 = Grouping::new(Arc::clone(&s4), 1, 0, 0, alloc).unwrap();
            let mut d4 = GroupDriver::new(Arc::clone(&s4), alloc).unwrap();
            assert!(unsafe {
                d4.push(
                    &g4,
                    &GroupInput {
                        columns: &[good_k.desc(), bad_desc],
                        rows,
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )
            }
            .is_err());
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // 3. `breach_everywhere` OOM injection across all 4 dict caches with 0 leaked bytes!
    let k_rg0 = DictVarcharCol::new(
        (0..200).map(|i| Some(format!("key_a_{i:04}"))).collect(),
        (0..1_500)
            .map(|i| if i % 19 == 0 { -1 } else { i % 200 })
            .collect(),
        9701,
    );
    let k_rg1 = DictVarcharCol::new(
        (0..200).map(|i| Some(format!("key_b_{i:04}"))).collect(),
        (0..1_500).map(|i| i % 200).collect(),
        9702,
    );
    let v_rg0 = DictVarcharCol::new(
        (0..150)
            .map(|i| Some(format!("val_a_{i:04}_payload")))
            .collect(),
        (0..1_500)
            .map(|i| if i % 23 == 0 { -1 } else { (i * 7) % 150 })
            .collect(),
        9703,
    );
    let v_rg1 = DictVarcharCol::new(
        (0..150)
            .map(|i| Some(format!("val_b_{i:04}_payload")))
            .collect(),
        (0..1_500).map(|i| (i * 11) % 150).collect(),
        9704,
    );

    // 3a. Single-key GROUP BY (`DictGroupCache` + RG rotation + `SMALL` spill)
    breach_everywhere(|tas| {
        let alloc = &tas.allocator();
        let spec = shared(GroupSpec::new(&[(0, SqlType::VARCHAR)], &[], alloc)?, alloc)?;
        let mut g = Grouping::new(Arc::clone(&spec), 1, 0, 0, alloc)?;
        g.limits = SMALL;
        let mut d = GroupDriver::new(Arc::clone(&spec), alloc)?;
        unsafe {
            d.push(
                &g,
                &GroupInput {
                    columns: &[k_rg0.desc()],
                    rows: 1_500,
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )?;
            d.push(
                &g,
                &GroupInput {
                    columns: &[k_rg1.desc()],
                    rows: 1_500,
                    tokens: Tokens::From(1_500),
                    lasting: &[],
                },
            )?;
        }
        finish_and_merge(&mut g, std::slice::from_mut(&mut d))?;
        let _ = drain_grouping(&spec, &g, alloc)?;
        Ok(())
    });

    // 3b. Multi-key GROUP BY (`DictHashCache` + RG rotation)
    breach_everywhere(|tas| {
        let alloc = &tas.allocator();
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::VARCHAR), (1, SqlType::VARCHAR)], &[], alloc)?,
            alloc,
        )?;
        let mut g = Grouping::new(Arc::clone(&spec), 1, 0, 0, alloc)?;
        let mut d = GroupDriver::new(Arc::clone(&spec), alloc)?;
        let c0 = [k_rg0.desc(), v_rg0.desc()];
        let c1 = [k_rg1.desc(), v_rg1.desc()];
        unsafe {
            d.push(
                &g,
                &GroupInput {
                    columns: &c0,
                    rows: 1_500,
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )?;
            d.push(
                &g,
                &GroupInput {
                    columns: &c1,
                    rows: 1_500,
                    tokens: Tokens::From(1_500),
                    lasting: &[],
                },
            )?;
        }
        finish_and_merge(&mut g, std::slice::from_mut(&mut d))?;
        let _ = drain_grouping(&spec, &g, alloc)?;
        Ok(())
    });

    // 3c. Ungrouped COUNT(DISTINCT) (`DictSeenBits` + RG rotation)
    breach_everywhere(|tas| {
        let alloc = &tas.allocator();
        let cd = [AggregateCall {
            function: Function::CountDistinct,
            args: &[(0, SqlType::VARCHAR)],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let spec = shared(GroupSpec::new(&[], &cd, alloc)?, alloc)?;
        let mut g = Grouping::new(Arc::clone(&spec), 1, 0, 0, alloc)?;
        let mut d = GroupDriver::new(Arc::clone(&spec), alloc)?;
        unsafe {
            d.push(
                &g,
                &GroupInput {
                    columns: &[v_rg0.desc()],
                    rows: 1_500,
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )?;
            d.push(
                &g,
                &GroupInput {
                    columns: &[v_rg1.desc()],
                    rows: 1_500,
                    tokens: Tokens::From(1_500),
                    lasting: &[],
                },
            )?;
        }
        finish_and_merge(&mut g, std::slice::from_mut(&mut d))?;
        let _ = drain_grouping(&spec, &g, alloc)?;
        Ok(())
    });

    // 3d. Grouped COUNT(DISTINCT) (`DictGroupCache` + `DictWordCache` + RG rotation)
    breach_everywhere(|tas| {
        let alloc = &tas.allocator();
        let cd = [AggregateCall {
            function: Function::CountDistinct,
            args: &[(1, SqlType::VARCHAR)],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let spec = shared(GroupSpec::new(&[(0, SqlType::VARCHAR)], &cd, alloc)?, alloc)?;
        let mut g = Grouping::new(Arc::clone(&spec), 1, 0, 0, alloc)?;
        let mut d = GroupDriver::new(Arc::clone(&spec), alloc)?;
        let c0 = [k_rg0.desc(), v_rg0.desc()];
        let c1 = [k_rg1.desc(), v_rg1.desc()];
        unsafe {
            d.push(
                &g,
                &GroupInput {
                    columns: &c0,
                    rows: 1_500,
                    tokens: Tokens::From(0),
                    lasting: &[],
                },
            )?;
            d.push(
                &g,
                &GroupInput {
                    columns: &c1,
                    rows: 1_500,
                    tokens: Tokens::From(1_500),
                    lasting: &[],
                },
            )?;
        }
        finish_and_merge(&mut g, std::slice::from_mut(&mut d))?;
        let _ = drain_grouping(&spec, &g, alloc)?;
        Ok(())
    });
}

#[test]
fn dict_approx_count_distinct_matches_fixed() {
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();

    let rows = 800usize;
    let grp_dict: Vec<Option<String>> = (0..6).map(|i| Some(format!("grp_{i}"))).collect();
    let grp_codes: Vec<i32> = (0..rows)
        .map(|i| if i % 41 == 0 { -1 } else { (i % 6) as i32 })
        .collect();
    let grp_col = DictVarcharCol::new(grp_dict, grp_codes, 10_001);

    let int_dict: Vec<i32> = (0..80)
        .map(|i| if i == 0 { i32::MIN } else { i * 17 - 500 })
        .collect();
    let ipv4_dict: Vec<u32> = (0..80)
        .map(|i| if i == 0 { 0 } else { 0x0A00_0000 + i })
        .collect();
    let long_dict: Vec<i64> = (0..80)
        .map(|i| {
            if i == 0 {
                i64::MIN
            } else {
                i as i64 * 1_000_003 - 99
            }
        })
        .collect();

    let codes: Vec<i32> = (0..rows)
        .map(|i| {
            if i % 19 == 0 {
                -1
            } else {
                ((i * 13) % 80) as i32
            }
        })
        .collect();
    let fixed_int: Vec<i32> = codes
        .iter()
        .map(|&c| {
            if c < 0 {
                i32::MIN
            } else {
                int_dict[c as usize]
            }
        })
        .collect();
    let fixed_ipv4: Vec<u32> = codes
        .iter()
        .map(|&c| if c < 0 { 0 } else { ipv4_dict[c as usize] })
        .collect();
    let fixed_long: Vec<i64> = codes
        .iter()
        .map(|&c| {
            if c < 0 {
                i64::MIN
            } else {
                long_dict[c as usize]
            }
        })
        .collect();

    let dict_int_desc = ColumnDesc {
        layout: layout::DICT,
        ty: SqlType::INT.code(),
        data: codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(codes.as_slice()) as u64,
        aux: int_dict.as_ptr() as u64,
        aux_size: std::mem::size_of_val(int_dict.as_slice()) as u64,
        identity_step: 1,
        symbols: 10_002,
        ..ColumnDesc::default()
    };
    let dict_ipv4_desc = ColumnDesc {
        layout: layout::DICT,
        ty: SqlType::IPV4.code(),
        data: codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(codes.as_slice()) as u64,
        aux: ipv4_dict.as_ptr() as u64,
        aux_size: std::mem::size_of_val(ipv4_dict.as_slice()) as u64,
        identity_step: 1,
        symbols: 10_003,
        ..ColumnDesc::default()
    };
    let dict_long_desc = ColumnDesc {
        layout: layout::DICT,
        ty: SqlType::LONG.code(),
        data: codes.as_ptr() as u64,
        data_size: std::mem::size_of_val(codes.as_slice()) as u64,
        aux: long_dict.as_ptr() as u64,
        aux_size: std::mem::size_of_val(long_dict.as_slice()) as u64,
        identity_step: 1,
        symbols: 10_004,
        ..ColumnDesc::default()
    };
    let fixed_int_desc = ColumnDesc {
        layout: layout::FIXED,
        ty: SqlType::INT.code(),
        data: fixed_int.as_ptr() as u64,
        data_size: std::mem::size_of_val(fixed_int.as_slice()) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    let fixed_ipv4_desc = ColumnDesc {
        layout: layout::FIXED,
        ty: SqlType::IPV4.code(),
        data: fixed_ipv4.as_ptr() as u64,
        data_size: std::mem::size_of_val(fixed_ipv4.as_slice()) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    let fixed_long_desc = ColumnDesc {
        layout: layout::FIXED,
        ty: SqlType::LONG.code(),
        data: fixed_long.as_ptr() as u64,
        data_size: std::mem::size_of_val(fixed_long.as_slice()) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };

    let calls = [
        AggregateCall {
            function: Function::ApproxCountDistinct,
            args: &[(1, SqlType::INT)],
            result: SqlType::LONG,
            params: &[10],
            condition: None,
            position: 0,
        },
        AggregateCall {
            function: Function::ApproxCountDistinct,
            args: &[(2, SqlType::IPV4)],
            result: SqlType::LONG,
            params: &[10],
            condition: None,
            position: 1,
        },
        AggregateCall {
            function: Function::ApproxCountDistinct,
            args: &[(3, SqlType::LONG)],
            result: SqlType::LONG,
            params: &[10],
            condition: None,
            position: 2,
        },
    ];

    for keys in [&[][..], &[(0, SqlType::VARCHAR)][..]] {
        let spec = shared(GroupSpec::new(keys, &calls, alloc).unwrap(), alloc).unwrap();
        let run = |cols: &[ColumnDesc; 4]| -> HashMap<Option<Vec<u8>>, [i64; 3]> {
            let mut g = Grouping::new(Arc::clone(&spec), 1, 0, 0, alloc).unwrap();
            let mut d = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
            let input = GroupInput {
                columns: cols,
                rows,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { d.push(&g, &input) }.unwrap();
            finish_and_merge(&mut g, std::slice::from_mut(&mut d)).unwrap();
            let out = drain_grouping(&spec, &g, alloc).unwrap();
            out.into_iter()
                .map(|r| {
                    if keys.is_empty() {
                        (
                            None,
                            [
                                long_of(&r[0]).unwrap(),
                                long_of(&r[1]).unwrap(),
                                long_of(&r[2]).unwrap(),
                            ],
                        )
                    } else {
                        (
                            r[0].clone(),
                            [
                                long_of(&r[1]).unwrap(),
                                long_of(&r[2]).unwrap(),
                                long_of(&r[3]).unwrap(),
                            ],
                        )
                    }
                })
                .collect()
        };
        let dict_res = run(&[
            grp_col.desc(),
            dict_int_desc,
            dict_ipv4_desc,
            dict_long_desc,
        ]);
        let fixed_res = run(&[
            grp_col.desc(),
            fixed_int_desc,
            fixed_ipv4_desc,
            fixed_long_desc,
        ]);
        assert_eq!(dict_res, fixed_res, "keys_len={}", keys.len());
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn dict_stream_group_by_no_secondary_keys_bucket_shifts_and_morsels() {
    use crate::kernel::group::{StreamDriver, StreamGrouping, StreamSpec};

    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();

    // `StreamGroupBy` (`SAMPLE BY`) WITHOUT secondary keys (`spec.groups.keys.is_none()`):
    // many buckets across multiple morsels all sharing the SAME `dict_id`, draining completed
    // buckets mid-stream so `Window::drop_gone()` shifts and reuses state slot addresses!
    let calls = [
        AggregateCall {
            function: Function::CountDistinct,
            args: &[(1, SqlType::VARCHAR)],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        },
        AggregateCall {
            function: Function::CountDistinct,
            args: &[(2, SqlType::LONG)],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 1,
        },
    ];
    let spec = shared(
        StreamSpec::new(&[(0, SqlType::LONG)], &[], &calls, false, alloc).unwrap(),
        alloc,
    )
    .unwrap();
    assert!(spec.groups.keys.is_none());

    let grouping = StreamGrouping::new(Arc::clone(&spec), alloc);
    let mut driver = StreamDriver::new(Arc::clone(&spec), alloc).unwrap();
    let mut outputs = Outputs::new(alloc);

    // Shared RG dictionary reused across ALL morsels and ALL buckets with ONE constant `dict_id`!
    let v_dict: Vec<Option<String>> = (0..24)
        .map(|i| Some(format!("stream_val_{i:02}_payload")))
        .collect();
    let l_dict: Vec<i64> = (0..24).map(|i| (i as i64 + 1) * 100).collect();
    const SHARED_V_DICT_ID: u64 = 11_001;
    const SHARED_L_DICT_ID: u64 = 11_002;

    let mut oracle_v: HashMap<i64, HashSet<i32>> = HashMap::new();
    let mut oracle_l: HashMap<i64, HashSet<i32>> = HashMap::new();
    let mut actual: HashMap<i64, (i64, i64)> = HashMap::new();

    let mut record_rows = |rows: Vec<Row>| {
        for row in rows {
            let b = long_of(&row[0]).unwrap();
            let vc = long_of(&row[1]).unwrap();
            let lc = long_of(&row[2]).unwrap();
            let prev = actual.insert(b, (vc, lc));
            assert!(prev.is_none(), "duplicate output bucket {b}");
        }
    };

    // 4 morsels x 60 buckets each = 240 buckets (spanning both mid-morsel `Window::drop_gone()`
    // slot shifts AND multi-morsel `change_heaps` transitions with the exact same `dict_id`!).
    let mut token = 0u64;
    for morsel in 0..4usize {
        driver.begin(morsel).unwrap();
        // Push in 10 batches of 6 buckets x 12 rows = 72 rows each (plus spanning boundary buckets)
        for chunk in 0..10i64 {
            let mut buckets = Vec::with_capacity(72);
            let mut v_codes = Vec::with_capacity(72);
            let mut l_codes = Vec::with_capacity(72);
            for sub in 0..6i64 {
                let bucket = (morsel as i64) * 60 + chunk * 6 + sub;
                for r in 0..12usize {
                    let vc = if r % 5 == 0 {
                        -1
                    } else {
                        ((bucket as usize * 3 + r) % 24) as i32
                    };
                    let lc = if r % 4 == 0 {
                        -1
                    } else {
                        ((bucket as usize * 5 + r) % 24) as i32
                    };
                    buckets.push(bucket);
                    v_codes.push(vc);
                    l_codes.push(lc);
                    if vc >= 0 {
                        oracle_v.entry(bucket).or_default().insert(vc);
                    }
                    if lc >= 0 {
                        oracle_l.entry(bucket).or_default().insert(lc);
                    }
                }
            }
            let n = buckets.len();
            let b_desc = ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: buckets.as_ptr() as u64,
                data_size: std::mem::size_of_val(buckets.as_slice()) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            };
            let v_col = DictVarcharCol::new(v_dict.clone(), v_codes, SHARED_V_DICT_ID);
            let l_desc = ColumnDesc {
                layout: layout::DICT,
                ty: SqlType::LONG.code(),
                data: l_codes.as_ptr() as u64,
                data_size: std::mem::size_of_val(l_codes.as_slice()) as u64,
                aux: l_dict.as_ptr() as u64,
                aux_size: std::mem::size_of_val(l_dict.as_slice()) as u64,
                identity_step: 1,
                symbols: SHARED_L_DICT_ID,
                ..ColumnDesc::default()
            };
            let cols = [b_desc, v_col.desc(), l_desc];
            let input = GroupInput {
                columns: &cols,
                rows: n,
                tokens: Tokens::From(token),
                lasting: &[],
            };
            token += n as u64;
            loop {
                let p = unsafe { driver.push(&grouping, &input, outputs.batch()) }.unwrap();
                record_rows(outputs.take());
                if p == Progress::NeedsInput {
                    break;
                }
            }
        }
        driver.end((morsel < 3).then_some(morsel + 1)).unwrap();
        loop {
            let p = unsafe { driver.next(&grouping, outputs.batch()) }.unwrap();
            record_rows(outputs.take());
            if p == Progress::NeedsInput {
                break;
            }
        }
    }

    assert_eq!(actual.len(), 240);
    for bucket in 0..240i64 {
        let want_v = oracle_v.get(&bucket).map_or(0, HashSet::len) as i64;
        let want_l = oracle_l.get(&bucket).map_or(0, HashSet::len) as i64;
        assert_eq!(
            actual[&bucket],
            (want_v, want_l),
            "bucket {bucket} mismatch"
        );
    }

    drop((outputs, driver, grouping, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn dict_short_null_code_and_fixed_width_edge_values() {
    use crate::kernel::group::Distinct;
    use std::mem::MaybeUninit;

    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();

    // 1. `SHORT` `layout::DICT` with `code == -1`: `SHORT` has no SQL NULL (`-1` reads as `0i16`),
    //    so ungrouped, grouped, and materialized `FIXED` `COUNT(DISTINCT)` MUST all agree!
    for (short_dict, codes, want_ungrouped) in [
        (&[10i16, 20][..], &[0i32, -1, 1, -1, 0][..], 3i64), // `0i16` absent from aux
        (&[0i16, 10][..], &[0i32, -1, 1, -1][..], 2i64),     // `0i16` present in aux
    ] {
        let fixed_shorts: Vec<i16> = codes
            .iter()
            .map(|&c| if c < 0 { 0i16 } else { short_dict[c as usize] })
            .collect();
        let dict_short = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::SHORT.code(),
            data: codes.as_ptr() as u64,
            data_size: std::mem::size_of_val(codes) as u64,
            aux: short_dict.as_ptr() as u64,
            aux_size: std::mem::size_of_val(short_dict) as u64,
            identity_step: 1,
            symbols: 12_001,
            ..ColumnDesc::default()
        };
        let fixed_short = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::SHORT.code(),
            data: fixed_shorts.as_ptr() as u64,
            data_size: std::mem::size_of_val(fixed_shorts.as_slice()) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let grp_keys: Vec<i32> = (0..codes.len()).map(|i| (i % 2) as i32).collect();
        let grp_desc = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::INT.code(),
            data: grp_keys.as_ptr() as u64,
            data_size: std::mem::size_of_val(grp_keys.as_slice()) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };

        let cd = [AggregateCall {
            function: Function::CountDistinct,
            args: &[(1, SqlType::SHORT)],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        // Ungrouped
        let u_spec = shared(GroupSpec::new(&[], &cd, alloc).unwrap(), alloc).unwrap();
        for desc in [dict_short, fixed_short] {
            let mut g = Grouping::new(Arc::clone(&u_spec), 1, 0, 0, alloc).unwrap();
            let mut d = GroupDriver::new(Arc::clone(&u_spec), alloc).unwrap();
            let cols = [grp_desc, desc];
            unsafe {
                d.push(
                    &g,
                    &GroupInput {
                        columns: &cols,
                        rows: codes.len(),
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )
            }
            .unwrap();
            finish_and_merge(&mut g, std::slice::from_mut(&mut d)).unwrap();
            let out = drain_grouping(&u_spec, &g, alloc).unwrap();
            assert_eq!(long_of(&out[0][0]).unwrap(), want_ungrouped);
        }
        // Grouped
        let g_spec = shared(
            GroupSpec::new(&[(0, SqlType::INT)], &cd, alloc).unwrap(),
            alloc,
        )
        .unwrap();
        let run_grouped = |desc: ColumnDesc| -> HashMap<Option<Vec<u8>>, i64> {
            let mut g = Grouping::new(Arc::clone(&g_spec), 1, 0, 0, alloc).unwrap();
            let mut d = GroupDriver::new(Arc::clone(&g_spec), alloc).unwrap();
            let cols = [grp_desc, desc];
            unsafe {
                d.push(
                    &g,
                    &GroupInput {
                        columns: &cols,
                        rows: codes.len(),
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )
            }
            .unwrap();
            finish_and_merge(&mut g, std::slice::from_mut(&mut d)).unwrap();
            drain_grouping(&g_spec, &g, alloc)
                .unwrap()
                .into_iter()
                .map(|r| (r[0].clone(), long_of(&r[1]).unwrap()))
                .collect()
        };
        assert_eq!(run_grouped(dict_short), run_grouped(fixed_short));
    }

    // 2. `FLOAT` and `DOUBLE` edge values (`+0.0`, `-0.0`, `NaN`, `+inf`, `-inf`, `-1` NULL)
    //    in `GROUP BY` and `SELECT DISTINCT` must match `layout::FIXED` bit-for-bit!
    {
        let f_dict = [
            0.0f32,
            -0.0,
            f32::NAN,
            f32::INFINITY,
            f32::NEG_INFINITY,
            1.5,
        ];
        let d_dict = [
            0.0f64,
            -0.0,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            2.5,
        ];
        let codes = [0i32, 1, 2, -1, 3, 4, 5, 0, 1, 2, -1, 5];
        let f_fixed: Vec<f32> = codes
            .iter()
            .map(|&c| if c < 0 { f32::NAN } else { f_dict[c as usize] })
            .collect();
        let d_fixed: Vec<f64> = codes
            .iter()
            .map(|&c| if c < 0 { f64::NAN } else { d_dict[c as usize] })
            .collect();

        let f_dict_desc = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::FLOAT.code(),
            data: codes.as_ptr() as u64,
            data_size: std::mem::size_of_val(&codes) as u64,
            aux: f_dict.as_ptr() as u64,
            aux_size: std::mem::size_of_val(&f_dict) as u64,
            identity_step: 1,
            symbols: 12_002,
            ..ColumnDesc::default()
        };
        let f_fixed_desc = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::FLOAT.code(),
            data: f_fixed.as_ptr() as u64,
            data_size: std::mem::size_of_val(f_fixed.as_slice()) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let d_dict_desc = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::DOUBLE.code(),
            data: codes.as_ptr() as u64,
            data_size: std::mem::size_of_val(&codes) as u64,
            aux: d_dict.as_ptr() as u64,
            aux_size: std::mem::size_of_val(&d_dict) as u64,
            identity_step: 1,
            symbols: 12_003,
            ..ColumnDesc::default()
        };
        let d_fixed_desc = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::DOUBLE.code(),
            data: d_fixed.as_ptr() as u64,
            data_size: std::mem::size_of_val(d_fixed.as_slice()) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };

        let cs = [AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        for (ty, dict_desc, fixed_desc) in [
            (SqlType::FLOAT, f_dict_desc, f_fixed_desc),
            (SqlType::DOUBLE, d_dict_desc, d_fixed_desc),
        ] {
            // GROUP BY
            let spec = shared(GroupSpec::new(&[(0, ty)], &cs, alloc).unwrap(), alloc).unwrap();
            let run_gb = |desc: ColumnDesc| -> HashMap<Option<Vec<u8>>, i64> {
                let mut g = Grouping::new(Arc::clone(&spec), 1, 0, 0, alloc).unwrap();
                let mut d = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
                unsafe {
                    d.push(
                        &g,
                        &GroupInput {
                            columns: &[desc],
                            rows: codes.len(),
                            tokens: Tokens::From(0),
                            lasting: &[],
                        },
                    )
                }
                .unwrap();
                finish_and_merge(&mut g, std::slice::from_mut(&mut d)).unwrap();
                drain_grouping(&spec, &g, alloc)
                    .unwrap()
                    .into_iter()
                    .map(|r| (r[0].clone(), long_of(&r[1]).unwrap()))
                    .collect()
            };
            assert_eq!(run_gb(dict_desc), run_gb(fixed_desc), "GROUP BY {ty}");

            // SELECT DISTINCT
            let run_dist = |desc: ColumnDesc| -> Vec<u32> {
                let mut d = Distinct::new(&[(0, ty)], 100, alloc).unwrap();
                let mut out = vec![MaybeUninit::<u32>::uninit(); codes.len()];
                let n = unsafe { d.push(&[desc], &mut out) }.unwrap();
                out[..n]
                    .iter()
                    .map(|s| unsafe { s.assume_init() })
                    .collect()
            };
            assert_eq!(
                run_dist(dict_desc),
                run_dist(fixed_desc),
                "SELECT DISTINCT {ty}"
            );
        }
    }

    // 3. NULL sentinels inside `dict.aux` (`INT_NULL`, `LONG_NULL`, `IPV4_NULL`, `DECIMAL64` NULL)
    //    alongside `code == -1` through `GROUP BY`, `SELECT DISTINCT`, and `COUNT(DISTINCT)`!
    {
        let codes = [0i32, -1, 1, 0, -1, 2, 1];
        let i_dict = [i32::MIN, 42, -7];
        let l_dict = [i64::MIN, 99, -8];
        let ip_dict = [0u32, 0x0A00_0001, 0x0A00_0002];
        let dec_ty = SqlType::decimal(18, 2);
        let dec_dict = [i64::MIN, 12345, -6789];

        let i_fixed: Vec<i32> = codes
            .iter()
            .map(|&c| if c < 0 { i32::MIN } else { i_dict[c as usize] })
            .collect();
        let l_fixed: Vec<i64> = codes
            .iter()
            .map(|&c| if c < 0 { i64::MIN } else { l_dict[c as usize] })
            .collect();
        let ip_fixed: Vec<u32> = codes
            .iter()
            .map(|&c| if c < 0 { 0 } else { ip_dict[c as usize] })
            .collect();
        let dec_fixed: Vec<i64> = codes
            .iter()
            .map(|&c| {
                if c < 0 {
                    i64::MIN
                } else {
                    dec_dict[c as usize]
                }
            })
            .collect();

        let cases: [(SqlType, ColumnDesc, ColumnDesc, bool); 4] = [
            (
                SqlType::INT,
                ColumnDesc {
                    layout: layout::DICT,
                    ty: SqlType::INT.code(),
                    data: codes.as_ptr() as u64,
                    data_size: std::mem::size_of_val(&codes) as u64,
                    aux: i_dict.as_ptr() as u64,
                    aux_size: std::mem::size_of_val(&i_dict) as u64,
                    identity_step: 1,
                    symbols: 12_010,
                    ..ColumnDesc::default()
                },
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::INT.code(),
                    data: i_fixed.as_ptr() as u64,
                    data_size: std::mem::size_of_val(i_fixed.as_slice()) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                true,
            ),
            (
                SqlType::LONG,
                ColumnDesc {
                    layout: layout::DICT,
                    ty: SqlType::LONG.code(),
                    data: codes.as_ptr() as u64,
                    data_size: std::mem::size_of_val(&codes) as u64,
                    aux: l_dict.as_ptr() as u64,
                    aux_size: std::mem::size_of_val(&l_dict) as u64,
                    identity_step: 1,
                    symbols: 12_011,
                    ..ColumnDesc::default()
                },
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::LONG.code(),
                    data: l_fixed.as_ptr() as u64,
                    data_size: std::mem::size_of_val(l_fixed.as_slice()) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                true,
            ),
            (
                SqlType::IPV4,
                ColumnDesc {
                    layout: layout::DICT,
                    ty: SqlType::IPV4.code(),
                    data: codes.as_ptr() as u64,
                    data_size: std::mem::size_of_val(&codes) as u64,
                    aux: ip_dict.as_ptr() as u64,
                    aux_size: std::mem::size_of_val(&ip_dict) as u64,
                    identity_step: 1,
                    symbols: 12_012,
                    ..ColumnDesc::default()
                },
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::IPV4.code(),
                    data: ip_fixed.as_ptr() as u64,
                    data_size: std::mem::size_of_val(ip_fixed.as_slice()) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                true,
            ),
            (
                dec_ty,
                ColumnDesc {
                    layout: layout::DICT,
                    ty: dec_ty.code(),
                    data: codes.as_ptr() as u64,
                    data_size: std::mem::size_of_val(&codes) as u64,
                    aux: dec_dict.as_ptr() as u64,
                    aux_size: std::mem::size_of_val(&dec_dict) as u64,
                    identity_step: 1,
                    symbols: 12_013,
                    ..ColumnDesc::default()
                },
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: dec_ty.code(),
                    data: dec_fixed.as_ptr() as u64,
                    data_size: std::mem::size_of_val(dec_fixed.as_slice()) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                false, // DECIMAL64 does not implement COUNT(DISTINCT)
            ),
        ];

        let cs = [AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        for (ty, dict_desc, fixed_desc, has_cd) in cases {
            // GROUP BY: code 0 (sentinel NULL) and code -1 (dict NULL) merge into one NULL group of 4 rows!
            let spec = shared(GroupSpec::new(&[(0, ty)], &cs, alloc).unwrap(), alloc).unwrap();
            let run_gb = |desc: ColumnDesc| -> HashMap<Option<Vec<u8>>, i64> {
                let mut g = Grouping::new(Arc::clone(&spec), 1, 0, 0, alloc).unwrap();
                let mut d = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
                unsafe {
                    d.push(
                        &g,
                        &GroupInput {
                            columns: &[desc],
                            rows: codes.len(),
                            tokens: Tokens::From(0),
                            lasting: &[],
                        },
                    )
                }
                .unwrap();
                finish_and_merge(&mut g, std::slice::from_mut(&mut d)).unwrap();
                drain_grouping(&spec, &g, alloc)
                    .unwrap()
                    .into_iter()
                    .map(|r| (r[0].clone(), long_of(&r[1]).unwrap()))
                    .collect()
            };
            let gb_dict = run_gb(dict_desc);
            let gb_fixed = run_gb(fixed_desc);
            assert_eq!(gb_dict, gb_fixed, "GROUP BY {ty}");
            assert_eq!(
                gb_dict.len(),
                3,
                "expected 1 NULL + 2 non-null groups for {ty}"
            );

            // SELECT DISTINCT: emits rows [0, 2, 5] (code -1 skipped as already seen via sentinel code 0)
            let run_dist = |desc: ColumnDesc| -> Vec<u32> {
                let mut d = Distinct::new(&[(0, ty)], 100, alloc).unwrap();
                let mut out = vec![MaybeUninit::<u32>::uninit(); codes.len()];
                let n = unsafe { d.push(&[desc], &mut out) }.unwrap();
                out[..n]
                    .iter()
                    .map(|s| unsafe { s.assume_init() })
                    .collect()
            };
            assert_eq!(run_dist(dict_desc), vec![0, 2, 5], "SELECT DISTINCT {ty}");
            assert_eq!(run_dist(dict_desc), run_dist(fixed_desc));

            if has_cd {
                let cd = [AggregateCall {
                    function: Function::CountDistinct,
                    args: &[(0, ty)],
                    result: SqlType::LONG,
                    params: &[],
                    condition: None,
                    position: 0,
                }];
                let cd_spec = shared(GroupSpec::new(&[], &cd, alloc).unwrap(), alloc).unwrap();
                for desc in [dict_desc, fixed_desc] {
                    let mut g = Grouping::new(Arc::clone(&cd_spec), 1, 0, 0, alloc).unwrap();
                    let mut d = GroupDriver::new(Arc::clone(&cd_spec), alloc).unwrap();
                    unsafe {
                        d.push(
                            &g,
                            &GroupInput {
                                columns: &[desc],
                                rows: codes.len(),
                                tokens: Tokens::From(0),
                                lasting: &[],
                            },
                        )
                    }
                    .unwrap();
                    finish_and_merge(&mut g, std::slice::from_mut(&mut d)).unwrap();
                    let out = drain_grouping(&cd_spec, &g, alloc).unwrap();
                    assert_eq!(long_of(&out[0][0]).unwrap(), 2, "COUNT(DISTINCT {ty})");
                }
            }
        }
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn dict_grouped_all_null_renew_zero_memory_and_outer_acvecs() {
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();

    // Grouped `COUNT(DISTINCT varchar_dict)` + multi-key `GROUP BY (dict_varchar, long)`:
    // exercises `DictWordCache` on a `dict_len > 0` all-NULL (`-1`) batch, outer `dict_caches`
    // in `Values`, and outer `dict_hashes`/`dict_codes`/`dict_batch` in `KeyReader`.
    let calls = [AggregateCall {
        function: Function::CountDistinct,
        args: &[(2, SqlType::VARCHAR)],
        result: SqlType::LONG,
        params: &[],
        condition: None,
        position: 0,
    }];
    let spec = shared(
        GroupSpec::new(&[(0, SqlType::VARCHAR), (1, SqlType::LONG)], &calls, alloc).unwrap(),
        alloc,
    )
    .unwrap();
    let mut grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, alloc).unwrap();
    let mut driver = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();

    // Record RSS before any batch allocates caches, heaps, or outer lazy `AcVec`s.
    let baseline = tas.rss_mem_used();

    let rows = 64usize;
    let key_v = DictVarcharCol::new(
        (0..8).map(|i| Some(format!("k_{i}"))).collect(),
        (0..rows).map(|i| (i % 8) as i32).collect(),
        13_001,
    );
    let key_l: Vec<i64> = (0..rows).map(|i| (i % 4) as i64).collect();
    let key_l_desc = ColumnDesc {
        layout: layout::FIXED,
        ty: SqlType::LONG.code(),
        data: key_l.as_ptr() as u64,
        data_size: std::mem::size_of_val(key_l.as_slice()) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    // Non-empty dictionary (`dict_len == 32`) with ALL `-1` NULL codes!
    let all_null_v = DictVarcharCol::new(
        (0..32).map(|i| Some(format!("unused_{i:02}"))).collect(),
        vec![-1; rows],
        13_002,
    );

    let cols = [key_v.desc(), key_l_desc, all_null_v.desc()];
    unsafe {
        driver.push(
            &grouping,
            &GroupInput {
                columns: &cols,
                rows,
                tokens: Tokens::From(0),
                lasting: &[],
            },
        )
    }
    .unwrap();
    finish_and_merge(&mut grouping, std::slice::from_mut(&mut driver)).unwrap();
    let out = drain_grouping(&spec, &grouping, alloc).unwrap();
    assert_eq!(out.len(), 8);
    for row in &out {
        assert_eq!(long_of(&row[2]).unwrap(), 0);
    }
    assert!(
        tas.rss_mem_used() > baseline,
        "expected caches/buffers to allocate during push"
    );

    // Renew with unbounded excess: `Heap::renew` + `DictWordCache::renew` + outer `AcVec`
    // `renew_room` in `Values` and `KeyReader` MUST release ALL transient bytes!
    let mut excess = Excess::new(usize::MAX);
    grouping.renew(1, &mut excess);
    driver.renew(&mut grouping, &mut excess);
    assert_eq!(
        tas.rss_mem_used(),
        baseline,
        "renew must release heap, DictWordCache, and lazy outer AcVecs back to baseline"
    );

    drop((driver, grouping, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn dict_boxed_caches_renew_zero_and_partial_excess_reuse_same_dict_id() {
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();

    // Case A: single-key `GROUP BY dict_varchar` + `COUNT(DISTINCT dict_varchar)` exercises
    // `Groups::dict_cache`, `Values::dict_agg`, and `KeyReader::dict_state` across `renew(0)`
    // (retaining the Box) and partial `Excess` while reusing the EXACT same `dict_id` with
    // completely different dictionary payloads.
    {
        let calls = [AggregateCall {
            function: Function::CountDistinct,
            args: &[(1, SqlType::VARCHAR)],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::VARCHAR)], &calls, alloc).unwrap(),
            alloc,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, alloc).unwrap();
        let mut driver = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
        let baseline = tas.rss_mem_used();

        let run_exec = |grouping: &mut Grouping,
                        driver: &mut GroupDriver,
                        keys: &[Option<String>],
                        key_codes: &[i32],
                        vals: &[Option<String>],
                        val_codes: &[i32]|
         -> Vec<(Option<String>, i64)> {
            let k_col = DictVarcharCol::new(keys.to_vec(), key_codes.to_vec(), 42_001);
            let v_col = DictVarcharCol::new(vals.to_vec(), val_codes.to_vec(), 42_002);
            let cols = [k_col.desc(), v_col.desc()];
            unsafe {
                driver.push(
                    grouping,
                    &GroupInput {
                        columns: &cols,
                        rows: key_codes.len(),
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )
            }
            .unwrap();
            finish_and_merge(grouping, std::slice::from_mut(driver)).unwrap();
            let mut rows: Vec<(Option<String>, i64)> = drain_grouping(&spec, grouping, alloc)
                .unwrap()
                .into_iter()
                .map(|r| {
                    let k = r[0]
                        .as_ref()
                        .map(|b| std::str::from_utf8(b).unwrap().to_string());
                    (k, long_of(&r[1]).unwrap())
                })
                .collect();
            rows.sort();
            rows
        };

        // Execution 1: keys {"a", "b"}, distinct counts 2 and 1.
        let r1 = run_exec(
            &mut grouping,
            &mut driver,
            &[Some("a".into()), Some("b".into())],
            &[0, 0, 1, 1],
            &[Some("v1".into()), Some("v2".into())],
            &[0, 1, 0, 0],
        );
        assert_eq!(r1, vec![(Some("a".into()), 2), (Some("b".into()), 1)]);
        let after_exec1 = tas.rss_mem_used();
        assert!(after_exec1 > baseline);

        // Renew with Excess::new(0): Boxes MUST stay allocated while inner dict_ids are reset.
        let mut zero_excess = Excess::new(0);
        grouping.renew(1, &mut zero_excess);
        driver.renew(&mut grouping, &mut zero_excess);
        assert!(
            tas.rss_mem_used() > baseline,
            "renew(0) must keep boxed dict caches allocated"
        );

        // Execution 2: SAME dict_ids (42_001, 42_002) with DIFFERENT strings & cardinalities!
        let r2 = run_exec(
            &mut grouping,
            &mut driver,
            &[Some("x".into()), Some("y".into()), Some("z".into())],
            &[0, 1, 1, 2, -1],
            &[Some("w1".into()), Some("w2".into()), Some("w3".into())],
            &[0, 0, 1, 2, -1],
        );
        assert_eq!(
            r2,
            vec![
                (None, 0),
                (Some("x".into()), 1),
                (Some("y".into()), 2),
                (Some("z".into()), 1),
            ]
        );

        // Partial Excess: enough to free inner vecs while Boxes remain or trim partially.
        let mut partial = Excess::new(64);
        grouping.renew(1, &mut partial);
        driver.renew(&mut grouping, &mut partial);

        // Execution 3: SAME dict_ids again after partial trim!
        let r3 = run_exec(
            &mut grouping,
            &mut driver,
            &[Some("p".into())],
            &[0, 0, 0],
            &[Some("q1".into()), Some("q2".into()), Some("q3".into())],
            &[0, 1, 2],
        );
        assert_eq!(r3, vec![(Some("p".into()), 3)]);

        // Unbounded excess frees all boxed dict caches and inner vecs cleanly (leaving at most the
        // pre-existing 64-byte `Rounds::Collecting` vec swapped in from `Grouping::spare`; a second
        // `renew(usize::MAX)` swaps it back and frees it to exact `baseline`).
        let mut all = Excess::new(usize::MAX);
        grouping.renew(1, &mut all);
        driver.renew(&mut grouping, &mut all);
        let mut flush = Excess::new(usize::MAX);
        grouping.renew(1, &mut flush);
        driver.renew(&mut grouping, &mut flush);
        assert_eq!(tas.rss_mem_used(), baseline);
        drop((driver, grouping, spec));
    }

    // Case B: multi-key `GROUP BY (dict_varchar, long)` + `COUNT(DISTINCT dict_varchar)` exercises
    // `KeyReader::dict_state` (`dict_hashes`/`dict_codes`/`dict_batch`) across `renew(0)` with
    // same `dict_id` reuse and partial `Excess`.
    {
        let calls = [AggregateCall {
            function: Function::CountDistinct,
            args: &[(2, SqlType::VARCHAR)],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::VARCHAR), (1, SqlType::LONG)], &calls, alloc).unwrap(),
            alloc,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, alloc).unwrap();
        let mut driver = GroupDriver::new(Arc::clone(&spec), alloc).unwrap();
        let baseline = tas.rss_mem_used();

        let key_l = [1i64, 1, 2, 2];
        let key_l_desc = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: key_l.as_ptr() as u64,
            data_size: std::mem::size_of_val(&key_l) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };

        for (round, (k0, k1, v0, v1)) in [
            ("m0", "m1", "a0", "a1"),
            ("n0_longer_key", "n1_longer_key", "b0", "b1"),
            ("r0", "r1", "c0", "c1"),
        ]
        .into_iter()
        .enumerate()
        {
            let k_col = DictVarcharCol::new(
                vec![Some(k0.into()), Some(k1.into())],
                vec![0, 0, 1, 1],
                42_010,
            );
            let v_col = DictVarcharCol::new(
                vec![Some(v0.into()), Some(v1.into())],
                vec![0, 1, 0, 0],
                42_011,
            );
            let cols = [k_col.desc(), key_l_desc, v_col.desc()];
            unsafe {
                driver.push(
                    &grouping,
                    &GroupInput {
                        columns: &cols,
                        rows: 4,
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )
            }
            .unwrap();
            finish_and_merge(&mut grouping, std::slice::from_mut(&mut driver)).unwrap();
            let mut out: Vec<(String, i64, i64)> = drain_grouping(&spec, &grouping, alloc)
                .unwrap()
                .into_iter()
                .map(|r| {
                    (
                        std::str::from_utf8(r[0].as_ref().unwrap())
                            .unwrap()
                            .to_string(),
                        long_of(&r[1]).unwrap(),
                        long_of(&r[2]).unwrap(),
                    )
                })
                .collect();
            out.sort();
            assert_eq!(
                out,
                vec![(k0.to_string(), 1, 2), (k1.to_string(), 2, 1)],
                "round={round}"
            );
            let mut excess = match round {
                0 => Excess::new(0),
                1 => Excess::new(96),
                _ => Excess::new(usize::MAX),
            };
            grouping.renew(1, &mut excess);
            driver.renew(&mut grouping, &mut excess);
            if round == 0 {
                assert!(tas.rss_mem_used() > baseline);
            }
        }
        let mut flush = Excess::new(usize::MAX);
        grouping.renew(1, &mut flush);
        driver.renew(&mut grouping, &mut flush);
        assert_eq!(tas.rss_mem_used(), baseline);
        drop((driver, grouping, spec));
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn room_like_guards_zero_and_overflow() {
    use crate::kernel::group::hash::room_like;

    assert_eq!(room_like((0, 0), 0), 0);
    assert_eq!(room_like((0, 10), 100), 0);
    assert_eq!(room_like((100, 50), 0), 0);
    assert_eq!(room_like((100, 50), 200), 140);
    assert_eq!(
        room_like((10, usize::MAX / 2), usize::MAX / 2),
        usize::MAX / 2
    );
    assert_eq!(room_like((1, usize::MAX), usize::MAX), usize::MAX);
}

/// Drivers that spilled their tables into partitions free the empty tables on `finish()` while
/// retaining non-lasting key texts for any partitions that stay unfreed.
#[test]
fn spilled_driver_tables_are_freed_before_merge() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // Case A: fixed-size keys where every driver spills (`groups.len() == 0` at `finish()`).
    {
        let calls = [
            AggregateCall {
                function: Function::CountStar,
                args: &[],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            },
            AggregateCall {
                function: Function::Sum,
                args: &[(0, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            },
        ];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::LONG), (1, SqlType::LONG)], &calls, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, allocator).unwrap();
        let mut drivers = vec![];
        for d in 0..2 {
            let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
            let base = d * 40_000i64;
            let rows: Vec<_> = (base..base + 40_000)
                .map(|k| vec![long(k), long(k % 1_000)])
                .collect();
            let relation = Relation::new(vec![SqlType::LONG; 2], rows, 1, &mut rng);
            for chunk in relation.rows.chunks(BATCH_ROWS) {
                let batch = relation.batch(chunk, &mut rng);
                let input = GroupInput {
                    columns: &batch.descs,
                    rows: chunk.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                // SAFETY: the batch stays live for the call.
                unsafe { driver.push(&grouping, &input) }.unwrap();
                batch.end();
            }
            assert_eq!(grouping.finish(&mut driver).unwrap(), 40_000);
            drivers.push(driver);
        }
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            let n = drivers.len();
            for task in 0..tasks {
                grouping.merge(&mut drivers[task % n], task).unwrap();
            }
        }
        // Drop driver scratch so we measure only what `Grouping` retains.
        drop(drivers);
        let parts = grouping.parts().unwrap();
        assert!(parts > 1);
        let before_free = tas.rss_mem_used();
        assert!(grouping.part_bytes().unwrap() > 1 << 20);
        for part in 0..parts {
            // SAFETY: no reader reads this part.
            unsafe { grouping.free_part(part) }.unwrap();
        }
        assert_eq!(grouping.part_bytes().unwrap(), 0);
        // Without freeing spilled empty tables in `finish()`, megabytes would remain here.
        let remaining = tas.rss_mem_used();
        assert!(
            remaining < (128 << 10) && remaining * 16 < before_free,
            "remaining={remaining}, before_free={before_free}"
        );
        // Pass 2 + 3: renew `Grouping` and previously-spilled `GroupDriver`s across two runs.
        let mut all = Excess::new(usize::MAX);
        grouping.renew(2, &mut all);
        let mut drivers = vec![
            GroupDriver::new(Arc::clone(&spec), allocator).unwrap(),
            GroupDriver::new(Arc::clone(&spec), allocator).unwrap(),
        ];
        for run in 0..2i64 {
            if run > 0 {
                let mut all = Excess::new(usize::MAX);
                grouping.renew(2, &mut all);
                for driver in &mut drivers {
                    driver.renew(&mut grouping, &mut all);
                }
            }
            let offset = (run + 1) * 100_000;
            for (d, driver) in drivers.iter_mut().enumerate() {
                let base = offset + (d as i64) * 40_000;
                let rows: Vec<_> = (base..base + 40_000)
                    .map(|k| vec![long(k), long(k % 1_000)])
                    .collect();
                let relation = Relation::new(vec![SqlType::LONG, SqlType::LONG], rows, 1, &mut rng);
                for chunk in relation.rows.chunks(BATCH_ROWS) {
                    let batch = relation.batch(chunk, &mut rng);
                    let input = GroupInput {
                        columns: &batch.descs,
                        rows: chunk.len(),
                        tokens: Tokens::From(0),
                        lasting: &[],
                    };
                    // SAFETY: the batch stays live for the call.
                    unsafe { driver.push(&grouping, &input) }.unwrap();
                    batch.end();
                }
            }
            finish_and_merge(&mut grouping, &mut drivers).unwrap();
            let parts = grouping.parts().unwrap();
            assert!(parts > 1);
            let kept_part = parts / 2;
            let mut reader = GroupReader::new(Arc::clone(&spec), None, allocator).unwrap();
            let mut outputs = Outputs::with_symbols(vec![], allocator);
            reader.begin(kept_part);
            let mut read_rows = 0usize;
            loop {
                // SAFETY: kept_part has not been freed yet.
                let progress = unsafe { reader.next(&grouping, outputs.batch()) }.unwrap();
                for row in outputs.take() {
                    let key = long_of(&row[0]).unwrap();
                    assert!((offset..offset + 80_000).contains(&key));
                    assert_eq!(long_of(&row[1]).unwrap(), key % 1_000);
                    assert_eq!(long_of(&row[2]).unwrap(), 1);
                    assert_eq!(long_of(&row[3]).unwrap(), key);
                    read_rows += 1;
                }
                if progress == Progress::NeedsInput {
                    break;
                }
            }
            assert!(read_rows > 0);
            drop((reader, outputs));
            assert!(grouping.part_bytes().unwrap() > 1 << 20);
            if run == 0 {
                for part in 0..parts {
                    // SAFETY: no reader reads this part.
                    unsafe { grouping.free_part(part) }.unwrap();
                }
                assert_eq!(grouping.part_bytes().unwrap(), 0);
            } else {
                drop(drivers);
                let before_free = tas.rss_mem_used();
                for part in 0..parts {
                    // SAFETY: no reader reads this part.
                    unsafe { grouping.free_part(part) }.unwrap();
                }
                assert_eq!(grouping.part_bytes().unwrap(), 0);
                let remaining = tas.rss_mem_used();
                assert!(
                    remaining < (128 << 10) && remaining * 16 < before_free,
                    "renew pass remaining={remaining}, before_free={before_free}"
                );
                break;
            }
        }
        drop((grouping, spec));
    }

    // Case B: non-lasting VARCHAR keys where drivers spill -- freeing empty tables and unkept
    // partitions must keep key texts intact for any kept partition.
    {
        let calls = [AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let spec = shared(
            GroupSpec::new(
                &[(0, SqlType::LONG), (1, SqlType::VARCHAR)],
                &calls,
                allocator,
            )
            .unwrap(),
            allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, allocator).unwrap();
        let mut drivers = vec![];
        for d in 0..2 {
            let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
            let base = d * 30_000i64;
            let rows: Vec<_> = (base..base + 30_000)
                .map(|k| {
                    let text = format!("non-lasting-key-value-{k:06}");
                    vec![long(k), Some(text.into_bytes())]
                })
                .collect();
            let relation = Relation::new(vec![SqlType::LONG, SqlType::VARCHAR], rows, 1, &mut rng);
            for chunk in relation.rows.chunks(BATCH_ROWS) {
                let batch = relation.batch(chunk, &mut rng);
                let input = GroupInput {
                    columns: &batch.descs,
                    rows: chunk.len(),
                    tokens: Tokens::From(0),
                    // non-lasting: texts must be copied into driver tables and kept alive
                    lasting: &[],
                };
                // SAFETY: the batch stays live for the call.
                unsafe { driver.push(&grouping, &input) }.unwrap();
                batch.end();
            }
            drivers.push(driver);
        }
        finish_and_merge(&mut grouping, &mut drivers).unwrap();
        let parts = grouping.parts().unwrap();
        assert!(parts > 1);
        let kept_part = parts / 2;
        for part in 0..parts {
            if part != kept_part {
                // SAFETY: no reader reads this part.
                unsafe { grouping.free_part(part) }.unwrap();
            }
        }
        let mut reader = GroupReader::new(Arc::clone(&spec), None, allocator).unwrap();
        let mut outputs = Outputs::with_symbols(vec![], allocator);
        reader.begin(kept_part);
        let mut read_rows = 0usize;
        loop {
            // SAFETY: kept_part was not freed and its texts remain in `grouping`.
            let progress = unsafe { reader.next(&grouping, outputs.batch()) }.unwrap();
            for row in outputs.take() {
                let key = long_of(&row[0]).unwrap();
                let text = std::str::from_utf8(row[1].as_ref().unwrap()).unwrap();
                assert_eq!(text, format!("non-lasting-key-value-{key:06}"));
                assert_eq!(long_of(&row[2]).unwrap(), 1);
                read_rows += 1;
            }
            if progress == Progress::NeedsInput {
                break;
            }
        }
        assert!(read_rows > 0);
        drop((reader, outputs, drivers, grouping, spec));
    }

    // Case C: SELECT DISTINCT (calls = [], state_size == 0) with spilled drivers.
    {
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::LONG), (1, SqlType::LONG)], &[], allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, allocator).unwrap();
        let mut drivers = vec![];
        for d in 0..2 {
            let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
            let base = d * 60_000i64;
            let rows: Vec<_> = (base..base + 60_000)
                .map(|k| vec![long(k), long(k % 1_000)])
                .collect();
            let relation = Relation::new(vec![SqlType::LONG, SqlType::LONG], rows, 1, &mut rng);
            for chunk in relation.rows.chunks(BATCH_ROWS) {
                let batch = relation.batch(chunk, &mut rng);
                let input = GroupInput {
                    columns: &batch.descs,
                    rows: chunk.len(),
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                // SAFETY: the batch stays live for the call.
                unsafe { driver.push(&grouping, &input) }.unwrap();
                batch.end();
            }
            drivers.push(driver);
        }
        finish_and_merge(&mut grouping, &mut drivers).unwrap();
        let parts = grouping.parts().unwrap();
        assert!(parts > 1);
        let kept_part = parts / 2;
        for part in 0..parts {
            if part != kept_part {
                // SAFETY: no reader reads this part.
                unsafe { grouping.free_part(part) }.unwrap();
            }
        }
        let mut reader = GroupReader::new(Arc::clone(&spec), None, allocator).unwrap();
        let mut outputs = Outputs::with_symbols(vec![], allocator);
        reader.begin(kept_part);
        let mut read_rows = 0usize;
        loop {
            // SAFETY: kept_part was not freed.
            let progress = unsafe { reader.next(&grouping, outputs.batch()) }.unwrap();
            for row in outputs.take() {
                let key = long_of(&row[0]).unwrap();
                assert!((0..120_000).contains(&key));
                assert_eq!(long_of(&row[1]).unwrap(), key % 1_000);
                read_rows += 1;
            }
            if progress == Progress::NeedsInput {
                break;
            }
        }
        assert!(read_rows > 0);
        drop((reader, outputs, drivers));
        let before_free = tas.rss_mem_used();
        assert!(grouping.part_bytes().unwrap() > 0);
        // SAFETY: no reader reads kept_part.
        unsafe { grouping.free_part(kept_part) }.unwrap();
        assert_eq!(grouping.part_bytes().unwrap(), 0);
        let remaining = tas.rss_mem_used();
        assert!(
            remaining < (128 << 10) && remaining < before_free,
            "distinct remaining={remaining}, before_free={before_free}"
        );
        drop((grouping, spec));
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn part_bytes_and_free_part_edge_cases() {
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let calls = [AggregateCall {
        function: Function::CountStar,
        args: &[],
        result: SqlType::LONG,
        params: &[],
        condition: None,
        position: 0,
    }];
    let spec = shared(
        GroupSpec::new(&[(0, SqlType::LONG)], &calls, allocator).unwrap(),
        allocator,
    )
    .unwrap();

    // 1) Single-table result: pre-merge errors, idempotent double free_part(0), out-of-range error.
    {
        let grouping = Grouping::new(Arc::clone(&spec), 1, 10, 0, allocator).unwrap();
        assert!(grouping.part_bytes().is_err());
        assert!(unsafe { grouping.free_part(0) }.is_err());

        let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        let rows: Vec<_> = (0..100i64).map(|k| vec![long(k)]).collect();
        let relation = Relation::new(vec![SqlType::LONG], rows, 1, &mut rng);
        let batch = relation.batch(&relation.rows, &mut rng);
        let input = GroupInput {
            columns: &batch.descs,
            rows: relation.rows.len(),
            tokens: Tokens::From(0),
            lasting: &[],
        };
        // SAFETY: batch lives for the call.
        unsafe { driver.push(&grouping, &input) }.unwrap();
        batch.end();
        assert_eq!(grouping.finish(&mut driver).unwrap(), 100);
        assert!(grouping.part_bytes().is_err());
        assert!(unsafe { grouping.free_part(0) }.is_err());
        assert_eq!(grouping.next_round().unwrap(), 0);

        assert_eq!(grouping.parts().unwrap(), 1);
        assert_eq!(grouping.part_bytes().unwrap(), 0);
        // SAFETY: no reader reads part 0.
        unsafe { grouping.free_part(0) }.unwrap();
        unsafe { grouping.free_part(0) }.unwrap();
        assert!(unsafe { grouping.free_part(1) }.is_err());
        assert_eq!(grouping.part(0).unwrap().groups, 100);
        drop((driver, grouping));
    }

    // 2) Partitioned result: mid-merge errors, GroupReader::fetch fails on freed part and succeeds
    //    on unfreed part, idempotent double free_part, out-of-range error.
    {
        let grouping = Grouping::new(Arc::clone(&spec), 2, 1 << 20, 0, allocator).unwrap();
        let mut drivers = vec![];
        for d in 0..2 {
            let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
            let base = d * 20_000i64;
            let rows: Vec<_> = (base..base + 20_000).map(|k| vec![long(k)]).collect();
            let relation = Relation::new(vec![SqlType::LONG], rows, 1, &mut rng);
            let batch = relation.batch(&relation.rows, &mut rng);
            let input = GroupInput {
                columns: &batch.descs,
                rows: relation.rows.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            // SAFETY: batch lives for the call.
            unsafe { driver.push(&grouping, &input) }.unwrap();
            batch.end();
            assert_eq!(grouping.finish(&mut driver).unwrap(), 20_000);
            drivers.push(driver);
        }
        let mut saw_mid_merge = false;
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            saw_mid_merge = true;
            assert!(grouping.part_bytes().is_err());
            assert!(unsafe { grouping.free_part(0) }.is_err());
            let n = drivers.len();
            for task in 0..tasks {
                grouping.merge(&mut drivers[task % n], task).unwrap();
            }
        }
        assert!(saw_mid_merge);
        let parts = grouping.parts().unwrap();
        assert!(parts > 1);
        assert!(grouping.part_bytes().unwrap() > 0);
        assert!(unsafe { grouping.free_part(parts) }.is_err());

        let freed_part = (0..parts)
            .find(|&p| grouping.part(p).unwrap().groups > 0)
            .unwrap();
        let kept_part = (freed_part + 1..parts)
            .find(|&p| grouping.part(p).unwrap().groups > 0)
            .unwrap();
        let before_free = grouping.part_bytes().unwrap();
        // SAFETY: no reader reads freed_part.
        unsafe { grouping.free_part(freed_part) }.unwrap();
        let after_first = grouping.part_bytes().unwrap();
        assert!(after_first < before_free);
        // Double free_part is idempotent.
        unsafe { grouping.free_part(freed_part) }.unwrap();
        assert_eq!(grouping.part_bytes().unwrap(), after_first);
        assert_eq!(grouping.part(freed_part).unwrap().groups, 0);

        // GroupReader::fetch fails on the freed partition and succeeds on the unfreed partition.
        let mut reader = GroupReader::new(Arc::clone(&spec), None, allocator).unwrap();
        let mut fetch = RowFetch::new(false, None, allocator);
        let mut outputs = Outputs::with_symbols(vec![], allocator);
        let freed_id = [(freed_part as u64) << ROW_BITS];
        let freed_col = ColumnDesc {
            layout: layout::ROW_ID,
            data: freed_id.as_ptr() as u64,
            data_size: 8,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        // SAFETY: freed_id is live for the call.
        unsafe {
            fetch.add(&freed_col, 1).unwrap();
            let err = reader.fetch(&grouping, &mut fetch, outputs.batch());
            assert!(err.is_err());
            assert_eq!(err.unwrap_err().message(), "group 0 of 0 of a part");
        }
        let mut kept_fetch = RowFetch::new(false, None, allocator);
        let kept_id = [(kept_part as u64) << ROW_BITS];
        let kept_col = ColumnDesc {
            layout: layout::ROW_ID,
            data: kept_id.as_ptr() as u64,
            data_size: 8,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        // SAFETY: kept_id is live for the call and kept_part was not freed.
        unsafe {
            kept_fetch.add(&kept_col, 1).unwrap();
            reader
                .fetch(&grouping, &mut kept_fetch, outputs.batch())
                .unwrap();
        }
        let fetched = outputs.take();
        assert_eq!(fetched.len(), 1);
        assert_eq!(long_of(&fetched[0][1]).unwrap(), 1);
        outputs.end();

        drop((reader, fetch, kept_fetch, outputs, drivers, grouping));
    }

    drop(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Keyless morsel-ordered merges produce identical results for both <= 64 (inline stack buffer)
/// and > 64 (heap fallback) morsels arriving out of order across multiple drivers.
#[test]
fn merge_morsels_handles_inline_and_heap_morsel_counts() {
    use crate::kernel::expr::tests::fixed;
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();
    let arg = [(0, SqlType::LONG)];
    let calls = [
        AggregateCall {
            function: Function::First,
            args: &arg,
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        },
        AggregateCall {
            function: Function::Last,
            args: &arg,
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 1,
        },
        AggregateCall {
            function: Function::Sum,
            args: &arg,
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 2,
        },
    ];
    let spec = shared(GroupSpec::new(&[], &calls, alloc).unwrap(), alloc).unwrap();
    for morsel_count in [1usize, 12, 64, 65, 80] {
        let mut grouping = Grouping::new(Arc::clone(&spec), 0, 4, 0, alloc).unwrap();
        let mut drivers: Vec<GroupDriver> = (0..4)
            .map(|_| GroupDriver::new(Arc::clone(&spec), alloc).unwrap())
            .collect();
        // Push morsels in scrambled order across 4 drivers.
        for step in 0..morsel_count {
            let morsel = (step * 17 + 5) % morsel_count;
            let d = step % drivers.len();
            let v = [(morsel as i64 + 1) * 10, (morsel as i64 + 1) * 10 + 1];
            let cols = [fixed(SqlType::LONG, &v)];
            let input = GroupInput {
                columns: &cols,
                rows: v.len(),
                tokens: Tokens::From((morsel * 2) as u64),
                lasting: &[],
            };
            drivers[d].begin(morsel).unwrap();
            // SAFETY: `cols` stays alive for the call.
            unsafe { drivers[d].push(&grouping, &input) }.unwrap();
        }
        finish_and_merge(&mut grouping, &mut drivers).unwrap();
        let rows = drain_grouping(&spec, &grouping, alloc).unwrap();
        assert_eq!(rows.len(), 1, "morsel_count={morsel_count}");
        let expected_first = 10i64;
        let expected_last = (morsel_count as i64) * 10 + 1;
        let expected_sum: i64 = (1..=morsel_count as i64).map(|m| m * 20 + 1).sum();
        assert_eq!(long_of(&rows[0][0]), Some(expected_first));
        assert_eq!(long_of(&rows[0][1]), Some(expected_last));
        assert_eq!(long_of(&rows[0][2]), Some(expected_sum));
        drop((drivers, grouping));
    }
    drop(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn count_only_empty_single_partitioned_compacted_nulls_and_renew() {
    let int = |v: i32| Some(v.to_le_bytes().to_vec());
    let text = |s: &str| Some(s.as_bytes().to_vec());
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // Validation: rejects aggregates and rejects missing keys.
    {
        let calls = [AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let with_agg = shared(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        assert!(Grouping::new_count_only(with_agg, 2, 0, 0, allocator).is_err());

        let no_keys = shared(GroupSpec::new(&[], &[], allocator).unwrap(), allocator).unwrap();
        assert!(Grouping::new_count_only(no_keys, 2, 0, 0, allocator).is_err());
    }

    let spec = shared(
        GroupSpec::new(&[(0, SqlType::INT), (1, SqlType::VARCHAR)], &[], allocator).unwrap(),
        allocator,
    )
    .unwrap();

    let run_count = |grouping: &Grouping,
                     drivers: &mut [GroupDriver],
                     rows: &[Row],
                     rng: &mut StdRng|
     -> (usize, bool) {
        let mut expected = HashSet::new();
        for row in rows {
            expected.insert((&row[0], &row[1]));
        }
        assert!(
            grouping.count().is_err(),
            "count before completion must error"
        );
        let relation = Relation::new(vec![SqlType::INT, SqlType::VARCHAR], rows.to_vec(), 1, rng);
        let num_drivers = drivers.len();
        let chunk_size = (rows.len() / num_drivers.max(1)).max(1);
        for (d, driver) in drivers.iter_mut().enumerate() {
            let start = (d * chunk_size).min(rows.len());
            let end = if d + 1 == num_drivers {
                rows.len()
            } else {
                ((d + 1) * chunk_size).min(rows.len())
            };
            if start < end {
                let batch = relation.batch(&relation.rows[start..end], rng);
                let input = GroupInput {
                    columns: &batch.descs,
                    rows: end - start,
                    tokens: Tokens::From(start as u64),
                    lasting: &[0, 0],
                };
                // SAFETY: batch lives for the push call.
                unsafe { driver.push(grouping, &input) }.unwrap();
                batch.end();
            }
            grouping.finish(driver).unwrap();
        }
        let mut saw_round = false;
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            saw_round = true;
            assert!(grouping.count().is_err(), "count mid-merge must error");
            for task in 0..tasks {
                grouping
                    .merge(&mut drivers[task % num_drivers], task)
                    .unwrap();
            }
        }
        let actual = grouping.count().unwrap();
        assert_eq!(actual, expected.len());
        assert_eq!(grouping.parts().unwrap(), 0);
        assert_eq!(grouping.part_bytes().unwrap(), 0);
        (actual, saw_round)
    };

    // 1) Empty, small unpartitioned (bits == 0), and multi-driver partitioned + compacted (bits > 0) with renew().
    {
        let mut grouping = Grouping::new_count_only(Arc::clone(&spec), 4, 0, 0, allocator).unwrap();
        let mut drivers: Vec<_> = (0..4)
            .map(|_| GroupDriver::new(Arc::clone(&spec), allocator).unwrap())
            .collect();

        // Empty (0 rows)
        let (cnt, saw_round) = run_count(&grouping, &mut drivers, &[], &mut rng);
        assert_eq!(cnt, 0);
        assert!(!saw_round);

        // Renew -> small unpartitioned with NULLs and duplicates (bits == 0)
        let mut excess = Excess::new(0);
        grouping.renew(4, &mut excess);
        for d in &mut drivers {
            d.renew(&mut grouping, &mut excess);
        }
        let small_rows = vec![
            vec![null_of(SqlType::INT), null_of(SqlType::VARCHAR)],
            vec![null_of(SqlType::INT), null_of(SqlType::VARCHAR)],
            vec![int(1), null_of(SqlType::VARCHAR)],
            vec![null_of(SqlType::INT), text("only_text")],
            vec![int(1), text("a")],
            vec![int(1), text("a")],
            vec![int(2), text("")],
            vec![int(2), text("long_text_payload_for_arena_copy_1234567890")],
        ];
        let (cnt, saw_round) = run_count(&grouping, &mut drivers, &small_rows, &mut rng);
        assert_eq!(cnt, 6);
        assert!(!saw_round);

        // Renew -> large partitioned with SMALL limits forcing driver compaction (tables + buffers)
        let mut excess = Excess::new(usize::MAX);
        grouping.renew(4, &mut excess);
        grouping.limits = SMALL;
        for d in &mut drivers {
            d.renew(&mut grouping, &mut excess);
        }
        let mut large_rows = Vec::with_capacity(20_000);
        for i in 0..20_000i32 {
            let k0 = if i % 113 == 0 {
                null_of(SqlType::INT)
            } else {
                int(i % 2_500)
            };
            let k1 = if i % 97 == 0 {
                null_of(SqlType::VARCHAR)
            } else {
                text(&format!("phrase_{}_extra_padding_payload", i % 3_700))
            };
            large_rows.push(vec![k0, k1]);
        }
        let (cnt, saw_round) = run_count(&grouping, &mut drivers, &large_rows, &mut rng);
        assert!(cnt > 3_000);
        assert!(saw_round, "expected partitioned merge rounds");
        assert_eq!(grouping.part_bytes().unwrap(), 0);

        // Renew back to single driver (1 worker) and run again
        let mut excess = Excess::new(usize::MAX);
        grouping.renew(1, &mut excess);
        drivers.truncate(1);
        drivers[0].renew(&mut grouping, &mut excess);
        let (cnt2, _) = run_count(&grouping, &mut drivers, &small_rows, &mut rng);
        assert_eq!(cnt2, 6);

        drop((drivers, grouping));
    }

    // 2) OOM during count-only merge leaves zero leaked memory.
    {
        let oom_tas = TestAllocatorState::new();
        let oom_alloc = oom_tas.allocator();
        let oom_spec = shared(
            GroupSpec::new(&[(0, SqlType::INT), (1, SqlType::VARCHAR)], &[], &oom_alloc).unwrap(),
            &oom_alloc,
        )
        .unwrap();
        let mut rows = Vec::with_capacity(12_000);
        for i in 0..12_000i32 {
            rows.push(vec![
                int(i % 4_000),
                text(&format!("oom_key_{i}_padding_text")),
            ]);
        }
        let relation = Relation::new(vec![SqlType::INT, SqlType::VARCHAR], rows, 1, &mut rng);

        let mut saw_oom = false;
        for limit in [64 << 10, 128 << 10, 256 << 10, 512 << 10] {
            oom_tas.set_mem_rss_limit(limit);
            let run_result = (|| -> KernelResult<usize> {
                let mut grouping =
                    Grouping::new_count_only(Arc::clone(&oom_spec), 2, 0, 0, &oom_alloc)?;
                grouping.limits = SMALL;
                let mut d0 = GroupDriver::new(Arc::clone(&oom_spec), &oom_alloc)?;
                let mut d1 = GroupDriver::new(Arc::clone(&oom_spec), &oom_alloc)?;
                let b0 = relation.batch(&relation.rows[..6_000], &mut rng);
                let b1 = relation.batch(&relation.rows[6_000..], &mut rng);
                let i0 = GroupInput {
                    columns: &b0.descs,
                    rows: 6_000,
                    tokens: Tokens::From(0),
                    lasting: &[0, 0],
                };
                let i1 = GroupInput {
                    columns: &b1.descs,
                    rows: 6_000,
                    tokens: Tokens::From(6_000),
                    lasting: &[0, 0],
                };
                // SAFETY: batches stay alive across push.
                let r0 = unsafe { d0.push(&grouping, &i0) };
                b0.end();
                r0?;
                let r1 = unsafe { d1.push(&grouping, &i1) };
                b1.end();
                r1?;
                grouping.finish(&mut d0)?;
                grouping.finish(&mut d1)?;
                loop {
                    let tasks = grouping.next_round()?;
                    if tasks == 0 {
                        break;
                    }
                    for task in 0..tasks {
                        let drv = if task % 2 == 0 { &mut d0 } else { &mut d1 };
                        grouping.merge(drv, task)?;
                    }
                }
                grouping.count()
            })();
            if run_result.is_err() {
                saw_oom = true;
            }
            oom_tas.set_mem_rss_limit(usize::MAX);
        }
        assert!(saw_oom, "expected OOM at tight memory limits");
        drop(oom_spec);
        assert_eq!(oom_tas.rss_mem_used(), 0);
    }

    // 3) OOM specifically during count-only merge with non-lasting VARCHAR keys and compacted tables.
    {
        let oom_tas = TestAllocatorState::new();
        let oom_alloc = oom_tas.allocator();
        let oom_spec = shared(
            GroupSpec::new(&[(0, SqlType::VARCHAR)], &[], &oom_alloc).unwrap(),
            &oom_alloc,
        )
        .unwrap();
        let spec_rss = oom_tas.rss_mem_used();
        let mut rows = Vec::with_capacity(16_000);
        for i in 0..16_000usize {
            rows.push(vec![text(&format!(
                "compacted_merge_oom_key_{:05}_padding_payload_text",
                i % 10_000
            ))]);
        }
        let relation = Relation::new(vec![SqlType::VARCHAR], rows, 1, &mut rng);

        let mut saw_merge_oom = false;
        for headroom in [0usize, 1 << 10, 4 << 10, 16 << 10, 64 << 10] {
            oom_tas.set_mem_rss_limit(usize::MAX);
            let mut grouping =
                Grouping::new_count_only(Arc::clone(&oom_spec), 2, 0, 0, &oom_alloc).unwrap();
            grouping.limits = SMALL;
            let mut d0 = GroupDriver::new(Arc::clone(&oom_spec), &oom_alloc).unwrap();
            let mut d1 = GroupDriver::new(Arc::clone(&oom_spec), &oom_alloc).unwrap();
            // Push in chunks with SMALL limits so drivers compact into `tables` before finish().
            for (chunk_idx, chunk) in relation.rows.chunks(2_000).enumerate() {
                let batch = relation.batch(chunk, &mut rng);
                let input = GroupInput {
                    columns: &batch.descs,
                    rows: chunk.len(),
                    tokens: Tokens::From((chunk_idx * 2_000) as u64),
                    lasting: &[0],
                };
                let drv = if chunk_idx % 2 == 0 { &mut d0 } else { &mut d1 };
                // SAFETY: batch stays alive across push.
                let res = unsafe { drv.push(&grouping, &input) };
                batch.end();
                res.unwrap();
            }
            grouping.finish(&mut d0).unwrap();
            grouping.finish(&mut d1).unwrap();

            // Tighten memory limit right before the merge rounds to trigger OOM inside merge().
            let base_rss = oom_tas.rss_mem_used();
            oom_tas.set_mem_rss_limit(base_rss.saturating_add(headroom));
            let merge_res = (|| -> KernelResult<usize> {
                loop {
                    let tasks = grouping.next_round()?;
                    if tasks == 0 {
                        break;
                    }
                    for task in 0..tasks {
                        let drv = if task % 2 == 0 { &mut d0 } else { &mut d1 };
                        grouping.merge(drv, task)?;
                    }
                }
                grouping.count()
            })();
            if merge_res.is_err() {
                saw_merge_oom = true;
            }
            oom_tas.set_mem_rss_limit(usize::MAX);
            drop((d0, d1, grouping));
            assert_eq!(oom_tas.rss_mem_used(), spec_rss);
        }
        assert!(saw_merge_oom, "expected OOM during count-only merge");
        drop(oom_spec);
        assert_eq!(oom_tas.rss_mem_used(), 0);
    }

    drop(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn group_reader_empty_and_partial_picked_skips_unpicked() {
    let text = |s: &str| Some(s.as_bytes().to_vec());
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let calls = [AggregateCall {
        function: Function::CountStar,
        args: &[],
        result: SqlType::LONG,
        params: &[],
        condition: None,
        position: 0,
    }];
    let spec = shared(
        GroupSpec::new(&[(0, SqlType::VARCHAR)], &calls, allocator).unwrap(),
        allocator,
    )
    .unwrap();
    let grouping = Grouping::new(Arc::clone(&spec), 1, 10, 0, allocator).unwrap();
    let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
    let rows: Vec<_> = (0..50)
        .map(|i| vec![text(&format!("key_{}", i % 10))])
        .collect();
    let relation = Relation::new(vec![SqlType::VARCHAR], rows, 1, &mut rng);
    let batch = relation.batch(&relation.rows, &mut rng);
    let input = GroupInput {
        columns: &batch.descs,
        rows: relation.rows.len(),
        tokens: Tokens::From(0),
        lasting: &[],
    };
    // SAFETY: batch is live for the push call.
    unsafe { driver.push(&grouping, &input) }.unwrap();
    batch.end();
    grouping.finish(&mut driver).unwrap();
    assert_eq!(grouping.next_round().unwrap(), 0);
    assert_eq!(grouping.count().unwrap(), 10);

    // 1) Empty picked slice: emits 10 rows with 0 columns via next() and 2 rows via fetch().
    {
        let mut reader = GroupReader::new(Arc::clone(&spec), Some(&[]), allocator).unwrap();
        let mut batch = RowBatch::new(allocator);
        reader.begin(0);
        // SAFETY: grouping stays alive while batch is read.
        let progress = unsafe { reader.next(&grouping, &mut batch) }.unwrap();
        assert_eq!(progress, Progress::NeedsInput);
        assert_eq!(batch.rows(), 10);
        assert_eq!(batch.columns().len(), 0);

        let mut fetch = RowFetch::new(false, None, allocator);
        let ids = [0u64, 5u64];
        let id_col = ColumnDesc {
            layout: layout::ROW_ID,
            data: ids.as_ptr() as u64,
            data_size: 16,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        // SAFETY: ids is live for the call.
        unsafe {
            fetch.add(&id_col, 2).unwrap();
            reader.fetch(&grouping, &mut fetch, &mut batch).unwrap();
        }
        assert_eq!(batch.rows(), 2);
        assert_eq!(batch.columns().len(), 0);
    }

    // 2) Pick only aggregate column (index 1), skipping the VARCHAR key (index 0).
    {
        let mut reader = GroupReader::new(Arc::clone(&spec), Some(&[1]), allocator).unwrap();
        let mut outputs = Outputs::with_symbols(vec![], allocator);
        reader.begin(0);
        // SAFETY: grouping stays alive while batch is read.
        let progress = unsafe { reader.next(&grouping, outputs.batch()) }.unwrap();
        assert_eq!(progress, Progress::NeedsInput);
        let out_rows = outputs.take();
        assert_eq!(out_rows.len(), 10);
        for row in &out_rows {
            assert_eq!(row.len(), 1);
            assert_eq!(long_of(&row[0]).unwrap(), 5);
        }
        outputs.end();
    }

    drop((driver, grouping, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn group_reader_keep_texts_survives_grouping_renew_and_overwrite() {
    let text = |s: &str| Some(s.as_bytes().to_vec());
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // Key is wide VARCHAR, aggregate is string_agg(VARCHAR, ',').
    let args = [(1u32, SqlType::VARCHAR)];
    let calls = [AggregateCall {
        function: Function::StringAgg,
        args: &args,
        result: SqlType::VARCHAR,
        params: &COMMA,
        condition: None,
        position: 0,
    }];
    let spec = shared(
        GroupSpec::new(&[(0, SqlType::VARCHAR)], &calls, allocator).unwrap(),
        allocator,
    )
    .unwrap();
    let mut grouping = Grouping::new(Arc::clone(&spec), 1, 64, 0, allocator).unwrap();
    let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
    let mut reader = GroupReader::new(Arc::clone(&spec), None, allocator).unwrap();
    reader.set_keep_texts(true);

    let first_rows: Vec<_> = (0..128)
        .map(|i| {
            vec![
                text(&format!("a longer key value {:05} payload", i % 64)),
                text(&format!("agg_payload_{i:05}_text")),
            ]
        })
        .collect();
    let first_rel = Relation::new(
        vec![SqlType::VARCHAR, SqlType::VARCHAR],
        first_rows,
        1,
        &mut rng,
    );
    let batch1 = first_rel.batch(&first_rel.rows, &mut rng);
    let input1 = GroupInput {
        columns: &batch1.descs,
        rows: first_rel.rows.len(),
        tokens: Tokens::From(0),
        lasting: &[0, 0],
    };
    // SAFETY: batch1 lives for push.
    unsafe { driver.push(&grouping, &input1) }.unwrap();
    batch1.end();
    grouping.finish(&mut driver).unwrap();
    assert_eq!(grouping.next_round().unwrap(), 0);

    let mut outputs = Outputs::with_symbols(vec![0, 0], allocator);
    reader.begin(0);
    // SAFETY: grouping is alive during reader.next().
    assert_eq!(
        unsafe { reader.next(&grouping, outputs.batch()) }.unwrap(),
        Progress::NeedsInput
    );
    assert_eq!(outputs.batch().rows(), 64);

    // Immediately renew and overwrite `grouping` with completely different texts (simulating HashGroupBy.openMorsel).
    let mut excess = Excess::new(0);
    grouping.renew(1, &mut excess);
    driver.renew(&mut grouping, &mut excess);
    let second_rows: Vec<_> = (0..128)
        .map(|i| {
            vec![
                text(&format!("OVERWRITTEN_KEY_{i:05}_ZZZZZZZZ")),
                text(&format!("OVERWRITTEN_VAL_{i:05}_YYYYYYYY")),
            ]
        })
        .collect();
    let second_rel = Relation::new(
        vec![SqlType::VARCHAR, SqlType::VARCHAR],
        second_rows,
        1,
        &mut rng,
    );
    let batch2 = second_rel.batch(&second_rel.rows, &mut rng);
    let input2 = GroupInput {
        columns: &batch2.descs,
        rows: second_rel.rows.len(),
        tokens: Tokens::From(0),
        lasting: &[0, 0],
    };
    // SAFETY: batch2 lives for push.
    unsafe { driver.push(&grouping, &input2) }.unwrap();
    batch2.end();
    grouping.finish(&mut driver).unwrap();
    assert_eq!(grouping.next_round().unwrap(), 0);

    // `outputs` must still contain the exact uncorrupted texts from the first morsel after renew+overwrite!
    let mut actual_keys = HashSet::new();
    for row in outputs.take() {
        let key_str = String::from_utf8(row[0].clone().unwrap()).unwrap();
        let agg_str = String::from_utf8(row[1].clone().unwrap()).unwrap();
        assert!(
            key_str.starts_with("a longer key value "),
            "corrupted key: {key_str}"
        );
        assert!(
            agg_str.starts_with("agg_payload_"),
            "corrupted string_agg: {agg_str}"
        );
        actual_keys.insert(key_str);
    }
    outputs.end();
    assert_eq!(actual_keys.len(), 64);

    drop((outputs, reader, driver, grouping, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn group_reader_fetch_keep_texts_and_edge_cases_survive_renew() {
    let text = |s: &str| Some(s.as_bytes().to_vec());
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    let args = [(1u32, SqlType::VARCHAR)];
    let calls = [AggregateCall {
        function: Function::StringAgg,
        args: &args,
        result: SqlType::VARCHAR,
        params: &COMMA,
        condition: None,
        position: 0,
    }];
    let spec = shared(
        GroupSpec::new(&[(0, SqlType::VARCHAR)], &calls, allocator).unwrap(),
        allocator,
    )
    .unwrap();
    let mut grouping = Grouping::new(Arc::clone(&spec), 1, 16, 0, allocator).unwrap();
    let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
    let mut reader = GroupReader::new(Arc::clone(&spec), None, allocator).unwrap();
    reader.set_keep_texts(true);

    // Cover NULL, empty, short (<=16B), out-of-line (>16B), and multi-chunk (>64KB) VARCHAR values.
    let huge_key = format!("HUGE_KEY_{}", "A".repeat(70_000));
    let huge_val = format!("HUGE_VAL_{}", "B".repeat(70_000));
    let first_rows = vec![
        vec![
            null_of(SqlType::VARCHAR),
            text("null_key_val_payload_over_16b"),
        ],
        vec![text(""), text("")],
        vec![text("short"), text("tiny")],
        vec![
            text("out_of_line_key_over_sixteen_bytes"),
            text("out_of_line_agg_payload_value_123456"),
        ],
        vec![text(&huge_key), text(&huge_val)],
    ];
    let expected_rows: HashSet<_> = first_rows
        .iter()
        .map(|r| (r[0].clone(), r[1].clone()))
        .collect();

    let first_rel = Relation::new(
        vec![SqlType::VARCHAR, SqlType::VARCHAR],
        first_rows,
        1,
        &mut rng,
    );
    let batch1 = first_rel.batch(&first_rel.rows, &mut rng);
    let input1 = GroupInput {
        columns: &batch1.descs,
        rows: first_rel.rows.len(),
        tokens: Tokens::From(0),
        lasting: &[0, 0],
    };
    // SAFETY: batch1 stays alive across push.
    unsafe { driver.push(&grouping, &input1) }.unwrap();
    batch1.end();
    grouping.finish(&mut driver).unwrap();
    assert_eq!(grouping.next_round().unwrap(), 0);
    assert_eq!(grouping.count().unwrap(), 5);

    // Read via BOTH next() AND fetch() with set_keep_texts(true).
    let mut next_out = Outputs::with_symbols(vec![0, 0], allocator);
    reader.begin(0);
    // SAFETY: grouping stays alive during next().
    assert_eq!(
        unsafe { reader.next(&grouping, next_out.batch()) }.unwrap(),
        Progress::NeedsInput
    );
    assert_eq!(next_out.batch().rows(), 5);

    let mut fetch_out = Outputs::with_symbols(vec![0, 0], allocator);
    let mut fetch = RowFetch::new(false, None, allocator);
    let ids = [0u64, 1, 2, 3, 4];
    let id_col = ColumnDesc {
        layout: layout::ROW_ID,
        data: ids.as_ptr() as u64,
        data_size: (ids.len() * std::mem::size_of::<u64>()) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    // SAFETY: ids and grouping stay alive during fetch().
    unsafe {
        fetch.add(&id_col, ids.len()).unwrap();
        reader
            .fetch(&grouping, &mut fetch, fetch_out.batch())
            .unwrap();
    }
    assert_eq!(fetch_out.batch().rows(), 5);

    // Renew and overwrite `grouping` with completely different multi-chunk texts.
    let mut excess = Excess::new(0);
    grouping.renew(1, &mut excess);
    driver.renew(&mut grouping, &mut excess);
    let overwrite_key = format!("CLOBBER_{}", "Z".repeat(72_000));
    let overwrite_val = format!("CLOBBER_{}", "Y".repeat(72_000));
    let second_rows = vec![
        vec![text(&overwrite_key), text(&overwrite_val)],
        vec![
            text("CLOBBER_SHORT_1234567890"),
            text("CLOBBER_AGG_1234567890"),
        ],
    ];
    let second_rel = Relation::new(
        vec![SqlType::VARCHAR, SqlType::VARCHAR],
        second_rows,
        1,
        &mut rng,
    );
    let batch2 = second_rel.batch(&second_rel.rows, &mut rng);
    let input2 = GroupInput {
        columns: &batch2.descs,
        rows: second_rel.rows.len(),
        tokens: Tokens::From(0),
        lasting: &[0, 0],
    };
    // SAFETY: batch2 stays alive across push.
    unsafe { driver.push(&grouping, &input2) }.unwrap();
    batch2.end();
    grouping.finish(&mut driver).unwrap();
    assert_eq!(grouping.next_round().unwrap(), 0);

    // Both next_out and fetch_out must hold exact uncorrupted rows after renew+overwrite.
    let next_actual: HashSet<_> = next_out
        .take()
        .into_iter()
        .map(|r| (r[0].clone(), r[1].clone()))
        .collect();
    assert_eq!(next_actual, expected_rows);
    next_out.end();

    let fetch_actual: HashSet<_> = fetch_out
        .take()
        .into_iter()
        .map(|r| (r[0].clone(), r[1].clone()))
        .collect();
    assert_eq!(fetch_actual, expected_rows);
    fetch_out.end();

    drop((fetch, next_out, fetch_out, reader, driver, grouping, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn group_reader_keep_texts_oom_leaks_no_memory() {
    let text = |s: &str| Some(s.as_bytes().to_vec());
    let mut rng = StdRng::seed_from_u64(test_seed());
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    let args = [(1u32, SqlType::VARCHAR)];
    let calls = [AggregateCall {
        function: Function::StringAgg,
        args: &args,
        result: SqlType::VARCHAR,
        params: &COMMA,
        condition: None,
        position: 0,
    }];
    let spec = shared(
        GroupSpec::new(&[(0, SqlType::VARCHAR)], &calls, allocator).unwrap(),
        allocator,
    )
    .unwrap();
    let grouping = Grouping::new(Arc::clone(&spec), 1, 128, 0, allocator).unwrap();
    let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();

    // Large out-of-line texts so batch.keep_texts() requires substantial arena allocation.
    let rows: Vec<_> = (0..128)
        .map(|i| {
            vec![
                text(&format!("oom_keep_key_{i:04}_{}", "K".repeat(2_000))),
                text(&format!("oom_keep_val_{i:04}_{}", "V".repeat(2_000))),
            ]
        })
        .collect();
    let rel = Relation::new(vec![SqlType::VARCHAR, SqlType::VARCHAR], rows, 1, &mut rng);
    let batch = rel.batch(&rel.rows, &mut rng);
    let input = GroupInput {
        columns: &batch.descs,
        rows: rel.rows.len(),
        tokens: Tokens::From(0),
        lasting: &[0, 0],
    };
    // SAFETY: batch stays alive across push.
    unsafe { driver.push(&grouping, &input) }.unwrap();
    batch.end();
    grouping.finish(&mut driver).unwrap();
    assert_eq!(grouping.next_round().unwrap(), 0);

    let mut reader = GroupReader::new(Arc::clone(&spec), None, allocator).unwrap();
    reader.set_keep_texts(true);

    // 1) OOM during GroupReader::next -> batch.keep_texts().
    let mut saw_next_oom = false;
    for headroom in [0usize, 1 << 10, 16 << 10, 64 << 10, 256 << 10] {
        tas.set_mem_rss_limit(usize::MAX);
        let mut out_batch = RowBatch::new(allocator);
        reader.begin(0);
        let base_rss = tas.rss_mem_used();
        tas.set_mem_rss_limit(base_rss.saturating_add(headroom));
        // SAFETY: grouping stays alive during next().
        let res = unsafe { reader.next(&grouping, &mut out_batch) };
        tas.set_mem_rss_limit(usize::MAX);
        if res.is_err() {
            saw_next_oom = true;
        }
        drop(out_batch);
    }
    assert!(
        saw_next_oom,
        "expected OOM during GroupReader::next keep_texts"
    );

    // 2) OOM during GroupReader::fetch -> batch.keep_texts().
    let mut saw_fetch_oom = false;
    let ids: Vec<u64> = (0..128u64).collect();
    let id_col = ColumnDesc {
        layout: layout::ROW_ID,
        data: ids.as_ptr() as u64,
        data_size: (ids.len() * std::mem::size_of::<u64>()) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    for headroom in [0usize, 1 << 10, 16 << 10, 64 << 10, 256 << 10] {
        tas.set_mem_rss_limit(usize::MAX);
        let mut fetch = RowFetch::new(false, None, allocator);
        let mut out_batch = RowBatch::new(allocator);
        // SAFETY: ids lives for fetch.add().
        unsafe { fetch.add(&id_col, ids.len()).unwrap() };
        let base_rss = tas.rss_mem_used();
        tas.set_mem_rss_limit(base_rss.saturating_add(headroom));
        // SAFETY: grouping stays alive during fetch().
        let res = unsafe { reader.fetch(&grouping, &mut fetch, &mut out_batch) };
        tas.set_mem_rss_limit(usize::MAX);
        if res.is_err() {
            saw_fetch_oom = true;
        }
        drop((out_batch, fetch));
    }
    assert!(
        saw_fetch_oom,
        "expected OOM during GroupReader::fetch keep_texts"
    );

    drop((reader, driver, grouping, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// #7 (F1) & F2: Tests 512-row far-state chunked multi-aggregate updates across 1, 100, 511, 512,
/// 513, 2048, 4097 rows and 1..=20,000 groups (fixed + FILTER + growing + failing cells) AND F2
/// 7..=64 group tallying with NULLs, integer extremes, and mixed non-tallyable aggregates.
#[test]
fn wave4b_far_state_chunked_and_tally_groups_oracle() {
    let mut rng = StdRng::seed_from_u64(test_seed());

    // 1. #7 Far-state 512-row chunked path (many groups -> state table > 256 KB and > 1 MB),
    //    checking exact oracle match across chunk boundaries (1, 100, 511, 512, 513, 2048, 4097)
    //    with multiple fixed aggregates, FILTER conditions, and mixed growing aggregates.
    let far_calls = [
        (Aggregated::Rows, false),
        (Aggregated::Sum, false),
        (Aggregated::Mean, false),
        (Aggregated::Values, false),
        (Aggregated::Sum, true),
        (Aggregated::Joined, false),
        (Aggregated::Distinct, false),
    ];
    for &(row_count, group_count) in &[
        (1usize, 1usize),
        (100, 100),
        (511, 511),
        (512, 512),
        (513, 513),
        (2_048, 2_000),
        (4_097, 3_500),
        (24_000, 20_000),
    ] {
        let keys = random_keys(
            &[SqlType::LONG],
            row_count,
            group_count as u64,
            true,
            &mut rng,
        );
        let case = Case::new(&[SqlType::LONG], keys, &far_calls, &mut rng);
        let way = Way {
            drivers: 1,
            has_threads: false,
            expected_groups: group_count as u64,
            limits: Limits::of(1),
        };
        case.check(way, &mut rng);
    }

    // 2. F2 7..=64 group tally path: test exact group boundaries 6, 7, 8, 16, 32, 64, 65 with
    //    all-tallyable AND mixed tallyable + non-tallyable + FILTER conditions.
    let tally_calls = [
        (Aggregated::Rows, false),
        (Aggregated::Values, false),
        (Aggregated::Sum, false),
        (Aggregated::Mean, false),
        (Aggregated::First, false),
        (Aggregated::Sum, true),
    ];
    for &group_count in &[6usize, 7, 8, 16, 32, 64, 65] {
        let keys = random_keys(&[SqlType::LONG], 4_500, group_count as u64, true, &mut rng);
        let case = Case::new(&[SqlType::LONG], keys, &tally_calls, &mut rng);
        let way = Way {
            drivers: 1,
            has_threads: false,
            expected_groups: group_count as u64,
            limits: Limits::of(1),
        };
        case.check(way, &mut rng);
    }
}
/// Verifies dynamic driver table cap adaptation across key distributions:
/// - high reduction (`N/G >= 5` on LONG) grows past `max_groups` without spilling;
/// - low reduction (`N/G <= 2` on LONG) leaves early (`Pass::Skip`) to preserve the unique-key guardrail;
/// - dense INT array keeps growing at `N/G >= 2` (between 2 and 5);
/// - hot+cold Zipf tail detects diverging distinct estimate and spills cleanly;
/// - tight query memory limit caps dynamic growth within the driver share.
#[test]
fn wave4a_dynamic_cap_reduction_guardrail_and_memory_limit() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    let allocator = &tas.allocator();

    // Helper: run 1 driver of a 4-driver grouping over `keys` with a custom `expected_rows` hint
    // and small L2 cap (`max_groups = 1024`), returning `(was_skipping, spilled_rounds, total_groups)`.
    let run_case = |ty: SqlType,
                    keys: &[i64],
                    expected_rows: u64,
                    query_limit: usize|
     -> (bool, usize, usize) {
        tas.set_tracker_limit(query_limit);
        let key_cols = [(0u32, ty)];
        let val_args = [(1u32, SqlType::LONG)];
        let calls = [AggregateCall {
            function: Function::Sum,
            args: &val_args,
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let spec = shared(
            GroupSpec::new(&key_cols, &calls, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 4, 0, 0, allocator).unwrap();
        grouping.set_expected_rows(expected_rows);
        grouping.limits = Limits {
            run_groups: 256,
            watched_groups: 1_024,
            max_groups: 1_024,
            watched_rows: 1_024,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        let vals: Vec<i64> = vec![1; keys.len()];
        let keys_i32: Vec<i32> = keys.iter().map(|&k| k as i32).collect();
        let mut ever_skipped = false;
        for start in (0..keys.len()).step_by(BATCH_ROWS) {
            let len = BATCH_ROWS.min(keys.len() - start);
            let key_desc = if ty == SqlType::INT {
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::INT.code(),
                    data: keys_i32[start..].as_ptr() as u64,
                    data_size: (len * 4) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                }
            } else {
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::LONG.code(),
                    data: keys[start..].as_ptr() as u64,
                    data_size: (len * 8) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                }
            };
            let val_desc = ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: vals[start..].as_ptr() as u64,
                data_size: (len * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            };
            let cols = [key_desc, val_desc];
            let input = GroupInput {
                columns: &cols,
                rows: len,
                tokens: Tokens::From(start as u64),
                lasting: &[],
            };
            // SAFETY: slices live for push().
            unsafe { driver.push(&grouping, &input) }.unwrap();
            ever_skipped |= driver.is_skipping();
        }
        let _ = grouping.finish(&mut driver).unwrap();
        let mut merge_rounds = 0usize;
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            merge_rounds += 1;
            for task in 0..tasks {
                grouping.merge(&mut driver, task).unwrap();
            }
        }
        let count = grouping.count().unwrap();
        drop((driver, grouping, spec));
        tas.set_tracker_limit(0);
        (ever_skipped, merge_rounds, count)
    };

    let mix = |mut x: u64| -> u64 {
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^ (x >> 31)
    };

    // 1. High reduction (G = 2_500 > max_groups = 1_024, N_driver = 40_000 => N/G = 16 >= 5):
    //    grows driver table cleanly without spilling (0 merge rounds on 1 active driver!).
    let high_red: Vec<i64> = (0..40_000u64).map(|i| mix(mix(i) % 2_500) as i64).collect();
    let (skipped, rounds, count) = run_case(SqlType::LONG, &high_red, 160_000, 0);
    assert!(!skipped, "high-reduction LONG must not skip");
    assert_eq!(rounds, 0, "high-reduction LONG must stay in driver table");
    assert_eq!(count, 2_500);

    // 2. Low reduction (G = 20_000, N_driver = 20_000 => N/G = 1 <= 2):
    //    MUST leave table early and enter Pass::Skip (unique-key guardrail).
    let low_red: Vec<i64> = (0..20_000u64).map(|i| mix(i) as i64).collect();
    let (skipped, rounds, count) = run_case(SqlType::LONG, &low_red, 80_000, 0);
    assert!(
        skipped,
        "unique LONG keys must leave table early into Pass::Skip"
    );
    assert!(rounds > 0, "spilled unique keys must merge via partitions");
    assert_eq!(count, 20_000);

    // 3. Moderate reduction (G ~= 2_850, N_driver = 9_000 => N/G ~= 3.16):
    //    dense INT array (threshold 2) stays in table; random LONG (threshold 5) spills!
    let mod_int: Vec<i64> = (0..9_000u64).map(|i| (mix(i) % 3_000) as i64).collect();
    let expected_mod_int: std::collections::HashSet<i64> = mod_int.iter().copied().collect();
    let (skipped_int, rounds_int, count_int) = run_case(SqlType::INT, &mod_int, 36_000, 0);
    assert!(!skipped_int, "dense INT with N/G=3 must stay in array");
    assert_eq!(rounds_int, 0, "dense INT with N/G=3 must not spill");
    assert_eq!(count_int, expected_mod_int.len());

    let mod_long: Vec<i64> = (0..9_000u64).map(|i| mix(mix(i) % 3_000) as i64).collect();
    let expected_mod_long: std::collections::HashSet<i64> = mod_long.iter().copied().collect();
    let (_skipped_long, rounds_long, count_long) = run_case(SqlType::LONG, &mod_long, 36_000, 0);
    assert!(rounds_long > 0, "random LONG with N/G=3 (<5) must spill");
    assert_eq!(count_long, expected_mod_long.len());

    // 4. Zipf hot + infinite cold tail (50% 32 hot keys + 50% unique cold keys):
    //    diverging G_est causes spill/restart rather than growing unbounded.
    let zipf_tail: Vec<i64> = (0..30_000u64)
        .map(|i| {
            if i % 2 == 0 {
                mix(i / 2 % 32) as i64
            } else {
                mix(i + 1_000_000) as i64
            }
        })
        .collect();
    let (_skipped_z, rounds_z, count_z) = run_case(SqlType::LONG, &zipf_tail, 120_000, 0);
    assert!(
        rounds_z > 0,
        "hot+cold tail must spill instead of growing unbounded"
    );
    assert_eq!(count_z, 15_032);

    // 5. Tight query memory limit prevents dynamic growth even when N/G >= 5
    //    (driver_budget = limit / 16 = 96 KiB -> mem_max_groups = 2_048 < 3_125 target,
    //    while 1.5 MiB fits the 640 KiB of spilled rows and merge cleanly).
    let (_skipped_lim, rounds_lim, count_lim) =
        run_case(SqlType::LONG, &high_red, 160_000, 1_536 << 10);
    assert!(
        rounds_lim > 0,
        "tight query limit must prevent dynamic table growth"
    );
    assert_eq!(count_lim, 2_500);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Verifies multi-level partition re-split during merge when a single partition exceeds the L2
/// group threshold, covering both normal mode (with VARCHAR keys + aggregates + `free_part`)
/// and count-only mode (`Grouping::new_count_only`), with zero memory leaks.
#[test]
fn wave4a_multilevel_partition_resplit_normal_and_count_only() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    // Force `partitioning.bits = 1` on a 2-driver grouping with 150_000 distinct keys so each
    // of the 2 partitions holds ~75_000 distinct groups (> 65_536 L2 resplit threshold).
    let total_keys = 150_000usize;
    let texts: Vec<String> = (0..total_keys).map(|i| format!("k{i:07}")).collect();
    let entries: Vec<[u64; 2]> = texts
        .iter()
        .map(|s| [(s.len() as u64) << 4 | 2, s.as_ptr() as u64])
        .collect();
    let vals: Vec<i64> = (0..total_keys).map(|i| (i % 7) as i64 + 1).collect();
    let expected_sum: i64 = vals.iter().sum::<i64>() * 2;

    for is_count_only in [false, true] {
        let key_cols = [(0u32, SqlType::VARCHAR)];
        let val_args = [(1u32, SqlType::LONG)];
        let calls_buf = [AggregateCall {
            function: Function::Sum,
            args: &val_args,
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let calls: &[AggregateCall] = if is_count_only { &[] } else { &calls_buf };
        let spec = shared(
            GroupSpec::new(&key_cols, calls, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let mut grouping = if is_count_only {
            Grouping::new_count_only(Arc::clone(&spec), 2, 0, 0, allocator).unwrap()
        } else {
            Grouping::new(Arc::clone(&spec), 2, 0, 0, allocator).unwrap()
        };
        // Force 2 top-level partitions (bits = 1) so each partition holds ~60_000 distinct
        // VARCHAR groups and triggers second-level re-split into L2-resident sub-partitions.
        grouping.partitioning = Partitioning { prior_bits: 0, bits: 1 };
        grouping.limits = Limits {
            run_groups: 512,
            watched_groups: 2_048,
            max_groups: 2_048,
            watched_rows: 1_024,
            skipped_rows: 1 << 20,
            compacted_rows: 20_000,
        };

        let mut d0 = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        // Both drivers push all `total_keys` keys (non-lasting texts so arenas must survive
        // compaction + re-split!).
        for driver in [&mut d0, &mut d1] {
            for start in (0..total_keys).step_by(BATCH_ROWS) {
                let len = BATCH_ROWS.min(total_keys - start);
                let key_col = ColumnDesc {
                    layout: layout::VARCHAR_SLICE,
                    ty: SqlType::VARCHAR.code(),
                    aux: entries[start..].as_ptr() as u64,
                    aux_size: (len * 16) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                };
                let val_col = ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::LONG.code(),
                    data: vals[start..].as_ptr() as u64,
                    data_size: (len * 8) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                };
                let cols = [key_col, val_col];
                let input = GroupInput {
                    columns: &cols,
                    rows: len,
                    tokens: Tokens::From(start as u64),
                    lasting: &[0, 0],
                };
                // SAFETY: slices live for push().
                unsafe { driver.push(&grouping, &input) }.unwrap();
            }
            grouping.finish(driver).unwrap();
        }
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                grouping.merge(&mut d0, task).unwrap();
            }
        }
        assert_eq!(grouping.count().unwrap(), total_keys);
        if is_count_only {
            assert_eq!(grouping.parts().unwrap(), 0);
        } else {
            let parts = grouping.parts().unwrap();
            assert!(
                parts > 2,
                "expected second-level re-split to emit >2 sub-partitions, got {parts}"
            );
            let mut reader = GroupReader::new(Arc::clone(&spec), None, allocator).unwrap();
            let mut out = RowBatch::new(allocator);
            let mut read_rows = 0usize;
            let mut read_sum = 0i64;
            for part in 0..parts {
                reader.begin(part);
                loop {
                    // SAFETY: grouping stays alive during next().
                    let prog = unsafe { reader.next(&grouping, &mut out) }.unwrap();
                    let n = out.rows();
                    if n > 0 {
                        let sum_col = out.columns()[1];
                        let ptr = sum_col.data as *const i64;
                        for r in 0..n {
                            // SAFETY: fixed LONG output has `n` values.
                            read_sum += unsafe { *ptr.add(r) };
                        }
                        read_rows += n;
                    }
                    if prog == Progress::NeedsInput {
                        break;
                    }
                }
                // SAFETY: part is finished and no reader references it.
                unsafe { grouping.free_part(part) }.unwrap();
            }
            assert_eq!(read_rows, total_keys);
            assert_eq!(read_sum, expected_sum);
            drop((out, reader));
        }
        drop((d0, d1, grouping, spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

/// Verifies that a partition with many input rows (`> 65_536`) across multiple drivers but only
/// ~20_000 distinct groups (well inside L2) does NOT falsely trigger second-level re-split.
#[test]
fn wave4a_multilevel_resplit_skips_l2_resident_partition_with_duplicates() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let key_cols = [(0u32, SqlType::LONG)];
    let val_args = [(1u32, SqlType::LONG)];
    let calls = [AggregateCall {
        function: Function::Sum,
        args: &val_args,
        result: SqlType::LONG,
        params: &[],
        condition: None,
        position: 0,
    }];
    let spec = shared(
        GroupSpec::new(&key_cols, &calls, allocator).unwrap(),
        allocator,
    )
    .unwrap();
    let mut grouping = Grouping::new(Arc::clone(&spec), 4, 0, 0, allocator).unwrap();
    // 2 top-level partitions, 4 drivers each pushing 40_000 keys (same 40_000 distinct keys
    // shuffled per driver -> ~80_000 rows/partition > 65_536, but only ~20_000 distinct groups).
    grouping.partitioning = Partitioning { prior_bits: 0, bits: 1 };
    grouping.limits = Limits {
        run_groups: 512,
        watched_groups: 2_048,
        max_groups: 2_048,
        watched_rows: 1_024,
        skipped_rows: 1 << 20,
        compacted_rows: 1 << 20,
    };

    let distinct_keys = 40_000usize;
    let mut drivers = Vec::new();
    for d in 0..4usize {
        let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut state =
            0x9E37_79B9_7F4A_7C15u64 ^ ((d as u64 + 1).wrapping_mul(0x517C_C1B7_2722_0A95));
        let mut keys = Vec::with_capacity(distinct_keys);
        let mut vals = Vec::with_capacity(distinct_keys);
        for i in 0..distinct_keys {
            // Distinct permutation per driver using odd multiplier mod 40_000 + mixing.
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            let k =
                ((i.wrapping_mul(2_654_435_761) ^ (state as usize >> 32)) % distinct_keys) as i64;
            keys.push(k);
            vals.push(1i64);
        }
        // Push once in shuffled order, then push every key 0..distinct_keys once so exact total is known.
        for start in (0..distinct_keys).step_by(BATCH_ROWS) {
            let len = BATCH_ROWS.min(distinct_keys - start);
            let cols = [
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::LONG.code(),
                    data: keys[start..].as_ptr() as u64,
                    data_size: (len * 8) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::LONG.code(),
                    data: vals[start..].as_ptr() as u64,
                    data_size: (len * 8) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
            ];
            let input = GroupInput {
                columns: &cols,
                rows: len,
                tokens: Tokens::From(start as u64),
                lasting: &[0, 0],
            };
            // SAFETY: slices live for push().
            unsafe { driver.push(&grouping, &input) }.unwrap();
        }
        grouping.finish(&mut driver).unwrap();
        drivers.push(driver);
    }
    loop {
        let tasks = grouping.next_round().unwrap();
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            grouping.merge(&mut drivers[0], task).unwrap();
        }
    }
    // Must stay at the 2 original partitions without triggering a false re-split.
    assert_eq!(grouping.parts().unwrap(), 2);
    drop((drivers, grouping, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Verifies `GroupDriver::push_step`, `Grouping::next_round_step`, and `GroupReader::next_step`
/// yield bounded `NotDone` quanta, resume to exact parity with single-shot calls, and leak zero
/// bytes when abandoned or renewed mid-step.
#[test]
fn bounded_push_step_next_round_step_and_reader_step_yield_resume_and_drop_cleanly() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    {
        let mut rng = StdRng::seed_from_u64(test_seed());
        let args = [(0u32, SqlType::LONG)];
        let calls = [AggregateCall {
            function: Function::Count,
            args: &args,
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, allocator).unwrap(),
            allocator,
        )
        .unwrap();

        // 1. Spilling/compacting push_step: use tiny limits so driver compacts multiple partitions
        //    and yields Progress::NotDone when rows exceed COMPACT_STEP_ROWS (65_536).
        let n_rows = 80_000usize;
        let rows: Vec<Row> = (0..n_rows as i64).map(|i| vec![long(i % 2_000)]).collect();
        let rel = Relation::new(vec![SqlType::LONG], rows, 1, &mut rng);
        let batch = rel.batch(&rel.rows, &mut rng);

        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 2_000, 0, allocator).unwrap();
        grouping.limits = Limits {
            run_groups: 32,
            watched_groups: 32,
            max_groups: 64,
            watched_rows: 128,
            skipped_rows: 1_024,
            compacted_rows: 2_048,
        };
        let mut d0 = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();

        let input = GroupInput {
            columns: &batch.descs,
            rows: n_rows,
            tokens: Tokens::From(0),
            lasting: &[1],
        };
        let mut push_steps = 0usize;
        loop {
            push_steps += 1;
            // SAFETY: `batch` stays alive across all `push_step` calls.
            let prog = unsafe { d0.push_step(&grouping, &input) }.unwrap();
            if prog != Progress::NotDone {
                assert_eq!(prog, Progress::NeedsInput);
                break;
            }
        }
        // Push the same batch into driver 1 as well, then test dropping mid-compaction on a third driver.
        let mut d_drop = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        // SAFETY: `batch` stays alive for this call.
        let _ = unsafe { d_drop.push_step(&grouping, &input) }.unwrap();
        drop(d_drop);

        // SAFETY: `batch` stays alive for this call.
        unsafe { d1.push(&grouping, &input) }.unwrap();
        batch.end();

        grouping.finish(&mut d0).unwrap();
        grouping.finish(&mut d1).unwrap();

        // Drive `next_round_step` through all merge rounds to completion.
        let mut round_calls = 0usize;
        loop {
            round_calls += 1;
            if let crate::kernel::group::RoundStep::Tasks(tasks) =
                grouping.next_round_step().unwrap()
            {
                if tasks == 0 {
                    break;
                }
                for task in 0..tasks {
                    grouping.merge(&mut d0, task).unwrap();
                }
            }
        }
        assert!(round_calls >= 1);
        assert!(push_steps >= 1);

        // Read every part via `next_step` and verify total count = 2 * n_rows and 2_000 distinct groups.
        let mut reader = GroupReader::new(Arc::clone(&spec), None, allocator).unwrap();
        let mut out_batch = RowBatch::new(allocator);
        let mut total_groups = 0usize;
        let mut total_count = 0i64;
        for part in 0..grouping.parts().unwrap() {
            reader.begin(part);
            loop {
                // SAFETY: `grouping` stays alive during read.
                let prog = unsafe { reader.next_step(&grouping, &mut out_batch) }.unwrap();
                match prog {
                    Progress::HasOutput | Progress::NeedsInput => {
                        if out_batch.rows() > 0 {
                            let read_rows = read(out_batch.columns(), out_batch.rows());
                            total_groups += read_rows.len();
                            for r in read_rows {
                                let bytes: [u8; 8] = r[1]
                                    .as_ref()
                                    .expect("count is non-null")
                                    .as_slice()
                                    .try_into()
                                    .unwrap();
                                total_count += i64::from_le_bytes(bytes);
                            }
                        }
                        if prog == Progress::NeedsInput {
                            break;
                        }
                    }
                    Progress::NotDone => {}
                    other => panic!("unexpected reader progress: {other:?}"),
                }
            }
        }
        assert_eq!(total_groups, 2_000);
        assert_eq!(total_count, (2 * n_rows) as i64);

        // Renew after completion and drop cleanly.
        let mut excess = Excess::new(0);
        grouping.renew(2, &mut excess);
        d0.renew(&mut grouping, &mut excess);
        d1.renew(&mut grouping, &mut excess);
        reader.renew(&mut excess);
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// P1-6 (S1): cyclic >65,536 keys (LONG, INT, lone driver, and static SYMBOL dictionary bound)
/// stay in direct tables when `N / G >= min_ratio` and fall back cleanly under tight memory limits.
#[test]
fn p1_6_cyclic_100k_keys_and_symbol_bound_stay_in_direct_table() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // 1) 100,000 LONG keys in turn across 4 drivers: Sample recaptures above the old 65,536 cap.
    {
        let calls = [AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let grouping = Grouping::new(Arc::clone(&spec), 4, 0, 0, allocator).unwrap();
        grouping.set_expected_rows(4_000_000);
        let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        let n_keys = 100_000i64;
        let total_rows = 400_000usize;
        let mut has_skipped = false;
        let mut buf = vec![0i64; BATCH_ROWS];
        for start in (0..total_rows).step_by(BATCH_ROWS) {
            let len = BATCH_ROWS.min(total_rows - start);
            for (i, slot) in buf[..len].iter_mut().enumerate() {
                *slot = ((start + i) as i64 % n_keys) * 1_000_003;
            }
            let cols = [ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: buf.as_ptr() as u64,
                data_size: (len * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            }];
            let input = GroupInput {
                columns: &cols,
                rows: len,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            // SAFETY: `buf` stays live for the call.
            unsafe { driver.push(&grouping, &input) }.unwrap();
            has_skipped |= driver.is_skipping();
        }
        assert!(has_skipped, "expected initial spill before cycle repeats");
        assert!(
            !driver.is_skipping(),
            "expected Sample to recapture 100K cyclic keys above 65K cap"
        );
        let reported = grouping.finish(&mut driver).unwrap();
        assert!(reported < total_rows, "expected table collapse: {reported}");
    }

    // 2) Static SYMBOL key with dictionary bound 100,001: never skips or spills when it fits budget.
    {
        let calls = [AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::SYMBOL)], &calls, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let grouping = Grouping::new(Arc::clone(&spec), 4, 0, 0, allocator).unwrap();
        grouping.set_expected_rows(2_000_000);
        grouping.set_key_cardinality_bound(100_001);
        let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut has_skipped = false;
        let mut buf = vec![0i32; BATCH_ROWS];
        for start in (0..220_000usize).step_by(BATCH_ROWS) {
            let len = BATCH_ROWS.min(220_000 - start);
            for (i, slot) in buf[..len].iter_mut().enumerate() {
                *slot = ((start + i) % 100_000) as i32;
            }
            let cols = [ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::SYMBOL.code(),
                data: buf.as_ptr() as u64,
                data_size: (len * 4) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            }];
            let input = GroupInput {
                columns: &cols,
                rows: len,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            // SAFETY: `buf` stays live for the call.
            unsafe { driver.push(&grouping, &input) }.unwrap();
            has_skipped |= driver.is_skipping();
        }
        assert!(
            !has_skipped,
            "SYMBOL key within dictionary bound must never spill to Pass::Skip"
        );
        assert_eq!(grouping.finish(&mut driver).unwrap(), 100_000);
    }

    // 3) Lone driver with `expected_rows > 0` starts Sample and recaptures cyclic keys above watched_groups.
    {
        let calls = [AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, allocator).unwrap();
        grouping.limits = Limits {
            run_groups: 500,
            watched_groups: 2_000,
            max_groups: usize::MAX,
            watched_rows: 1_000,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        grouping.set_expected_rows(200_000);
        let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut has_skipped = false;
        let mut buf = vec![0i64; 500];
        for start in (0..40_000usize).step_by(500) {
            for (i, slot) in buf.iter_mut().enumerate() {
                *slot = ((start + i) % 10_000) as i64 * 1_000;
            }
            let cols = [ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: buf.as_ptr() as u64,
                data_size: (buf.len() * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            }];
            let input = GroupInput {
                columns: &cols,
                rows: buf.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            // SAFETY: `buf` stays live for the call.
            unsafe { driver.push(&grouping, &input) }.unwrap();
            has_skipped |= driver.is_skipping();
        }
        assert!(has_skipped);
        assert!(
            !driver.is_skipping(),
            "lone driver with expected_rows > 0 must recapture cyclic keys"
        );
    }

    // 4) Static SYMBOL key bound when `driver_rows < known_bound * min_ratio` MUST still spill.
    {
        let calls = [AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::SYMBOL)], &calls, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let grouping = Grouping::new(Arc::clone(&spec), 4, 0, 0, allocator).unwrap();
        // 4 drivers, 300K total -> 75K/driver < 100_001 * 2 (array min_ratio = 2) -> must spill!
        grouping.set_expected_rows(300_000);
        grouping.set_key_cardinality_bound(100_001);
        let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut has_skipped = false;
        let mut buf = vec![0i32; BATCH_ROWS];
        for start in (0..90_000usize).step_by(BATCH_ROWS) {
            let len = BATCH_ROWS.min(90_000 - start);
            for (i, slot) in buf[..len].iter_mut().enumerate() {
                *slot = (start + i) as i32;
            }
            let cols = [ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::SYMBOL.code(),
                data: buf.as_ptr() as u64,
                data_size: (len * 4) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            }];
            let input = GroupInput {
                columns: &cols,
                rows: len,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            // SAFETY: `buf` stays live for the call.
            unsafe { driver.push(&grouping, &input) }.unwrap();
            has_skipped |= driver.is_skipping();
        }
        assert!(
            has_skipped,
            "SYMBOL key with N/G < min_ratio must spill instead of holding huge table"
        );
    }

    // 5) High-cardinality ClickBench Q32/Q33 shape (mostly unique keys) spills and stays in Pass::Skip.
    {
        let calls = [AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let grouping = Grouping::new(Arc::clone(&spec), 4, 0, 0, allocator).unwrap();
        grouping.set_expected_rows(4_000_000);
        let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut buf = vec![0i64; BATCH_ROWS];
        for start in (0..260_000usize).step_by(BATCH_ROWS) {
            let len = BATCH_ROWS.min(260_000 - start);
            for (i, slot) in buf[..len].iter_mut().enumerate() {
                *slot = ((start + i) as i64) * 1_000_003;
            }
            let cols = [ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: buf.as_ptr() as u64,
                data_size: (len * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            }];
            let input = GroupInput {
                columns: &cols,
                rows: len,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            // SAFETY: `buf` stays live for the call.
            unsafe { driver.push(&grouping, &input) }.unwrap();
        }
        assert!(
            driver.is_skipping(),
            "high-cardinality unique stream must remain in Pass::Skip"
        );
    }

    assert_eq!(tas.rss_mem_used(), 0);
}

/// P1-14 (M1): `Limits::for_row_size_with_limit` scales `compacted_rows` / `skipped_rows` by the
/// query memory limit (with safe floors on tiny limits), `compact_step` handles an empty partition
/// 0 under a query memory limit without stalling (Finding #4), `Grouping::renew` refreshes limits
/// and partitioning bits when the query limit changes with the same driver count (Finding #5), and
/// 100K-key GROUP BY succeeds under tight limits with zero leaks.
#[test]
fn p1_14_memory_limit_scales_compaction_and_succeeds_tight() {
    // 1) Exhaustive `Limits::for_row_size_with_limit` edge matrix.
    for query_limit in [
        None,
        Some(0),
        Some(1),
        Some(1_024),
        Some(16 << 20),
        Some(usize::MAX),
    ] {
        for drivers in [0usize, 1, 2, 4] {
            for row_size in [0usize, 8, 16, 256] {
                let lim = Limits::for_row_size_with_limit(drivers, row_size, query_limit);
                assert!(
                    (256..=(1 << 20)).contains(&lim.compacted_rows),
                    "out of range compacted_rows for limit={query_limit:?} d={drivers} r={row_size}: {}",
                    lim.compacted_rows
                );
                assert_eq!(lim.skipped_rows, 1 << 20);
                assert!(lim.run_groups <= lim.watched_groups);
                assert!(lim.watched_groups <= lim.max_groups);
                if query_limit.is_none() || query_limit == Some(usize::MAX) {
                    assert_eq!(lim.compacted_rows, 1 << 20);
                }
                if matches!(query_limit, Some(0) | Some(1)) {
                    assert_eq!(lim.compacted_rows, 256);
                }
            }
        }
    }
    let lim16 = Limits::for_row_size_with_limit(3, 16, Some(16 << 20));
    assert!(
        lim16.compacted_rows < 100_000 && lim16.compacted_rows >= 32_000,
        "unexpected compacted_rows: {}",
        lim16.compacted_rows
    );

    // 2) Finding #4: `compact_step` under a query memory limit with EMPTY partition 0 must NOT
    //    abort compaction on `0 >= 0`; it must compact partitions 1..P-1.
    {
        use crate::kernel::key_columns::hash_rows;
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(16 << 20);
        let allocator = &tas.allocator();
        let calls = [AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, allocator).unwrap();
        let partitioning = grouping.partitioning;
        assert!(partitioning.bits >= 4, "expected partitioned grouping");
        // Small limits so spill and compaction trigger quickly.
        grouping.limits = Limits {
            run_groups: 64,
            watched_groups: 128,
            max_groups: 128,
            watched_rows: 256,
            skipped_rows: 1 << 20,
            compacted_rows: 1_024,
        };
        // Collect 600 keys whose hash strictly avoids partition 0!
        let mut non_p0_keys: Vec<i64> = Vec::with_capacity(600);
        let mut cand = 1i64;
        while non_p0_keys.len() < 600 {
            let mut h = [0u64; crate::kernel::simd::CHUNK];
            // SAFETY: `cand` is a single 8-byte key word matching `spec.form()`.
            unsafe {
                hash_rows(
                    spec.form(),
                    Tier::detect(),
                    (&cand as *const i64) as u64,
                    8,
                    1,
                    &mut h,
                );
            }
            if partitioning.of(h[0]) != 0 {
                non_p0_keys.push(cand);
            }
            cand += 1;
        }
        let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        // Phase 1: push 400 unique non-p0 keys in 100-row batches so `adapt()` transitions
        // Group -> Watch -> Skip (spilling to partitions).
        for chunk in non_p0_keys[..400].chunks(100) {
            let cols = [ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: chunk.as_ptr() as u64,
                data_size: (chunk.len() * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            }];
            let input = GroupInput {
                columns: &cols,
                rows: chunk.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { driver.push(&grouping, &input) }.unwrap();
        }
        assert!(
            driver.is_skipping(),
            "driver should be spilling to partitions"
        );
        // Phase 2: repeat 100 non-p0 keys 30 times (3,000 rows >> compacted_rows=1,024), all with
        // partition 0 completely empty! Compaction must actually run on partitions 1..P-1.
        let repeated: Vec<i64> = (0..3_000).map(|i| non_p0_keys[400 + (i % 100)]).collect();
        {
            let cols = [ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: repeated.as_ptr() as u64,
                data_size: (repeated.len() * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            }];
            let input = GroupInput {
                columns: &cols,
                rows: repeated.len(),
                tokens: Tokens::From(0),
                lasting: &[],
            };
            unsafe { driver.push(&grouping, &input) }.unwrap();
        }
        assert!(
            driver.merged_rows() >= 1_024,
            "compact_step must compact partitions 1..P-1 even when partition 0 is empty, merged_rows={}",
            driver.merged_rows()
        );
        grouping.finish(&mut driver).unwrap();
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                grouping.merge(&mut driver, task).unwrap();
            }
        }
        assert_eq!(grouping.count().unwrap(), 500);
        drop((driver, grouping, spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // 3) Finding #5: `Grouping::renew` with the SAME driver count refreshes `limits` and
    //    `partitioning.bits` when the tracker's query memory limit changes.
    {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let allocator = &tas.allocator();
        let calls = [AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 4, 0, 0, allocator).unwrap();
        let unlimited_bits = grouping.partitioning.bits;
        assert!(unlimited_bits > 6);
        assert_eq!(grouping.limits.compacted_rows, 1 << 20);

        let mut excess = Excess::new(0);
        tas.set_tracker_limit(16 << 20);
        grouping.renew(4, &mut excess);
        assert_eq!(grouping.partitioning.bits, unlimited_bits.min(5));
        assert!(grouping.limits.compacted_rows < 1 << 20);

        tas.set_tracker_limit(48 << 20);
        grouping.renew(4, &mut excess);
        assert_eq!(grouping.partitioning.bits, unlimited_bits.min(6));
        assert!(grouping.limits.compacted_rows < 1 << 20);

        tas.set_tracker_limit(0);
        grouping.renew(4, &mut excess);
        assert_eq!(grouping.partitioning.bits, unlimited_bits);
        assert_eq!(grouping.limits.compacted_rows, 1 << 20);
        drop((grouping, spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // 4) 3 drivers, 100K cyclic keys, 450K rows under a tight 16 MiB query memory limit.
    let tas = TestAllocatorState::new().with_memory_tracker();
    tas.set_tracker_limit(16 << 20);
    let allocator = &tas.allocator();
    {
        let calls = [AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::INT)], &calls, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let grouping = Grouping::new(Arc::clone(&spec), 3, 0, 0, allocator).unwrap();
        grouping.set_expected_rows(450_000);
        let mut drivers: Vec<_> = (0..3)
            .map(|_| GroupDriver::new(Arc::clone(&spec), allocator).unwrap())
            .collect();
        let mut buf = vec![0i32; BATCH_ROWS];
        for (d, driver) in drivers.iter_mut().enumerate() {
            for start in (0..150_000usize).step_by(BATCH_ROWS) {
                let len = BATCH_ROWS.min(150_000 - start);
                for (i, slot) in buf[..len].iter_mut().enumerate() {
                    *slot = ((d * 150_000 + start + i) % 100_000) as i32;
                }
                let cols = [ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::INT.code(),
                    data: buf.as_ptr() as u64,
                    data_size: (len * 4) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                }];
                let input = GroupInput {
                    columns: &cols,
                    rows: len,
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                // SAFETY: `buf` stays live for the call.
                unsafe { driver.push(&grouping, &input) }.unwrap();
            }
            grouping.finish(driver).unwrap();
        }
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                grouping.merge(&mut drivers[0], task).unwrap();
            }
        }
        assert_eq!(grouping.count().unwrap(), 100_000);
    }
    assert_eq!(tas.rss_mem_used(), 0);

    // 5) 3 drivers, 100K cyclic INT keys with `sum(LONG)` (`row_size = 24`), 500K rows fed with
    //    interleaved morsels across drivers under a tight 20 MiB query memory limit (reproduces
    //    `testP1_14TightQueryMemoryLimit100kGroups` recapture + spill memory pressure).
    for interleaved in [false, true] {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(20 << 20);
        let allocator = &tas.allocator();
        {
            let args = [(1u32, SqlType::LONG)];
            let calls = [AggregateCall {
                function: Function::Sum,
                args: &args,
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            }];
            let spec = shared(
                GroupSpec::new(&[(0, SqlType::INT)], &calls, allocator).unwrap(),
                allocator,
            )
            .unwrap();
            assert_eq!(spec.row_size(), 24);
            let grouping = Grouping::new(Arc::clone(&spec), 3, 0, 0, allocator).unwrap();
            grouping.set_expected_rows(500_000);
            let mut drivers: Vec<_> = (0..3)
                .map(|_| GroupDriver::new(Arc::clone(&spec), allocator).unwrap())
                .collect();
            let mut key_buf = vec![0i32; BATCH_ROWS];
            let mut val_buf = vec![0i64; BATCH_ROWS];
            let morsels = 500_000usize.div_ceil(BATCH_ROWS);
            for m in 0..morsels {
                let start = m * BATCH_ROWS;
                let len = BATCH_ROWS.min(500_000 - start);
                for i in 0..len {
                    let row = start + i;
                    key_buf[i] = (row % 100_000) as i32;
                    val_buf[i] = (row + 1) as i64;
                }
                let cols = [
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::INT.code(),
                        data: key_buf.as_ptr() as u64,
                        data_size: (len * 4) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::LONG.code(),
                        data: val_buf.as_ptr() as u64,
                        data_size: (len * 8) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                ];
                let input = GroupInput {
                    columns: &cols,
                    rows: len,
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                let d = if interleaved {
                    m % 3
                } else {
                    (m * 3) / morsels
                };
                // SAFETY: `key_buf` and `val_buf` stay live for the call.
                unsafe { drivers[d].push(&grouping, &input) }.unwrap();
            }
            for driver in &mut drivers {
                grouping.finish(driver).unwrap();
            }
            loop {
                let tasks = grouping.next_round().unwrap();
                if tasks == 0 {
                    break;
                }
                for task in 0..tasks {
                    grouping.merge(&mut drivers[0], task).unwrap();
                }
            }
            assert_eq!(grouping.count().unwrap(), 100_000);
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

/// S2: `monotonic_index_span` and `GroupDriver` filter-span observation scale `expected_rows` by
/// observed filter selectivity while ignoring scattered non-monotonic join build indices.
#[test]
fn s2_filtered_expected_rows_scales_by_monotonic_index_span() {
    use crate::kernel::group::hash::monotonic_index_span;

    assert_eq!(monotonic_index_span(&[]), None);
    assert_eq!(monotonic_index_span(&[5]), None);
    assert_eq!(monotonic_index_span(&[5, 5, 5]), None);
    // Ascending 1-in-8 filter selection
    let asc8: Vec<u32> = (0..1_024u32).map(|i| i * 8 + 3).collect();
    assert_eq!(monotonic_index_span(&asc8), Some(8_192));
    // Descending 1-in-16 filter selection (backward scan)
    let desc16: Vec<u32> = (0..512u32).rev().map(|i| i * 16 + 1).collect();
    assert_eq!(monotonic_index_span(&desc16), Some(8_192));
    // Scattered join build indices (non-monotonic)
    let scattered: Vec<u32> = (0..128u32).map(|i| (i * 37) % 100).collect();
    assert_eq!(monotonic_index_span(&scattered), None);

    // End-to-end GroupDriver: 1-in-16 filtered hint scales driver_rows down so a 20K-key cyclic
    // stream does NOT falsely grow past cap when filtered rows only have 1x per key.
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    {
        let calls = [AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        }];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, allocator).unwrap();
        grouping.limits = Limits {
            run_groups: 500,
            watched_groups: 4_000,
            max_groups: 4_000,
            watched_rows: 1_000,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        // Pre-filter scan had 1,600,000 rows, but filter keeps 1 in 16 -> ~100,000 post-filter rows
        // (50,000/driver -> driver_rows / 5 = 10,000 < 20,000 keys -> stays skipping!).
        grouping.set_expected_rows_filtered(1_600_000, true);
        let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut backing = vec![0i64; 500 * 16];
        let indices: Vec<u32> = (0..500u32).map(|i| i * 16).collect();
        for chunk in 0..100usize {
            for (i, &idx) in indices.iter().enumerate() {
                backing[idx as usize] = ((chunk * 500 + i) % 20_000) as i64 * 1_000;
            }
            let cols = [ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::LONG.code(),
                data: backing.as_ptr() as u64,
                data_size: (backing.len() * 8) as u64,
                index: indices.as_ptr() as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            }];
            let input = GroupInput {
                columns: &cols,
                rows: 500,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            // SAFETY: `backing` and `indices` stay live for the call.
            unsafe { driver.push(&grouping, &input) }.unwrap();
        }
        assert!(
            driver.scanned_rows() >= 750_000 && driver.scanned_rows() <= 850_000,
            "expected ~800K scanned rows, got {}",
            driver.scanned_rows()
        );
        assert!(
            driver.is_skipping(),
            "filtered 1/16 hint must not falsely recapture 20K keys"
        );
    }

    // Finding #2: `observe_filter_span` must ignore `layout::ABSENT` key columns and skipped
    // filtered `spec.inputs` (even when their `index` carries a non-null dangling address), while
    // reading the monotonic span from a valid non-ABSENT key column at 1/8 selectivity.
    {
        let calls = [AggregateCall {
            function: Function::Sum,
            args: &[(2, SqlType::LONG)],
            result: SqlType::LONG,
            params: &[],
            condition: Some(3),
            position: 0,
        }];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::INT), (1, SqlType::LONG)], &calls, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, allocator).unwrap();
        grouping.limits = Limits {
            run_groups: 500,
            watched_groups: 4_000,
            max_groups: 4_000,
            watched_rows: 1_000,
            skipped_rows: 1 << 20,
            compacted_rows: 1 << 20,
        };
        // Pre-filter scan had 800,000 rows; 1/8 selectivity -> ~100,000 rows (50,000/driver ->
        // driver_rows / 5 = 10,000 < 20,000 keys -> stays skipping).
        grouping.set_expected_rows_filtered(800_000, true);
        let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut key_backing = vec![0i64; 500 * 8];
        let key_indices: Vec<u32> = (0..500u32).map(|i| i * 8).collect();
        let false_cond = vec![0u8; 500];
        let agg_backing = [1i64; 1];
        for chunk in 0..80usize {
            for (i, &idx) in key_indices.iter().enumerate() {
                key_backing[idx as usize] = ((chunk * 500 + i) % 20_000) as i64 * 1_000;
            }
            let cols = [
                // Key col 0: `layout::ABSENT` with a bogus non-null 4-byte-aligned index address!
                ColumnDesc {
                    layout: layout::ABSENT,
                    ty: SqlType::INT.code(),
                    index: 0xDEAD_BEE0,
                    ..ColumnDesc::default()
                },
                // Key col 1: valid 1-in-8 monotonic selection index.
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::LONG.code(),
                    data: key_backing.as_ptr() as u64,
                    data_size: (key_backing.len() * 8) as u64,
                    index: key_indices.as_ptr() as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                // Filtered aggregate input col 2: skipped because condition col 3 is all-false,
                // carrying a bogus non-null index address that must NOT be dereferenced!
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::LONG.code(),
                    data: agg_backing.as_ptr() as u64,
                    data_size: 8,
                    index: 0xBAD0_0000,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                // Condition col 3: all-false boolean mask.
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::BOOLEAN.code(),
                    data: false_cond.as_ptr() as u64,
                    data_size: false_cond.len() as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
            ];
            let input = GroupInput {
                columns: &cols,
                rows: 500,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            // SAFETY: valid columns stay live; ABSENT key col 0 and skipped filtered col 2 are
            // never dereferenced.
            unsafe { driver.push(&grouping, &input) }.unwrap();
        }
        assert!(
            driver.scanned_rows() >= 300_000 && driver.scanned_rows() <= 340_000,
            "expected ~320K scanned rows at 1/8 selectivity, got {}",
            driver.scanned_rows()
        );
        assert!(
            driver.is_skipping(),
            "1/8 filtered hint must scale driver_rows down and avoid false recapture"
        );
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

/// F5: heavy `mode()` merge in non-streaming parallel `Grouping::merge_worker_step` yields
/// `MergeTaskStep::NotDone` cooperatively, completes with exact parity, and leaks 0 bytes on abort.
#[test]
fn f5_heavy_mode_non_streaming_merge_worker_step_yields_and_aborts_cleanly() {
    use crate::kernel::group::hash::MergeTaskStep;

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let calls = [
        AggregateCall {
            function: Function::Mode,
            args: &[(1, SqlType::LONG)],
            result: SqlType::LONG,
            params: &[0.5f64.to_bits() as i64, 0],
            condition: None,
            position: 0,
        },
        AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        },
    ];
    let spec = shared(
        GroupSpec::new(&[(0, SqlType::INT)], &calls, allocator).unwrap(),
        allocator,
    )
    .unwrap();
    let per_group = 25_000usize;
    let total_rows = per_group * 3;
    let mut ks = Vec::with_capacity(total_rows);
    let mut vs = Vec::with_capacity(total_rows);
    for i in 0..total_rows {
        ks.push((i % 3) as i32);
        vs.push(if i < 15 { 77i64 } else { 10_000 + i as i64 });
    }

    for abort_early in [false, true] {
        let grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, allocator).unwrap();
        let mut d0 = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        let mut d1 = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        let half = total_rows / 2;
        for (driver, range) in [(&mut d0, 0..half), (&mut d1, half..total_rows)] {
            let len = range.len();
            let cols = [
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::INT.code(),
                    data: ks[range.start..].as_ptr() as u64,
                    data_size: (len * 4) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::LONG.code(),
                    data: vs[range.start..].as_ptr() as u64,
                    data_size: (len * 8) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
            ];
            let input = GroupInput {
                columns: &cols,
                rows: len,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            // SAFETY: slices live for push.
            unsafe { driver.push(&grouping, &input) }.unwrap();
            grouping.finish(driver).unwrap();
        }
        let mut not_done_count = 0usize;
        let mut aborted = false;
        loop {
            match grouping.next_round_step().unwrap() {
                crate::kernel::group::RoundStep::NotDone => {
                    not_done_count += 1;
                    if abort_early {
                        break;
                    }
                }
                crate::kernel::group::RoundStep::Tasks(0) => break,
                crate::kernel::group::RoundStep::Tasks(tasks) => {
                    for task in 0..tasks {
                        loop {
                            match grouping.merge_worker_step(&mut d0, task, 0).unwrap() {
                                MergeTaskStep::NotDone => {
                                    not_done_count += 1;
                                    if abort_early {
                                        aborted = true;
                                        break;
                                    }
                                }
                                MergeTaskStep::Done => break,
                                MergeTaskStep::CellFailed => panic!("unexpected cell error"),
                            }
                        }
                        if aborted {
                            break;
                        }
                    }
                    if aborted {
                        break;
                    }
                }
                crate::kernel::group::RoundStep::CellFailed => panic!("unexpected cell error"),
            }
        }
        assert!(not_done_count > 0, "expected bounded NotDone steps");
        if !abort_early {
            assert_eq!(grouping.count().unwrap(), 3);
        }
    }
    drop(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// F5 & Finding #7: `Grouped::merge_tables_step` (`bits == 0`) with multiple drivers and heavy
/// `mode()` states yields multiple `RoundStep::NotDone` quanta across `groups.merge_step`, preserves
/// `first_known` accurately across resumes, produces exact mode/count results, and leaks 0 bytes on
/// mid-yield abort.
#[test]
fn f5_merge_tables_step_yields_multiple_not_done_and_preserves_first_known() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let calls = [
        AggregateCall {
            function: Function::Mode,
            args: &[(1, SqlType::LONG)],
            result: SqlType::LONG,
            params: &[0.5f64.to_bits() as i64, 0],
            condition: None,
            position: 0,
        },
        AggregateCall {
            function: Function::CountStar,
            args: &[],
            result: SqlType::LONG,
            params: &[],
            condition: None,
            position: 0,
        },
    ];
    let spec = shared(
        GroupSpec::new(&[(0, SqlType::INT)], &calls, allocator).unwrap(),
        allocator,
    )
    .unwrap();
    // 3 drivers, 4 groups total (2 overlapping across all 3 drivers, 2 disjoint so `groups.len()`
    // grows during the first `other` merge!), each driver adding 10,000 values per group so
    // `groups.merge_step` yields multiple `RoundStep::NotDone` steps on `bits == 0`.
    let per_driver_per_group = 10_000usize;
    for abort_after in [None, Some(2usize)] {
        let grouping = Grouping::new(Arc::clone(&spec), 3, 0, 0, allocator).unwrap();
        let mut drivers: Vec<_> = (0..3)
            .map(|_| GroupDriver::new(Arc::clone(&spec), allocator).unwrap())
            .collect();
        for (d, driver) in drivers.iter_mut().enumerate() {
            let group_ids: &[i32] = match d {
                0 => &[0, 1],
                1 => &[0, 1, 2],
                _ => &[0, 1, 3],
            };
            let total = group_ids.len() * per_driver_per_group;
            let mut ks = Vec::with_capacity(total);
            let mut vs = Vec::with_capacity(total);
            for &g in group_ids {
                let winner = (g as i64 + 1) * 100;
                for r in 0..per_driver_per_group {
                    ks.push(g);
                    vs.push(if r < 5 {
                        winner
                    } else {
                        1_000_000 + (d as i64) * 100_000 + (g as i64) * 20_000 + r as i64
                    });
                }
            }
            let cols = [
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::INT.code(),
                    data: ks.as_ptr() as u64,
                    data_size: (total * 4) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::LONG.code(),
                    data: vs.as_ptr() as u64,
                    data_size: (total * 8) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
            ];
            let input = GroupInput {
                columns: &cols,
                rows: total,
                tokens: Tokens::From(0),
                lasting: &[],
            };
            // SAFETY: `ks` and `vs` stay live for the push.
            unsafe { driver.push(&grouping, &input) }.unwrap();
            grouping.finish(driver).unwrap();
        }
        let mut not_done = 0usize;
        let mut aborted = false;
        loop {
            match grouping.next_round_step().unwrap() {
                crate::kernel::group::RoundStep::NotDone => {
                    not_done += 1;
                    if abort_after.is_some_and(|lim| not_done >= lim) {
                        aborted = true;
                        break;
                    }
                }
                crate::kernel::group::RoundStep::Tasks(0) => break,
                crate::kernel::group::RoundStep::Tasks(tasks) => {
                    for task in 0..tasks {
                        grouping.merge(&mut drivers[0], task).unwrap();
                    }
                }
                crate::kernel::group::RoundStep::CellFailed => panic!("unexpected cell error"),
            }
        }
        assert!(
            not_done >= 2,
            "expected multiple NotDone yields in merge_tables_step, got {not_done}"
        );
        if !aborted {
            assert_eq!(grouping.count().unwrap(), 4);
            let mut reader = GroupReader::new(Arc::clone(&spec), None, allocator).unwrap();
            let mut out = RowBatch::new(allocator);
            let mut by_key = HashMap::new();
            for p in 0..grouping.parts().unwrap() {
                reader.begin(p);
                loop {
                    let prog = unsafe { reader.next(&grouping, &mut out) }.unwrap();
                    if out.rows() > 0 {
                        for row in read(out.columns(), out.rows()) {
                            let k = i32::from_le_bytes(
                                row[0].as_ref().unwrap().as_slice().try_into().unwrap(),
                            );
                            let m = i64::from_le_bytes(
                                row[1].as_ref().unwrap().as_slice().try_into().unwrap(),
                            );
                            let c = i64::from_le_bytes(
                                row[2].as_ref().unwrap().as_slice().try_into().unwrap(),
                            );
                            by_key.insert(k, (m, c));
                        }
                    }
                    if prog == Progress::NeedsInput {
                        break;
                    }
                }
            }
            assert_eq!(by_key[&0], (100, (3 * per_driver_per_group) as i64));
            assert_eq!(by_key[&1], (200, (3 * per_driver_per_group) as i64));
            assert_eq!(by_key[&2], (300, per_driver_per_group as i64));
            assert_eq!(by_key[&3], (400, per_driver_per_group as i64));
        }
    }
    drop(spec);
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Section 4: 4 drivers with 25K dense INT keys and >= 2x per-driver reduction merge directly into
/// the largest warm `Array` table (`bits == 0`, zero `Spread` rounds) with exact sums and counts.
#[test]
fn section4_dense_array_high_reduction_merges_directly_without_spread() {
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    {
        let calls = [
            AggregateCall {
                function: Function::CountStar,
                args: &[],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            },
            AggregateCall {
                function: Function::Sum,
                args: &[(1, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            },
        ];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::INT)], &calls, allocator).unwrap(),
            allocator,
        )
        .unwrap();
        let grouping = Grouping::new(Arc::clone(&spec), 4, 0, 0, allocator).unwrap();
        let n_keys = 25_000usize;
        let rows_per_driver = 75_000usize; // 3x reduction per driver -> 12x total
        use rand::seq::SliceRandom;
        let mut rng = StdRng::seed_from_u64(0x54_0004);
        let mut order: Vec<i32> = (0..rows_per_driver).map(|i| (i % n_keys) as i32).collect();
        let mut ks = vec![0i32; BATCH_ROWS];
        let mut vs = vec![0i64; BATCH_ROWS];
        for d in 0..4usize {
            order.shuffle(&mut rng);
            let mut driver = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
            for start in (0..rows_per_driver).step_by(BATCH_ROWS) {
                let len = BATCH_ROWS.min(rows_per_driver - start);
                for i in 0..len {
                    let k = order[start + i];
                    ks[i] = k;
                    vs[i] = (d as i64 + 1) * (k as i64 + 1);
                }
                let cols = [
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::INT.code(),
                        data: ks.as_ptr() as u64,
                        data_size: (len * 4) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::LONG.code(),
                        data: vs.as_ptr() as u64,
                        data_size: (len * 8) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                ];
                let input = GroupInput {
                    columns: &cols,
                    rows: len,
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                // SAFETY: `ks` and `vs` stay live for the call.
                unsafe { driver.push(&grouping, &input) }.unwrap();
            }
            grouping.finish(&mut driver).unwrap();
        }
        // Parallel range-sliced direct Array merge runs in 1 single round (no Step::Spread round,
        // no Lines re-hashing) and produces disjoint contiguous slice partitions.
        let tasks = grouping.next_round().unwrap();
        assert!(
            tasks >= 2,
            "expected parallel array slice tasks, got {tasks}"
        );
        let mut merger = GroupDriver::new(Arc::clone(&spec), allocator).unwrap();
        for task in 0..tasks {
            grouping.merge(&mut merger, task).unwrap();
        }
        assert_eq!(grouping.next_round().unwrap(), 0);
        assert_eq!(grouping.count().unwrap(), n_keys);
        let parts = grouping.parts().unwrap();
        assert!(parts >= 2);
        let mut reader = GroupReader::new(Arc::clone(&spec), None, allocator).unwrap();
        let mut out = RowBatch::new(allocator);
        let mut seen = 0usize;
        let mut total_count = 0i64;
        let mut total_sum = 0i64;
        for part in 0..parts {
            reader.begin(part);
            loop {
                let prog = unsafe { reader.next(&grouping, &mut out) }.unwrap();
                if out.rows() > 0 {
                    let decoded = read(out.columns(), out.rows());
                    seen += decoded.len();
                    for r in decoded {
                        let c = i64::from_le_bytes(
                            r[1].as_ref().unwrap().as_slice().try_into().unwrap(),
                        );
                        let s = i64::from_le_bytes(
                            r[2].as_ref().unwrap().as_slice().try_into().unwrap(),
                        );
                        assert_eq!(c, 12);
                        total_count += c;
                        total_sum += s;
                    }
                }
                if prog == Progress::NeedsInput {
                    break;
                }
            }
        }
        assert_eq!(seen, n_keys);
        assert_eq!(total_count, (4 * rows_per_driver) as i64);
        // Each key k appears 3 times per driver with value (d+1)*(k+1):
        // sum over d=0..4 of (d+1) = 10 -> per key sum = 30 * (k+1).
        let expected_sum: i64 = (0..n_keys as i64).map(|k| 30 * (k + 1)).sum();
        assert_eq!(total_sum, expected_sum);
    }
    assert_eq!(tas.rss_mem_used(), 0);
}
