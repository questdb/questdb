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

//! SPLICE JOIN against its definition, time by time and key by key.

use super::*;
use crate::kernel::key_columns::{KeyPart, Translator};
use crate::kernel::row_store::RowBatch;
use crate::kernel::symbol_map::SymbolMap;
use crate::kernel::time::splice::ranges::{RangeDriver, Ranges, RangesParts, SideSource};
use crate::kernel::time::splice::store::{SpliceStore, SpliceStoreDriver, StoreSlices};
use crate::kernel::time::splice::{Side, SideParts};
use crate::kernel::BATCH_ROWS;
use std::collections::BTreeSet;
use std::ops::Range;

/// Two sides in time order. Each has its keys, the time, a LONG that tells the row, a
/// VARCHAR and a SYMBOL.
struct SpliceCase {
    keys: Vec<KeyPart>,
    sides: [Relation; 2],
    /// The columns of each side that the join returns, among them the number of the row.
    output: [Vec<u32>; 2],
    /// The most rows of a batch of a side.
    most: usize,
    /// A side whose source fails to read a row, and that row.
    fails_at: Option<(usize, usize)>,
}

impl SpliceCase {
    fn new(
        keys: &[SqlType],
        units: (SqlType, SqlType),
        rows: (usize, usize),
        values: u64,
        rng: &mut StdRng,
    ) -> Self {
        let mut side = |unit: SqlType, other: SqlType, rows: usize, id: i64| {
            let scale = if unit == NANO && other == MICRO {
                1_000
            } else {
                1
            };
            let gap = [0, 1, 3, 40][rng.random_range(0..4)];
            let mut own = vec![];
            for (at, time) in times(rows, gap, Shape::Ascending, rng)
                .into_iter()
                .enumerate()
            {
                let key = |&ty: &SqlType| value(ty, rng.random_range(0..values), true);
                let mut row: Row = keys.iter().map(key).collect();
                row.push(long(time * scale));
                row.push(long(at as i64));
                row.push(value(SqlType::VARCHAR, rng.random_range(0..40), false));
                row.push(value(SqlType::SYMBOL, rng.random_range(0..9), false));
                own.push(row);
            }
            let types = [unit, SqlType::LONG, SqlType::VARCHAR, SqlType::SYMBOL];
            Relation::new([keys, &types].concat(), own, id, rng)
        };
        let sides = [
            side(units.0, units.1, rows.0, 1),
            side(units.1, units.0, rows.1, 2),
        ];
        let mut part = |&ty: &SqlType| KeyPart { ty, is_null_equal: rng.random_range(0..4) > 0 };
        let parts = keys.iter().map(&mut part).collect();
        let output = [(); 2].map(|_| some_columns(keys.len() + 4, keys.len() as u32 + 1, rng));
        let most = [3, 200, BATCH_ROWS][rng.random_range(0..3)];
        Self { keys: parts, sides, output, most, fails_at: None }
    }

    fn time(&self, side: usize, row: usize) -> i64 {
        let [own, other] = [side, 1 - side].map(|side| self.sides[side].types[self.keys.len()]);
        fine(
            own,
            other,
            time_of(&self.sides[side].rows[row][self.keys.len()]),
        )
    }

    fn is_same_key(&self, left: usize, right: usize) -> bool {
        self.keys.iter().enumerate().all(|(at, key)| {
            let [own, other] = &self.sides;
            let (left, right) = (&own.rows[left][at], &other.rows[right][at]);
            is_same_value((own.types[at], other.types[at]), left, right)
                && (key.is_null_equal || !is_null(key.ty, left))
        })
    }

    /// The pairs of the join for the times before `end`.
    fn expected(&self, end: i64) -> Vec<Row> {
        // of each side the rows of each time
        let of = |side: usize, time: i64| -> Vec<usize> {
            let rows = 0..self.sides[side].rows.len();
            rows.filter(|&row| self.time(side, row) == time).collect()
        };
        let all = [0, 1].map(|side| (0..self.sides[side].rows.len()).map(move |row| (side, row)));
        let times: BTreeSet<i64> = all
            .into_iter()
            .flatten()
            .map(|(side, row)| self.time(side, row))
            .collect();
        let mut pairs = vec![];
        for time in times.into_iter().take_while(|&time| time < end) {
            let (left, right) = (of(0, time), of(1, time));
            // the left rows that a right one took
            let mut taken = vec![];
            for (at, &row) in right.iter().enumerate() {
                let mine: Vec<usize> = left
                    .iter()
                    .copied()
                    .filter(|&left| self.is_same_key(left, row))
                    .collect();
                // how many right rows of the key go before it
                let has_key = |&&other: &&usize| match mine.first() {
                    Some(&left) => self.is_same_key(left, other),
                    None => false,
                };
                let number = right[..at].iter().filter(has_key).count();
                let before = (0..self.sides[0].rows.len())
                    .rev()
                    .find(|&left| self.time(0, left) < time && self.is_same_key(left, row));
                let other = mine.get(number).or(mine.last()).copied().or(before);
                taken.extend(mine.get(number));
                pairs.push((other, Some(row)));
            }
            for row in left.into_iter().filter(|row| !taken.contains(row)) {
                let other = (0..self.sides[1].rows.len())
                    .rev()
                    .find(|&right| self.time(1, right) <= time && self.is_same_key(row, right));
                pairs.push((Some(row), other));
            }
        }
        let cells = |side: usize, row: Option<usize>| -> Row {
            let Relation { types, rows, .. } = &self.sides[side];
            let columns = self.output[side].iter().map(|&column| column as usize);
            columns
                .map(|column| match row {
                    Some(row) => rows[row][column].clone(),
                    None => null_of(types[column]),
                })
                .collect()
        };
        pairs
            .iter()
            .map(|&(left, right)| [cells(0, left), cells(1, right)].concat())
            .collect()
    }

    /// Cuts both sides at the same times into ranges, and returns the rows of each. A row without
    /// a time goes with the one before it.
    fn ranges(&self, count: usize, rng: &mut StdRng) -> [Vec<Range<usize>>; 2] {
        let time_column = self.keys.len();
        let times = [0, 1].map(|side| {
            let (mut last, rows) = (i64::MIN, &self.sides[side].rows);
            let time = |(at, row): (usize, &Row)| {
                last = if is_failed(&row[time_column]) {
                    last
                } else {
                    self.time(side, at)
                };
                last
            };
            rows.iter().enumerate().map(time).collect::<Vec<i64>>()
        });
        let all = times.concat();
        let mut borders: Vec<i64> = (1..count)
            .map(|_| match all.len() {
                0 => 0,
                len => all[rng.random_range(0..len)] + rng.random_range(0..2),
            })
            .collect();
        borders.sort();
        times.map(|times| {
            let ends = borders
                .iter()
                .map(|&border| times.partition_point(|&time| time < border))
                .chain([times.len()]);
            let mut first = 0;
            ends.map(|end| std::mem::replace(&mut first, end)..end)
                .collect()
        })
    }

    /// The join of some of the rows.
    fn part(&self, rng: &mut StdRng) -> Self {
        let [left, right] = &self.sides;
        Self {
            keys: self.keys.clone(),
            sides: [left.part(60, rng), right.part(61, rng)],
            output: self.output.clone(),
            most: self.most,
            fails_at: None,
        }
    }

    /// Returns the rows of the output, those of each task together, and whether the join ended
    /// with an error. They are in order for `is_ordered`.
    fn run(
        &self,
        way: SpliceWay,
        rng: &mut StdRng,
        tas: &TestAllocatorState,
    ) -> KernelResult<(Vec<Row>, bool)> {
        let allocator = &tas.allocator();
        self.join(&mut new_drivers(way, allocator), way, rng, allocator)
    }

    /// See [`SpliceCase::run`].
    fn join(
        &self,
        drivers: &mut [(RangeDriver, Outputs)],
        way: SpliceWay,
        rng: &mut StdRng,
        allocator: &QdbAllocator,
    ) -> KernelResult<(Vec<Row>, bool)> {
        let own: Vec<u32> = (0..self.keys.len() as u32).collect();
        let output = [0, 1].map(|side| typed_columns(&self.sides[side].types, &self.output[side]));
        let [left, right] = [0, 1].map(|side: usize| SideParts {
            output: &output[side],
            time: (own.len() as u32, self.sides[side].types[own.len()]),
            keys: &own,
        });
        let symbols: Vec<_> = own
            .iter()
            .map(|&key| self.sides[1].symbol_map(key))
            .collect();
        // SAFETY: the dictionaries last, and the translators outlive the join, which refers to them.
        let maps = symbols.iter().map(|desc| unsafe { SymbolMap::at(desc) });
        let translator = |map: Option<SymbolMap>| map.map(|map| Translator::new(map, allocator));
        let symbols: Vec<_> = maps
            .map(|map| map.map(translator))
            .collect::<KernelResult<_>>()?;
        let sources = if way.is_table {
            [
                SideSource::Table { time: own.len() as u32, symbols: None },
                SideSource::Table {
                    time: own.len() as u32,
                    symbols: Some(std::ptr::NonNull::from(&symbols[..])),
                },
            ]
        } else {
            [SideSource::Stream, SideSource::Stream]
        };
        let parts = RangesParts {
            keys: &self.keys,
            left,
            right,
            count: way.ranges,
            width: way.width,
            is_ordered: way.is_ordered,
            sources,
        };
        let join = Ranges::new(parts, allocator)?;
        let ranges = self.ranges(way.ranges, rng);
        let seed = rng.random::<u64>();
        let mut rows = vec![];
        loop {
            let tasks = join.next_round()?;
            if tasks == 0 {
                return Ok((rows, false));
            }
            let mut queue: Vec<usize> = (0..tasks).collect();
            queue.shuffle(rng);
            let queue = Mutex::new(queue);
            let returned: Vec<_> = (0..tasks).map(|_| Mutex::new((vec![], false))).collect();
            let inputs = drivers.iter_mut().collect();
            for_each_driver(inputs, way.way.has_threads, |_, (driver, outputs)| loop {
                let Some(task) = queue.lock().unwrap().pop() else {
                    return Ok(());
                };
                let rng = &mut StdRng::seed_from_u64(seed ^ task as u64);
                let result = self.run_task(&join, driver, outputs, task, &ranges, rng)?;
                *returned[task].lock().unwrap() = result;
            })?;
            for task in returned {
                let (own, is_failed) = task.into_inner().unwrap();
                rows.extend(own);
                if is_failed {
                    return Ok((rows, true));
                }
            }
        }
    }

    /// Runs a task, and returns its rows and whether it ended the join.
    fn run_task(
        &self,
        join: &Ranges,
        driver: &mut RangeDriver,
        outputs: &mut Outputs,
        task: usize,
        ranges: &[Vec<Range<usize>>; 2],
        rng: &mut StdRng,
    ) -> KernelResult<(Vec<Row>, bool)> {
        // SAFETY: each task runs once, and before the round ends.
        let range = unsafe { driver.begin(join, task) }?;
        let rows = |side: usize| range.map_or(0..0, |range| ranges[side][range].clone());
        let fails = |side| match self.fails_at {
            Some((own, row)) if own == side => Some(row).filter(|&row| row < rows(side).end),
            _ => None,
        };
        let mut batches = [0, 1].map(|side: usize| {
            let mut rows = rows(side);
            // a source reads no row behind the one that fails, nor one of a later range
            rows.end = fails(side).map_or(rows.end, |row| row.max(rows.start));
            cut(rows.len(), self.most, rng)
                .into_iter()
                .map(move |batch| rows.start + batch.start..rows.start + batch.end)
        });
        let wanted = [1, 1_000, usize::MAX][rng.random_range(0..3)];
        let mut rows = vec![];
        loop {
            let first = rows.len();
            let count = driver.begin_stage(join, wanted)?;
            for at in 0..count {
                // SAFETY: the dictionaries last, and the join has the texts.
                unsafe { driver.read(join, at, outputs.batch()) }?;
                let batch = outputs.take();
                assert!(!batch.is_empty());
                rows.extend(batch);
            }
            if count > 0 {
                assert!(driver.waits_for().is_none() || rows.len() - first >= wanted);
                continue;
            }
            // what the batches point at ends with the round
            outputs.end();
            let Some(side) = driver.waits_for() else {
                return Ok((rows, driver.failure().is_some()));
            };
            let at = side as usize;
            let Some(range) = batches[at].next() else {
                match fails(at) {
                    Some(_) => driver.fail(join, side)?,
                    None => driver.finish(join, side)?,
                }
                continue;
            };
            let batch = self.sides[at].batch(&self.sides[at].rows[range.clone()], rng);
            let lasting = vec![0; batch.descs.len()];
            // SAFETY: the batch is there for the call.
            unsafe { driver.push(join, side, &batch.descs, range.len(), &lasting) }?;
            batch.end();
        }
    }

    /// The row at which a side fails.
    fn failure(&self, side: usize) -> Option<usize> {
        let mut rows = self.sides[side].rows.iter();
        rows.position(|row| is_failed_row(row, 0..=self.keys.len() as u32))
    }

    /// Checks that the join is over at the row `row` of a side, which fails: the output has the
    /// pairs `expected`, and any other that it has is one of `all`, those of the join without
    /// the failure.
    fn check_failure(
        &self,
        side: usize,
        row: usize,
        expected: &[Row],
        all: &[Row],
        rng: &mut StdRng,
    ) {
        let tas = TestAllocatorState::new();
        let way = SpliceWay::any(rng);
        let what = format!("row {row} of side {side} fails, {way:?}");
        let (actual, is_failed) = self.run(way, rng, &tas).unwrap();
        assert_eq!(tas.rss_mem_used(), 0, "{what}");
        assert!(is_failed, "{what}");
        assert!(actual.iter().all(|row| all.contains(row)), "{what}");
        if !way.has_order() {
            // rows behind the failure may go out before it is known
            assert!(expected.iter().all(|row| actual.contains(row)), "{what}");
            return;
        }
        assert!(actual.len() >= expected.len(), "{what}");
        for (at, (actual, expected)) in actual.iter().zip(expected).enumerate() {
            assert_eq!(actual, expected, "{what}: row {at}");
        }
        // no pair has the row that failed, nor one behind it
        let number = |&column: &u32| column as usize == self.keys.len() + 1;
        let place = self.output[side].iter().position(number).unwrap();
        let mine = side * self.output[0].len() + place;
        let mut numbers = actual
            .iter()
            .filter(|pair| !is_failed_row(pair, [mine as u32]));
        assert!(
            numbers.all(|pair| time_of(&pair[mine]) < row as i64),
            "{what}"
        );
    }

    fn check(&self, rng: &mut StdRng) {
        self.check_way(SpliceWay::any(rng), rng);
    }

    fn check_way(&self, way: SpliceWay, rng: &mut StdRng) {
        let what = format!(
            "SPLICE of {:?}, {} and {} rows, {way:?}",
            self.sides[0].types,
            self.sides[0].rows.len(),
            self.sides[1].rows.len()
        );
        println!("{what}");
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let mut drivers = new_drivers(way, allocator);
        if rng.random() {
            let former = self.part(rng);
            let own = TestAllocatorState::new();
            let run = former.join(&mut drivers, way, rng, &own.allocator());
            run.unwrap();
            let drivers = drivers.iter_mut();
            drivers.for_each(|(driver, _)| renew(driver, rng));
            assert_eq!(
                own.rss_mem_used(),
                0,
                "{what}: memory of the last execution kept"
            );
        }
        let (mut actual, is_failed) = self.join(&mut drivers, way, rng, allocator).unwrap();
        drop(drivers);
        assert_eq!(tas.rss_mem_used(), 0, "{what}: memory left behind");
        let mut expected = self.expected(i64::MAX);
        if !way.has_order() {
            actual.sort();
            expected.sort();
        }
        assert_eq!(actual.len(), expected.len(), "{what}");
        for (at, (actual, expected)) in actual.iter().zip(&expected).enumerate() {
            assert_eq!(actual, expected, "{what}: row {at}");
        }
        assert!(!is_failed, "{what}");
    }
}

fn new_drivers(way: SpliceWay, allocator: &QdbAllocator) -> Vec<(RangeDriver, Outputs)> {
    let new = |_| (RangeDriver::new(allocator), Outputs::new(allocator));
    (0..way.way.drivers).map(new).collect()
}

/// How a test splices.
#[derive(Copy, Clone, Debug)]
struct SpliceWay {
    way: Way,
    ranges: usize,
    /// How many ranges the drivers sweep at once.
    width: usize,
    is_ordered: bool,
    /// Whether the keys of the left side translate to those of the right one, as in a table.
    is_table: bool,
}

impl SpliceWay {
    fn any(rng: &mut StdRng) -> Self {
        let ranges = [1, 2, 5, 30][rng.random_range(0..4)];
        Self {
            way: Way::any(rng),
            ranges,
            width: rng.random_range(1..=8),
            is_ordered: rng.random(),
            is_table: ranges > 1 || rng.random(),
        }
    }

    /// One range on one thread.
    fn single() -> Self {
        let way = Way { drivers: 1, has_threads: false, expected_rows: 0 };
        Self {
            way,
            ranges: 1,
            width: 1,
            is_ordered: false,
            is_table: false,
        }
    }

    /// Whether the output has the order of time.
    fn has_order(&self) -> bool {
        self.is_ordered || self.ranges == 1
    }
}

#[test]
fn a_side_is_numbered_as_the_output_has_it() {
    assert_eq!([Side::Left as usize, Side::Right as usize], [0, 1]);
}

#[test]
fn every_key_type_splices() {
    let rng = &mut rng();
    for ty in KEY_TYPES {
        for values in [2, 60] {
            SpliceCase::new(&[ty], SAME_UNIT, (300, 250), values, rng).check(rng);
        }
    }
    let (symbol, text, int) = (SqlType::SYMBOL, SqlType::VARCHAR, SqlType::INT);
    for keys in [&[symbol, symbol][..], &[text, int], &[int, SqlType::SHORT]] {
        SpliceCase::new(keys, SAME_UNIT, (300, 350), 3, rng).check(rng);
    }
}

#[test]
fn keys_of_two_precisions_splice() {
    let rng = &mut rng();
    for keys in KEYS_OF_MICROS {
        for nanos in [0, 1] {
            let mut case = SpliceCase::new(keys, SAME_UNIT, (300, 350), 2, rng);
            let [left, right] = &mut case.sides;
            mix_key_precisions([left, right], nanos, 6, rng);
            case.check(rng);
        }
    }
}

#[test]
fn sides_of_any_size_and_precision_splice() {
    let rng = &mut rng();
    let units = [(MICRO, MICRO), (MICRO, NANO), (NANO, MICRO), (NANO, NANO)];
    for rows in [
        (0, 0),
        (5, 0),
        (0, 5),
        (1, 1),
        (400, 7),
        (7, 400),
        (500, 500),
    ] {
        for units in units {
            for keys in [&[][..], &[SqlType::SYMBOL]] {
                SpliceCase::new(keys, units, rows, 4, rng).check(rng);
            }
        }
    }
}

#[test]
fn keys_that_few_or_all_ranges_have_splice() {
    let rng = &mut rng();
    let keys = &[SqlType::INT][..];
    // more keys than one thread links, and many ranges between two rows of a key
    for (keys, values, rows) in [
        (keys, 4_000, (3_000, 3_000)),
        (keys, 100, (2_000, 100)),
        (&[SqlType::VARCHAR, SqlType::SYMBOL], 60, (3_000, 2_000)),
        (&[], 1, (2_000, 2_000)),
    ] {
        for is_ordered in [false, true] {
            let mut case = SpliceCase::new(keys, SAME_UNIT, rows, values, rng);
            for _ in 0..20 {
                let (side, number) = (rng.random_range(0..2), rng.random::<u32>() as usize);
                let row = number % case.sides[side].rows.len();
                case.sides[side].rows[row][keys.len() + 2] = failed(row as i32);
            }
            let way = SpliceWay {
                ranges: 40,
                width: 6,
                is_ordered,
                is_table: true,
                ..SpliceWay::any(rng)
            };
            case.check_way(way, rng);
        }
    }
}

#[test]
fn a_side_that_fails_ends_the_join_there() {
    let rng = &mut rng();
    for keys in [
        &[][..],
        &[SqlType::INT],
        &[SqlType::VARCHAR, SqlType::SYMBOL],
    ] {
        for _ in 0..20 {
            let mut case = SpliceCase::new(keys, SAME_UNIT, (200, 200), 4, rng);
            // the errors of other columns go to the rows that have them
            for _ in 0..30 {
                let (side, row) = (rng.random_range(0..2), rng.random_range(0..200));
                let column = keys.len() + rng.random_range(1..4);
                case.sides[side].rows[row][column] = failed(row as i32);
            }
            case.check(rng);
            let all = case.expected(i64::MAX);
            let (side, row) = (rng.random_range(0..2), rng.random_range(0..200usize));
            // all pairs before the time of the row, or of the one before it if it has none
            let before = |case: &SpliceCase, row: Option<usize>| {
                case.expected(row.map_or(i64::MIN, |row| case.time(side, row)))
            };
            let expected = before(&case, row.checked_sub(1));
            case.fails_at = Some((side, row));
            case.check_failure(side, row, &expected, &all, rng);
            case.fails_at = None;
            let column = rng.random_range(0..=keys.len());
            let has_time = column < keys.len();
            let expected = before(
                &case,
                if has_time {
                    Some(row)
                } else {
                    row.checked_sub(1)
                },
            );
            case.sides[side].rows[row][column] = failed(row as i32);
            assert_eq!(case.failure(side), Some(row));
            case.check_failure(side, row, &expected, &all, rng);
        }
    }
}

#[test]
fn later_batches_take_no_memory() {
    let rng = &mut rng();
    for (has_texts, has_ranges) in [(false, false), (true, false), (false, true), (true, true)] {
        let what = format!("texts: {has_texts}, ranges: {has_ranges}");
        check_later_batches(&what, |batches, tas| {
            let rows = (batches * 200, batches * 200);
            let mut case = SpliceCase::new(&[SqlType::INT], SAME_UNIT, rows, 40, rng);
            // the number of the row, and the text
            let columns = if has_texts { vec![2, 3] } else { vec![2] };
            case.output = [columns.clone(), columns];
            case.most = 200;
            for side in &mut case.sides {
                for (at, row) in side.rows.iter_mut().enumerate() {
                    row[1] = long(at as i64);
                }
            }
            let mut way = SpliceWay::single();
            if has_ranges {
                // each place has had some ranges among the first batches
                way = SpliceWay {
                    ranges: batches / 2,
                    width: 2,
                    is_table: true,
                    ..way
                };
            }
            let (_, is_failed) = case.run(way, rng, tas).unwrap();
            assert!(!is_failed);
        });
    }
}

#[test]
fn a_breach_of_the_memory_limit_leaves_nothing_behind() {
    let seed = crate::kernel::test_seed();
    let rng = &mut StdRng::seed_from_u64(seed);
    let keys = [SqlType::SYMBOL, SqlType::VARCHAR];
    let case = SpliceCase::new(&keys, SAME_UNIT, (300, 300), 5, rng);
    let single = SpliceWay::single();
    let ranges = SpliceWay { ranges: 7, width: 3, is_table: true, ..single };
    for way in [single, ranges] {
        breach_everywhere(|tas| {
            // every run does the same
            case.run(way, &mut StdRng::seed_from_u64(seed + 1), tas)
                .map(|_| ())
        });
    }
}

#[test]
fn adaptive_partitioning_covers_zero_few_medium_and_many_keys() {
    let rng = &mut rng();
    // Under #[cfg(test)], FEW_KEYS = 64 and INLINE_LIST_KEYS = 128.
    // Exercise:
    //  1) few keys (<= 64 total across Round 0 -> 1 partition, inline link)
    //  2) medium keys (> 64, <= 128 -> multi-partition, inline list)
    //  3) many keys (> 128 -> Task::List round + parallel Task::Link round)
    for (keys_count, rows, ranges_count, width) in [
        (8u64, 300usize, 6usize, 2usize),
        (30, 600, 8, 3),
        (250, 1_200, 8, 4),
    ] {
        for is_ordered in [false, true] {
            let mut case =
                SpliceCase::new(&[SqlType::INT], SAME_UNIT, (rows, rows), keys_count, rng);
            case.most = 128;
            let way = SpliceWay {
                ranges: ranges_count,
                width,
                is_ordered,
                is_table: true,
                ..SpliceWay::single()
            };
            case.check_way(way, rng);
        }
    }
    // Leading empty ranges in Round 0: all rows lie in later timestamps so Round 0 sees 0 keys
    // and defers adaptive partitioning selection to the first round with keys.
    let mut case = SpliceCase::new(&[SqlType::INT], SAME_UNIT, (400, 400), 150, rng);
    case.most = 128;
    for side in &mut case.sides {
        for (at, row) in side.rows.iter_mut().enumerate() {
            // First 2 rows at time 0..1, rest far later, forcing sparse/empty ranges between them.
            let ts = if at < 2 { 0 } else { 10_000 + at as i64 };
            row[1] = long(ts);
        }
    }
    let way = SpliceWay {
        ranges: 10,
        width: 2,
        is_ordered: true,
        is_table: true,
        ..SpliceWay::single()
    };
    case.check_way(way, rng);
}

#[test]
fn steady_state_rounds_do_not_allocate() {
    let seed = crate::kernel::test_seed();
    for (is_ordered, has_texts) in [(false, false), (true, false), (false, true), (true, true)] {
        let rng = &mut StdRng::seed_from_u64(seed);
        const RANGES: usize = 28;
        const WIDTH: usize = 2;
        const PER_RANGE: usize = 400;
        const BATCH: usize = 200;
        const TOTAL: usize = RANGES * PER_RANGE;
        let mut case = SpliceCase::new(&[SqlType::INT], SAME_UNIT, (TOTAL, TOTAL), 200, rng);
        let cols = if has_texts { vec![2, 3] } else { vec![2] };
        case.output = [cols.clone(), cols];
        for (side_idx, side) in case.sides.iter_mut().enumerate() {
            for (at, row) in side.rows.iter_mut().enumerate() {
                row[0] = value(SqlType::INT, (at % 200) as u64 + 1, false);
                // Interleave left (even) and right (odd) timestamps so every range after range 0
                // generates waiting pairs that exercise Link + Read every round.
                row[1] = long((at * 2 + side_idx) as i64);
                // Fixed-length ASCII text so steady-state rounds need no Arena growth.
                row[3] = Some(format!("txt-{:04}", at % 200).into_bytes());
            }
        }
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let out_tas = TestAllocatorState::new();
        let out_alloc = &out_tas.allocator();

        let own = [0u32];
        let output = [0, 1].map(|side| typed_columns(&case.sides[side].types, &case.output[side]));
        let [left, right] = [0, 1].map(|side: usize| SideParts {
            output: &output[side],
            time: (1, case.sides[side].types[1]),
            keys: &own,
        });
        let empty_syms: &[Option<Translator<SymbolMap>>] = &[];
        let sources = [
            SideSource::Table { time: 1, symbols: None },
            SideSource::Table {
                time: 1,
                symbols: Some(std::ptr::NonNull::from(empty_syms)),
            },
        ];
        let parts = RangesParts {
            keys: &case.keys,
            left,
            right,
            count: RANGES,
            width: WIDTH,
            is_ordered,
            sources,
        };
        let join = Ranges::new(parts, allocator).unwrap();
        let mut driver = RangeDriver::new(allocator);
        let mut out_batch = RowBatch::new(out_alloc);
        let uniform_ranges: [Vec<Range<usize>>; 2] = [0, 1].map(|_| {
            (0..RANGES)
                .map(|r| r * PER_RANGE..(r + 1) * PER_RANGE)
                .collect()
        });

        // Rounds 0..7 warm up both PerDriver<Range> sets, Partitions, and Task::Read; with
        // copied texts, Rounds 8..13 also warm the second ping-pong Arena (`next_texts`) in
        // `LastRows::end_move`. Every round afterward must make zero native allocations.
        let warmup_round = if has_texts { 14 } else { 8 };
        let mut round = 0usize;
        let mut warmup_allocs = 0usize;
        let mut emitted = 0usize;
        loop {
            let tasks = join.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            if round == warmup_round {
                warmup_allocs = tas.malloc_count() + tas.realloc_count();
            }
            for task in 0..tasks {
                let range = unsafe { driver.begin(&join, task) }.unwrap();
                let mut cursors = [0usize; 2];
                let bounds = [0, 1].map(|s| range.map_or(0..0, |r| uniform_ranges[s][r].clone()));
                loop {
                    let count = driver.begin_stage(&join, 1).unwrap();
                    for at in 0..count {
                        out_batch.clear();
                        unsafe { driver.read(&join, at, &mut out_batch) }.unwrap();
                        emitted += out_batch.rows();
                        out_batch.clear();
                    }
                    if count > 0 {
                        continue;
                    }
                    let Some(side) = driver.waits_for() else {
                        break;
                    };
                    let s = side as usize;
                    let start = bounds[s].start + cursors[s];
                    if start >= bounds[s].end {
                        driver.finish(&join, side).unwrap();
                        continue;
                    }
                    let end = (start + BATCH).min(bounds[s].end);
                    cursors[s] += end - start;
                    let batch_rng = &mut StdRng::seed_from_u64(seed);
                    let batch = case.sides[s].batch(&case.sides[s].rows[start..end], batch_rng);
                    let lasting = vec![0u8; batch.descs.len()];
                    unsafe { driver.push(&join, side, &batch.descs, end - start, &lasting) }
                        .unwrap();
                    batch.end();
                }
            }
            round += 1;
        }
        assert!(
            round >= warmup_round + 12,
            "expected >= 12 steady-state rounds, got {round} (warmup={warmup_round})"
        );
        let end_allocs = tas.malloc_count() + tas.realloc_count();
        assert_eq!(emitted, 2 * TOTAL);
        assert_eq!(
            end_allocs, warmup_allocs,
            "is_ordered={is_ordered}, has_texts={has_texts}: steady-state rounds allocated {} times (warmup={warmup_allocs}, end={end_allocs})",
            end_allocs - warmup_allocs
        );
        drop((out_batch, driver, join));
        assert_eq!(tas.rss_mem_used(), 0);
        assert_eq!(out_tas.rss_mem_used(), 0);
    }
}

#[test]
fn sparse_round_upgrades_partitioning_and_handles_nulls_and_faults() {
    // Covers M2 & Test #7 (Rust):
    // 1) Sparse Round 0 (<= FEW_KEYS, with VARCHAR payloads AND cell errors) followed by
    //    high-cardinality Rounds 1..N (> FEW_KEYS) upgrades from 1 partition to > 1 partitions,
    //    preserving Round 0's keys, last rows, texts, and cell errors across the reshard.
    let seed = crate::kernel::test_seed();
    for is_ordered in [false, true] {
        let rng = &mut StdRng::seed_from_u64(seed);
        let mut case = SpliceCase::new(&[SqlType::VARCHAR], SAME_UNIT, (1_200, 1_200), 400, rng);
        case.most = 128;
        for (side_idx, side) in case.sides.iter_mut().enumerate() {
            for (at, row) in side.rows.iter_mut().enumerate() {
                if at < 120 {
                    // Sparse Round 0: only 4 distinct keys (<= FEW_KEYS = 64 in cfg(test)).
                    let k = at % 4;
                    row[0] = Some(format!("sparse-key-{k}").into_bytes());
                    row[3] = Some(format!("round0-payload-s{side_idx}-{at}").into_bytes());
                } else if at < 960 {
                    // Dense Rounds 1..3: 350 distinct keys (> FEW_KEYS & > INLINE_LIST_KEYS)
                    // plus re-references to the 4 sparse Round 0 keys to verify reshard carried
                    // their last rows and VARCHAR payloads cleanly.
                    let k = if at % 30 == 0 {
                        format!("sparse-key-{}", (at / 30) % 4)
                    } else {
                        format!("dense-key-{:04}", at % 350)
                    };
                    row[0] = Some(k.into_bytes());
                    row[3] = Some(format!("dense-payload-s{side_idx}-{at}").into_bytes());
                } else {
                    // Final round: back to the original 4 sparse keys.
                    row[0] = Some(format!("sparse-key-{}", at % 4).into_bytes());
                    row[3] = Some(format!("tail-payload-s{side_idx}-{at}").into_bytes());
                }
                row[1] = long((at * 2 + side_idx) as i64);
            }
        }
        let way = SpliceWay {
            ranges: 10,
            width: 2,
            is_ordered,
            is_table: true,
            ..SpliceWay::single()
        };
        case.check_way(way, rng);
    }

    // 2) All-NULL keys in Round 0 followed by non-NULL keys in Rounds 1..N (both ordered & unordered).
    for is_ordered in [false, true] {
        let rng = &mut StdRng::seed_from_u64(seed + 1);
        let mut case = SpliceCase::new(&[SqlType::INT], SAME_UNIT, (800, 800), 200, rng);
        case.most = 128;
        for (side_idx, side) in case.sides.iter_mut().enumerate() {
            for (at, row) in side.rows.iter_mut().enumerate() {
                row[0] = if at < 200 {
                    null_of(SqlType::INT)
                } else {
                    value(SqlType::INT, (at % 200) as u64 + 1, false)
                };
                row[1] = long((at * 2 + side_idx) as i64);
            }
        }
        let way = SpliceWay {
            ranges: 8,
            width: 2,
            is_ordered,
            is_table: true,
            ..SpliceWay::single()
        };
        case.check_way(way, rng);
    }

    // 3) OOM fault injection across sparse -> dense upgrade, Task::List, and Task::Link leaves 0 leaks.
    let rng = &mut StdRng::seed_from_u64(seed + 2);
    let mut case = SpliceCase::new(&[SqlType::VARCHAR], SAME_UNIT, (600, 600), 200, rng);
    case.most = 128;
    for (side_idx, side) in case.sides.iter_mut().enumerate() {
        for (at, row) in side.rows.iter_mut().enumerate() {
            row[0] = if at < 150 {
                Some(format!("sp-{}", at % 3).into_bytes())
            } else {
                Some(format!("dn-{}", at % 200).into_bytes())
            };
            row[1] = long((at * 2 + side_idx) as i64);
        }
    }
    let way = SpliceWay {
        ranges: 6,
        width: 2,
        is_ordered: true,
        is_table: true,
        ..SpliceWay::single()
    };
    breach_everywhere(|tas| {
        let rng = &mut StdRng::seed_from_u64(seed + 3);
        case.run(way, rng, tas).map(|_| ())
    });

    // 4) Explicitly assert that Ranges::partition_count() starts at 1 on sparse Round 0 and
    //    upgrades to > 1 on dense Round 1.
    let rng = &mut StdRng::seed_from_u64(seed + 4);
    const RANGES: usize = 6;
    const PER: usize = 200;
    const TOTAL: usize = RANGES * PER;
    let mut up_case = SpliceCase::new(&[SqlType::INT], SAME_UNIT, (TOTAL, TOTAL), 250, rng);
    for (side_idx, side) in up_case.sides.iter_mut().enumerate() {
        for (at, row) in side.rows.iter_mut().enumerate() {
            // Ranges 0..2 (first round, width=2): only 4 keys (<= FEW_KEYS = 64 -> parts = 1).
            // Ranges 2..6 (later rounds): 250 keys (> FEW_KEYS -> upgrades to parts > 1).
            let key = if at < 2 * PER { at % 4 } else { at % 250 } as u64 + 1;
            row[0] = value(SqlType::INT, key, false);
            row[1] = long((at * 2 + side_idx) as i64);
        }
    }
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let own = [0u32];
    let output = [0, 1].map(|s| typed_columns(&up_case.sides[s].types, &up_case.output[s]));
    let [left, right] = [0, 1].map(|s: usize| SideParts {
        output: &output[s],
        time: (1, up_case.sides[s].types[1]),
        keys: &own,
    });
    let empty_syms: &[Option<Translator<SymbolMap>>] = &[];
    let parts = RangesParts {
        keys: &up_case.keys,
        left,
        right,
        count: RANGES,
        width: 2,
        is_ordered: true,
        sources: [
            SideSource::Table { time: 1, symbols: None },
            SideSource::Table {
                time: 1,
                symbols: Some(std::ptr::NonNull::from(empty_syms)),
            },
        ],
    };
    let join = Ranges::new(parts, allocator).unwrap();
    let mut driver = RangeDriver::new(allocator);
    let mut out_batch = RowBatch::new(allocator);
    let mut saw_one = false;
    let mut saw_upgraded = false;
    loop {
        let tasks = join.next_round().unwrap();
        if let Some(p) = join.partition_count() {
            if p == 1 {
                saw_one = true;
            } else if p > 1 {
                saw_upgraded = true;
            }
        }
        if tasks == 0 {
            break;
        }
        for task in 0..tasks {
            let range = unsafe { driver.begin(&join, task) }.unwrap();
            let bounds = range
                .map(|r| [r * PER..(r + 1) * PER, r * PER..(r + 1) * PER])
                .unwrap_or([0..0, 0..0]);
            let mut cursors = [0usize; 2];
            loop {
                let count = driver.begin_stage(&join, 1).unwrap();
                for at in 0..count {
                    out_batch.clear();
                    unsafe { driver.read(&join, at, &mut out_batch) }.unwrap();
                }
                if count > 0 {
                    continue;
                }
                let Some(side) = driver.waits_for() else {
                    break;
                };
                let s = side as usize;
                let start = bounds[s].start + cursors[s];
                if start >= bounds[s].end {
                    driver.finish(&join, side).unwrap();
                    continue;
                }
                let end = (start + 100).min(bounds[s].end);
                cursors[s] += end - start;
                let batch_rng = &mut StdRng::seed_from_u64(seed + 5);
                let batch = up_case.sides[s].batch(&up_case.sides[s].rows[start..end], batch_rng);
                let lasting = vec![0u8; batch.descs.len()];
                unsafe { driver.push(&join, side, &batch.descs, end - start, &lasting) }.unwrap();
                batch.end();
            }
        }
    }
    assert!(saw_one, "expected sparse Round 0 to start with 1 partition");
    assert!(
        saw_upgraded,
        "expected dense Round 1 to upgrade partitioning from 1 to > 1"
    );
    drop((out_batch, driver, join));
    assert_eq!(tas.rss_mem_used(), 0);
}

// ---- SpliceStore, StoreSlices, and SideSource tests ----

/// Builds a finalized [`SpliceStore`] from `relation`, splitting rows across `morsels` morsel
/// ordinals pushed across `driver_count` drivers in shuffled morsel order.
fn build_splice_store(
    relation: &Relation,
    stored_cols: &[u32],
    time_col: u32,
    morsels: usize,
    driver_count: usize,
    rng: &mut StdRng,
    allocator: &QdbAllocator,
) -> KernelResult<SpliceStore> {
    let typed: Vec<(u32, SqlType)> = stored_cols
        .iter()
        .map(|&col| (col, relation.types[col as usize]))
        .collect();
    let time = (time_col, relation.types[time_col as usize]);
    let mut store = SpliceStore::new(&typed, time, relation.types.len(), allocator)?;
    let mut drivers: Vec<SpliceStoreDriver> = (0..driver_count.max(1))
        .map(|_| SpliceStoreDriver::new(&store, allocator))
        .collect::<KernelResult<_>>()?;
    let total = relation.rows.len();
    let morsels = morsels.max(1);
    let mut order: Vec<usize> = (0..morsels).collect();
    order.shuffle(rng);
    for (idx, morsel) in order.into_iter().enumerate() {
        let start = morsel * total / morsels;
        let end = (morsel + 1) * total / morsels;
        let driver_idx = idx % drivers.len();
        let driver = &mut drivers[driver_idx];
        // Push an occasional 0-row batch to ensure empty batches never create empty chunks.
        if morsel % 3 == 0 {
            let empty = relation.batch(&[], rng);
            unsafe { driver.push(&store, morsel as u64, &empty.descs, 0) }?;
            empty.end();
        }
        let mut cursor = start;
        while cursor < end {
            let take = rng.random_range(1..=100).min(end - cursor);
            let batch = relation.batch(&relation.rows[cursor..cursor + take], rng);
            // SAFETY: `batch.descs` describes `take` readable rows for the duration of `push`.
            unsafe { driver.push(&store, morsel as u64, &batch.descs, take) }?;
            batch.end();
            cursor += take;
        }
    }
    for driver in &mut drivers {
        store.finish(driver)?;
    }
    store.finalize(&[])?;
    Ok(store)
}

/// Computes range borders in the finer time unit for `case` (snapping mixed precision to whole
/// microseconds exactly as Java `TimeRanges` does) and returns `(from_exclusive, to_inclusive)`
/// per side for each range `0..count`.
fn compute_time_borders(
    case: &SpliceCase,
    count: usize,
    extra_borders: &[i64],
    rng: &mut StdRng,
) -> Vec<[(i64, i64); 2]> {
    if count <= 1 {
        return vec![[(i64::MIN, i64::MAX), (i64::MIN, i64::MAX)]];
    }
    let time_col = case.keys.len();
    let units = [case.sides[0].types[time_col], case.sides[1].types[time_col]];
    let is_mixed = units[0] != units[1];
    let scales: [i64; 2] = [0, 1].map(|s| {
        if is_mixed && units[s] == MICRO {
            1_000
        } else {
            1
        }
    });
    let snap = |b: i64| -> i64 {
        if !is_mixed || b == i64::MAX {
            return b;
        }
        let rem = b.rem_euclid(1_000);
        if rem == 0 {
            b
        } else {
            let add = 1_000 - rem;
            if b > i64::MAX - add {
                i64::MAX
            } else {
                b + add
            }
        }
    };
    let mut all_fine = Vec::new();
    for s in 0..2 {
        for r in 0..case.sides[s].rows.len() {
            if !is_failed(&case.sides[s].rows[r][time_col]) {
                all_fine.push(case.time(s, r));
            }
        }
    }
    let mut borders: Vec<i64> = extra_borders
        .iter()
        .map(|&b| snap(b.max(i64::MIN + 1)))
        .collect();
    while borders.len() < count - 1 {
        let raw = if all_fine.is_empty() {
            0
        } else {
            all_fine[rng.random_range(0..all_fine.len())]
        };
        borders.push(snap(raw.max(i64::MIN + 1)));
    }
    borders.sort();
    borders.truncate(count - 1);
    let before = |side: usize, border: i64| -> i64 { (border - 1).div_euclid(scales[side]) };
    let mut out = Vec::with_capacity(count);
    for r in 0..count {
        let pair = [0, 1].map(|s| {
            let from = if r > 0 {
                before(s, borders[r - 1])
            } else {
                i64::MIN
            };
            let to = if r < count - 1 {
                before(s, borders[r])
            } else {
                i64::MAX
            };
            (from, to)
        });
        out.push(pair);
    }
    out
}

/// Runs `Ranges` with arbitrary `[is_store; 2]` sides (`true` = `SideSource::Store` pulled via
/// `RangeDriver::push_from_store`, `false` = `SideSource::Table` pushed from the exact time range)
/// and returns all emitted rows.
#[allow(clippy::too_many_arguments)]
fn run_ranges_with_stores(
    case: &SpliceCase,
    is_store: [bool; 2],
    range_count: usize,
    width: usize,
    is_ordered: bool,
    driver_count: usize,
    has_threads: bool,
    extra_borders: &[i64],
    rng: &mut StdRng,
    allocator: &QdbAllocator,
) -> KernelResult<Vec<Row>> {
    let time_col = case.keys.len() as u32;
    let own: Vec<u32> = (0..time_col).collect();
    let output = [0, 1].map(|s| typed_columns(&case.sides[s].types, &case.output[s]));
    let [left_parts, right_parts] = [0, 1].map(|s| SideParts {
        output: &output[s],
        time: (time_col, case.sides[s].types[time_col as usize]),
        keys: &own,
    });
    let mut stores: [Option<SpliceStore>; 2] = [None, None];
    for s in 0..2 {
        if is_store[s] {
            let mut cols: Vec<u32> = own.clone();
            cols.push(time_col);
            cols.extend_from_slice(&case.output[s]);
            stores[s] = Some(build_splice_store(
                &case.sides[s],
                &cols,
                time_col,
                11,
                driver_count,
                rng,
                allocator,
            )?);
        }
    }
    let sources = [0, 1].map(|s| match &stores[s] {
        Some(store) => SideSource::Store(std::ptr::from_ref(store)),
        None => SideSource::Table { time: time_col, symbols: None },
    });
    let parts = RangesParts {
        keys: &case.keys,
        left: left_parts,
        right: right_parts,
        count: range_count,
        width,
        is_ordered,
        sources,
    };
    let join = Ranges::new(parts, allocator)?;
    let bounds = compute_time_borders(case, range_count, extra_borders, rng);

    // Precompute row slices for non-store (Table) sides using the exact same `(from, to]` rules.
    let table_slices: [Vec<Range<usize>>; 2] = [0, 1].map(|s| {
        let times: Vec<i64> = case.sides[s]
            .rows
            .iter()
            .map(|row| time_of(&row[time_col as usize]))
            .collect();
        bounds
            .iter()
            .enumerate()
            .map(|(r, pair)| {
                let (from, to) = pair[s];
                let start = if r == 0 {
                    0
                } else {
                    times.partition_point(|&t| t <= from)
                };
                let end = times.partition_point(|&t| t <= to);
                start..end.max(start)
            })
            .collect()
    });

    let mut drivers: Vec<(RangeDriver, Outputs)> = (0..driver_count.max(1))
        .map(|_| (RangeDriver::new(allocator), Outputs::new(allocator)))
        .collect();
    let seed = rng.random::<u64>();
    let mut rows = Vec::new();
    loop {
        let tasks = join.next_round()?;
        if tasks == 0 {
            return Ok(rows);
        }
        let mut queue: Vec<usize> = (0..tasks).collect();
        queue.shuffle(rng);
        let queue = Mutex::new(queue);
        let returned: Vec<Mutex<Vec<Row>>> = (0..tasks).map(|_| Mutex::new(vec![])).collect();
        let inputs = drivers.iter_mut().collect();
        for_each_driver(inputs, has_threads, |_, (driver, outputs)| loop {
            let Some(task) = queue.lock().unwrap().pop() else {
                return Ok(());
            };
            let task_rng = &mut StdRng::seed_from_u64(seed ^ task as u64);
            let range = unsafe { driver.begin(&join, task) }?;
            let mut table_cursors = [0usize; 2];
            if let Some(r) = range {
                driver.begin_rows(&join, bounds[r], r == 0)?;
            }
            let mut out = Vec::new();
            loop {
                let count = driver.begin_stage(&join, 1)?;
                for at in 0..count {
                    unsafe { driver.read(&join, at, outputs.batch()) }?;
                    out.extend(outputs.take());
                }
                if count > 0 {
                    continue;
                }
                outputs.end();
                let Some(side) = driver.waits_for() else {
                    break;
                };
                let s = side as usize;
                if is_store[s] {
                    driver.push_from_store(&join, side)?;
                } else {
                    let r = range.unwrap();
                    let slice = &table_slices[s][r];
                    let start = slice.start + table_cursors[s];
                    if start >= slice.end {
                        driver.finish(&join, side)?;
                    } else {
                        let take = task_rng.random_range(1..=128).min(slice.end - start);
                        table_cursors[s] += take;
                        let batch =
                            case.sides[s].batch(&case.sides[s].rows[start..start + take], task_rng);
                        let lasting = vec![0u8; batch.descs.len()];
                        unsafe { driver.push(&join, side, &batch.descs, take, &lasting) }?;
                        batch.end();
                    }
                }
            }
            *returned[task].lock().unwrap() = out;
        })?;
        for task in returned {
            rows.extend(task.into_inner().unwrap());
        }
    }
}

#[test]
fn splice_store_multi_driver_morsel_ordering_and_time_at_row() {
    let rng = &mut rng();
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    let mut own = Vec::new();
    for i in 0..1_500i64 {
        // Monotonic timestamps with runs of ties.
        let ts = (i / 7) * 10 - 500;
        own.push(vec![
            long(ts),
            long(i),
            value(SqlType::VARCHAR, (i % 50) as u64, false),
            value(SqlType::SYMBOL, (i % 13) as u64, false),
        ]);
    }
    let relation = Relation::new(
        vec![MICRO, SqlType::LONG, SqlType::VARCHAR, SqlType::SYMBOL],
        own,
        10,
        rng,
    );
    let store = build_splice_store(&relation, &[0, 1, 2, 3], 0, 17, 4, rng, allocator).unwrap();
    assert_eq!(store.total_rows(), 1_500);
    assert!(store.chunk_count() > 1);
    for i in 0..1_500u64 {
        let expected_ts = ((i as i64) / 7) * 10 - 500;
        assert_eq!(store.time_at_row(i).unwrap(), expected_ts, "row {i}");
    }
    assert!(store.time_at_row(1_500).is_err());

    // Non-monotonic timestamp within a batch and across morsels must return a query error on finalize.
    let mut bad_store =
        SpliceStore::new(&[(0, MICRO), (1, SqlType::LONG)], (0, MICRO), 2, allocator).unwrap();
    let mut bad_driver = SpliceStoreDriver::new(&bad_store, allocator).unwrap();
    let bad_rel = Relation::new(
        vec![MICRO, SqlType::LONG],
        vec![vec![long(100), long(0)], vec![long(99), long(1)]],
        11,
        rng,
    );
    let b = bad_rel.batch(&bad_rel.rows, rng);
    unsafe { bad_driver.push(&bad_store, 0, &b.descs, 2) }.unwrap();
    b.end();
    bad_store.finish(&mut bad_driver).unwrap();
    assert!(bad_store
        .finalize(&[])
        .unwrap_err()
        .to_string()
        .contains("ascending timestamp order"));
    drop((bad_driver, bad_store));

    // Cross-morsel out-of-order timestamps must be rejected by `finalize`.
    let mut cross_store =
        SpliceStore::new(&[(0, MICRO), (1, SqlType::LONG)], (0, MICRO), 2, allocator).unwrap();
    let mut d = SpliceStoreDriver::new(&cross_store, allocator).unwrap();
    let r0 = Relation::new(
        vec![MICRO, SqlType::LONG],
        vec![vec![long(200), long(0)]],
        12,
        rng,
    );
    let r1 = Relation::new(
        vec![MICRO, SqlType::LONG],
        vec![vec![long(150), long(1)]],
        13,
        rng,
    );
    let b0 = r0.batch(&r0.rows, rng);
    let b1 = r1.batch(&r1.rows, rng);
    unsafe { d.push(&cross_store, 0, &b0.descs, 1) }.unwrap();
    unsafe { d.push(&cross_store, 1, &b1.descs, 1) }.unwrap();
    b0.end();
    b1.end();
    cross_store.finish(&mut d).unwrap();
    assert!(cross_store.finalize(&[]).is_err());
    drop((d, cross_store, store));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn store_slices_tie_boundaries_nulls_and_variable_width_types() {
    let rng = &mut rng();
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // Leading NULL_TIME rows, MIN+1, negative timestamps, 1,000 identical ties at 5_000,
    // positive timestamps, and MAX -- with VARCHAR, STRING, BINARY, SYMBOL, ARRAY, DECIMAL
    // (8/16/32/64/128/256), UUID, IPv4, LONG256, and GEOHASH columns.
    let col_types = vec![
        MICRO,
        SqlType::LONG,
        SqlType::VARCHAR,
        SqlType::STRING,
        SqlType::BINARY,
        SqlType::SYMBOL,
        SqlType::ARRAY,
        SqlType::decimal(2, 1),
        SqlType::decimal(4, 2),
        SqlType::decimal(9, 3),
        SqlType::decimal(18, 4),
        SqlType::decimal(38, 6),
        SqlType::decimal(76, 8),
        SqlType::UUID,
        SqlType::IPV4,
        SqlType::LONG256,
        SqlType::geohash(30),
    ];
    let mut own = Vec::new();
    let mut seq = 0i64;
    let mut push_ts = |ts: i64| {
        let mut row = Vec::with_capacity(col_types.len());
        row.push(long(ts));
        row.push(long(seq));
        row.push(Some(
            format!("vc-{seq:05}-{}", "x".repeat((seq as usize % 31) + 1)).into_bytes(),
        ));
        for &ty in &col_types[3..] {
            row.push(value(ty, (seq % 17) as u64, true));
        }
        own.push(row);
        seq += 1;
    };
    for _ in 0..25 {
        push_ts(i64::MIN);
    }
    push_ts(i64::MIN + 1);
    for t in [-10_000i64, -5_000, -1, 0, 4_999] {
        push_ts(t);
    }
    for _ in 0..1_000 {
        push_ts(5_000);
    }
    for t in [5_001i64, 10_000, i64::MAX - 1, i64::MAX] {
        push_ts(t);
    }
    let total = own.len();
    let relation = Relation::new(col_types.clone(), own, 20, rng);
    let kept_cols: Vec<u32> = (0..col_types.len() as u32).collect();
    let store = build_splice_store(&relation, &kept_cols, 0, 9, 3, rng, allocator).unwrap();
    assert_eq!(store.total_rows() as usize, total);

    // Cut at i64::MIN (separates NULL_TIME from MIN+1), -5_000, 4_999, 5_000 (right on 1,000 ties!),
    // 5_000 (duplicate border -> empty range), 5_001, i64::MAX - 1, i64::MAX.
    let cuts = [i64::MIN, -5_000, 4_999, 5_000, 5_000, 5_001, i64::MAX - 1];
    let mut slices = StoreSlices::new(allocator);
    let mut outputs = Outputs::new(allocator);
    let mut reconstructed = Vec::new();
    for r in 0..=cuts.len() {
        let from = if r == 0 { i64::MIN } else { cuts[r - 1] };
        let to = if r < cuts.len() { cuts[r] } else { i64::MAX };
        slices.begin_range(&store, from, to, r == 0).unwrap();
        let mut range_rows = Vec::new();
        loop {
            let n = slices.next(&store, outputs.batch()).unwrap();
            if n == 0 {
                break;
            }
            let got = outputs.take();
            assert_eq!(got.len(), n);
            range_rows.extend(got);
        }
        outputs.end();
        if r == 0 {
            // Range 0 (`to = i64::MIN`, `include_nulls = true`) must hold all 25 NULL_TIME rows.
            assert_eq!(range_rows.len(), 25);
            assert!(range_rows.iter().all(|row| time_of(&row[0]) == i64::MIN));
        } else {
            // Range 1+ must contain zero NULL_TIME rows and strictly obey (from, to].
            assert!(range_rows
                .iter()
                .all(|row| time_of(&row[0]) > from && time_of(&row[0]) <= to));
        }
        if r == 4 {
            // Duplicate border (5_000, 5_000] must emit 0 rows.
            assert!(range_rows.is_empty());
        }
        reconstructed.extend(range_rows);
    }
    assert_eq!(reconstructed.len(), total);
    assert_eq!(reconstructed, relation.rows);
    drop((outputs, slices, store));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn splice_store_cell_errors_on_output_key_and_timestamp() {
    let rng = &mut rng();
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // 1) Output and key CellErrors preserved verbatim through StoreSlices.
    let mut case = SpliceCase::new(&[SqlType::INT], SAME_UNIT, (300, 300), 10, rng);
    for row in [0usize, 17, 150, 299] {
        case.sides[0].rows[row][3] = failed(row as i32);
        case.sides[1].rows[row][3] = failed((row + 1000) as i32);
    }
    let expected = case.expected(i64::MAX);
    let actual = run_ranges_with_stores(
        &case,
        [true, true],
        6,
        3,
        true,
        3,
        false,
        &[],
        rng,
        allocator,
    )
    .unwrap();
    assert_eq!(actual, expected);

    // 2) Timestamp CellError + unsorted trailing rows (H3):
    //    a) `[100, failed(20), 50]` within ONE batch preserves `failed(20)` without raising an order error.
    let within_rows = vec![
        vec![long(100), long(1)],
        vec![failed(20), long(2)],
        vec![long(50), long(3)],
    ];
    let within_rel = Relation::new(vec![MICRO, SqlType::LONG], within_rows, 30, rng);
    let mut store =
        SpliceStore::new(&[(0, MICRO), (1, SqlType::LONG)], (0, MICRO), 2, allocator).unwrap();
    let mut driver = SpliceStoreDriver::new(&store, allocator).unwrap();
    let b = within_rel.batch(&within_rel.rows, rng);
    unsafe { driver.push(&store, 0, &b.descs, 3) }.unwrap();
    b.end();
    store.finish(&mut driver).unwrap();
    store.finalize(&[]).unwrap();
    assert_eq!(store.total_rows(), 2);
    assert_eq!(store.time_at_row(0).unwrap(), 100);
    assert_eq!(store.time_at_row(1).unwrap(), 100);
    let mut slices = StoreSlices::new(allocator);
    let mut outputs = Outputs::new(allocator);
    slices
        .begin_range(&store, i64::MIN, i64::MAX, true)
        .unwrap();
    let mut got = Vec::new();
    while slices.next(&store, outputs.batch()).unwrap() > 0 {
        got.extend(outputs.take());
    }
    outputs.end();
    assert_eq!(got, within_rel.rows[..2]);

    //    b) Across chunks: morsel 0 has `[100]`, morsel 1 has `[failed(30), 50]`, morsel 2 has `[10]`.
    //       Leading failed time in morsel 1 patches to 100, trailing unsorted rows & morsel 2 are truncated.
    let mut excess = Excess::new(usize::MAX);
    store.renew(&mut excess);
    driver.renew(&mut excess);
    slices.renew(&mut excess);
    let cross_rows = vec![
        vec![long(100), long(0)],
        vec![failed(30), long(1)],
        vec![long(50), long(2)],
        vec![long(10), long(3)],
    ];
    let cross_rel = Relation::new(vec![MICRO, SqlType::LONG], cross_rows, 31, rng);
    let b0 = cross_rel.batch(&cross_rel.rows[0..1], rng);
    let b1 = cross_rel.batch(&cross_rel.rows[1..3], rng);
    let b2 = cross_rel.batch(&cross_rel.rows[3..4], rng);
    unsafe { driver.push(&store, 2, &b2.descs, 1) }.unwrap();
    unsafe { driver.push(&store, 1, &b1.descs, 2) }.unwrap();
    unsafe { driver.push(&store, 0, &b0.descs, 1) }.unwrap();
    b0.end();
    b1.end();
    b2.end();
    store.finish(&mut driver).unwrap();
    store.finalize(&[]).unwrap();
    assert_eq!(store.total_rows(), 2);
    assert_eq!(store.time_at_row(0).unwrap(), 100);
    assert_eq!(store.time_at_row(1).unwrap(), 100);
    slices
        .begin_range(&store, i64::MIN, i64::MAX, true)
        .unwrap();
    got.clear();
    while slices.next(&store, outputs.batch()).unwrap() > 0 {
        got.extend(outputs.take());
    }
    outputs.end();
    assert_eq!(got, cross_rel.rows[..2]);

    //    c) Leading failed time at row 0 of morsel 0 patches to NULL_TIME and truncates later morsels.
    store.renew(&mut excess);
    driver.renew(&mut excess);
    slices.renew(&mut excess);
    let lead_rows = vec![vec![failed(10), long(0)], vec![long(100), long(1)]];
    let lead_rel = Relation::new(vec![MICRO, SqlType::LONG], lead_rows, 32, rng);
    let b0 = lead_rel.batch(&lead_rel.rows[0..1], rng);
    let b1 = lead_rel.batch(&lead_rel.rows[1..2], rng);
    unsafe { driver.push(&store, 1, &b1.descs, 1) }.unwrap();
    unsafe { driver.push(&store, 0, &b0.descs, 1) }.unwrap();
    b0.end();
    b1.end();
    store.finish(&mut driver).unwrap();
    store.finalize(&[]).unwrap();
    assert_eq!(store.total_rows(), 1);
    assert_eq!(store.time_at_row(0).unwrap(), i64::MIN);

    //    d) Order violation strictly BEFORE a failed timestamp STILL raises the order error!
    store.renew(&mut excess);
    driver.renew(&mut excess);
    let order_first_rows = vec![
        vec![long(100), long(0)],
        vec![long(50), long(1)],
        vec![failed(40), long(2)],
    ];
    let order_rel = Relation::new(vec![MICRO, SqlType::LONG], order_first_rows, 33, rng);
    let b = order_rel.batch(&order_rel.rows, rng);
    unsafe { driver.push(&store, 0, &b.descs, 3) }.unwrap();
    b.end();
    store.finish(&mut driver).unwrap();
    let order_err = store.finalize(&[]).unwrap_err();
    assert!(
        order_err.to_string().contains("ascending timestamp order"),
        "unexpected error: {order_err}"
    );

    //    e) Deferred upstream row failure (`finalize_with_failure`): right fails after ts=10,
    //       left fails after ts=100 -> sweep emits pairs through ts=10 and reports Side::Right!
    let mut left_store =
        SpliceStore::new(&[(0, MICRO), (1, SqlType::LONG)], (0, MICRO), 2, allocator).unwrap();
    let mut right_store =
        SpliceStore::new(&[(0, MICRO), (1, SqlType::LONG)], (0, MICRO), 2, allocator).unwrap();
    let mut ld = SpliceStoreDriver::new(&left_store, allocator).unwrap();
    let mut rd = SpliceStoreDriver::new(&right_store, allocator).unwrap();
    let lrel = Relation::new(
        vec![MICRO, SqlType::LONG],
        vec![
            vec![long(5), long(1)],
            vec![long(10), long(2)],
            vec![long(50), long(3)],
            vec![long(100), long(4)],
        ],
        34,
        rng,
    );
    let rrel = Relation::new(
        vec![MICRO, SqlType::LONG],
        vec![vec![long(10), long(10)], vec![long(90), long(90)]],
        35,
        rng,
    );
    let lb0 = lrel.batch(&lrel.rows[0..4], rng);
    unsafe { ld.push(&left_store, 0, &lb0.descs, 4) }.unwrap();
    lb0.end();
    left_store.finish(&mut ld).unwrap();
    left_store.finalize_with_failure(&[], Some(0)).unwrap();

    let rb0 = rrel.batch(&rrel.rows[0..1], rng);
    let rb1 = rrel.batch(&rrel.rows[1..2], rng);
    unsafe { rd.push(&right_store, 0, &rb0.descs, 1) }.unwrap();
    // Morsel 1 pushed concurrently before morsel 0 failed: must be truncated by failed_morsel = 0!
    unsafe { rd.push(&right_store, 1, &rb1.descs, 1) }.unwrap();
    rb0.end();
    rb1.end();
    right_store.finish(&mut rd).unwrap();
    right_store.finalize_with_failure(&[], Some(0)).unwrap();
    assert_eq!(right_store.total_rows(), 1);

    let cols = [(0u32, MICRO), (1u32, SqlType::LONG)];
    let join = Ranges::new(
        RangesParts {
            keys: &[],
            left: SideParts { output: &cols, time: (0, MICRO), keys: &[] },
            right: SideParts { output: &cols, time: (0, MICRO), keys: &[] },
            sources: [
                SideSource::Store(&left_store),
                SideSource::Store(&right_store),
            ],
            count: 1,
            width: 1,
            is_ordered: true,
        },
        allocator,
    )
    .unwrap();
    let mut rdriver = RangeDriver::new(allocator);
    assert_eq!(join.next_round().unwrap(), 1);
    assert_eq!(unsafe { rdriver.begin(&join, 0) }.unwrap(), Some(0));
    rdriver
        .begin_rows(&join, [(i64::MIN, i64::MAX), (i64::MIN, i64::MAX)], true)
        .unwrap();
    let mut emitted = Vec::new();
    loop {
        let batches = rdriver.begin_stage(&join, 1).unwrap();
        for at in 0..batches {
            unsafe { rdriver.read(&join, at, outputs.batch()) }.unwrap();
            emitted.extend(outputs.take());
        }
        if batches == 0 {
            let Some(side) = rdriver.waits_for() else {
                break;
            };
            rdriver.push_from_store(&join, side).unwrap();
        }
    }
    outputs.end();
    assert_eq!(rdriver.failed_side(), Some(Side::Right));
    assert!(rdriver.failure().is_some());
    assert_eq!(emitted.len(), 2); // ts=5 (left only) and ts=10 (left+right) before right's failure!

    drop((
        rdriver,
        join,
        ld,
        rd,
        left_store,
        right_store,
        outputs,
        slices,
        driver,
        store,
    ));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn splice_store_renew_and_oom_zero_leak() {
    let seed = crate::kernel::test_seed();
    let rng = &mut StdRng::seed_from_u64(seed);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // Renew across two executions leaves zero memory in the first execution's allocator.
    let rel = Relation::new(
        vec![MICRO, SqlType::VARCHAR],
        (0..400i64)
            .map(|i| vec![long(i * 5), Some(format!("val-{i:04}").into_bytes())])
            .collect(),
        40,
        rng,
    );
    let mut store = SpliceStore::new(
        &[(0, MICRO), (1, SqlType::VARCHAR)],
        (0, MICRO),
        2,
        allocator,
    )
    .unwrap();
    let mut driver = SpliceStoreDriver::new(&store, allocator).unwrap();
    let mut slices = StoreSlices::new(allocator);
    let mut batch = RowBatch::new(allocator);
    for pass in 0..2 {
        let b = rel.batch(&rel.rows, rng);
        unsafe { driver.push(&store, pass, &b.descs, rel.rows.len()) }.unwrap();
        b.end();
        store.finish(&mut driver).unwrap();
        store.finalize(&[]).unwrap();
        assert_eq!(store.total_rows(), 400);
        slices
            .begin_range(&store, i64::MIN, i64::MAX, true)
            .unwrap();
        let mut seen = 0;
        loop {
            let n = slices.next(&store, &mut batch).unwrap();
            if n == 0 {
                break;
            }
            seen += n;
        }
        assert_eq!(seen, 400);
        renew(&mut slices, rng);
        renew(&mut driver, rng);
        renew(&mut store, rng);
        renew(&mut batch, rng);
        assert!(!store.is_finalized());
        assert_eq!(store.total_rows(), 0);
    }
    drop((batch, slices, driver, store));
    assert_eq!(tas.rss_mem_used(), 0);

    // Exhaustive OOM fault injection across SpliceStore + StoreSlices + Ranges with (Store, Store)
    // and (Table, Store) must leave 0 leaked bytes on every failure point.
    let case = SpliceCase::new(
        &[SqlType::SYMBOL, SqlType::VARCHAR],
        SAME_UNIT,
        (260, 260),
        6,
        rng,
    );
    for is_store in [[true, true], [false, true], [true, false]] {
        breach_everywhere(|tas| {
            let run_rng = &mut StdRng::seed_from_u64(seed + 1);
            run_ranges_with_stores(
                &case,
                is_store,
                5,
                2,
                true,
                2,
                false,
                &[],
                run_rng,
                &tas.allocator(),
            )
            .map(|_| ())
        });
    }
}

#[test]
fn ranges_with_store_and_mixed_sides_match_single_range_splice() {
    let rng = &mut rng();
    let combinations = [[false, true], [true, false], [true, true]];

    // 1) All side combinations across ordered/unordered, keyed (0, 1, 100 keys; SYMBOL with
    //    distinct dictionaries, VARCHAR, composite), mixed TIMESTAMP/TIMESTAMP_NS, and threads.
    type KeyConfig<'a> = (&'a [SqlType], (SqlType, SqlType), (usize, usize), u64);
    let key_configs: &[KeyConfig<'_>] = &[
        (&[], SAME_UNIT, (400, 350), 1),
        (&[SqlType::INT], SAME_UNIT, (400, 400), 1),
        (&[SqlType::SYMBOL], SAME_UNIT, (500, 450), 25),
        (&[SqlType::VARCHAR], SAME_UNIT, (450, 400), 100),
        (
            &[SqlType::SYMBOL, SqlType::VARCHAR],
            SAME_UNIT,
            (500, 500),
            12,
        ),
        (&[SqlType::SYMBOL], (MICRO, NANO), (400, 400), 15),
        (&[SqlType::SYMBOL], (NANO, MICRO), (400, 400), 15),
    ];
    for &(keys, units, rows, values) in key_configs {
        let case = SpliceCase::new(keys, units, rows, values, rng);
        let expected_ordered = case.expected(i64::MAX);
        let mut expected_sorted = expected_ordered.clone();
        expected_sorted.sort();
        for is_store in combinations {
            for is_ordered in [false, true] {
                let tas = TestAllocatorState::new();
                let mut actual = run_ranges_with_stores(
                    &case,
                    is_store,
                    8,
                    4,
                    is_ordered,
                    4,
                    true,
                    &[],
                    rng,
                    &tas.allocator(),
                )
                .unwrap();
                assert_eq!(tas.rss_mem_used(), 0);
                if is_ordered {
                    assert_eq!(
                        actual, expected_ordered,
                        "keys={keys:?} units={units:?} is_store={is_store:?} ordered"
                    );
                } else {
                    actual.sort();
                    assert_eq!(
                        actual, expected_sorted,
                        "keys={keys:?} units={units:?} is_store={is_store:?} unordered"
                    );
                }
            }
        }
    }

    // 2) Tie-boundary stress: 1,000 identical timestamps at exact border 5_000 + leading NULLs
    //    on Store sides!
    let mut tie_case = SpliceCase::new(&[SqlType::SYMBOL], SAME_UNIT, (1_200, 1_200), 8, rng);
    for side in &mut tie_case.sides {
        for (at, row) in side.rows.iter_mut().enumerate() {
            let ts = if at < 20 {
                i64::MIN
            } else if at < 100 {
                1_000 + at as i64
            } else if at < 1_100 {
                5_000
            } else {
                9_000 + at as i64
            };
            row[1] = long(ts);
        }
    }
    let expected = tie_case.expected(i64::MAX);
    let tas = TestAllocatorState::new();
    let actual = run_ranges_with_stores(
        &tie_case,
        [true, true],
        8,
        4,
        true,
        4,
        true,
        &[i64::MIN + 1, 5_000, 5_001],
        rng,
        &tas.allocator(),
    )
    .unwrap();
    assert_eq!(tas.rss_mem_used(), 0);
    assert_eq!(actual, expected);

    // 3) High-cardinality (100K rows / 20K keys) keyed parallel Store SPLICE vs single-range!
    let mut big_case = SpliceCase::new(&[SqlType::INT], SAME_UNIT, (20_000, 20_000), 10_000, rng);
    big_case.output = [vec![0, 1, 2], vec![0, 1, 2]];
    let tas = TestAllocatorState::new();
    let single = run_ranges_with_stores(
        &big_case,
        [true, true],
        1,
        1,
        true,
        1,
        false,
        &[],
        rng,
        &tas.allocator(),
    )
    .unwrap();
    let parallel = run_ranges_with_stores(
        &big_case,
        [true, true],
        16,
        4,
        true,
        4,
        true,
        &[],
        rng,
        &tas.allocator(),
    )
    .unwrap();
    assert_eq!(tas.rss_mem_used(), 0);
    assert_eq!(parallel, single);
}

#[test]
fn ffi_splice_store_and_ranges_hostile_inputs() {
    use crate::kernel::boundary::FAILED;
    use crate::kernel::held::{Held, KeyDesc, TypedColumn};
    use crate::kernel::time::ffi::qdb_time_desc_size;
    use crate::kernel::time::ffi::sweeps::{
        qdb_time_create_splice, qdb_time_create_splice_store, qdb_time_create_splice_store_driver,
        qdb_time_destroy_splice_store, qdb_time_destroy_splice_store_driver,
        qdb_time_finalize_splice_store, qdb_time_finish_splice_store, qdb_time_push_splice_store,
        qdb_time_renew_splice_store, qdb_time_renew_splice_store_driver,
        qdb_time_splice_failed_side, qdb_time_splice_store_rows, qdb_time_splice_store_time_at,
        RangesDesc, StoreDesc, SweepDesc, SIDE_STORE, SIDE_STREAM,
    };
    use std::ptr::{null, null_mut};

    assert_eq!(qdb_time_desc_size(12), 64);
    assert_eq!(qdb_time_desc_size(13), 32);

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let alloc_ptr: *const QdbAllocator = &allocator;

    // Null pointers and bad descriptors fail cleanly with FAILED and zero leaks.
    assert_eq!(qdb_time_create_splice_store(null(), alloc_ptr), FAILED);
    assert_eq!(qdb_time_splice_store_rows(null()), FAILED);
    assert_eq!(qdb_time_splice_failed_side(null()), FAILED);
    let mut out_time = 0i64;
    assert_eq!(
        qdb_time_splice_store_time_at(null(), 0, &mut out_time),
        FAILED
    );

    // Invalid time type (INT), out-of-bounds column, negative counts, null columns, and
    // conflicting duplicate columns in StoreDesc are all rejected (H4).
    let cols = [
        TypedColumn { column: 0, ty: MICRO.code() },
        TypedColumn { column: 1, ty: SqlType::LONG.code() },
    ];
    let bad_time = StoreDesc {
        columns: cols.as_ptr(),
        column_count: 2,
        time: TypedColumn { column: 0, ty: SqlType::INT.code() },
        batch_columns: 2,
    };
    assert_eq!(qdb_time_create_splice_store(&bad_time, alloc_ptr), FAILED);
    let oob_col = StoreDesc {
        columns: cols.as_ptr(),
        column_count: 2,
        time: TypedColumn { column: 5, ty: MICRO.code() },
        batch_columns: 2,
    };
    assert_eq!(qdb_time_create_splice_store(&oob_col, alloc_ptr), FAILED);
    let neg_cols = StoreDesc {
        columns: cols.as_ptr(),
        column_count: -1,
        time: TypedColumn { column: 0, ty: MICRO.code() },
        batch_columns: 2,
    };
    assert_eq!(qdb_time_create_splice_store(&neg_cols, alloc_ptr), FAILED);
    let neg_batch_cols = StoreDesc {
        columns: cols.as_ptr(),
        column_count: 2,
        time: TypedColumn { column: 0, ty: MICRO.code() },
        batch_columns: -1,
    };
    assert_eq!(
        qdb_time_create_splice_store(&neg_batch_cols, alloc_ptr),
        FAILED
    );
    let null_cols = StoreDesc {
        columns: null(),
        column_count: 2,
        time: TypedColumn { column: 0, ty: MICRO.code() },
        batch_columns: 2,
    };
    assert_eq!(qdb_time_create_splice_store(&null_cols, alloc_ptr), FAILED);
    let dup_conflict = [
        TypedColumn { column: 1, ty: SqlType::LONG.code() },
        TypedColumn { column: 1, ty: SqlType::INT.code() },
    ];
    let bad_dup = StoreDesc {
        columns: dup_conflict.as_ptr(),
        column_count: 2,
        time: TypedColumn { column: 0, ty: MICRO.code() },
        batch_columns: 2,
    };
    assert_eq!(qdb_time_create_splice_store(&bad_dup, alloc_ptr), FAILED);

    // Create two valid stores to verify cross-store driver rejection (H4).
    let good = StoreDesc {
        columns: cols.as_ptr(),
        column_count: 2,
        time: TypedColumn { column: 0, ty: MICRO.code() },
        batch_columns: 2,
    };
    let store_handle = qdb_time_create_splice_store(&good, alloc_ptr);
    assert_ne!(store_handle, FAILED);
    let store_ptr = store_handle as *mut Held<SpliceStore>;

    let other_store_handle = qdb_time_create_splice_store(&good, alloc_ptr);
    assert_ne!(other_store_handle, FAILED);
    let other_store_ptr = other_store_handle as *mut Held<SpliceStore>;

    // Unfinalized store rejects rows(), time_at(), and qdb_time_create_splice.
    assert_eq!(qdb_time_splice_store_rows(store_ptr), FAILED);
    assert_eq!(
        qdb_time_splice_store_time_at(store_ptr, 0, &mut out_time),
        FAILED
    );

    let driver_handle = qdb_time_create_splice_store_driver(store_ptr, alloc_ptr);
    assert_ne!(driver_handle, FAILED);
    let driver_ptr = driver_handle as *mut Held<SpliceStoreDriver>;

    let rng = &mut rng();
    let rel = Relation::new(
        vec![MICRO, SqlType::LONG],
        vec![vec![long(i64::MIN), long(42)], vec![long(1234), long(43)]],
        99,
        rng,
    );
    let batch = rel.batch(&rel.rows, rng);
    // Cross-store push & finish rejected (H4).
    assert_eq!(
        qdb_time_push_splice_store(driver_ptr, other_store_ptr, 0, batch.descs.as_ptr(), 2, 2),
        FAILED
    );
    assert_eq!(
        qdb_time_finish_splice_store(driver_ptr, other_store_ptr),
        FAILED
    );
    // Negative morsel ordinal, negative column_count, negative rows rejected.
    assert_eq!(
        qdb_time_push_splice_store(driver_ptr, store_ptr, -1, batch.descs.as_ptr(), 2, 2),
        FAILED
    );
    assert_eq!(
        qdb_time_push_splice_store(driver_ptr, store_ptr, 0, batch.descs.as_ptr(), -1, 2),
        FAILED
    );
    assert_eq!(
        qdb_time_push_splice_store(driver_ptr, store_ptr, 0, batch.descs.as_ptr(), 2, -1),
        FAILED
    );
    assert_ne!(
        qdb_time_push_splice_store(driver_ptr, store_ptr, 0, batch.descs.as_ptr(), 2, 2),
        FAILED
    );
    batch.end();
    assert_ne!(qdb_time_finish_splice_store(driver_ptr, store_ptr), FAILED);
    assert_ne!(
        qdb_time_finalize_splice_store(store_ptr, null(), 0, -1),
        FAILED
    );

    // Double finalize rejected.
    assert_eq!(
        qdb_time_finalize_splice_store(store_ptr, null(), 0, -1),
        FAILED
    );

    assert_eq!(qdb_time_splice_store_rows(store_ptr), 2);
    // Row 0 has NULL_TIME (i64::MIN): call succeeds (returns 0 != FAILED) and writes i64::MIN!
    out_time = 999;
    assert_eq!(
        qdb_time_splice_store_time_at(store_ptr, 0, &mut out_time),
        0
    );
    assert_eq!(out_time, i64::MIN);
    assert_eq!(
        qdb_time_splice_store_time_at(store_ptr, 1, &mut out_time),
        0
    );
    assert_eq!(out_time, 1234);
    // Out-of-bounds row and null out_time rejected.
    assert_eq!(
        qdb_time_splice_store_time_at(store_ptr, 2, &mut out_time),
        FAILED
    );
    assert_eq!(
        qdb_time_splice_store_time_at(store_ptr, -1, &mut out_time),
        FAILED
    );
    assert_eq!(
        qdb_time_splice_store_time_at(store_ptr, 0, null_mut()),
        FAILED
    );

    // Direct FFI renew of both store and driver across a second execution cycle (L1).
    assert_ne!(qdb_time_renew_splice_store_driver(driver_ptr, 0), FAILED);
    assert_ne!(qdb_time_renew_splice_store(store_ptr, 0), FAILED);
    assert_eq!(qdb_time_splice_store_rows(store_ptr), FAILED); // unfinalized after renew
    let batch2 = rel.batch(&rel.rows[1..2], rng);
    assert_ne!(
        qdb_time_push_splice_store(driver_ptr, store_ptr, 0, batch2.descs.as_ptr(), 2, 1),
        FAILED
    );
    batch2.end();
    assert_ne!(qdb_time_finish_splice_store(driver_ptr, store_ptr), FAILED);
    assert_ne!(
        qdb_time_finalize_splice_store(store_ptr, null(), 0, -1),
        FAILED
    );
    assert_eq!(qdb_time_splice_store_rows(store_ptr), 1);

    // Multi-range with SIDE_STREAM, unknown kind, null store, and C4 schema mismatches rejected!
    let sweep = SweepDesc {
        keys: null(),
        key_count: 0,
        left: cols.as_ptr(),
        left_count: 2,
        right: cols.as_ptr(),
        right_count: 2,
        left_time: TypedColumn { column: 0, ty: MICRO.code() },
        right_time: TypedColumn { column: 0, ty: MICRO.code() },
    };
    let bad_stream = RangesDesc {
        table: null(),
        left_store: null(),
        right_store: store_ptr,
        left_kind: SIDE_STREAM,
        right_kind: SIDE_STORE,
        left_time: 0,
        right_time: 0,
        count: 2,
        width: 2,
        is_ordered: 1,
    };
    assert_eq!(
        qdb_time_create_splice(&sweep, alloc_ptr, &bad_stream),
        FAILED
    );
    let bad_kind = RangesDesc { left_kind: 99, ..bad_stream };
    assert_eq!(qdb_time_create_splice(&sweep, alloc_ptr, &bad_kind), FAILED);
    let null_store = RangesDesc { left_kind: SIDE_STORE, ..bad_stream };
    assert_eq!(
        qdb_time_create_splice(&sweep, alloc_ptr, &null_store),
        FAILED
    );

    // C4: Store schema validation rejects missing output col, mismatched SqlType, wrong time col,
    // and missing/mismatched key col!
    let both_stores = RangesDesc {
        left_store: store_ptr,
        right_store: store_ptr,
        left_kind: SIDE_STORE,
        right_kind: SIDE_STORE,
        ..bad_stream
    };
    let missing_out = [TypedColumn { column: 2, ty: SqlType::LONG.code() }];
    let sweep_missing_out = SweepDesc { left: missing_out.as_ptr(), left_count: 1, ..sweep };
    assert_eq!(
        qdb_time_create_splice(&sweep_missing_out, alloc_ptr, &both_stores),
        FAILED
    );
    let wrong_out_ty = [TypedColumn { column: 1, ty: SqlType::INT.code() }];
    let sweep_wrong_out_ty = SweepDesc {
        right: wrong_out_ty.as_ptr(),
        right_count: 1,
        ..sweep
    };
    assert_eq!(
        qdb_time_create_splice(&sweep_wrong_out_ty, alloc_ptr, &both_stores),
        FAILED
    );
    let sweep_wrong_time = SweepDesc {
        left_time: TypedColumn { column: 0, ty: NANO.code() },
        ..sweep
    };
    assert_eq!(
        qdb_time_create_splice(&sweep_wrong_time, alloc_ptr, &both_stores),
        FAILED
    );
    let missing_key = [KeyDesc {
        ty: SqlType::LONG.code(),
        build: 1,
        probe: 2,
        is_null_equal: 0,
    }];
    let sweep_missing_key = SweepDesc { keys: missing_key.as_ptr(), key_count: 1, ..sweep };
    assert_eq!(
        qdb_time_create_splice(&sweep_missing_key, alloc_ptr, &both_stores),
        FAILED
    );
    let wrong_key_ty = [KeyDesc {
        ty: SqlType::INT.code(),
        build: 1,
        probe: 1,
        is_null_equal: 0,
    }];
    let sweep_wrong_key_ty = SweepDesc { keys: wrong_key_ty.as_ptr(), key_count: 1, ..sweep };
    assert_eq!(
        qdb_time_create_splice(&sweep_wrong_key_ty, alloc_ptr, &both_stores),
        FAILED
    );

    qdb_time_destroy_splice_store_driver(driver_ptr);
    qdb_time_destroy_splice_store(store_ptr);
    qdb_time_destroy_splice_store(other_store_ptr);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn ranges_clear_reset_and_renew_reuse_across_executions_without_leaks() {
    use crate::kernel::lists::{Excess, Renew};

    let rng = &mut StdRng::seed_from_u64(321);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    let case1 = SpliceCase::new(&[SqlType::INT], SAME_UNIT, (30, 30), 4, rng);
    let mut case2 = case1.part(rng);
    case2.keys = case1.keys.clone();
    case2.output = case1.output.clone();

    let own = [0u32];
    let output = [0, 1].map(|s| typed_columns(&case1.sides[s].types, &case1.output[s]));
    let [left, right] = [0, 1].map(|s: usize| SideParts {
        output: &output[s],
        time: (1, case1.sides[s].types[1]),
        keys: &own,
    });
    let parts = RangesParts {
        keys: &case1.keys,
        left,
        right,
        count: 1,
        width: 1,
        is_ordered: true,
        sources: [SideSource::Stream, SideSource::Stream],
    };
    let mut join = Ranges::new(parts, allocator).unwrap();
    let mut driver = RangeDriver::new(allocator);
    let mut outputs = Outputs::new(allocator);

    for (run_idx, case) in [&case1, &case2].iter().enumerate() {
        if run_idx > 0 {
            join.clear_tables();
            join.renew(&mut Excess::new(0));
            driver.renew(&mut Excess::new(0));
            join.reset(1, 1, true, [SideSource::Stream, SideSource::Stream])
                .unwrap();
        }
        let mut actual = vec![];
        loop {
            let tasks = join.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            assert_eq!(tasks, 1);
            // SAFETY: single range, no table pointers.
            let _ = unsafe { driver.begin(&join, 0) }.unwrap();
            let mut pushed = [false, false];
            loop {
                let count = driver.begin_stage(&join, 1).unwrap();
                for at in 0..count {
                    // SAFETY: stage rows are live.
                    unsafe { driver.read(&join, at, outputs.batch()) }.unwrap();
                    actual.extend(outputs.take());
                }
                if count > 0 {
                    continue;
                }
                let Some(side) = driver.waits_for() else {
                    break;
                };
                let s = side as usize;
                if pushed[s] {
                    driver.finish(&join, side).unwrap();
                    continue;
                }
                pushed[s] = true;
                let batch = case.sides[s].batch(&case.sides[s].rows, rng);
                let lasting = vec![0u8; batch.descs.len()];
                // SAFETY: batch lives across push.
                unsafe {
                    driver
                        .push(
                            &join,
                            side,
                            &batch.descs,
                            case.sides[s].rows.len(),
                            &lasting,
                        )
                        .unwrap();
                }
                batch.end();
            }
        }
        assert_eq!(actual, case.expected(i64::MAX));
    }

    join.renew(&mut Excess::new(usize::MAX));
    driver.renew(&mut Excess::new(usize::MAX));
    drop((outputs, driver, join));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[derive(Copy, Clone, Eq, PartialEq)]
enum TestSideMode {
    Stream,
    Table,
    Store,
}

fn run_kept_ranges_single_driver(
    case: &SpliceCase,
    join: &Ranges,
    driver: &mut RangeDriver,
    outputs: &mut Outputs,
    modes: [TestSideMode; 2],
    bounds: &[[(i64, i64); 2]],
    rng: &mut StdRng,
) -> Vec<Row> {
    let time_col = case.keys.len();
    let slices: [Vec<std::ops::Range<usize>>; 2] = std::array::from_fn(|s| {
        if modes[s] != TestSideMode::Table {
            return vec![0..case.sides[s].rows.len(); bounds.len().max(1)];
        }
        let times: Vec<i64> = case.sides[s]
            .rows
            .iter()
            .map(|row| time_of(&row[time_col]))
            .collect();
        bounds
            .iter()
            .enumerate()
            .map(|(r, pair)| {
                let (from, to) = pair[s];
                let start = if r == 0 {
                    0
                } else {
                    times.partition_point(|&t| t <= from)
                };
                let end = times.partition_point(|&t| t <= to);
                start..end.max(start)
            })
            .collect()
    });

    let mut actual = Vec::new();
    loop {
        let tasks = join.next_round().unwrap();
        if tasks == 0 {
            return actual;
        }
        for task in 0..tasks {
            // SAFETY: single driver owns `task` until the round completes.
            let range = unsafe { driver.begin(join, task) }.unwrap();
            let mut cursors = [0usize; 2];
            if let Some(r) = range {
                if modes[0] != TestSideMode::Stream || modes[1] != TestSideMode::Stream {
                    driver.begin_rows(join, bounds[r], r == 0).unwrap();
                    if modes[0] == TestSideMode::Table {
                        assert!(driver.slices(join, Side::Left).is_ok());
                    }
                    if modes[1] == TestSideMode::Table {
                        assert!(driver.slices(join, Side::Right).is_ok());
                    }
                }
            }
            loop {
                let count = driver.begin_stage(join, 1).unwrap();
                for at in 0..count {
                    // SAFETY: stage rows and backing buffers are live across `read`.
                    unsafe { driver.read(join, at, outputs.batch()) }.unwrap();
                    actual.extend(outputs.take());
                }
                if count > 0 {
                    continue;
                }
                outputs.end();
                let Some(side) = driver.waits_for() else {
                    break;
                };
                let s = side as usize;
                if modes[s] == TestSideMode::Store {
                    driver.push_from_store(join, side).unwrap();
                } else {
                    let r = range.unwrap_or(0);
                    let slice = &slices[s][r];
                    let start = slice.start + cursors[s];
                    if start >= slice.end {
                        driver.finish(join, side).unwrap();
                    } else {
                        let take = rng.random_range(1..=48).min(slice.end - start);
                        cursors[s] += take;
                        let batch =
                            case.sides[s].batch(&case.sides[s].rows[start..start + take], rng);
                        let lasting = vec![0u8; batch.descs.len()];
                        // SAFETY: `batch` lives across `push`.
                        unsafe { driver.push(join, side, &batch.descs, take, &lasting) }.unwrap();
                        batch.end();
                    }
                }
            }
        }
    }
}

#[test]
fn ranges_kept_reuse_store_mode_switching_oom_and_rss_shrink() {
    use crate::kernel::dictionary::Dictionary;
    use crate::kernel::lists::{Excess, Renew};

    let rng = &mut StdRng::seed_from_u64(4242);
    let join_tas = TestAllocatorState::new();
    let driver_tas = TestAllocatorState::new();
    let store_driver_tas = TestAllocatorState::new();
    let store_tas = TestAllocatorState::new();
    let join_alloc = &join_tas.allocator();
    let driver_alloc = &driver_tas.allocator();
    let store_driver_alloc = &store_driver_tas.allocator();
    let store_alloc = &store_tas.allocator();

    let case1 = SpliceCase::new(
        &[SqlType::SYMBOL, SqlType::SYMBOL],
        SAME_UNIT,
        (140, 140),
        12,
        rng,
    );
    let mut case2 = SpliceCase::new(
        &[SqlType::SYMBOL, SqlType::SYMBOL],
        SAME_UNIT,
        (110, 120),
        14,
        rng,
    );
    case2.keys = case1.keys.clone();
    case2.output = case1.output.clone();

    let time_col = case1.keys.len() as u32;
    let own = [0u32, 1u32];
    let output = [0, 1].map(|s| typed_columns(&case1.sides[s].types, &case1.output[s]));
    let [left, right] = [0, 1].map(|s: usize| SideParts {
        output: &output[s],
        time: (time_col, case1.sides[s].types[time_col as usize]),
        keys: &own,
    });
    let all_cols = [0, 1].map(|s| (0..case1.sides[s].types.len() as u32).collect::<Vec<_>>());

    // (a) Multi-range Store+Store with SYMBOL keys (populates shared join.dictionaries) ->
    // clear_tables -> drop old SpliceStores -> reset with fresh SpliceStores.
    let store1_l = build_splice_store(
        &case1.sides[0],
        &all_cols[0],
        time_col,
        5,
        2,
        rng,
        store_alloc,
    )
    .unwrap();
    let store1_r = build_splice_store(
        &case1.sides[1],
        &all_cols[1],
        time_col,
        5,
        2,
        rng,
        store_alloc,
    )
    .unwrap();
    let bounds1 = compute_time_borders(&case1, 4, &[], rng);
    let bounds2 = compute_time_borders(&case2, 4, &[], rng);
    let single_bounds = [[(i64::MIN, i64::MAX), (i64::MIN, i64::MAX)]];

    let parts = RangesParts {
        keys: &case1.keys,
        left,
        right,
        count: 4,
        width: 2,
        is_ordered: true,
        sources: [SideSource::Store(&store1_l), SideSource::Store(&store1_r)],
    };
    let mut join = Ranges::new(parts, join_alloc).unwrap();
    let mut driver = RangeDriver::new(driver_alloc);
    let mut outputs = Outputs::new(driver_alloc);

    let actual1 = run_kept_ranges_single_driver(
        &case1,
        &join,
        &mut driver,
        &mut outputs,
        [TestSideMode::Store, TestSideMode::Store],
        &bounds1,
        rng,
    );
    assert_eq!(actual1, case1.expected(i64::MAX));

    // Clear tables/stores and drop the old stores before resetting with brand-new stores.
    join.clear_tables();
    driver.renew(&mut Excess::new(0));
    drop((store1_l, store1_r));
    assert_eq!(store_tas.rss_mem_used(), 0);

    let mut store2_l = build_splice_store(
        &case2.sides[0],
        &all_cols[0],
        time_col,
        4,
        2,
        rng,
        store_alloc,
    )
    .unwrap();
    let mut store2_r = build_splice_store(
        &case2.sides[1],
        &all_cols[1],
        time_col,
        4,
        2,
        rng,
        store_alloc,
    )
    .unwrap();
    join.reset(
        4,
        2,
        true,
        [SideSource::Store(&store2_l), SideSource::Store(&store2_r)],
    )
    .unwrap();
    let actual2 = run_kept_ranges_single_driver(
        &case2,
        &join,
        &mut driver,
        &mut outputs,
        [TestSideMode::Store, TestSideMode::Store],
        &bounds2,
        rng,
    );
    assert_eq!(actual2, case2.expected(i64::MAX));

    // Renew existing SpliceStores in place, repopulate with case1, and reuse the same Ranges.
    join.clear_tables();
    driver.renew(&mut Excess::new(0));
    store2_l.renew(&mut Excess::new(0));
    store2_r.renew(&mut Excess::new(0));
    for (s, store) in [(0usize, &mut store2_l), (1usize, &mut store2_r)] {
        let mut sd = SpliceStoreDriver::new(store, store_alloc).unwrap();
        let batch = case1.sides[s].batch(&case1.sides[s].rows, rng);
        // SAFETY: `batch` lives across `push`.
        unsafe { sd.push(store, 0, &batch.descs, case1.sides[s].rows.len()) }.unwrap();
        batch.end();
        store.finish(&mut sd).unwrap();
        store.finalize(&[]).unwrap();
    }
    join.reset(
        4,
        2,
        true,
        [SideSource::Store(&store2_l), SideSource::Store(&store2_r)],
    )
    .unwrap();
    let actual1_renewed = run_kept_ranges_single_driver(
        &case1,
        &join,
        &mut driver,
        &mut outputs,
        [TestSideMode::Store, TestSideMode::Store],
        &bounds1,
        rng,
    );
    assert_eq!(actual1_renewed, case1.expected(i64::MAX));

    // (b) Mode switching on the same kept Ranges + RangeDriver:
    // Store+Store (count=4) -> Stream+Stream (count=1) -> Store+Store (count=4) ->
    // Table+Store (count=4) -> Table+Stream (count=1) -> Table+Store (count=4).
    join.clear_tables();
    driver.renew(&mut Excess::new(0));
    join.reset(1, 1, false, [SideSource::Stream, SideSource::Stream])
        .unwrap();
    let actual_stream = run_kept_ranges_single_driver(
        &case2,
        &join,
        &mut driver,
        &mut outputs,
        [TestSideMode::Stream, TestSideMode::Stream],
        &single_bounds,
        rng,
    );
    assert_eq!(actual_stream, case2.expected(i64::MAX));

    join.clear_tables();
    driver.renew(&mut Excess::new(0));
    join.reset(
        4,
        2,
        true,
        [SideSource::Store(&store2_l), SideSource::Store(&store2_r)],
    )
    .unwrap();
    let actual_back_store = run_kept_ranges_single_driver(
        &case1,
        &join,
        &mut driver,
        &mut outputs,
        [TestSideMode::Store, TestSideMode::Store],
        &bounds1,
        rng,
    );
    assert_eq!(actual_back_store, case1.expected(i64::MAX));

    // Table+Store (count=4) -> Table+Stream (count=1) -> Table+Store (count=4).
    let left_table = SideSource::Table { time: time_col, symbols: None };
    join.clear_tables();
    driver.renew(&mut Excess::new(0));
    join.reset(4, 2, true, [left_table, SideSource::Store(&store2_r)])
        .unwrap();
    let actual_table_store = run_kept_ranges_single_driver(
        &case1,
        &join,
        &mut driver,
        &mut outputs,
        [TestSideMode::Table, TestSideMode::Store],
        &bounds1,
        rng,
    );
    assert_eq!(actual_table_store, case1.expected(i64::MAX));

    join.clear_tables();
    driver.renew(&mut Excess::new(0));
    join.reset(1, 1, false, [left_table, SideSource::Stream])
        .unwrap();
    let actual_table_stream = run_kept_ranges_single_driver(
        &case2,
        &join,
        &mut driver,
        &mut outputs,
        [TestSideMode::Table, TestSideMode::Stream],
        &single_bounds,
        rng,
    );
    assert_eq!(actual_table_stream, case2.expected(i64::MAX));

    join.clear_tables();
    driver.renew(&mut Excess::new(0));
    join.reset(4, 2, true, [left_table, SideSource::Store(&store2_r)])
        .unwrap();
    let actual_table_store2 = run_kept_ranges_single_driver(
        &case1,
        &join,
        &mut driver,
        &mut outputs,
        [TestSideMode::Table, TestSideMode::Store],
        &bounds1,
        rng,
    );
    assert_eq!(actual_table_store2, case1.expected(i64::MAX));

    // (c) OOM mid-Ranges::reset (`populate_dictionaries`) rolls back cleanly without leaking
    // partial Arc<Dictionary> allocations and recovers once the limit is lifted.
    join.clear_tables();
    join.renew(&mut Excess::new(usize::MAX));
    let baseline_rss = join_tas.rss_mem_used();
    let mut saw_oom = false;
    for extra in [
        0usize,
        16,
        64,
        256,
        1024,
        4096,
        Dictionary::MIN_BYTES / 2,
        Dictionary::MIN_BYTES,
        Dictionary::MIN_BYTES + 2048,
        Dictionary::MIN_BYTES + 8192,
    ] {
        join_tas.set_mem_rss_limit(baseline_rss + extra);
        let res = join.reset(
            4,
            2,
            true,
            [SideSource::Store(&store2_l), SideSource::Store(&store2_r)],
        );
        join_tas.set_mem_rss_limit(0);
        if res.is_err() {
            saw_oom = true;
            // Rollback must drop every partially allocated Dictionary (at most the tiny
            // Vec<[Option<Arc>; 2]> backing capacity remains).
            assert!(
                join_tas.rss_mem_used() <= baseline_rss + 128,
                "leaked dictionary memory after failed reset: {} vs baseline {}",
                join_tas.rss_mem_used(),
                baseline_rss
            );
        } else {
            join.clear_tables();
            join.renew(&mut Excess::new(usize::MAX));
        }
    }
    assert!(saw_oom, "expected OOM during Ranges::reset");

    // (d) Fresh Store-only RangeDriver + Ranges renew(Excess::new(usize::MAX)) shrink RSS:
    // Store-only RangeDriver drops boxed slices/store/stored back to exact 0 RSS while alive.
    let mut store_driver = RangeDriver::new(store_driver_alloc);
    let mut store_outputs = Outputs::new(driver_alloc);
    join.reset(
        4,
        2,
        true,
        [SideSource::Store(&store2_l), SideSource::Store(&store2_r)],
    )
    .unwrap();
    let actual_recovered = run_kept_ranges_single_driver(
        &case1,
        &join,
        &mut store_driver,
        &mut store_outputs,
        [TestSideMode::Store, TestSideMode::Store],
        &bounds1,
        rng,
    );
    assert_eq!(actual_recovered, case1.expected(i64::MAX));

    let driver_rss_before = store_driver_tas.rss_mem_used();
    let join_rss_before = join_tas.rss_mem_used();
    assert!(driver_rss_before > 0);
    assert!(join_rss_before > baseline_rss);

    store_driver.renew(&mut Excess::new(usize::MAX));
    assert_eq!(
        store_driver_tas.rss_mem_used(),
        0,
        "RangeDriver::renew(MAX) should free all Store boxes and buffers"
    );

    join.renew(&mut Excess::new(usize::MAX));
    assert!(
        join_tas.rss_mem_used() < join_rss_before,
        "Ranges::renew(MAX) should free dictionaries and round buffers"
    );
    assert_eq!(join_tas.rss_mem_used(), baseline_rss);

    driver.renew(&mut Excess::new(usize::MAX));
    drop((store_outputs, store_driver, outputs, driver, join));
    drop((store2_l, store2_r));
    assert_eq!(join_tas.rss_mem_used(), 0);
    assert_eq!(driver_tas.rss_mem_used(), 0);
    assert_eq!(store_driver_tas.rss_mem_used(), 0);
    assert_eq!(store_tas.rss_mem_used(), 0);
}

#[test]
fn ffi_splice_clear_reset_and_renew_hostile_inputs() {
    use crate::kernel::boundary::FAILED;
    use crate::kernel::held::{Held, KeyDesc, TypedColumn};
    use crate::kernel::time::ffi::sweeps::{
        qdb_time_clear_splice, qdb_time_create_splice, qdb_time_create_splice_store,
        qdb_time_create_splice_store_driver, qdb_time_destroy_splice,
        qdb_time_destroy_splice_store, qdb_time_destroy_splice_store_driver,
        qdb_time_finalize_splice_store, qdb_time_finish_splice_store, qdb_time_next_splice_round,
        qdb_time_push_splice_store, qdb_time_renew_splice, qdb_time_reset_splice, RangesDesc,
        StoreDesc, SweepDesc, SIDE_STORE, SIDE_STREAM, SIDE_TABLE,
    };
    use std::ptr::{null, null_mut};

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let alloc_ptr: *const QdbAllocator = &allocator;

    // Null and misaligned join handles fail cleanly on clear / reset / renew.
    let mut unaligned_buf = [0u64; 16];
    // SAFETY: `unaligned_buf` is 8-byte aligned, so +1 byte is in-bounds and guaranteed misaligned.
    let misaligned_byte = unsafe { unaligned_buf.as_mut_ptr().cast::<u8>().add(1) };
    let misaligned_join = misaligned_byte.cast::<Held<Ranges>>();
    let misaligned_ranges = misaligned_byte.cast_const().cast::<RangesDesc>();
    assert_eq!(qdb_time_clear_splice(null_mut()), FAILED);
    assert_eq!(qdb_time_clear_splice(misaligned_join), FAILED);
    assert_eq!(qdb_time_reset_splice(null_mut(), null()), FAILED);
    assert_eq!(qdb_time_reset_splice(misaligned_join, null()), FAILED);
    assert_eq!(qdb_time_renew_splice(null_mut(), 0), FAILED);
    assert_eq!(qdb_time_renew_splice(misaligned_join, 0), FAILED);

    let cols = [
        TypedColumn { column: 0, ty: MICRO.code() },
        TypedColumn { column: 1, ty: SqlType::LONG.code() },
    ];
    let keys = [KeyDesc {
        ty: SqlType::LONG.code(),
        build: 1,
        probe: 1,
        is_null_equal: 0,
    }];
    let sweep = SweepDesc {
        keys: keys.as_ptr(),
        key_count: 1,
        left: cols.as_ptr(),
        left_count: 2,
        right: cols.as_ptr(),
        right_count: 2,
        left_time: TypedColumn { column: 0, ty: MICRO.code() },
        right_time: TypedColumn { column: 0, ty: MICRO.code() },
    };

    // Misaligned RangesDesc and negative rows rejected on qdb_time_create_splice.
    assert_eq!(
        qdb_time_create_splice(&sweep, alloc_ptr, misaligned_ranges),
        FAILED
    );
    let neg_count_create = RangesDesc {
        table: null(),
        left_store: null(),
        right_store: null(),
        left_kind: SIDE_STREAM,
        right_kind: SIDE_STREAM,
        left_time: 0,
        right_time: 0,
        count: -1,
        width: 1,
        is_ordered: 0,
    };
    assert_eq!(
        qdb_time_create_splice(&sweep, alloc_ptr, &neg_count_create),
        FAILED
    );

    // Create a valid join and valid/unfinalized/mismatched stores for reset tests.
    let join_handle = qdb_time_create_splice(&sweep, alloc_ptr, null());
    assert_ne!(join_handle, FAILED);
    let join_ptr = join_handle as *mut Held<Ranges>;

    let good_desc = StoreDesc {
        columns: cols.as_ptr(),
        column_count: 2,
        time: TypedColumn { column: 0, ty: MICRO.code() },
        batch_columns: 2,
    };
    let unfinalized_handle = qdb_time_create_splice_store(&good_desc, alloc_ptr);
    assert_ne!(unfinalized_handle, FAILED);
    let unfinalized_ptr = unfinalized_handle as *mut Held<SpliceStore>;

    let store_handle = qdb_time_create_splice_store(&good_desc, alloc_ptr);
    assert_ne!(store_handle, FAILED);
    let store_ptr = store_handle as *mut Held<SpliceStore>;
    let sd_handle = qdb_time_create_splice_store_driver(store_ptr, alloc_ptr);
    assert_ne!(sd_handle, FAILED);
    let sd_ptr = sd_handle as *mut Held<SpliceStoreDriver>;
    let rng = &mut StdRng::seed_from_u64(99);
    let rel = Relation::new(
        vec![MICRO, SqlType::LONG],
        vec![vec![long(10), long(1)], vec![long(20), long(2)]],
        7,
        rng,
    );
    let batch = rel.batch(&rel.rows, rng);
    assert_ne!(
        qdb_time_push_splice_store(sd_ptr, store_ptr, 0, batch.descs.as_ptr(), 2, 2),
        FAILED
    );
    batch.end();
    assert_ne!(qdb_time_finish_splice_store(sd_ptr, store_ptr), FAILED);
    assert_ne!(
        qdb_time_finalize_splice_store(store_ptr, null(), 0, -1),
        FAILED
    );

    // Mismatched schema store (column 1 has INT instead of LONG).
    let wrong_cols = [
        TypedColumn { column: 0, ty: MICRO.code() },
        TypedColumn { column: 1, ty: SqlType::INT.code() },
    ];
    let wrong_desc = StoreDesc {
        columns: wrong_cols.as_ptr(),
        column_count: 2,
        time: TypedColumn { column: 0, ty: MICRO.code() },
        batch_columns: 2,
    };
    let bad_store_handle = qdb_time_create_splice_store(&wrong_desc, alloc_ptr);
    assert_ne!(bad_store_handle, FAILED);
    let bad_store_ptr = bad_store_handle as *mut Held<SpliceStore>;
    assert_ne!(
        qdb_time_finalize_splice_store(bad_store_ptr, null(), 0, -1),
        FAILED
    );

    let base_valid = RangesDesc {
        table: null(),
        left_store: store_ptr,
        right_store: store_ptr,
        left_kind: SIDE_STORE,
        right_kind: SIDE_STORE,
        left_time: 0,
        right_time: 0,
        count: 2,
        width: 2,
        is_ordered: 1,
    };

    // Hostile qdb_time_reset_splice & qdb_time_renew_splice inputs.
    assert_eq!(qdb_time_reset_splice(join_ptr, misaligned_ranges), FAILED);
    assert_eq!(qdb_time_renew_splice(join_ptr, -1), FAILED);

    let bad_left_kind = RangesDesc { left_kind: 99, ..base_valid };
    assert_eq!(qdb_time_reset_splice(join_ptr, &bad_left_kind), FAILED);
    let bad_right_kind = RangesDesc { right_kind: 99, ..base_valid };
    assert_eq!(qdb_time_reset_splice(join_ptr, &bad_right_kind), FAILED);

    let null_left_store = RangesDesc { left_store: null(), ..base_valid };
    assert_eq!(qdb_time_reset_splice(join_ptr, &null_left_store), FAILED);
    let null_right_store = RangesDesc { right_store: null(), ..base_valid };
    assert_eq!(qdb_time_reset_splice(join_ptr, &null_right_store), FAILED);
    let unfin_store = RangesDesc { left_store: unfinalized_ptr, ..base_valid };
    assert_eq!(qdb_time_reset_splice(join_ptr, &unfin_store), FAILED);
    let wrong_schema = RangesDesc { right_store: bad_store_ptr, ..base_valid };
    assert_eq!(qdb_time_reset_splice(join_ptr, &wrong_schema), FAILED);

    let stream_multi = RangesDesc { left_kind: SIDE_STREAM, count: 2, ..base_valid };
    assert_eq!(qdb_time_reset_splice(join_ptr, &stream_multi), FAILED);

    let neg_count = RangesDesc { count: -1, ..base_valid };
    assert_eq!(qdb_time_reset_splice(join_ptr, &neg_count), FAILED);
    let neg_width = RangesDesc { width: -1, ..base_valid };
    assert_eq!(qdb_time_reset_splice(join_ptr, &neg_width), FAILED);
    let neg_left_time = RangesDesc { left_kind: SIDE_TABLE, left_time: -1, ..base_valid };
    assert_eq!(qdb_time_reset_splice(join_ptr, &neg_left_time), FAILED);
    let neg_right_time = RangesDesc {
        right_kind: SIDE_TABLE,
        right_time: -1,
        ..base_valid
    };
    assert_eq!(qdb_time_reset_splice(join_ptr, &neg_right_time), FAILED);

    // Extreme isize::MAX count/width: rejected with SIDE_STREAM, and OOM-safe with SIDE_STORE.
    let max_stream = RangesDesc {
        left_kind: SIDE_STREAM,
        count: isize::MAX as i64,
        width: isize::MAX as i64,
        ..base_valid
    };
    assert_eq!(qdb_time_reset_splice(join_ptr, &max_stream), FAILED);
    let max_store = RangesDesc {
        count: isize::MAX as i64,
        width: isize::MAX as i64,
        ..base_valid
    };
    assert_ne!(qdb_time_reset_splice(join_ptr, &max_store), FAILED);
    assert_eq!(qdb_time_next_splice_round(join_ptr), FAILED);

    // Valid clear -> reset (Store+Store) -> clear -> reset (null Stream) -> renew -> destroy.
    assert_ne!(qdb_time_clear_splice(join_ptr), FAILED);
    assert_ne!(qdb_time_reset_splice(join_ptr, &base_valid), FAILED);
    assert_eq!(qdb_time_next_splice_round(join_ptr), 2);
    assert_ne!(qdb_time_clear_splice(join_ptr), FAILED);
    assert_ne!(qdb_time_reset_splice(join_ptr, null()), FAILED);
    assert_eq!(qdb_time_next_splice_round(join_ptr), 1);
    assert_ne!(qdb_time_renew_splice(join_ptr, 0), FAILED);
    assert_ne!(qdb_time_renew_splice(join_ptr, i64::MAX), FAILED);

    qdb_time_destroy_splice(join_ptr);
    qdb_time_destroy_splice_store_driver(sd_ptr);
    qdb_time_destroy_splice_store(store_ptr);
    qdb_time_destroy_splice_store(unfinalized_ptr);
    qdb_time_destroy_splice_store(bad_store_ptr);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn mixed_precision_splice_outside_nano_range_does_not_clamp() {
    use crate::allocator::AcVec;
    use crate::kernel::row_store::ColumnReader;
    use crate::kernel::simd::Tier;
    use crate::kernel::time::clocks::{Clocks, NULL_TIME};
    use crate::kernel::time::splice::{SideParts, Splice, Waiting};
    use crate::kernel::time::sweep::SideSymbols;

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // Microsecond timestamps strictly before 1677-09-21 (-9_223_372_036_854_775 us) and
    // strictly after 2262-04-11 (+9_223_372_036_854_775 us) MUST NOT collide via clamping!
    let micro_ts: [i64; 10] = [
        NULL_TIME,
        -10_000_000_000_000_000,
        -9_223_372_036_854_777,
        -9_223_372_036_854_776,
        -9_223_372_036_854_775,
        0,
        10,
        9_223_372_036_854_775,
        9_223_372_036_854_776,
        10_000_000_000_000_000,
    ];
    let nano_ts: [i64; 7] = [
        NULL_TIME,
        i64::MIN + 1,
        -9_223_372_036_854_775_000,
        0,
        10_000,
        9_223_372_036_854_775_000,
        i64::MAX,
    ];

    for (left_ty, right_ty, l_ts, r_ts) in [
        (MICRO, NANO, &micro_ts[..], &nano_ts[..]),
        (NANO, MICRO, &nano_ts[..], &micro_ts[..]),
    ] {
        let clocks = Clocks::new(left_ty, right_ty).unwrap();
        let l_ids: Vec<i64> = (1..=l_ts.len() as i64).collect();
        let r_ids: Vec<i64> = (101..=100 + r_ts.len() as i64).collect();
        let l_cols = [
            crate::kernel::time::dense(left_ty, l_ts),
            crate::kernel::time::dense(SqlType::LONG, &l_ids),
        ];
        let r_cols = [
            crate::kernel::time::dense(right_ty, r_ts),
            crate::kernel::time::dense(SqlType::LONG, &r_ids),
        ];

        let left_out = [(0u32, left_ty), (1u32, SqlType::LONG)];
        let right_out = [(0u32, right_ty), (1u32, SqlType::LONG)];
        let mut splice = Splice::new(
            &[],
            SideParts { output: &left_out, time: (0, left_ty), keys: &[] },
            SideParts { output: &right_out, time: (0, right_ty), keys: &[] },
            allocator,
        )
        .unwrap();
        splice.begin(Waiting::None).unwrap();
        // SAFETY: l_cols / r_cols point to live stack arrays.
        unsafe {
            splice
                .push(
                    Side::Left,
                    &l_cols,
                    l_ts.len(),
                    &[0, 0],
                    SideSymbols::Interned,
                )
                .unwrap();
            splice
                .push(
                    Side::Right,
                    &r_cols,
                    r_ts.len(),
                    &[0, 0],
                    SideSymbols::Interned,
                )
                .unwrap();
        }
        splice.finish(Side::Left);
        splice.finish(Side::Right);

        let mut actual: Vec<(i64, i64, i64, i64)> = vec![];
        let mut addrs = AcVec::new_in(allocator.clone());
        let mut batch = RowBatch::new(allocator);
        loop {
            let count = splice.begin_stage(1).unwrap();
            if count == 0 {
                break;
            }
            for at in 0..count {
                batch.clear();
                let n = unsafe { splice.read(at, &mut addrs, &mut batch) }.unwrap();
                batch.end(n, None).unwrap();
                let mut r0 = ColumnReader::new(left_ty, allocator).unwrap();
                let mut r1 = ColumnReader::new(SqlType::LONG, allocator).unwrap();
                let mut r2 = ColumnReader::new(right_ty, allocator).unwrap();
                let mut r3 = ColumnReader::new(SqlType::LONG, allocator).unwrap();
                let tier = Tier::detect();
                unsafe {
                    r0.read(&batch.columns()[0], 0, n, tier).unwrap();
                    r1.read(&batch.columns()[1], 1, n, tier).unwrap();
                    r2.read(&batch.columns()[2], 2, n, tier).unwrap();
                    r3.read(&batch.columns()[3], 3, n, tier).unwrap();
                }
                let v0: &[i64] = r0.vector().values().unwrap();
                let v1: &[i64] = r1.vector().values().unwrap();
                let v2: &[i64] = r2.vector().values().unwrap();
                let v3: &[i64] = r3.vector().values().unwrap();
                for i in 0..n {
                    actual.push((v0[i], v1[i], v2[i], v3[i]));
                }
            }
        }

        // Exact i128 oracle (unkeyed SPLICE).
        let mut expected: Vec<(i64, i64, i64, i64)> = vec![];
        let (mut li, mut ri) = (0usize, 0usize);
        let (mut last_l, mut last_r) = ((NULL_TIME, i64::MIN), (NULL_TIME, i64::MIN));
        while li < l_ts.len() || ri < r_ts.len() {
            let lf = l_ts.get(li).map(|&t| clocks.fine(t));
            let rf = r_ts.get(ri).map(|&t| clocks.fine_right(t));
            match (lf, rf) {
                (Some(a), Some(b)) if a == b => {
                    last_l = (l_ts[li], l_ids[li]);
                    last_r = (r_ts[ri], r_ids[ri]);
                    expected.push((last_l.0, last_l.1, last_r.0, last_r.1));
                    li += 1;
                    ri += 1;
                }
                (Some(a), Some(b)) if a < b => {
                    last_l = (l_ts[li], l_ids[li]);
                    expected.push((last_l.0, last_l.1, last_r.0, last_r.1));
                    li += 1;
                }
                (Some(_), None) => {
                    last_l = (l_ts[li], l_ids[li]);
                    expected.push((last_l.0, last_l.1, last_r.0, last_r.1));
                    li += 1;
                }
                (_, Some(_)) => {
                    last_r = (r_ts[ri], r_ids[ri]);
                    expected.push((last_l.0, last_l.1, last_r.0, last_r.1));
                    ri += 1;
                }
                (None, None) => break,
            }
        }
        assert_eq!(actual, expected, "{left_ty} vs {right_ty}");
        drop((batch, addrs, splice));
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn range_driver_rejects_stale_epoch_and_post_completion_and_bounds_checks_range_keys() {
    use crate::kernel::boundary::FAILED;
    use crate::kernel::held::Held;
    use crate::kernel::time::ffi::sweeps::{
        qdb_time_push_splice, qdb_time_push_splice_store, qdb_time_splice_slices,
    };
    use crate::kernel::time::splice::links::RangeKeys;
    use crate::kernel::BATCH_ROWS;

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // M2: RangeKeys::of / count bounds-check out-of-range partitions cleanly.
    let rk = RangeKeys::new(None, allocator).unwrap();
    assert_eq!(rk.count(0), 0);
    assert_eq!(rk.count(1), 0);
    assert_eq!(rk.count(usize::MAX), 0);
    drop(rk);

    // H1: RangeDriver epoch validation, wrong-join rejection, post-completion Work::None clearing,
    //     and guarded slices().
    let cols = [(0u32, MICRO), (1u32, SqlType::LONG)];
    let mk_join = |count: usize, width: usize, sources: [SideSource; 2]| {
        Ranges::new(
            RangesParts {
                keys: &[],
                left: SideParts { output: &cols, time: (0, MICRO), keys: &[] },
                right: SideParts { output: &cols, time: (0, MICRO), keys: &[] },
                count,
                width,
                is_ordered: true,
                sources,
            },
            allocator,
        )
        .unwrap()
    };
    let join_a = mk_join(
        4,
        2,
        [
            SideSource::Table { time: 0, symbols: None },
            SideSource::Table { time: 0, symbols: None },
        ],
    );
    let join_b = mk_join(
        4,
        2,
        [
            SideSource::Table { time: 0, symbols: None },
            SideSource::Table { time: 0, symbols: None },
        ],
    );
    let mut driver = RangeDriver::new(allocator);
    let mut batch = RowBatch::new(allocator);

    // Before begin: slices/push/finish/fail/read all return Err.
    assert!(driver.slices(&join_a, Side::Left).is_err());
    assert!(driver.finish(&join_a, Side::Left).is_err());
    assert!(driver.fail(&join_a, Side::Left).is_err());
    assert!(unsafe { driver.read(&join_a, 0, &mut batch) }.is_err());

    assert_eq!(join_a.next_round().unwrap(), 2);
    assert_eq!(join_b.next_round().unwrap(), 2);
    assert_eq!(unsafe { driver.begin(&join_a, 0) }.unwrap(), Some(0));
    driver
        .begin_rows(&join_a, [(i64::MIN, 100), (i64::MIN, 100)], true)
        .unwrap();
    assert!(driver.slices(&join_a, Side::Left).is_ok());
    assert!(driver.slices(&join_b, Side::Left).is_err());

    // Wrong join_id rejected.
    assert!(driver.finish(&join_b, Side::Left).is_err());
    assert!(driver.begin_stage(&join_b, 1).is_err());
    assert!(unsafe { driver.read(&join_b, 0, &mut batch) }.is_err());

    // Complete task cleanly -> self.work becomes Work::None -> further calls rejected!
    driver.finish(&join_a, Side::Left).unwrap();
    driver.finish(&join_a, Side::Right).unwrap();
    assert_eq!(driver.begin_stage(&join_a, 1).unwrap(), 0);
    assert!(driver.waits_for().is_none());
    assert!(driver.slices(&join_a, Side::Left).is_err());
    assert!(driver.finish(&join_a, Side::Left).is_err());
    assert!(unsafe { driver.read(&join_a, 0, &mut batch) }.is_err());

    // Begin task 1, then advance join_a to next round -> stale epoch rejected everywhere!
    assert_eq!(unsafe { driver.begin(&join_a, 1) }.unwrap(), Some(1));
    assert!(join_a.next_round().unwrap() >= 1);
    assert!(driver.finish(&join_a, Side::Left).is_err());
    assert!(driver.begin_stage(&join_a, 1).is_err());
    assert!(unsafe { driver.read(&join_a, 0, &mut batch) }.is_err());

    // FFI C2 + H1 guards: qdb_time_splice_slices with stale epoch fails; push > BATCH_ROWS fails.
    let mut held_driver = Held::new_for_test(driver, allocator.clone());
    let held_join = Held::new_for_test(join_a, allocator.clone());
    assert_eq!(
        qdb_time_splice_slices(&mut held_driver, &held_join, 0),
        FAILED
    );
    let ts = [10i64];
    let ds = [
        crate::kernel::time::dense(MICRO, &ts),
        crate::kernel::time::dense(SqlType::LONG, &ts),
    ];
    assert_eq!(
        qdb_time_push_splice(
            &mut held_driver,
            &held_join,
            0,
            ds.as_ptr(),
            2,
            [0u8; 2].as_ptr(),
            (BATCH_ROWS + 1) as i32,
        ),
        FAILED
    );
    let store = SpliceStore::new(&cols, (0, MICRO), 2, allocator).unwrap();
    let sdrv = SpliceStoreDriver::new(&store, allocator).unwrap();
    let mut held_sdrv = Held::new_for_test(sdrv, allocator.clone());
    let held_store = Held::new_for_test(store, allocator.clone());
    assert_eq!(
        qdb_time_push_splice_store(
            &mut held_sdrv,
            &held_store,
            0,
            ds.as_ptr(),
            2,
            (BATCH_ROWS + 1) as i32,
        ),
        FAILED
    );

    drop((held_sdrv, held_store, held_driver, held_join, batch, join_b));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn splice_table_store_and_stream_align_on_null_time() {
    use crate::kernel::row_store::ColumnReader;
    use crate::kernel::simd::Tier;
    use crate::kernel::time::clocks::NULL_TIME;
    use crate::kernel::time::table::frames::{FrameDesc, FrameRows, Table};

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // L7: Table side (via RangeDriver::begin_rows -> Slices::begin_range_asc with include_nulls)
    // must include leading NULL_TIME rows in range 0 and exclude them in range 1+, matching Store
    // and Stream inputs!
    let ts_vals = [NULL_TIME, NULL_TIME, 10i64, 20, 30];
    let id_vals = [1i64, 2, 3, 4, 5];
    let frame_cols = [
        crate::kernel::time::dense(MICRO, &ts_vals),
        crate::kernel::time::dense(SqlType::LONG, &id_vals),
    ];
    let frames = [FrameDesc {
        rows: ts_vals.len() as u64,
        first_time: NULL_TIME,
        last_time: 30,
        is_exact: 1,
    }];
    let table = unsafe { Table::new(&frames, &[], allocator) }.unwrap();

    let cols = [(0u32, MICRO), (1u32, SqlType::LONG)];
    let join = Ranges::new(
        RangesParts {
            keys: &[],
            left: SideParts { output: &cols, time: (0, MICRO), keys: &[] },
            right: SideParts { output: &cols, time: (0, MICRO), keys: &[] },
            count: 2,
            width: 2,
            is_ordered: true,
            sources: [
                SideSource::Table { time: 0, symbols: None },
                SideSource::Table { time: 0, symbols: None },
            ],
        },
        allocator,
    )
    .unwrap();
    let mut driver = RangeDriver::new(allocator);
    assert_eq!(join.next_round().unwrap(), 2);

    let read_range_times = |driver: &mut RangeDriver,
                            task: usize,
                            from: i64,
                            to: i64,
                            include_nulls: bool|
     -> Vec<i64> {
        let range = unsafe { driver.begin(&join, task) }.unwrap();
        assert_eq!(range, Some(task));
        driver
            .begin_rows(&join, [(from, to), (from, to)], include_nulls)
            .unwrap();
        let slices = driver.slices(&join, Side::Left).unwrap();
        let mut out = RowBatch::new(allocator);
        let mut got = vec![];
        loop {
            match unsafe { slices.next(&table, &mut out) }.unwrap() {
                crate::kernel::progress::Progress::NeedsInput => {
                    assert_eq!(slices.wanted(), 0);
                    unsafe {
                        slices
                            .open_frame(
                                &table,
                                FrameRows {
                                    columns: &frame_cols,
                                    rows: ts_vals.len(),
                                    lasting: &[0, 0],
                                    passing: None,
                                    is_decided: true,
                                },
                            )
                            .unwrap();
                    }
                }
                crate::kernel::progress::Progress::HasOutput => {
                    let mut r = ColumnReader::new(MICRO, allocator).unwrap();
                    unsafe { r.read(&out.columns()[0], 0, out.rows(), Tier::detect()) }.unwrap();
                    got.extend_from_slice(r.vector().values::<i64>().unwrap());
                }
                _ => break,
            }
        }
        got
    };

    // Range 0 (include_nulls = true): gets NULL_TIME rows + 10.
    assert_eq!(
        read_range_times(&mut driver, 0, i64::MIN, 15, true),
        vec![NULL_TIME, NULL_TIME, 10]
    );
    // Range 1 (include_nulls = false): gets only 20, 30 (zero duplicate NULLs!).
    assert_eq!(
        read_range_times(&mut driver, 1, 15, i64::MAX, false),
        vec![20, 30]
    );

    drop((driver, join, table));
    assert_eq!(tas.rss_mem_used(), 0);
}
