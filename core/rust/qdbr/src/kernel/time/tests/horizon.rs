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

//! HORIZON JOIN over collected right sides and tables.

use super::table::TableCase;
use super::*;
use crate::kernel::progress::Progress;
use crate::kernel::time::horizon::{HorizonDriver, HorizonRight, HorizonSide, HorizonSpec};
use crate::kernel::BATCH_ROWS;

/// A join whose left side has a key per right side, then the time, a check and a LONG that
/// tells the row.
struct HorizonCase {
    left: Relation,
    /// Each right side, and whether only left rows that pass the check match it.
    sides: Vec<(RightCase, bool)>,
    /// The sides that are tables.
    tables: Vec<Option<TableCase>>,
    offsets: Vec<i64>,
    /// The most rows of a left batch.
    most: usize,
}

impl HorizonCase {
    /// Right sides with a key of each of the types `keys`, or `None` for one without, and
    /// the unit of their time.
    fn new(
        unit: SqlType,
        keys: &[(Option<SqlType>, SqlType)],
        (left_rows, right_rows): (usize, usize),
        offsets: Vec<i64>,
        rng: &mut StdRng,
    ) -> Self {
        const KEYS: u64 = 7;
        let time = keys.len();
        let gap = |own: SqlType| if own == NANO { 3_000 } else { 3 };
        let mut left = vec![];
        for (at, own) in times(left_rows, gap(unit), Shape::Late, rng)
            .into_iter()
            .enumerate()
        {
            let mut row: Row = vec![];
            for (ty, _) in keys {
                row.push(value(
                    ty.unwrap_or(SqlType::INT),
                    rng.random_range(0..KEYS),
                    false,
                ));
            }
            row.extend([
                long(own),
                Some(vec![rng.random_range(0..2)]),
                long(at as i64),
            ]);
            left.push(row);
        }
        let mut types: Vec<_> = keys
            .iter()
            .map(|(ty, _)| ty.unwrap_or(SqlType::INT))
            .collect();
        types.extend([unit, SqlType::BOOLEAN, SqlType::LONG]);
        let mut sides = vec![];
        for (at, &(ty, own)) in keys.iter().enumerate() {
            let types = vec![
                ty.unwrap_or(SqlType::INT),
                own,
                SqlType::LONG,
                SqlType::VARCHAR,
            ];
            let shape = [Shape::Ascending, Shape::Late, Shape::Random][rng.random_range(0..3)];
            let rows = times(right_rows, gap(own), shape, rng)
                .into_iter()
                .enumerate();
            let rows = rows.map(|(row, time)| {
                let text = value(SqlType::VARCHAR, rng.random_range(0..40), false);
                let key = value(types[0], rng.random_range(0..KEYS), false);
                vec![key, long(time), long(row as i64), text]
            });
            let rows = rows.collect();
            let key = ty.map(|ty| KeyColumn {
                ty,
                build: 0,
                probe: at as u32,
                is_null_equal: true,
            });
            let relation = Relation::new(types, rows, at as i64 + 2, rng);
            let case = RightCase {
                relation,
                keys: key.into_iter().collect(),
                time: 1,
                output: vec![2, 3, 0],
                dense: vec![],
            };
            sides.push((case, rng.random()));
        }
        assert_eq!(types.len(), time + 3);
        let tables = sides.iter().map(|_| None).collect();
        Self {
            left: Relation::new(types, left, 1, rng),
            sides,
            tables,
            offsets,
            most: [2, BATCH_ROWS][rng.random_range(0..2)],
        }
    }

    /// Makes tables of some sides, some of them with a filter.
    fn with_tables(mut self, rng: &mut StdRng) -> Self {
        for (table, (side, _)) in self.tables.iter_mut().zip(self.sides.iter_mut()) {
            let most = [30, 1_000][rng.random_range(0..2)];
            if rng.random_range(0..4) > 0 {
                *table = Some(TableCase::new(side, most, rng.random(), rng));
            }
        }
        self
    }

    /// Has the sides with keys of one type read them from the same left column.
    fn with_shared_keys(mut self) -> Self {
        let types: Vec<_> = self.left.types[..self.sides.len()].to_vec();
        for (side, _) in self.sides.iter_mut() {
            for key in side.keys.iter_mut() {
                key.probe = types.iter().position(|&ty| ty == key.ty).unwrap() as u32;
            }
        }
        self
    }

    /// The rows of the join in its order, up to the first one that fails.
    fn expected(&self) -> Vec<Row> {
        let time = self.sides.len();
        let unit = self.left.types[time];
        let mut expected = vec![];
        for left in &self.left.rows {
            if is_failed_row(left, 0..time as u32 + 2) {
                break;
            }
            let base = time_of(&left[time]);
            for &offset in &self.offsets {
                let horizon = if base == i64::MIN {
                    i64::MIN
                } else {
                    base + offset
                };
                let mut row = left.clone();
                row.extend([long(offset), long(horizon)]);
                for ((side, has_check), table) in self.sides.iter().zip(&self.tables) {
                    let filter = table.as_ref().and_then(|table| table.filter.as_ref());
                    let may_match = !has_check || left[time + 1] != Some(vec![0]);
                    let own = side.relation.types[1];
                    let target = fine_exact(unit, own, horizon);
                    let rows = side.relation.rows.iter().enumerate();
                    let found = rows.filter(|&(at, right)| {
                        let Some(target) = target else {
                            return false;
                        };
                        let Some(row_time) = fine_exact(own, unit, time_of(&right[1])) else {
                            return false;
                        };
                        may_match
                            && filter.is_none_or(|filter| filter[at] != Some(false))
                            && row_time <= target
                            && has_same_key(&side.keys, (&self.left, left), (&side.relation, right))
                    });
                    let found = found.max_by_key(|&(at, right)| (time_of(&right[1]), at));
                    if let (Some((at, _)), Some(filter)) = (found, filter) {
                        if filter[at].is_none() {
                            return expected;
                        }
                    }
                    row.extend(side.output.iter().map(|&column| match found {
                        Some((_, right)) => right[column as usize].clone(),
                        None => null_of(side.relation.types[column as usize]),
                    }));
                }
                expected.push(row);
            }
        }
        expected
    }

    /// The join of some of the rows.
    fn part(&self, rng: &mut StdRng) -> Self {
        let (mut sides, mut tables) = (vec![], vec![]);
        for (at, ((side, has_check), table)) in self.sides.iter().zip(&self.tables).enumerate() {
            let mut side = side.part(at as i64 + 50, rng);
            tables.push(table.as_ref().map(|table| table.part(&mut side, rng)));
            sides.push((side, *has_check));
        }
        Self {
            left: self.left.part(49, rng),
            sides,
            tables,
            offsets: self.offsets.clone(),
            most: self.most,
        }
    }

    fn driver(&self, allocator: &QdbAllocator) -> KernelResult<HorizonDriver> {
        let time = self.sides.len();
        let mut sides = vec![];
        for ((side, has_check), table) in self.sides.iter().zip(&self.tables) {
            let check = has_check.then_some(time as u32 + 1);
            sides.push(match table {
                Some(table) => HorizonSide::Table(table.spec(side, check, allocator)?),
                None => HorizonSide::Collected(side.spec(allocator)?, check),
            });
        }
        let unit = (time as u32, self.left.types[time]);
        let spec = HorizonSpec::new(unit, &self.offsets, &sides, allocator)?;
        HorizonDriver::new(Arc::try_new_in(spec, allocator.clone())?, allocator)
    }

    /// The rows of the join up to the first one that fails, and how many rows of tables it
    /// read.
    fn run(
        &self,
        way: Way,
        rng: &mut StdRng,
        tas: &TestAllocatorState,
    ) -> KernelResult<(Vec<Row>, u64)> {
        let allocator = &tas.allocator();
        self.join(&mut self.driver(allocator)?, way, rng, allocator)
    }

    /// See [`HorizonCase::run`].
    fn join(
        &self,
        driver: &mut HorizonDriver,
        way: Way,
        rng: &mut StdRng,
        allocator: &QdbAllocator,
    ) -> KernelResult<(Vec<Row>, u64)> {
        let (mut collected, mut tables) = (vec![], vec![]);
        for ((side, _), table) in self.sides.iter().zip(&self.tables) {
            let (right, open) = match table {
                Some(table) => (None, Some(table.open(side, allocator)?)),
                None => {
                    let right = side.spec(allocator)?;
                    (side.collect(&right, way, rng, allocator)?, None)
                }
            };
            collected.push(right);
            tables.push(open);
        }
        let each = collected.iter().zip(&tables);
        let rights = each.map(|(right, table)| match (right, table) {
            (_, Some(table)) => HorizonRight::Table(table),
            (right, None) => HorizonRight::Collected(right.as_ref().unwrap()),
        });
        let rights: Vec<_> = rights.collect();
        let mut memory: Vec<_> = rights.iter().map(|_| None).collect();
        let (mut returned, mut outputs) = (vec![], Outputs::new(allocator));
        let mut kept = vec![];
        for range in cut(self.left.rows.len(), self.most, rng) {
            let batch = self.left.batch(&self.left.rows[range.clone()], rng);
            // SAFETY: the batch outlives the reading of its output, here and below.
            unsafe { driver.begin(&rights, &batch.descs, range.len()) }?;
            loop {
                match unsafe { driver.next(&rights, outputs.batch()) }? {
                    Progress::HasOutput => {
                        let rows = outputs.take();
                        assert!(!rows.is_empty());
                        returned.extend(rows);
                    }
                    Progress::Failed => {
                        assert!(outputs.batch().failure().is_some());
                        return Ok((returned, driver.rows_read()));
                    }
                    progress => {
                        let Some((at, search)) = driver.search() else {
                            assert_eq!(progress, Progress::NeedsInput);
                            break;
                        };
                        let (case, table) = (&self.sides[at].0, tables[at].as_ref().unwrap());
                        let own = self.tables[at].as_ref().unwrap();
                        let candidates = outputs.batch();
                        let memory = &mut memory[at];
                        own.answer(case, progress, table, search, candidates, memory, rng)?;
                    }
                }
            }
            assert!(outputs.batch().failure().is_none());
            end_left(batch, &mut outputs, &mut kept, rng);
        }
        Ok((returned, driver.rows_read()))
    }

    fn check(&self, rng: &mut StdRng) {
        let way = Way::any(rng);
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let mut driver = self.driver(allocator).unwrap();
        if rng.random() {
            let former = self.part(rng);
            let own = TestAllocatorState::new();
            let run = former.join(&mut driver, way, rng, &own.allocator());
            run.unwrap();
            renew(&mut driver, rng);
            assert_eq!(own.rss_mem_used(), 0, "memory of the last execution kept");
        }
        let (actual, _) = self.join(&mut driver, way, rng, allocator).unwrap();
        drop(driver);
        assert_eq!(tas.rss_mem_used(), 0);
        let expected = self.expected();
        let what = format!("offsets {:?}, {way:?}", self.offsets);
        assert_eq!(actual.len(), expected.len(), "{what}");
        for (at, (actual, expected)) in actual.iter().zip(&expected).enumerate() {
            assert_eq!(actual, expected, "row {at}, {what}");
        }
    }
}

const KEYED: (Option<SqlType>, SqlType) = (Some(SqlType::SYMBOL), MICRO);
const UNKEYED: (Option<SqlType>, SqlType) = (None, MICRO);

#[test]
fn offsets_join_every_side() {
    let rng = &mut rng();
    let text = (Some(SqlType::VARCHAR), MICRO);
    let sides: [&[_]; 7] = [
        &[],
        &[KEYED],
        &[UNKEYED],
        &[text, KEYED],
        &[UNKEYED, KEYED],
        &[KEYED; 3],
        &[text, KEYED, text, UNKEYED, text],
    ];
    for sides in sides {
        for offsets in [
            vec![0],
            vec![-7],
            vec![-9, 0, 4, 4, 50],
            (-40..40).collect(),
        ] {
            for rows in [(0, 9), (90, 0), (90, 300), (20, 3_000)] {
                let case = HorizonCase::new(MICRO, sides, rows, offsets.clone(), rng);
                case.check(rng);
                let case = case.with_tables(rng);
                case.check(rng);
                case.with_shared_keys().check(rng);
            }
        }
    }
}

/// A join of `count` tables with the same key, the text of a number below `keys` with `len` bytes.
fn with_one_key(count: usize, keys: usize, len: usize, rng: &mut StdRng) -> HorizonCase {
    let sides = vec![(Some(SqlType::VARCHAR), MICRO); count];
    let case = HorizonCase::new(MICRO, &sides, (4 * BATCH_ROWS, 4_000), vec![0], rng);
    let mut case = case.with_shared_keys();
    let text = |number: usize| Some(format!("{:0>len$}", number % keys).into_bytes());
    for (at, row) in case.left.rows.iter_mut().enumerate() {
        // 7 is no divisor of the keys
        (row[0], row[count]) = (text(7 * at), long(2 * at as i64));
    }
    for (table, (side, _)) in case.tables.iter_mut().zip(case.sides.iter_mut()) {
        for (at, row) in side.relation.rows.iter_mut().enumerate() {
            (row[0], row[1]) = (text(at), long(4 * at as i64));
        }
        *table = Some(TableCase::new(side, 1_000, false, rng));
        // the number of the row
        table.as_mut().unwrap().output = vec![2];
        side.output = vec![2];
    }
    case.most = BATCH_ROWS;
    case
}

/// The first offset of an early left row leads to a time before the table, and that of a later
/// one to its first rows: so it looks for an earlier time than any search before it, which may
/// have learned the rows up to the times that it did look for.
#[test]
fn an_offset_that_enters_the_table_finds_no_later_row() {
    let rng = &mut rng();
    let sides = [(Some(SqlType::INT), MICRO)];
    let mut case = HorizonCase::new(MICRO, &sides, (3, 3_000), vec![-1_500, 0], rng);
    let int = |value: i32| Some(value.to_le_bytes().to_vec());
    // no right row has the key of the first left one, which reads the table to its front
    for (row, (key, time)) in case
        .left
        .rows
        .iter_mut()
        .zip([(9, 2_400), (1, 2_600), (0, 3_900)])
    {
        (row[0], row[1]) = (int(key), long(time));
    }
    let (side, has_check) = &mut case.sides[0];
    *has_check = false;
    for (at, row) in side.relation.rows.iter_mut().enumerate() {
        (row[0], row[1]) = (int(at as i32 % 7), long(1_000 + at as i64));
    }
    case.tables[0] = Some(TableCase::new(side, 1_000, false, rng));
    // a left batch per row
    case.most = 1;
    for _ in 0..8 {
        case.check(rng);
    }
}

#[test]
fn tables_with_one_key_forget_its_values_together() {
    let rng = &mut rng();
    for keys in [900, 1_100, 3_500] {
        with_one_key(3, keys, 4, rng).check(rng);
    }
}

#[test]
fn tables_with_one_key_hold_its_values_once() {
    let rng = &mut rng();
    let case = with_one_key(3, 1_000, 1 << 10, rng);
    let tas = TestAllocatorState::new().with_memory_tracker();
    // a MiB of keys, and what the searches need beside them
    tas.set_tracker_limit(5 << 19);
    let way = Way { drivers: 1, has_threads: false, expected_rows: 0 };
    let (rows, _) = case.run(way, rng, &tas).unwrap();
    assert_eq!(rows, case.expected());
}

#[test]
fn later_batches_take_no_memory() {
    const ROWS: usize = 100;
    let rng = &mut rng();
    for has_tables in [false, true] {
        check_later_batches(&format!("tables: {has_tables}"), |batches, tas| {
            let rows = batches * ROWS;
            let text = (Some(SqlType::VARCHAR), MICRO);
            let sides = [text, KEYED, text];
            // the collection of a right side takes memory for its rows
            let right_rows = if has_tables { rows } else { 5_000 };
            let sizes = (rows, right_rows);
            let mut case = HorizonCase::new(MICRO, &sides, sizes, vec![-9, 0, 4], rng);
            case.most = ROWS;
            for (at, row) in case.left.rows.iter_mut().enumerate() {
                row[sides.len()] = long((at * right_rows / rows) as i64);
            }
            for (table, (side, _)) in case.tables.iter_mut().zip(case.sides.iter_mut()) {
                for (at, row) in side.relation.rows.iter_mut().enumerate() {
                    row[1] = long(at as i64);
                }
                if has_tables {
                    *table = Some(TableCase::new(side, 1_000, false, rng));
                }
            }
            let way = Way { drivers: 1, has_threads: false, expected_rows: 0 };
            let (joined, _) = case.run(way, rng, tas).unwrap();
            assert_eq!(joined.len(), rows * case.offsets.len());
        });
    }
}

#[test]
fn more_offsets_than_a_batch_has_rows_join() {
    let rng = &mut rng();
    for count in [BATCH_ROWS, BATCH_ROWS + 1, 2 * BATCH_ROWS, 5_000] {
        let offsets: Vec<i64> = (0..count as i64).map(|at| at / 3).collect();
        let case = HorizonCase::new(MICRO, &[KEYED, UNKEYED], (5, 400), offsets, rng);
        case.check(rng);
        case.with_tables(rng).check(rng);
    }
}

#[test]
fn a_table_is_read_once_for_all_offsets() {
    let rng = &mut rng();
    let tas = TestAllocatorState::new();
    let offsets = (-300..300).collect();
    let mut case = HorizonCase::new(MICRO, &[KEYED], (400, 4_000), offsets, rng);
    // the table goes far beyond the left rows, and has no row of some keys
    for (at, row) in case.left.rows.iter_mut().enumerate() {
        row[1] = long(1_000 + at as i64 / 2);
    }
    let side = &mut case.sides[0].0;
    for (at, row) in side.relation.rows.iter_mut().enumerate() {
        row[1] = long(at as i64);
        row[0] = value(SqlType::SYMBOL, rng.random_range(0..4), false);
    }
    case.tables[0] = Some(TableCase::new(side, 500, false, rng));
    // a group of rows is no larger than the left batch
    case.most = BATCH_ROWS;
    let way = Way { drivers: 1, has_threads: false, expected_rows: 0 };
    let (rows, read) = case.run(way, rng, &tas).unwrap();
    assert_eq!(rows.len(), 400 * 600);
    // a group of 6 left rows reads about 600 rows, and a search for each offset would read
    // the 1,000 rows before the first left row 600 times
    assert!(read < 100 * 700, "read {read} rows");
}

#[test]
fn a_table_finds_the_rows_of_an_earlier_batch_behind_a_later_one() {
    let rng = &mut rng();
    let mut case = HorizonCase::new(MICRO, &[UNKEYED], (3, 40), vec![0, 5_000], rng);
    // the first time of the second batch comes before the table, and its other one behind all
    // times of the first batch, whose latest row is not that of the third one
    for (row, time) in case.left.rows.iter_mut().zip([2_000, 500, 1_500]) {
        row[1] = long(time);
    }
    let side = &mut case.sides[0].0;
    for (at, row) in side.relation.rows.iter_mut().enumerate() {
        row[1] = long(1_000 + 25 * at as i64);
    }
    case.tables[0] = Some(TableCase::new(side, 1_000, false, rng));
    case.most = 1;
    for _ in 0..20 {
        case.check(rng);
    }
}

#[test]
fn sides_of_other_precisions_join() {
    let rng = &mut rng();
    let nano = (Some(SqlType::INT), NANO);
    let offsets = vec![-1_500, -1, 0, 1, 999, 1_000, 40_000];
    for unit in [MICRO, NANO] {
        let sides = [nano, KEYED, UNKEYED];
        let case = HorizonCase::new(unit, &sides, (200, 300), offsets.clone(), rng);
        case.check(rng);
        case.with_tables(rng).check(rng);
    }
}

#[test]
fn rows_before_one_that_fails_are_returned() {
    let rng = &mut rng();
    for column in 0..4 {
        for row in [0, 1, 57, 199] {
            let sides = [KEYED, UNKEYED];
            let mut case = HorizonCase::new(MICRO, &sides, (200, 90), vec![-3, 0, 3], rng);
            case.sides[1].1 = true;
            // the second key is one that no side reads
            let column = if column == 1 { 3 } else { column };
            case.left.rows[row][column] = failed(row as i32);
            case.check(rng);
            case.with_tables(rng).check(rng);
        }
    }
}

#[test]
fn rows_before_a_filter_that_fails_are_returned() {
    let rng = &mut rng();
    for _ in 0..40 {
        let offsets = vec![-30, -3, 0, 3, 90];
        let case = HorizonCase::new(MICRO, &[KEYED, UNKEYED], (200, 400), offsets, rng);
        let mut case = case.with_tables(rng);
        for table in case.tables.iter_mut().flatten() {
            if let Some(filter) = &mut table.filter {
                for _ in 0..rng.random_range(0..6) {
                    let row = rng.random_range(0..filter.len());
                    filter[row] = None;
                }
            }
        }
        case.check(rng);
    }
}

#[test]
fn a_time_that_overflows_fails_after_the_rows_before_it() {
    let rng = &mut rng();
    let tas = TestAllocatorState::new();
    for (time, offsets, offset) in [
        // Valid preceding offsets (-1, 5) emit first; 6 is the first overflowing offset before 7.
        (i64::MAX - 5, vec![-1, 5, 6, 7], 6),
        (i64::MIN + 5, vec![-6, -5, 1], -6),
        (i64::MIN + 5, vec![-5, 0, 1], -5),
    ] {
        let mut case = HorizonCase::new(MICRO, &[KEYED], (3, 20), offsets, rng);
        case.left.rows[0][1] = long(time);
        let error = case.run(Way::any(rng), rng, &tas).unwrap_err();
        let expected = format!("horizon timestamp overflow [timestamp={time}, offset={offset}]");
        assert_eq!(error.message(), expected);
    }
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn null_left_time_stays_null_without_overflow_or_match() {
    let rng = &mut StdRng::seed_from_u64(13);
    let mut case = HorizonCase::new(MICRO, &[KEYED, UNKEYED], (3, 10), vec![-10, 0, 10], rng);
    case.left.rows[0][2] = long(100);
    case.left.rows[1][2] = long(i64::MIN);
    case.left.rows[2][2] = long(200);
    for (side, _) in &mut case.sides {
        for (at, row) in side.relation.rows.iter_mut().enumerate() {
            row[1] = long(if at == 0 {
                i64::MIN + 1
            } else {
                50 + at as i64 * 20
            });
        }
    }
    case.check(rng);
    case.with_tables(rng).check(rng);
}

#[test]
fn a_breach_of_the_memory_limit_leaves_nothing_behind() {
    let seed = crate::kernel::test_seed();
    let rng = &mut StdRng::seed_from_u64(seed);
    let case = HorizonCase::new(MICRO, &[KEYED, UNKEYED], (200, 600), vec![-3, 0, 9], rng);
    let case = case.with_tables(rng);
    breach_everywhere(|tas| {
        // every run does the same
        let rng = &mut StdRng::seed_from_u64(seed + 1);
        let way = Way { drivers: 2, has_threads: false, expected_rows: 0 };
        case.run(way, rng, tas).map(|_| ())
    });
}

#[test]
fn direct_table_gather_and_write_left_oom_leave_nothing_behind() {
    // Single-side fixed-width table HORIZON JOIN with `group.len() <= BATCH_ROWS` exercises
    // `allow_direct = true`, `share_direct`, and `abort_direct` on OOM inside `write_left` /
    // `gather_found` / `copy_noted_only`.
    let rng = &mut StdRng::seed_from_u64(0x4012_0001);
    for side_spec in [KEYED, UNKEYED] {
        let mut case = HorizonCase::new(MICRO, &[side_spec], (32, 120), vec![-10, 0, 10], rng);
        let side = &mut case.sides[0].0;
        let time_col = side.time;
        let mut table = TableCase::new(side, 200, false, rng);
        table.output = vec![time_col, time_col + 1];
        side.output = table.output.clone();
        case.tables[0] = Some(table);
        case.most = 32;
        case.check(rng);
        breach_everywhere(|tas| {
            let mut r = StdRng::seed_from_u64(0x4012_0002);
            let way = Way { drivers: 1, has_threads: false, expected_rows: 0 };
            case.run(way, &mut r, tas).map(|_| ())
        });
    }
}

#[test]
fn horizon_rejects_wrong_rights_len_and_supports_inline_and_spill_ffi_sides() {
    use crate::kernel::boundary::FAILED;
    use crate::kernel::held::{Held, Shared, TypedColumn};
    use crate::kernel::row_store::RowBatch;
    use crate::kernel::time::ffi::joins::{
        qdb_time_begin_horizon, qdb_time_create_horizon, qdb_time_create_horizon_spec,
        qdb_time_create_right, qdb_time_create_right_driver, qdb_time_create_right_spec,
        qdb_time_destroy_horizon, qdb_time_destroy_horizon_spec, qdb_time_destroy_right,
        qdb_time_destroy_right_driver, qdb_time_destroy_right_spec, qdb_time_finish_right,
        qdb_time_merge_right, qdb_time_next_horizon, qdb_time_next_right_round,
        qdb_time_push_right, qdb_time_renew_horizon, HorizonDesc, HorizonHandle, SideDesc,
    };
    use crate::kernel::time::ffi::RightDesc;
    use crate::kernel::time::right::RightSpec;
    use crate::kernel::time::side::{Side, SideDriver};
    use std::ptr::null;

    // 1) H3: HorizonDriver::begin and next reject rights.len() != self.sides.len().
    let rng = &mut StdRng::seed_from_u64(777);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let case = HorizonCase::new(MICRO, &[UNKEYED, UNKEYED], (4, 6), vec![0, 5], rng);
    let mut driver = case.driver(allocator).unwrap();
    let way = Way { drivers: 1, has_threads: false, expected_rows: 0 };
    let r0_spec = case.sides[0].0.spec(allocator).unwrap();
    let r0 = case.sides[0]
        .0
        .collect(&r0_spec, way, rng, allocator)
        .unwrap()
        .unwrap();
    let r1_spec = case.sides[1].0.spec(allocator).unwrap();
    let r1 = case.sides[1]
        .0
        .collect(&r1_spec, way, rng, allocator)
        .unwrap()
        .unwrap();
    let lb = case.left.batch(&case.left.rows, rng);
    let mut out = RowBatch::new(allocator);
    let one = [HorizonRight::Collected(&r0)];
    let two = [HorizonRight::Collected(&r0), HorizonRight::Collected(&r1)];
    let three = [
        HorizonRight::Collected(&r0),
        HorizonRight::Collected(&r1),
        HorizonRight::Collected(&r0),
    ];
    unsafe {
        assert!(driver.begin(&one, &lb.descs, case.left.rows.len()).is_err());
        assert!(driver
            .begin(&three, &lb.descs, case.left.rows.len())
            .is_err());
        driver.begin(&two, &lb.descs, case.left.rows.len()).unwrap();
        assert!(driver.next(&one, &mut out).is_err());
        assert!(driver.next(&three, &mut out).is_err());
    }
    lb.end();
    drop((out, driver, r1, r1_spec, r0, r0_spec));
    assert_eq!(tas.rss_mem_used(), 0);

    // 2) M3 & C2: FFI HorizonHandle exercises inline (<=8) and spill (>8, e.g. 10) right sides,
    //    reuses scratch cleanly across batches & renew, and rejects rows > BATCH_ROWS.
    let alloc_ptr = allocator as *const QdbAllocator;
    let out_col = [TypedColumn { column: 1, ty: SqlType::LONG.code() }];
    let right_desc = RightDesc {
        keys: null(),
        key_count: 0,
        output: out_col.as_ptr(),
        output_count: 1,
        dense: null(),
        dense_count: 0,
        time: TypedColumn { column: 0, ty: MICRO.code() },
        columns: 2,
    };
    let rspec_h = qdb_time_create_right_spec(&right_desc, alloc_ptr);
    assert_ne!(rspec_h, FAILED);
    let rspec_ptr = rspec_h as *mut Shared<RightSpec>;

    let right_h = qdb_time_create_right(rspec_ptr, null(), alloc_ptr, 4, 1);
    assert_ne!(right_h, FAILED);
    let right_ptr = right_h as *mut Held<Side>;
    let rdrv_h = qdb_time_create_right_driver(rspec_ptr, null(), alloc_ptr, 0);
    assert_ne!(rdrv_h, FAILED);
    let rdrv_ptr = rdrv_h as *mut Held<SideDriver>;
    let r_ts = [10i64, 20];
    let r_val = [100i64, 200];
    let r_cols = [
        crate::kernel::time::dense(MICRO, &r_ts),
        crate::kernel::time::dense(SqlType::LONG, &r_val),
    ];
    let lasting = [0u8; 2];
    assert_eq!(
        qdb_time_push_right(
            right_ptr,
            rdrv_ptr,
            r_cols.as_ptr(),
            2,
            lasting.as_ptr(),
            2,
            null(),
            0
        ),
        1
    );
    assert_ne!(qdb_time_finish_right(right_ptr, rdrv_ptr), FAILED);
    while {
        let tasks = qdb_time_next_right_round(right_ptr, null(), 0);
        assert!(tasks >= 0);
        for task in 0..tasks as i32 {
            assert_ne!(qdb_time_merge_right(right_ptr, rdrv_ptr, task), FAILED);
        }
        tasks > 0
    } {}

    let l_ts = [15i64, 25];
    let l_cols = [crate::kernel::time::dense(MICRO, &l_ts)];
    let offsets = [0i64, 5];

    for side_count in [2usize, 10usize] {
        let spec_sides: Vec<SideDesc> = (0..side_count)
            .map(|_| SideDesc { address: rspec_h as u64, is_table: 0, check: -1 })
            .collect();
        let exec_sides: Vec<SideDesc> = (0..side_count)
            .map(|_| SideDesc { address: right_h as u64, is_table: 0, check: -1 })
            .collect();
        let hdesc = HorizonDesc {
            offsets: offsets.as_ptr(),
            offset_count: offsets.len() as i64,
            sides: spec_sides.as_ptr(),
            side_count: side_count as i64,
            time: TypedColumn { column: 0, ty: MICRO.code() },
        };
        let hspec_h = qdb_time_create_horizon_spec(&hdesc, alloc_ptr);
        assert_ne!(hspec_h, FAILED);
        let hspec_ptr = hspec_h as *mut Shared<HorizonSpec>;
        let hdrv_h = qdb_time_create_horizon(hspec_ptr, alloc_ptr);
        assert_ne!(hdrv_h, FAILED);
        let hdrv_ptr = hdrv_h as *mut Held<HorizonHandle>;

        // C2: rows > BATCH_ROWS rejected cleanly.
        assert_eq!(
            qdb_time_begin_horizon(
                hdrv_ptr,
                exec_sides.as_ptr(),
                side_count as i32,
                l_cols.as_ptr(),
                1,
                (BATCH_ROWS + 1) as i32,
            ),
            FAILED
        );
        // Valid execution across two batches to verify reusable scratch & renew.
        let mut batch = Held::new_for_test(RowBatch::new(allocator), allocator.clone());
        let batch_ptr = &mut batch as *mut Held<RowBatch>;
        for _ in 0..2 {
            assert_ne!(
                qdb_time_begin_horizon(
                    hdrv_ptr,
                    exec_sides.as_ptr(),
                    side_count as i32,
                    l_cols.as_ptr(),
                    1,
                    2,
                ),
                FAILED
            );
            let mut total_rows = 0;
            loop {
                let code = qdb_time_next_horizon(
                    hdrv_ptr,
                    exec_sides.as_ptr(),
                    side_count as i32,
                    batch_ptr,
                );
                assert!(code >= 0);
                if code == Progress::HasOutput.code() {
                    total_rows += batch.value.rows();
                } else {
                    assert_eq!(code, Progress::NeedsInput.code());
                    break;
                }
            }
            assert_eq!(total_rows, 4);
            assert_ne!(qdb_time_renew_horizon(hdrv_ptr, 0), FAILED);
        }
        drop(batch);
        qdb_time_destroy_horizon(hdrv_ptr);
        qdb_time_destroy_horizon_spec(hspec_ptr);
    }

    qdb_time_destroy_right_driver(rdrv_ptr);
    qdb_time_destroy_right(right_ptr);
    qdb_time_destroy_right_spec(rspec_ptr);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn horizon_wide_span_kway_merge_and_collected_lanes_match_oracle() {
    let mut rng = StdRng::seed_from_u64(0xA220_2601);

    // 1. Dense ascending left batches with wide-span disjoint offsets, overlapping K = 1, 2, 3,
    //    16, 64 offsets, mixed spans, duplicate offsets, negative/zero/positive offsets, and
    //    unsorted left timestamps across BOTH Table and Collected right sides (keyed & unkeyed,
    //    filtered & unfiltered).
    let offset_sets: Vec<(&str, Vec<i64>)> = vec![
        ("k1_zero", vec![0]),
        ("k2_disjoint", vec![-10_000, 10_000]),
        ("k2_overlap", vec![-2, 2]),
        ("k3_mixed_dup", vec![-10_000, 0, 0]),
        (
            "k5_wide_disjoint",
            vec![-20_000, -10_000, 0, 10_000, 20_000],
        ),
        (
            "k16_mixed",
            vec![
                -50_000, -10_000, -20, -10, -5, -5, 0, 0, 5, 10, 20, 5_000, 5_005, 10_000, 30_000,
                60_000,
            ],
        ),
        ("k64_overlap", (0..64).map(|i| (i / 2) * 4 - 60).collect()),
    ];

    for (label, offsets) in &offset_sets {
        for (left_rows, batch_cap, ascending) in [
            (256, BATCH_ROWS, true),
            (5, 5, true),     // V < K transpose path for k16 / k64
            (1, 1, true),     // V == 1 single-row path
            (120, 40, false), // unsorted fallback across multiple batches
        ] {
            let sides = [KEYED, UNKEYED];
            let mut case =
                HorizonCase::new(MICRO, &sides, (left_rows, 2_000), offsets.clone(), &mut rng);
            case.most = batch_cap;
            for (at, row) in case.left.rows.iter_mut().enumerate() {
                let ts = if ascending {
                    if at == 0 && left_rows >= 4 {
                        i64::MIN // NULL_TIME leading row (still ascending!)
                    } else {
                        50_000 + at as i64 * 2
                    }
                } else {
                    50_000 + ((at * 37) % 500) as i64
                };
                row[2] = long(ts);
            }
            for (side, _) in &mut case.sides {
                for (at, row) in side.relation.rows.iter_mut().enumerate() {
                    row[1] = long(25_000 + at as i64 * 50);
                }
            }
            // Check Collected right sides (exercises unkeyed lane-by-lane count_all & keyed
            // per-(head, lane) Places cursors across multi-batch wide spans).
            case.check(&mut rng);
            // Check Table right sides (both filtered and unfiltered).
            let mut table_case = case.with_tables(&mut rng);
            table_case.tables[0] = Some(TableCase::new(
                &mut table_case.sides[0].0,
                250,
                rng.random(),
                &mut rng,
            ));
            table_case.tables[1] = Some(TableCase::new(
                &mut table_case.sides[1].0,
                250,
                rng.random(),
                &mut rng,
            ));
            table_case.check(&mut rng);
            let _ = label;
        }
    }

    // 2. Extreme timestamp boundaries near i64::MIN + 1 and i64::MAX (non-overflowing), plus
    //    mixed MICRO/NANO precision clamping.
    for (unit, right_unit) in [(MICRO, MICRO), (MICRO, NANO), (NANO, MICRO), (NANO, NANO)] {
        let sides = [(Some(SqlType::INT), right_unit), (None, right_unit)];
        let offsets = vec![-10, 0, 10];
        let mut case = HorizonCase::new(unit, &sides, (6, 20), offsets, &mut rng);
        case.most = 6;
        let left_ts = [i64::MIN, i64::MIN + 11, -500, 0, 500, i64::MAX - 10];
        for (row, &t) in case.left.rows.iter_mut().zip(&left_ts) {
            row[2] = long(t);
        }
        for (side, _) in &mut case.sides {
            for (at, row) in side.relation.rows.iter_mut().enumerate() {
                row[1] = long(match at {
                    0 => i64::MIN + 1,
                    19 => i64::MAX,
                    n => -1_000 + n as i64 * 100,
                });
            }
        }
        case.check(&mut rng);
        let mut tcase = case;
        for i in 0..2 {
            tcase.tables[i] = Some(TableCase::new(&mut tcase.sides[i].0, 7, false, &mut rng));
        }
        tcase.check(&mut rng);
    }

    // 3. OOM (`breach_everywhere`) across wide-span, K-way overlapping, and V < K transpose paths
    //    to prove every `HorizonScratch` / `MergeScratch` allocation rolls back with 0 leaks.
    for (rows, offsets) in [
        (64, vec![-10_000, 0, 10_000, 20_000]),
        (64, vec![-10, -5, 0, 5, 10, 15, 20]),
        (4, (0..24).map(|i| i * 2 - 20).collect()),
    ] {
        let mut case = HorizonCase::new(MICRO, &[KEYED, UNKEYED], (rows, 300), offsets, &mut rng);
        case.most = rows;
        for (at, row) in case.left.rows.iter_mut().enumerate() {
            row[2] = long(10_000 + at as i64 * 3);
        }
        for i in 0..2 {
            case.tables[i] = Some(TableCase::new(&mut case.sides[i].0, 100, i == 0, &mut rng));
        }
        breach_everywhere(|tas| {
            let mut r = StdRng::seed_from_u64(0xA220_2602);
            let way = Way { drivers: 1, has_threads: false, expected_rows: 0 };
            case.run(way, &mut r, tas).map(|_| ())
        });
    }
}

#[test]
fn horizon_counting_sort_and_sweep_cover_offsets_snapshots_clocks_and_nulls() {
    let mut rng = StdRng::seed_from_u64(0xB071_2026);

    // 1. Single-SYMBOL table right side (triggers DirectSymbol + PendingHorizon + counting sort
    //    by place + forward sweep + r_next_first snapshot carry-over across overlapping groups).
    let offset_sets: Vec<Vec<i64>> = vec![
        vec![0],
        vec![-100, -50, 0, 50, 100],
        (-10..=10).map(|i| i * 25).collect(), // 21 offsets (dense overlap)
        (-30..=30).map(|i| i * 10).collect(), // 61 offsets (heavy multi-group overlap)
        vec![-20, -20, 0, 0, 20, 20],         // duplicate ascending offsets
    ];

    // Unsorted offsets must be rejected by HorizonSpec::new.
    {
        let tas = TestAllocatorState::new();
        let alloc = &tas.allocator();
        let err = HorizonSpec::new((0, MICRO), &[20, -20, 0], &[], alloc);
        assert!(err.is_err(), "expected unsorted offsets to be rejected");
        assert_eq!(tas.rss_mem_used(), 0);
    }

    for offsets in &offset_sets {
        for &(key_ty, frame_max, batch_most) in &[
            (Some(SqlType::SYMBOL), 4_000usize, 256usize), // single-frame overlap
            (Some(SqlType::SYMBOL), 450, 200),             // multi-frame / partition boundaries
            (Some(SqlType::VARCHAR), 600, 180),            // non-direct key sweep
            (None, 600, 180),                              // unkeyed
        ] {
            let mut case = HorizonCase::new(
                MICRO,
                &[(key_ty, MICRO)],
                (400, 1_600),
                offsets.clone(),
                &mut rng,
            );
            case.most = batch_most;
            // Leading NULL_TIME on left + dense ascending timestamps.
            for (i, row) in case.left.rows.iter_mut().enumerate() {
                row[1] = long(if i == 0 {
                    i64::MIN
                } else {
                    20_000 + i as i64 * 4
                });
            }
            for (i, row) in case.sides[0].0.relation.rows.iter_mut().enumerate() {
                row[1] = long(19_000 + i as i64 * 2);
            }
            case.tables[0] = Some(TableCase::new(
                &mut case.sides[0].0,
                frame_max,
                false,
                &mut rng,
            ));
            case.check(&mut rng);
        }
    }

    // 2. Mixed MICRO/NANO clocks with leading left NULL_TIME and minimum valid right timestamp (`i64::MIN + 1`).
    for &(left_unit, right_unit) in &[(MICRO, NANO), (NANO, MICRO)] {
        let offsets = vec![-50, 0, 50, 100];
        let mut case = HorizonCase::new(
            left_unit,
            &[(Some(SqlType::SYMBOL), right_unit)],
            (120, 500),
            offsets,
            &mut rng,
        );
        case.most = 60;
        let l_step = if left_unit == NANO { 4_000 } else { 4 };
        let r_step = if right_unit == NANO { 2_000 } else { 2 };
        for (i, row) in case.left.rows.iter_mut().enumerate() {
            row[1] = long(if i < 2 {
                i64::MIN
            } else {
                20_000 * l_step + i as i64 * l_step
            });
        }
        for (i, row) in case.sides[0].0.relation.rows.iter_mut().enumerate() {
            row[1] = long(if i == 0 {
                i64::MIN + 1
            } else {
                20_000 * r_step + i as i64 * r_step
            });
        }
        case.tables[0] = Some(TableCase::new(&mut case.sides[0].0, 200, false, &mut rng));
        case.check(&mut rng);
    }

    // 3. OOM (`breach_everywhere`) across PendingHorizon counting sort + forward sweep.
    let mut case = HorizonCase::new(
        MICRO,
        &[(Some(SqlType::SYMBOL), MICRO)],
        (200, 800),
        (-5..=5).map(|i| i * 20).collect(),
        &mut rng,
    );
    case.most = 100;
    for (i, row) in case.left.rows.iter_mut().enumerate() {
        row[1] = long(10_000 + i as i64 * 4);
    }
    for (i, row) in case.sides[0].0.relation.rows.iter_mut().enumerate() {
        row[1] = long(9_800 + i as i64 * 2);
    }
    case.tables[0] = Some(TableCase::new(&mut case.sides[0].0, 350, false, &mut rng));
    breach_everywhere(|tas| {
        let mut r = StdRng::seed_from_u64(0xB071_2027);
        let way = Way { drivers: 1, has_threads: false, expected_rows: 0 };
        case.run(way, &mut r, tas).map(|_| ())
    });
}

#[test]
fn materialize_pending_horizon_advances_track_next_first_when_early_lanes_drop() {
    use crate::kernel::time::table::frames::{FrameDesc, FrameRows, Table};

    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();
    let mut rng = StdRng::seed_from_u64(0xC071_2026);

    // Build a 2-frame SYMBOL right table with exact `first_time = 10_000`:
    // - Frame 0 (`ts = 10_000..13_999`, 300 rows):
    //   row 0 = (sym 'a', ts = 10_000, id = 100)
    //   rows 1..298 = (sym 'b', ts = 10_001..13_498)
    //   row 299 = (sym 'a', ts = 13_500, id = 999)  <-- future row for Group 2's ts = 11_000!
    // - Frame 1 (`ts = 15_000..15_199`, 200 rows): all (sym 'b'), > LEARN_AFTER (100) so backward
    //   search from Group 1 learns row 299 (sym 'a', id = 999) into Track.
    let mut right_rows = Vec::with_capacity(500);
    right_rows.push(vec![
        Some(b"a".to_vec()),
        long(10_000),
        long(100),
        Some(b"early-a".to_vec()),
    ]);
    for i in 1..299i64 {
        right_rows.push(vec![
            Some(b"b".to_vec()),
            long(10_000 + i * 10),
            long(i),
            Some(b"b-row".to_vec()),
        ]);
    }
    right_rows.push(vec![
        Some(b"a".to_vec()),
        long(13_500),
        long(999),
        Some(b"future-a".to_vec()),
    ]);
    for i in 0..200i64 {
        right_rows.push(vec![
            Some(b"b".to_vec()),
            long(15_000 + i),
            long(1_000 + i),
            Some(b"f1-b".to_vec()),
        ]);
    }
    let right_rel = Relation::new(
        vec![SqlType::SYMBOL, MICRO, SqlType::LONG, SqlType::VARCHAR],
        right_rows,
        1,
        &mut rng,
    );
    let right_case = RightCase {
        relation: right_rel,
        keys: vec![KeyColumn {
            ty: SqlType::SYMBOL,
            build: 0,
            probe: 0,
            is_null_equal: false,
        }],
        time: 1,
        output: vec![2],
        dense: vec![],
    };

    // Left batches:
    // - Group 1 (2 rows): ts = [1_000, 1_100], offsets = [0, 14_000].
    //   Lane 0 ([1_000, 1_100]) < first_time (10_000) -> dropped in materialize_pending_horizon!
    //   Lane 1 ([15_000, 15_100]) lands in Frame 1 while min_ts (1_000) < Frame 1's times[0]
    //   (15_000) -> forces fallback from `next_pending_horizon` to `materialize_pending_horizon`.
    // - Group 2 (2 rows): ts = [11_000, 11_100], offsets = [0, 14_000].
    //   Lane 0 ([11_000, 11_100]) is >= Group 1's first_active (10_000) and < Group 1's
    //   targets.through[0] (15_000). Without advancing `track.next_first` to 15_000 in
    //   `materialize_pending_horizon`, Group 2 would reuse Track and wrongly return future id 999!
    let left_rel = Relation::new(
        vec![SqlType::SYMBOL, MICRO, SqlType::LONG],
        vec![
            vec![Some(b"a".to_vec()), long(1_000), long(0)],
            vec![Some(b"a".to_vec()), long(1_100), long(1)],
            vec![Some(b"a".to_vec()), long(11_000), long(2)],
            vec![Some(b"a".to_vec()), long(11_100), long(3)],
        ],
        2,
        &mut rng,
    );

    let table_spec = Arc::try_new_in(
        crate::kernel::time::table::search::TableSpec::new(
            crate::kernel::time::table::search::TableParts {
                output: &[(2, SqlType::LONG)],
                time: (1, MICRO),
                keys: &[crate::kernel::key_columns::KeyPart {
                    ty: SqlType::SYMBOL,
                    is_null_equal: false,
                }],
                left_keys: &[0],
                right_keys: &[0],
                check: None,
                is_filtered: false,
            },
            alloc,
        )
        .unwrap(),
        alloc.clone(),
    )
    .unwrap();
    let offsets = [0i64, 14_000];
    let spec = Arc::try_new_in(
        HorizonSpec::new(
            (1, MICRO),
            &offsets,
            &[HorizonSide::Table(table_spec)],
            alloc,
        )
        .unwrap(),
        alloc.clone(),
    )
    .unwrap();
    let mut driver = HorizonDriver::new(spec, alloc).unwrap();

    let frame_descs = [
        FrameDesc {
            first_time: 10_000,
            last_time: 13_500,
            rows: 300,
            is_exact: 1,
        },
        FrameDesc {
            first_time: 15_000,
            last_time: 15_199,
            rows: 200,
            is_exact: 1,
        },
    ];
    let table =
        unsafe { Table::new(&frame_descs, &[right_case.relation.symbol_map(0)], alloc) }.unwrap();
    let f0_batch = right_case
        .relation
        .batch(&right_case.relation.rows[0..300], &mut rng);
    let f1_batch = right_case
        .relation
        .batch(&right_case.relation.rows[300..500], &mut rng);
    let f0_times: Vec<i64> = right_case.relation.rows[0..300]
        .iter()
        .map(|r| time_of(&r[1]))
        .collect();
    let f1_times: Vec<i64> = right_case.relation.rows[300..500]
        .iter()
        .map(|r| time_of(&r[1]))
        .collect();
    let mut f0_descs = f0_batch.descs.clone();
    f0_descs[1] = crate::kernel::time::dense(MICRO, &f0_times);
    let mut f1_descs = f1_batch.descs.clone();
    f1_descs[1] = crate::kernel::time::dense(MICRO, &f1_times);
    let lasting = [1u8; 4];

    let mut outputs = Outputs::new(alloc);
    let mut results: Vec<(i64, i64)> = Vec::new();
    for range in [0..2usize, 2..4usize] {
        let l_batch = left_rel.batch(&left_rel.rows[range.clone()], &mut rng);
        let rights = [HorizonRight::Table(&table)];
        unsafe { driver.begin(&rights, &l_batch.descs, range.len()) }.unwrap();
        loop {
            match unsafe { driver.next(&rights, outputs.batch()) }.unwrap() {
                Progress::HasOutput => {
                    for row in outputs.take() {
                        let horizon_ts = time_of(&row[4]);
                        let matched_id = time_of(&row[5]);
                        results.push((horizon_ts, matched_id));
                    }
                    outputs.end();
                }
                Progress::NeedsInput => {
                    let Some((_, search)) = driver.search() else {
                        break;
                    };
                    let (descs, rows) = match search.wanted() {
                        0 => (&f0_descs[..], 300),
                        1 => (&f1_descs[..], 200),
                        w => panic!("unexpected wanted frame {w}"),
                    };
                    unsafe {
                        search
                            .open_frame(
                                &table,
                                FrameRows {
                                    columns: descs,
                                    rows,
                                    lasting: &lasting,
                                    passing: None,
                                    is_decided: true,
                                },
                            )
                            .unwrap();
                    }
                }
                other => panic!("unexpected progress {other:?}"),
            }
        }
        l_batch.end();
    }
    // Group 1:
    //   ts=1_000, off=0 -> horizon=1_000 -> no match (i64::MIN)
    //   ts=1_000, off=14_000 -> horizon=15_000 -> id 999 (ts=13_500)
    //   ts=1_100, off=0 -> horizon=1_100 -> no match (i64::MIN)
    //   ts=1_100, off=14_000 -> horizon=15_100 -> id 999 (ts=13_500)
    // Group 2:
    //   ts=11_000, off=0 -> horizon=11_000 -> MUST be id 100 (ts=10_000), NOT future id 999!
    //   ts=11_000, off=14_000 -> horizon=25_000 -> id 999 (ts=13_500)
    //   ts=11_100, off=0 -> horizon=11_100 -> MUST be id 100 (ts=10_000), NOT future id 999!
    //   ts=11_100, off=14_000 -> horizon=25_100 -> id 999 (ts=13_500)
    assert_eq!(
        results,
        vec![
            (1_000, i64::MIN),
            (15_000, 999),
            (1_100, i64::MIN),
            (15_100, 999),
            (11_000, 100),
            (25_000, 999),
            (11_100, 100),
            (25_100, 999),
        ]
    );

    f0_batch.end();
    f1_batch.end();
    drop((driver, outputs, table));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// C4 regression: multi-table `HORIZON JOIN` where two keyed `LONG` right tables share the same
/// `SearchKeys` (`DirectFixed`) must track `sweep_owner` per `TableSearch` so neither table's
/// forward sweep or track flush corrupts the other's matches across frames.
#[test]
fn round2_multi_table_horizon_shared_direct_fixed_sweep_owner() {
    let mut rng = StdRng::seed_from_u64(0x52_C400);
    let sides = [(Some(SqlType::LONG), MICRO), (Some(SqlType::LONG), MICRO)];
    let offsets = vec![-100, 0, 100, 500];
    let mut case = HorizonCase::new(MICRO, &sides, (300, 4_000), offsets, &mut rng);
    case.most = 128;
    // Give both right tables distinct timestamps and keys across multiple frames so both
    // `TableSearch` instances open multiple frames and run dense forward sweeps on `DirectFixed`.
    for (at, row) in case.left.rows.iter_mut().enumerate() {
        let k = (at % 64) as i64;
        row[0] = long(k);
        row[1] = long(k);
        row[2] = long(5_000 + at as i64 * 25);
    }
    for (s_idx, (side, _)) in case.sides.iter_mut().enumerate() {
        for (at, row) in side.relation.rows.iter_mut().enumerate() {
            row[0] = long(((at + s_idx * 7) % 64) as i64);
            row[1] = long(at as i64 * 4 + s_idx as i64);
            row[2] = long((s_idx as i64 + 1) * 100_000 + at as i64);
        }
    }
    for (table, (side, _)) in case.tables.iter_mut().zip(case.sides.iter_mut()) {
        *table = Some(TableCase::new(side, 1_000, false, &mut rng));
    }
    let case = case.with_shared_keys();
    let expected = case.expected();
    let tas = TestAllocatorState::new();
    let (actual, _) = case.run(Way::any(&mut rng), &mut rng, &tas).unwrap();
    assert_eq!(actual, expected);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn row0_partial_offset_overflow_emits_valid_preceding_offsets_first() {
    use crate::kernel::time::right::{Right, RightDriver, RightParts, RightSpec};
    use crate::kernel::tokens::Tokens;

    let tas = TestAllocatorState::new();
    {
        let alloc = tas.allocator();
        let r_spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &[],
                    columns: 2,
                    time: (0, MICRO),
                    output: &[(1, SqlType::LONG)],
                    dense: &[],
                },
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let right = Right::new(Arc::clone(&r_spec), 2, 1, &alloc).unwrap();
        let mut r_driver = RightDriver::new(Arc::clone(&r_spec), 0, &alloc).unwrap();
        let r_ts = [100i64, i64::MAX - 20];
        let r_val = [11i64, 22];
        let r_cols = [
            crate::kernel::time::dense(MICRO, &r_ts),
            crate::kernel::time::dense(SqlType::LONG, &r_val),
        ];
        unsafe {
            r_driver
                .push(&right, &r_cols, 2, Tokens::From(0), &[0; 2])
                .unwrap();
        }
        right.finish(&mut r_driver).unwrap();
        while unsafe { right.next_round(&[0; 2]) }.unwrap() > 0 {
            right.merge(&mut r_driver, 0).unwrap();
        }

        let offsets = [-10i64, 0, 10];
        let spec = Arc::try_new_in(
            HorizonSpec::new(
                (0, MICRO),
                &offsets,
                &[HorizonSide::Collected(r_spec, None)],
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let mut driver = HorizonDriver::new(spec, &alloc).unwrap();
        let mut outputs = Outputs::new(&alloc);
        let rights = [HorizonRight::Collected(&right)];

        // Case 1: row 0 overflows only on the last offset (+10). The preceding valid offsets
        // (-10 and 0) must be emitted first before the overflow error is raised.
        let l_ts = [i64::MAX - 5];
        let l_cols = [crate::kernel::time::dense(MICRO, &l_ts)];
        unsafe { driver.begin(&rights, &l_cols, 1).unwrap() };
        let p1 = unsafe { driver.next(&rights, outputs.batch()).unwrap() };
        assert_eq!(p1, Progress::HasOutput);
        let rows = outputs.take();
        assert_eq!(rows.len(), 2);
        // Output columns: [left_ts, offset, horizon_ts, right_val]
        assert_eq!(time_of(&rows[0][1]), -10);
        assert_eq!(time_of(&rows[0][2]), i64::MAX - 15);
        assert_eq!(time_of(&rows[0][3]), 22);
        assert_eq!(time_of(&rows[1][1]), 0);
        assert_eq!(time_of(&rows[1][2]), i64::MAX - 5);
        assert_eq!(time_of(&rows[1][3]), 22);
        outputs.end();

        let err = unsafe { driver.next(&rights, outputs.batch()) }
            .expect_err("offset +10 must raise timestamp overflow after valid offsets");
        assert!(
            err.to_string().contains("offset=10"),
            "unexpected overflow error: {err}"
        );

        // Case 2: row 0 overflows on offset 0 (-10) -> must error immediately with 0 rows emitted.
        let l_ts_min = [i64::MIN + 5];
        let l_cols_min = [crate::kernel::time::dense(MICRO, &l_ts_min)];
        unsafe { driver.begin(&rights, &l_cols_min, 1).unwrap() };
        let err = unsafe { driver.next(&rights, outputs.batch()) }
            .expect_err("offset -10 must immediately raise timestamp overflow");
        assert!(
            err.to_string().contains("offset=-10"),
            "unexpected overflow error: {err}"
        );
    }
    assert_eq!(tas.rss_mem_used(), 0);
}
