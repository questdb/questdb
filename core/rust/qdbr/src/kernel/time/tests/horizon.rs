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
        (i64::MAX - 5, vec![-1, 5, 6, 7], 7),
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
