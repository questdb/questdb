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

//! ASOF, LT and HORIZON JOIN with a table on the right.

use super::asof::{AsofCase, Size};
use super::window::Pairing;
use super::*;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::tests::layouts::utf16;
use crate::kernel::key_columns::KeyPart;
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::time::asof::{AsofParts, Nearest};
use crate::kernel::time::dense;
use crate::kernel::time::reach::Reach;
use crate::kernel::time::table::frames::{Frame, FrameDesc, FrameRows, Place, Table};
use crate::kernel::time::table::pairs::PairColumns;
use crate::kernel::time::table::search::{TableParts, TableSearch, TableSpec};
use crate::kernel::time::table::slices::Slices;
use crate::kernel::time::table::TableAsofDriver;
use crate::kernel::BATCH_ROWS;
use std::collections::HashMap;
use std::ops::Range;

/// The rows of a relation in time order, as a table with frames.
pub struct TableCase {
    /// The rows of each frame, some of which have none.
    frames: Vec<Range<usize>>,
    /// Makes what is known of the frames before they open.
    seed: u64,
    /// The columns that the join returns.
    pub output: Vec<u32>,
    /// What the filter tells of each row: `None` for a value that fails.
    pub filter: Option<Vec<Option<bool>>>,
    /// Whether the caller knows some of that before the search reads a frame.
    pub is_tested: bool,
}

/// The memory of an open frame.
pub struct FrameMemory {
    batch: Batch,
    times: Vec<i64>,
    /// See [`FrameRows::passing`].
    passing: Option<Vec<u64>>,
}

impl TableCase {
    /// Sorts the rows of `right`, writes their numbers to the LONG column behind the time,
    /// and cuts them into frames of at most `most` rows. The join returns this column and some
    /// others.
    pub fn new(right: &mut RightCase, most: usize, is_filtered: bool, rng: &mut StdRng) -> Self {
        let rows = &mut right.relation.rows;
        let time = right.time as usize;
        sort_by_time(rows, time);
        for (at, row) in rows.iter_mut().enumerate() {
            row[time + 1] = long(at as i64);
        }
        let output = some_columns(right.relation.types.len(), right.time + 1, rng);
        right.output.clone_from(&output);
        let frames = cut(rows.len(), most, rng);
        let share = [1, 3, 40][rng.random_range(0..3)];
        let seed = rng.random();
        let mut passes = || Some(rng.random_range(0..share + 1) == 0);
        Self {
            frames,
            seed,
            output,
            filter: is_filtered.then(|| rows.iter().map(|_| passes()).collect()),
            is_tested: true,
        }
    }

    /// The rows of `right`, some of those of this table, as another table with these columns.
    pub fn part(&self, right: &mut RightCase, rng: &mut StdRng) -> Self {
        let own = Self::new(right, 100, self.filter.is_some(), rng);
        right.output.clone_from(&self.output);
        Self { output: self.output.clone(), ..own }
    }

    pub fn spec(
        &self,
        right: &RightCase,
        check: Option<u32>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Arc<TableSpec, QdbAllocator>> {
        let types = &right.relation.types;
        let parts = TableParts {
            output: &typed_columns(types, &self.output),
            time: (right.time, types[right.time as usize]),
            keys: &key_parts(right),
            left_keys: &right.keys.iter().map(|key| key.probe).collect::<Vec<_>>(),
            right_keys: &right.keys.iter().map(|key| key.build).collect::<Vec<_>>(),
            check,
            is_filtered: self.filter.is_some(),
        };
        Ok(Arc::try_new_in(
            TableSpec::new(parts, allocator)?,
            allocator.clone(),
        )?)
    }

    pub fn open(&self, right: &RightCase, allocator: &QdbAllocator) -> KernelResult<Table> {
        let rng = &mut StdRng::seed_from_u64(self.seed);
        // the times of the first rows, or times before them, which frames may share
        let is_exact = rng.random_range(0..3) == 0;
        let mut first_time = i64::MIN;
        let frames = self.frames.iter().map(|frame| {
            let rows = &right.relation.rows[frame.clone()];
            if let Some(row) = rows.first() {
                let own = time_of(&row[right.time as usize]);
                first_time = match rng.random_range(0..12) {
                    _ if is_exact => own,
                    0 => own,
                    1 => rng.random_range(first_time..=own),
                    _ => first_time,
                };
            }
            let missing = if is_exact {
                0
            } else {
                [0, 1, 200][rng.random_range(0..3)]
            };
            let last_time = if is_exact {
                rows.last()
                    .map_or(i64::MAX, |row| time_of(&row[right.time as usize]))
            } else {
                i64::MAX
            };
            FrameDesc {
                first_time,
                last_time,
                rows: rows.len() as u64 + missing,
                is_exact: u64::from(is_exact && !rows.is_empty()),
            }
        });
        let keys = right.keys.iter();
        let symbols = keys.map(|key| right.relation.symbol_map(key.build));
        let (frames, symbols): (Vec<_>, Vec<_>) = (frames.collect(), symbols.collect());
        // SAFETY: the dictionaries of the relation last.
        unsafe { Table::new(&frames, &symbols, allocator) }
    }

    /// Puts the frame `number` into `memory`, whose last one nobody may read any more, and
    /// returns its columns and the number of its rows.
    pub fn frame<'a>(
        &self,
        right: &RightCase,
        number: usize,
        memory: &'a mut Option<FrameMemory>,
        rng: &mut StdRng,
    ) -> (&'a [ColumnDesc], usize) {
        if let Some(mut old) = memory.take() {
            old.times.fill(-7);
            old.passing.iter_mut().for_each(|bits| bits.fill(0));
            old.batch.end();
        }
        let rows = &right.relation.rows[self.frames[number].clone()];
        let time = right.time as usize;
        let mut batch = right.relation.batch(rows, rng);
        let times: Vec<_> = rows.iter().map(|row| time_of(&row[time])).collect();
        batch.descs[time] = dense(right.relation.types[time], &times);
        let frame = memory.insert(FrameMemory { batch, times, passing: None });
        (&frame.batch.descs, frame.times.len())
    }

    /// What the caller may know of the filter in the frame `number` before the search reads it:
    /// a bit for each row, set for those that pass or fail with an error and for some others,
    /// and whether these are all. `None` when it knows nothing.
    fn test(&self, number: usize, rng: &mut StdRng) -> Option<(Vec<u64>, bool)> {
        let passes = &self.filter.as_ref()?[self.frames[number].clone()];
        let known = if self.is_tested {
            [0, 50, 100, 100][rng.random_range(0..4)]
        } else {
            0
        };
        let is_kept =
            |passes: &Option<bool>| *passes != Some(false) || rng.random_range(0..100) >= known;
        let kept: Vec<_> = passes.iter().map(is_kept).collect();
        let mut rows = kept.iter().zip(passes);
        let is_decided = rows.all(|(&is_kept, passes)| !is_kept || *passes == Some(true));
        let words = kept.chunks(64).map(|rows| {
            let bits = rows.iter().enumerate();
            bits.fold(0, |word, (at, &is_kept)| word | (is_kept as u64) << at)
        });
        (known > 0).then(|| (words.collect(), is_decided))
    }

    /// Gives a search the frame that it asks for, or the values of the filter for
    /// `candidates`. `memory` has the open frame.
    #[allow(clippy::too_many_arguments)]
    pub fn answer(
        &self,
        right: &RightCase,
        progress: Progress,
        table: &Table,
        search: &mut TableSearch,
        candidates: &RowBatch,
        memory: &mut Option<FrameMemory>,
        rng: &mut StdRng,
    ) -> KernelResult<()> {
        if progress == Progress::NeedsInput {
            let test = self.test(search.wanted(), rng);
            if test
                .as_ref()
                .is_some_and(|(passing, _)| passing.iter().all(|&bits| bits == 0))
            {
                // SAFETY: a frame without rows has no memory.
                return unsafe { search.open_frame(table, FrameRows::default()) };
            }
            self.frame(right, search.wanted(), memory, rng);
            let frame = memory.as_mut().unwrap();
            let is_decided = test.as_ref().is_some_and(|(_, is_decided)| *is_decided);
            frame.passing = test.map(|(passing, _)| passing);
            let frame = FrameRows {
                columns: &frame.batch.descs,
                rows: frame.times.len(),
                passing: frame.passing.as_deref(),
                is_decided,
                ..Default::default()
            };
            // SAFETY: the memory lasts until the search wants another frame.
            return unsafe { search.open_frame(table, frame) };
        }
        assert_eq!(progress, Progress::Evaluate);
        assert!(candidates.rows() > 0);
        let row = right.time as usize + 1;
        let values = read(candidates.columns(), candidates.rows())
            .into_iter()
            .map(|cells| {
                let row = as_long(&cells[row]).unwrap();
                vec![match self.filter.as_ref().unwrap()[row as usize] {
                    Some(passes) => Some(vec![passes as u8]),
                    None => failed(row as i32),
                }]
            });
        let values = Relation::new(vec![SqlType::BOOLEAN], values.collect(), 50, rng);
        let batch = values.batch(&values.rows, rng);
        // SAFETY: the values last for the call.
        unsafe { search.resolve(&batch.descs[0]) }?;
        batch.end();
        Ok(())
    }

    /// Gives a join the values of its filter for `pairs`: of a value of the left side, the
    /// number of a right row and its first column.
    pub fn answer_pairs(
        &self,
        right: &RightCase,
        pairing: Pairing,
        driver: &mut TableAsofDriver,
        pairs: &RowBatch,
        rng: &mut StdRng,
    ) -> KernelResult<()> {
        assert!((1..=BATCH_ROWS).contains(&pairs.rows()));
        let values = read(pairs.columns(), pairs.rows()).into_iter();
        let values = values.map(|pair| {
            let number = as_long(&pair[1]).unwrap() as usize;
            assert_eq!(pair[2], right.relation.rows[number][0]);
            vec![match self.passes(pairing, &pair[0], &pair[1]) {
                Some(passes) => Some(vec![passes as u8]),
                None => failed(number as i32),
            }]
        });
        let values = Relation::new(vec![SqlType::BOOLEAN], values.collect(), 50, rng);
        let batch = values.batch(&values.rows, rng);
        // SAFETY: the values last for the call.
        unsafe { driver.resolve(&batch.descs[0]) }?;
        batch.end();
        Ok(())
    }

    /// Whether the right row `number` passes the filter of the table, and then with `left`
    /// that of the pairs, or `None` when one fails.
    fn passes(&self, pairing: Pairing, left: &Cell, number: &Cell) -> Option<bool> {
        let row = as_long(number).unwrap() as usize;
        let own = self
            .filter
            .as_ref()
            .map_or(Some(true), |filter| filter[row]);
        own.and_then(|passes| {
            if passes {
                pairing.passes(left, number)
            } else {
                Some(false)
            }
        })
    }
}

pub fn key_parts(right: &RightCase) -> Vec<KeyPart> {
    let parts = right.keys.iter();
    parts
        .map(|key| KeyPart { ty: key.ty, is_null_equal: key.is_null_equal })
        .collect()
}

/// An ASOF or LT JOIN with a table. The column behind the time of the right side has the
/// number of the row.
struct Case {
    asof: AsofCase,
    table: TableCase,
    /// A filter over the numbers of a left and a right row.
    pairing: Option<Pairing>,
}

type Drivers = Vec<(TableAsofDriver, Option<FrameMemory>)>;

impl Case {
    fn new(
        keys: &[SqlType],
        units: (SqlType, SqlType),
        size: Size,
        most: usize,
        is_filtered: bool,
        rng: &mut StdRng,
    ) -> Self {
        let mut asof = AsofCase::new(keys, units, size, rng);
        let table = TableCase::new(&mut asof.right, most, is_filtered, rng);
        Self { asof, table, pairing: None }
    }

    fn with_pairs(mut self, share: i64) -> Self {
        self.asof.tolerance = None;
        self.pairing = Some(Pairing { has_filter: true, share, fails_at: 0 });
        self
    }

    /// The join of some of the rows.
    fn part(&self, rng: &mut StdRng) -> Self {
        let mut asof = self.asof.part(rng);
        let table = self.table.part(&mut asof.right, rng);
        Self { asof, table, pairing: self.pairing }
    }

    /// The rows of the join up to the first left row whose search fails. A pair for which the filter
    /// of both sides fails is a match with values that fail, all of them.
    fn expected(&self) -> Vec<Row> {
        let (row, number) = (self.asof.time() + 2, self.asof.time() + 1);
        let all = Pairing { has_filter: false, share: 0, fails_at: 0 };
        let pairing = self.pairing.unwrap_or(all);
        let passes = |left: &Row, number: &Cell| self.table.passes(pairing, &left[row], number);
        // a value that fails decides the match like one that holds
        let rows = self
            .asof
            .expected_where(|left, right| passes(left, &right[number]) != Some(false));
        // the plain search, which comes before the pairs of a key
        let own = |number: &Cell| self.table.passes(all, number, number);
        let has_search = self.pairing.is_none() || !self.asof.right.keys.is_empty();
        let latest = self
            .asof
            .expected_where(|_, right| !has_search || own(&right[number]) != Some(false));
        let place = self
            .table
            .output
            .iter()
            .position(|&own| own as usize == number);
        let left = self.asof.left.types.len();
        let number = left + place.unwrap();
        let is_found = |row: &Row| as_long(&row[number]) != Some(i64::MIN);
        let is_right = |row: &Row| !has_search || !is_found(row) || own(&row[number]).is_some();
        let rows = rows.into_iter().zip(&latest);
        let rows = rows.take_while(|(_, latest)| is_right(latest));
        let rows = rows.map(|(mut row, _)| {
            if is_found(&row) && passes(&row, &row[number]).is_none() {
                let error = failed(as_long(&row[number]).unwrap() as i32);
                row[left..].fill(error);
            }
            row
        });
        rows.collect()
    }

    /// Joins a left batch, which outlives the reading of `output`. `memory` has the open frame.
    fn join(
        &self,
        driver: &mut TableAsofDriver,
        table: &Table,
        (columns, rows): (&[ColumnDesc], usize),
        output: &mut RowBatch,
        memory: &mut Option<FrameMemory>,
        rng: &mut StdRng,
    ) -> KernelResult<()> {
        let right = &self.asof.right;
        // SAFETY: see above, and the memory of a frame lasts until the search wants another one.
        unsafe { driver.begin(table, columns, rows) }?;
        loop {
            let progress = unsafe { driver.next(table, output) }?;
            match self.pairing {
                _ if progress == Progress::HasOutput => return Ok(()),
                Some(pairing) if driver.has_pairs() && progress == Progress::Evaluate => {
                    self.table
                        .answer_pairs(right, pairing, driver, output, rng)?;
                }
                _ => {
                    let search = driver.search();
                    self.table
                        .answer(right, progress, table, search, output, memory, rng)?;
                }
            }
        }
    }

    /// Drivers, each with the open frame of its search.
    fn drivers(&self, count: usize, allocator: &QdbAllocator) -> KernelResult<Drivers> {
        let (asof, right) = (&self.asof, &self.asof.right);
        let time = asof.time();
        let check = asof.has_check.then_some(time as u32 + 1);
        let parts = AsofParts {
            nearest: asof.nearest,
            time: (time as u32, asof.left.types[time]),
            before: Reach::Constant(0),
            tolerance: asof.tolerance,
            check,
        };
        let spec = self.table.spec(right, check, allocator)?;
        let left = [time as u32 + 2];
        let types = &right.relation.types;
        // the output may lack the last one
        let own = [(time as u32 + 1, SqlType::LONG), (0, types[0])];
        let mut states = vec![];
        for _ in 0..count {
            let pairs = self
                .pairing
                .map(|_| PairColumns { left: &left, right: &own });
            let driver = TableAsofDriver::new(&spec, &parts, pairs, allocator)?;
            states.push((driver, None));
        }
        Ok(states)
    }

    /// The rows of the join, whether it failed, and how many rows of the table it read.
    fn run(
        &self,
        drivers: usize,
        batches: &[Range<usize>],
        rng: &mut StdRng,
        tas: &TestAllocatorState,
    ) -> KernelResult<(Vec<Row>, bool, u64)> {
        let allocator = &tas.allocator();
        let (mut drivers, mut outputs) =
            (self.drivers(drivers, allocator)?, Outputs::new(allocator));
        self.join_all(&mut drivers, batches, &mut outputs, rng, allocator)
    }

    /// See [`Case::run`].
    fn join_all(
        &self,
        drivers: &mut Drivers,
        batches: &[Range<usize>],
        outputs: &mut Outputs,
        rng: &mut StdRng,
        allocator: &QdbAllocator,
    ) -> KernelResult<(Vec<Row>, bool, u64)> {
        let table = self.table.open(&self.asof.right, allocator)?;
        let (left, mut kept) = (&self.asof.left, vec![]);
        let (mut rows, mut is_failed) = (vec![], false);
        for range in batches {
            let at = rng.random_range(0..drivers.len());
            let (driver, memory) = &mut drivers[at];
            let batch = left.batch(&left.rows[range.clone()], rng);
            self.join(
                driver,
                &table,
                (&batch.descs, range.len()),
                outputs.batch(),
                memory,
                rng,
            )?;
            is_failed = outputs.batch().failure().is_some();
            let joined = outputs.take();
            assert_eq!(joined.len() < range.len(), is_failed);
            rows.extend(joined);
            if is_failed {
                break;
            }
            end_left(batch, outputs, &mut kept, rng);
        }
        let read = drivers
            .iter_mut()
            .map(|(driver, _)| driver.search().rows_read());
        Ok((rows, is_failed, read.sum()))
    }

    fn check(&self, rng: &mut StdRng) {
        let (drivers, most) = (
            rng.random_range(1..4),
            [7, 300, BATCH_ROWS][rng.random_range(0..3)],
        );
        let what = format!(
            "{:?} of {:?}, {} and {} rows in {} frames, tolerance {:?}, {drivers} drivers, \
             batches of {most}, filtered: {}, {:?}",
            self.asof.nearest,
            self.asof.right.relation.types,
            self.asof.left.rows.len(),
            self.asof.right.relation.rows.len(),
            self.table.frames.len(),
            self.asof.tolerance,
            self.table.filter.is_some(),
            self.pairing
        );
        println!("{what}");
        let tas = TestAllocatorState::new();
        let batches = cut(self.asof.left.rows.len(), most, rng);
        let allocator = &tas.allocator();
        let mut drivers = self.drivers(drivers, allocator).unwrap();
        let (mut former_outputs, mut outputs) = (Outputs::new(allocator), Outputs::new(allocator));
        if rng.random() {
            let former = self.part(rng);
            let batches = cut(former.asof.left.rows.len(), most, rng);
            let table_tas = TestAllocatorState::new();
            let table = &table_tas.allocator();
            let run = former.join_all(&mut drivers, &batches, &mut former_outputs, rng, table);
            run.unwrap();
            for (driver, memory) in drivers.iter_mut() {
                // someone may still have the last output
                renew(driver, rng);
                *memory = None;
            }
            assert_eq!(
                table_tas.rss_mem_used(),
                0,
                "{what}: memory of the last execution kept"
            );
        }
        let run = self.join_all(&mut drivers, &batches, &mut outputs, rng, allocator);
        let (actual, is_failed, _) = run.unwrap();
        drop((drivers, former_outputs, outputs));
        assert_eq!(tas.rss_mem_used(), 0, "{what}: memory left behind");
        let left = &self.asof.left.rows;
        let own = left.iter().position(|row| self.asof.fails_at(row));
        let own = own.unwrap_or(left.len());
        let rows = left.len();
        let expected = self.expected();
        let end = own.min(expected.len());
        assert_eq!(is_failed, end < rows, "{what}: failure");
        assert_eq!(actual.len(), end, "{what}");
        for (at, (actual, expected)) in actual.iter().zip(&expected).enumerate() {
            assert_eq!(actual, expected, "{what}: row {at}");
        }
    }
}

#[test]
fn every_key_type_joins() {
    let rng = &mut rng();
    for ty in KEY_TYPES {
        for keys in [2, 200] {
            for is_filtered in [false, true] {
                let size = Size { left: 700, right: 900, keys };
                Case::new(&[ty], SAME_UNIT, size, 300, is_filtered, rng).check(rng);
            }
        }
    }
    let (symbol, text, int) = (SqlType::SYMBOL, SqlType::VARCHAR, SqlType::INT);
    for keys in [
        &[symbol, symbol][..],
        &[text, symbol],
        &[int, SqlType::SHORT],
    ] {
        for values in [3, 20] {
            let size = Size { left: 700, right: 1_500, keys: values };
            Case::new(keys, SAME_UNIT, size, 700, rng.random(), rng).check(rng);
        }
    }
}

#[test]
fn keys_of_two_precisions_join() {
    let rng = &mut rng();
    for keys in KEYS_OF_MICROS {
        for nanos in [0, 1] {
            let size = Size { left: 700, right: 900, keys: 2 };
            let mut case = Case::new(keys, SAME_UNIT, size, 300, rng.random(), rng);
            let sides = [&mut case.asof.left, &mut case.asof.right.relation];
            mix_key_precisions(sides, nanos, 6, rng);
            case.check(rng);
        }
    }
}

#[test]
fn sides_of_any_size_and_precision_join() {
    let rng = &mut rng();
    let units = [(MICRO, MICRO), (MICRO, NANO), (NANO, MICRO), (NANO, NANO)];
    let sizes = [
        (0, 0),
        (5, 0),
        (0, 5),
        (1, 1),
        (900, 7),
        (7, 9_000),
        (2_200, 900),
    ];
    for (left, right) in sizes {
        for units in units {
            for keys in [&[][..], &[SqlType::SYMBOL], &[SqlType::LONG]] {
                for most in [40, 2_500] {
                    let size = Size { left, right, keys: 60 };
                    Case::new(keys, units, size, most, rng.random_range(0..3) == 0, rng).check(rng);
                }
            }
        }
    }
}

#[test]
fn rows_of_one_time_join_with_the_last_one() {
    let rng = &mut rng();
    for keys in [&[][..], &[SqlType::INT]] {
        for is_filtered in [false, true] {
            for most in [3, 5_000] {
                let size = Size { left: 200, right: 700, keys: 3 };
                let mut case = Case::new(keys, SAME_UNIT, size, most, is_filtered, rng);
                // frames may start and end within a time
                for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
                    row[keys.len()] = long(at as i64 / 90);
                }
                for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
                    row[keys.len()] = long(at as i64 / 15 - 2);
                }
                case.check(rng);
            }
        }
    }
}

#[test]
fn a_cell_that_fails_ends_only_a_join_that_reads_it() {
    let rng = &mut rng();
    for keys in [
        &[][..],
        &[SqlType::INT],
        &[SqlType::SYMBOL, SqlType::VARCHAR],
    ] {
        for _ in 0..20 {
            let size = Size { left: 400, right: 900, keys: 4 };
            let mut case = Case::new(keys, SAME_UNIT, size, 200, true, rng);
            for _ in 0..rng.random_range(1..12) {
                let row = rng.random_range(0..size.right);
                case.table.filter.as_mut().unwrap()[row] = None;
            }
            case.check(rng);
            let (row, column) = (
                rng.random_range(0..size.left),
                rng.random_range(0..keys.len() + 3),
            );
            case.asof.left.rows[row][column] = failed(row as i32);
            case.check(rng);
        }
    }
}

#[test]
fn a_filter_over_both_sides_decides_the_match() {
    let rng = &mut rng();
    let units = [(MICRO, MICRO), (MICRO, NANO), (NANO, MICRO)];
    let (int, symbol, text) = (SqlType::INT, SqlType::SYMBOL, SqlType::VARCHAR);
    for keys in [&[][..], &[int], &[symbol, text]] {
        for (left, right, values) in [(5, 0, 1), (7, 3_000, 1), (900, 40, 3), (300, 900, 4)] {
            for most in [5, 300, 2_500] {
                for share in [1, 3, 200] {
                    let units = units[rng.random_range(0..3)];
                    let size = Size { left, right, keys: values };
                    let is_filtered = rng.random_range(0..3) == 0;
                    let case = Case::new(keys, units, size, most, is_filtered, rng);
                    case.with_pairs(share).check(rng);
                }
            }
        }
    }
    // more pairs than a batch takes, none of which passes
    let size = Size { left: 2_048, right: 300, keys: 1 };
    Case::new(&[], SAME_UNIT, size, 300, false, rng)
        .with_pairs(i64::MAX)
        .check(rng);
}

#[test]
fn a_filter_over_both_sides_that_fails_fails_the_values_of_the_match() {
    let rng = &mut rng();
    for keys in [&[][..], &[SqlType::INT]] {
        for fails_at in [5, 60, 2_000] {
            for _ in 0..6 {
                let size = Size { left: 400, right: 900, keys: 4 };
                let is_filtered = rng.random();
                let mut case =
                    Case::new(keys, SAME_UNIT, size, 200, is_filtered, rng).with_pairs(7);
                case.pairing.as_mut().unwrap().fails_at = fails_at;
                if let Some(filter) = &mut case.table.filter {
                    filter[rng.random_range(0..size.right)] = None;
                }
                case.check(rng);
            }
        }
    }
}

#[test]
fn a_filter_over_both_sides_reads_the_rows_near_a_left_row() {
    let rng = &mut rng();
    let (left, right) = (60, 90_000);
    let size = Size { left, right, keys: 4 };
    let case = Case::new(&[SqlType::INT], SAME_UNIT, size, 20_000, false, rng);
    let mut case = case.with_pairs(3);
    (case.asof.nearest, case.asof.has_check) = (Nearest::NotAfter, false);
    for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
        row[1] = long(at as i64);
        row[0] = value(SqlType::INT, at as u64 % 4, false);
    }
    for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
        row[1] = long((at * right / left) as i64 + 1_000);
        row[0] = value(SqlType::INT, at as u64 % 4, false);
    }
    let tas = TestAllocatorState::new();
    let batches = cut(left, 60, rng);
    let (rows, _, read) = case.run(1, &batches, rng, &tas).unwrap();
    assert_eq!(rows, case.expected());
    // a row passes after three others on average, and few need more than two blocks
    assert!(read <= left as u64 * 64 * 6, "read {read} rows");
}

#[test]
fn a_key_without_a_row_costs_one_pass_over_the_table() {
    let rng = &mut rng();
    let (left, right) = (1_000, 20_000);
    let size = Size { left, right, keys: 40 };
    let mut case = Case::new(&[SqlType::LONG], SAME_UNIT, size, 9_000, false, rng);
    (case.asof.nearest, case.asof.tolerance) = (Nearest::NotAfter, None);
    for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
        row[1] = long(at as i64);
    }
    for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
        row[1] = long((at * right / left) as i64);
        // a key of its own, which the table does not have
        if at % 50 == 0 {
            row[0] = long(1_000_000 + at as i64);
        }
    }
    let tas = TestAllocatorState::new();
    let batches: Vec<_> = (0..20).map(|at| at * 50..(at + 1) * 50).collect();
    let (rows, _, read) = case.run(1, &batches, rng, &tas).unwrap();
    assert_eq!(rows.len(), left);
    for (actual, expected) in rows.iter().zip(&case.expected()) {
        assert_eq!(actual, expected);
    }
    // each batch reads its own rows and those of the one before, and then at most the block of
    // its first row and another one until it learns
    let most = 2 * right + batches.len() * 2 * BATCH_ROWS;
    assert!(read < most as u64, "read {read} rows");
}

#[test]
fn a_symbol_that_the_table_lacks_reads_no_row() {
    let rng = &mut rng();
    let (left, right) = (1_000, 20_000);
    let size = Size { left, right, keys: 40 };
    for keys in [&[SqlType::SYMBOL][..], &[SqlType::SYMBOL, SqlType::INT]] {
        let mut case = Case::new(keys, SAME_UNIT, size, 9_000, false, rng);
        (case.asof.nearest, case.asof.tolerance) = (Nearest::NotAfter, None);
        let Relation { types, mut rows, .. } = case.asof.left;
        rows.iter_mut()
            .for_each(|row| row[0] = Some(utf16("no row has this one")));
        case.asof.left = Relation::new(types, rows, 3, rng);
        let tas = TestAllocatorState::new();
        let batches = cut(left, 300, rng);
        let (rows, _, read) = case.run(1, &batches, rng, &tas).unwrap();
        assert_eq!(rows, case.expected());
        assert_eq!(read, 0);
    }
}

#[test]
fn many_keys_that_come_again_cost_one_pass_over_the_table() {
    let rng = &mut rng();
    let (left, right, keys) = (1_000, 40_000, 20_000);
    let size = Size { left, right, keys: 1 };
    let mut case = Case::new(&[SqlType::LONG], SAME_UNIT, size, 9_000, false, rng);
    (case.asof.nearest, case.asof.tolerance) = (Nearest::NotAfter, None);
    for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
        (row[0], row[1]) = (long(rng.random_range(0..keys)), long(at as i64));
    }
    for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
        let time = (right / 2 + at * right / left / 2) as i64;
        (row[0], row[1]) = (long(rng.random_range(0..keys)), long(time));
    }
    let tas = TestAllocatorState::new();
    let batches: Vec<_> = (0..20).map(|at| at * 50..(at + 1) * 50).collect();
    let (rows, _, read) = case.run(1, &batches, rng, &tas).unwrap();
    assert_eq!(rows.len(), left);
    for (actual, expected) in rows.iter().zip(&case.expected()) {
        assert_eq!(actual, expected);
    }
    let most = right + batches.len() * 2 * BATCH_ROWS;
    assert!(read < most as u64, "read {read} rows");
}

/// A driver that has some of the left rows, and other drivers the rest, reads each row of the table
/// once before its batches, and twice among their rows.
#[test]
fn a_driver_learns_each_row_once_whatever_rows_it_joins() {
    const ROWS: usize = 30_000;
    let rng = &mut rng();
    let size = Size { left: ROWS, right: ROWS, keys: 1 };
    let mut case = Case::new(&[SqlType::LONG], SAME_UNIT, size, 9_000, false, rng);
    (case.asof.nearest, case.asof.tolerance) = (Nearest::NotAfter, None);
    case.asof.has_check = false;
    (case.table.output, case.asof.right.output) = (vec![2], vec![2]);
    let cut = |rows: Range<usize>, most| rows.step_by(most).map(move |at| at..at + most);
    // far from the first rows it learned, the driver joins many small batches
    let far: Vec<_> = cut(9_000..10_000, 1_000)
        .chain(cut(20_000..ROWS, 50))
        .collect();
    // it joins every other thousand of rows, some of which have a key that the table does not have
    let spread = (0..ROWS)
        .step_by(2_000)
        .flat_map(|at| cut(at..at + 1_000, 50));
    for (batches, missing) in [(far, 9_500..9_501), (spread.collect(), 10..ROWS)] {
        for keys in [100, 900] {
            for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
                (row[0], row[1]) = (long(rng.random_range(0..keys)), long(at as i64));
            }
            for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
                (row[0], row[1]) = (long(rng.random_range(0..keys)), long(at as i64));
            }
            for at in missing.clone().step_by(4_000) {
                case.asof.left.rows[at][0] = long(keys + at as i64);
            }
            let mut last = HashMap::new();
            let sides = case
                .asof
                .left
                .rows
                .iter()
                .zip(&case.asof.right.relation.rows);
            let expected = sides.enumerate().map(|(at, (left, right))| {
                last.insert(right[0].clone(), at as i64);
                long(last.get(&left[0]).copied().unwrap_or(i64::MIN))
            });
            let expected: Vec<_> = expected.collect();
            let tas = TestAllocatorState::new();
            let (rows, _, read) = case.run(1, &batches, rng, &tas).unwrap();
            let joined: Vec<_> = batches.iter().cloned().flatten().collect();
            assert_eq!(rows.len(), joined.len());
            for (row, &at) in rows.iter().zip(&joined) {
                assert_eq!(row[4], expected[at], "row {at}");
            }
            let most = ROWS + 2 * joined.len();
            assert!(
                read <= most as u64,
                "{keys} keys: read {read} of {most} rows"
            );
        }
    }
}

#[test]
fn any_number_of_keys_takes_bounded_memory() {
    let rng = &mut rng();
    let size = Size { left: 60_000, right: 500, keys: 1 };
    let mut case = Case::new(&[SqlType::LONG], SAME_UNIT, size, 200, false, rng);
    // even two of them are too far apart for an array over their range
    for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
        row[0] = long(at as i64 * 10_000_019);
    }
    let tas = TestAllocatorState::new().with_memory_tracker();
    tas.set_tracker_limit(1 << 20);
    let batches = cut(size.left, BATCH_ROWS, rng);
    let (rows, _, _) = case.run(1, &batches, rng, &tas).unwrap();
    assert_eq!(rows.len(), size.left);
}

/// To start over costs the driver all rows of the table again, and to keep the keys more memory
/// than the query has.
#[test]
fn a_search_that_reads_far_starts_over_when_memory_is_short() {
    let rng = &mut rng();
    let size = Size { left: 8 * BATCH_ROWS, right: 80_000, keys: 1 };
    let mut case = Case::new(&[SqlType::VARCHAR], SAME_UNIT, size, 9_000, false, rng);
    (case.asof.nearest, case.asof.tolerance) = (Nearest::NotAfter, None);
    case.asof.has_check = false;
    case.table.output = vec![2];
    case.asof.right.output = vec![2];
    let text = |number: usize| Some(format!("{number:0>64}").into_bytes());
    // the table has every 1,000th key, once and at its front
    for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
        (row[0], row[1]) = (text(at * 1_000), long(at as i64));
    }
    for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
        (row[0], row[1]) = (text(at), long((size.right + at) as i64));
    }
    let tas = TestAllocatorState::new().with_memory_tracker();
    // the texts of the left keys alone take 1 MiB
    tas.set_tracker_limit(1 << 20);
    let batches = cut(size.left, BATCH_ROWS, rng);
    let (rows, is_failed, _) = case.run(1, &batches, rng, &tas).unwrap();
    assert!(!is_failed && rows.len() == size.left);
    for (at, row) in rows.iter().enumerate() {
        let found = if at % 1_000 == 0 {
            at as i64 / 1_000
        } else {
            i64::MIN
        };
        assert_eq!(row[4], long(found), "row {at}");
    }
}

/// The rows of each batch take the place of those that the batches before noted for their keys.
#[test]
fn a_search_holds_about_one_row_for_each_key() {
    let rng = &mut rng();
    let (keys, step) = (1_000, 4);
    let size = Size {
        left: 16 * BATCH_ROWS,
        right: step * 16 * BATCH_ROWS,
        keys: 1,
    };
    let mut case = Case::new(&[SqlType::VARCHAR], SAME_UNIT, size, 9_000, false, rng);
    (case.asof.nearest, case.asof.tolerance) = (Nearest::NotAfter, None);
    case.asof.has_check = false;
    let text = |number: usize| Some(format!("{number:0>64}").into_bytes());
    for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
        // 7 is no divisor of the keys, so a batch has all of them
        (row[0], row[1]) = (text(at * 7 % keys), long((at * step + 1_000) as i64));
    }
    for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
        (row[0], row[1], row[3]) = (text(at % keys), long(at as i64), text(at));
    }
    case.table.output = vec![2, 3];
    case.asof.right.output = vec![2, 3];
    let tas = TestAllocatorState::new().with_memory_tracker();
    // two texts, their rows, and what the driver notes of a key, beside the lists and texts of
    // a batch; the matches of all batches have 3 MiB of rows and texts. As the search before it
    // learned, each one learns from its first row on: it copies the last row before the batch of
    // every key, also of those whose left rows all match rows among the batch
    tas.set_tracker_limit(15 << 17);
    let batches = cut(size.left, BATCH_ROWS, rng);
    let (rows, is_failed, _) = case.run(1, &batches, rng, &tas).unwrap();
    assert!(!is_failed && rows.len() == size.left);
    for (at, row) in rows.iter().enumerate() {
        let last = (at * step + 1_000).min(size.right - 1);
        let found = last - (last + keys - at * 7 % keys) % keys;
        assert_eq!(row[4..], [long(found as i64), text(found)], "row {at}");
    }
}

#[test]
fn later_batches_take_no_memory() {
    const ROWS: usize = 100;
    let rng = &mut rng();
    for (keys, has_pairs) in [(5, false), (200, false), (5, true)] {
        check_later_batches(&format!("{keys} keys"), |batches, tas| {
            let size = Size {
                left: batches * ROWS,
                right: 4 * batches * ROWS,
                keys,
            };
            let mut case = Case::new(&[SqlType::VARCHAR], SAME_UNIT, size, 1_000, false, rng);
            case.asof.tolerance = None;
            for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
                row[1] = long(4 * at as i64);
            }
            for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
                row[1] = long(at as i64);
            }
            if has_pairs {
                case = case.with_pairs(3);
            }
            let batches: Vec<_> = (0..batches).map(|at| at * ROWS..(at + 1) * ROWS).collect();
            let (rows, is_failed, _) = case.run(1, &batches, rng, tas).unwrap();
            assert!(!is_failed && rows.len() == size.left);
        });
    }
}

/// A filter over both sides that fails for every pair makes each match one with values that fail.
#[test]
fn values_that_fail_take_no_memory_in_later_batches() {
    const ROWS: usize = 100;
    let rng = &mut rng();
    let batches = 1_000;
    let size = Size {
        left: batches * ROWS,
        right: batches * ROWS,
        keys: 5,
    };
    let mut case = Case::new(&[SqlType::INT], SAME_UNIT, size, 1_000, false, rng).with_pairs(1);
    case.pairing.as_mut().unwrap().fails_at = 1;
    for side in [&mut case.asof.left, &mut case.asof.right.relation] {
        for (at, row) in side.rows.iter_mut().enumerate() {
            row[1] = long(at as i64);
        }
    }
    let tas = TestAllocatorState::new().with_memory_tracker();
    // the errors of all batches have more than 3 MiB
    tas.set_tracker_limit(1 << 20);
    let batches: Vec<_> = (0..batches).map(|at| at * ROWS..(at + 1) * ROWS).collect();
    let (rows, _, _) = case.run(1, &batches, rng, &tas).unwrap();
    assert_eq!(rows.len(), size.left);
    let failures = rows.iter().filter(|row| is_failed(&row[4])).count();
    assert!(failures > size.left / 2, "{failures} matches fail");
}

/// Someone may still read the output of a search, on another thread, when the driver is at a later
/// one: the driver notes the rows of its keys for later searches, drops them, and moves the texts of
/// the others together.
#[test]
fn an_output_stays_as_it_is_while_its_driver_goes_on() {
    let rng = &mut rng();
    for keys in [1, 5, 300] {
        let size = Size { left: 20 * 100, right: 6_000, keys };
        let mut case = Case::new(&[SqlType::VARCHAR], SAME_UNIT, size, 700, false, rng);
        (case.asof.has_check, case.asof.tolerance) = (false, None);
        for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
            row[3] = Some(format!("the text of the row {at:0>64}").into_bytes());
        }
        case.table.output = vec![2, 3];
        case.asof.right.output = vec![2, 3];
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let table = case.table.open(&case.asof.right, allocator).unwrap();
        let mut drivers = case.drivers(1, allocator).unwrap();
        let (driver, memory) = &mut drivers[0];
        let left = &case.asof.left;
        let read_rows = |output: &RowBatch| read(output.columns(), output.rows());
        let mut outputs = vec![];
        for rows in left.rows.chunks(100) {
            let batch = left.batch(rows, rng);
            let mut output = RowBatch::new(allocator);
            let columns = (&batch.descs[..], rows.len());
            case.join(driver, &table, columns, &mut output, memory, rng)
                .unwrap();
            let rows = read_rows(&output);
            outputs.push((Passed((batch, output)), rows));
        }
        drop((table, drivers));
        let mut joined = vec![];
        for (output, rows) in outputs {
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    let Passed((batch, output)) = { output };
                    assert_eq!(read_rows(&output), rows);
                    drop(output);
                    batch.end();
                });
            });
            joined.extend(rows);
        }
        assert_eq!(joined, case.expected());
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn a_search_that_jumps_keeps_what_an_earlier_one_learned() {
    let rng = &mut rng();
    let size = Size { left: 5, right: 2_600, keys: 4 };
    let mut case = Case::new(&[SqlType::LONG], SAME_UNIT, size, 2_600, false, rng);
    (case.asof.nearest, case.asof.tolerance) = (Nearest::NotAfter, None);
    case.asof.has_check = false;
    let (absent, high, both) = (1, 2, 3);
    for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
        let key = match at {
            1_500 => high,
            1_200 | 900 => both,
            _ => 10 + at as i64 % 10,
        };
        (row[0], row[1]) = (long(key), long(at as i64));
    }
    // the first row has the search learn the rows from 1,040 to 1,808, the second one those
    // before them and from there to 2,408, and the others are to find what the two know
    let left = [
        (1_999, high),
        (2_599, absent),
        (2_599, both),
        (2_600, both),
        (2_601, absent),
    ];
    for (row, (time, key)) in case.asof.left.rows.iter_mut().zip(left) {
        (row[0], row[1]) = (long(key), long(time));
    }
    let tas = TestAllocatorState::new();
    let (rows, _, read) = case
        .run(1, &[0..1, 1..2, 2..3, 3..4, 4..5], rng, &tas)
        .unwrap();
    assert_eq!(rows, case.expected());
    // each of the last four reads the rows behind the learned ones once more
    assert!(read <= 2_600 + 4 * 512, "read {read} rows");
}

#[test]
fn a_search_ends_where_the_one_before_it_began() {
    let rng = &mut rng();
    let (left, right) = (2_400, 9_600);
    let size = Size { left, right, keys: 4 };
    let mut case = Case::new(&[SqlType::INT], SAME_UNIT, size, right, false, rng);
    (case.asof.nearest, case.asof.has_check) = (Nearest::NotAfter, false);
    for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
        row[1] = long(at as i64);
        row[0] = value(SqlType::INT, at as u64 % 4, false);
    }
    for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
        row[1] = long((at * right / left) as i64);
        row[0] = value(SqlType::INT, at as u64 % 4, false);
    }
    let tas = TestAllocatorState::new();
    let batches = [0..600, 600..1_200, 1_200..1_800, 1_800..2_400];
    let (rows, _, read) = case.run(1, &batches, rng, &tas).unwrap();
    assert_eq!(rows, case.expected());
    // a search ends among the last rows of the keys that the one before it knows
    assert!(read <= right as u64 + 4 * 16, "read {read} rows");
}

#[test]
fn a_sparse_left_side_skips_the_rows_between_its_times() {
    let rng = &mut rng();
    let (left, right) = (60, 90_000);
    let size = Size { left, right, keys: 4 };
    let mut case = Case::new(&[SqlType::INT], SAME_UNIT, size, 20_000, false, rng);
    (case.asof.nearest, case.asof.has_check) = (Nearest::NotAfter, false);
    for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
        row[1] = long(at as i64);
        row[0] = value(SqlType::INT, at as u64 % 4, false);
    }
    for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
        row[1] = long((at * right / left) as i64 + 10);
        row[0] = value(SqlType::INT, at as u64 % 4, false);
    }
    let tas = TestAllocatorState::new();
    let batches = cut(left, 60, rng);
    let (rows, _, read) = case.run(1, &batches, rng, &tas).unwrap();
    assert_eq!(rows, case.expected());
    // One block for each left row, and one of twice the size for a row that is among the first
    // of a frame: its key may be in the last three rows of the frame before.
    let times: Vec<_> = (0..left).map(|at| at * right / left + 10).collect();
    let is_among_first = |frame: &&Range<usize>| {
        let first = frame.start..frame.start + 3;
        frame.start > 0 && times.iter().any(|time| first.contains(time))
    };
    let split = case.table.frames.iter().filter(is_among_first).count();
    assert!(
        read <= (left + 2 * split) as u64 * 64,
        "read {read} rows, {split} rows at the edge of a frame"
    );
}

#[test]
fn a_search_reads_no_row_out_of_the_tolerance() {
    let rng = &mut rng();
    for keys in [&[][..], &[SqlType::LONG]] {
        let size = Size { left: 4, right: 20_000, keys: 4 };
        let mut case = Case::new(keys, SAME_UNIT, size, 6_000, true, rng);
        (case.asof.nearest, case.asof.tolerance) = (Nearest::NotAfter, Some(1_000));
        case.asof.has_check = false;
        // a row whose key equals none has nothing to search for
        for key in &mut case.asof.right.keys {
            key.is_null_equal = true;
        }
        let time = keys.len();
        for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
            row[time] = long(at as i64);
        }
        for (row, at) in case
            .asof
            .left
            .rows
            .iter_mut()
            .zip([500, 10_000, 10_400, 15_000])
        {
            row[time] = long(at);
        }
        case.table.filter.as_mut().unwrap().fill(Some(false));
        case.table.is_tested = false;
        let tas = TestAllocatorState::new();
        let batch = 0..size.left;
        let batches = std::slice::from_ref(&batch);
        let (rows, _, read) = case.run(1, batches, rng, &tas).unwrap();
        assert_eq!(rows, case.expected());
        // up to 500, from 9,000 to 10,400 and from 14,000 to 15,000
        assert_eq!(read, 501 + 1_401 + 1_001);
    }
}

#[test]
fn a_breach_of_the_memory_limit_leaves_nothing_behind() {
    let seed = crate::kernel::test_seed();
    for (keys, is_filtered, share) in [
        (&[][..], false, None),
        (&[SqlType::SYMBOL, SqlType::VARCHAR], true, None),
        (&[SqlType::SYMBOL], true, Some(3)),
    ] {
        let rng = &mut StdRng::seed_from_u64(seed);
        let size = Size { left: 200, right: 700, keys: 6 };
        let mut case = Case::new(keys, SAME_UNIT, size, 200, is_filtered, rng);
        if let Some(share) = share {
            case = case.with_pairs(share);
        }
        breach_everywhere(|tas| {
            // every run does the same
            let rng = &mut StdRng::seed_from_u64(seed + 1);
            let batches = cut(size.left, 100, rng);
            case.run(2, &batches, rng, tas).map(|_| ())
        });
    }
}

#[test]
fn a_search_opens_few_of_the_frames_that_share_a_time() {
    let rng = &mut rng();
    let size = Size { left: 40, right: 4_000, keys: 1 };
    let mut case = Case::new(&[], SAME_UNIT, size, 1, false, rng);
    case.table.frames = (0..size.right).map(|row| row..row + 1).collect();
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let right = &case.asof.right;
    let rows = &right.relation.rows;
    let time = |row: usize| time_of(&rows[row][right.time as usize]);
    let frames = case.table.frames.len();
    let least = [FrameDesc {
        first_time: i64::MIN,
        last_time: i64::MAX,
        rows: 1,
        is_exact: 0,
    }]
    .repeat(frames);
    for target in [0, 1, 1_999, 3_998, 3_999] {
        // SAFETY: the table has no dictionaries.
        let table = unsafe { Table::new(&least, &[], allocator) }.unwrap();
        let (mut frame, mut memory) = (Frame::new(allocator), None);
        let mut opened = 0;
        let found = loop {
            match table.find(time(target)) {
                Place::Ask(number) => {
                    let (columns, _) = case.table.frame(right, number, &mut memory, rng);
                    let rows = FrameRows { columns, rows: 1, ..Default::default() };
                    // SAFETY: nothing reads the frame later.
                    unsafe { frame.open(&table, number, right.time, rows) }.unwrap();
                    opened += 1;
                }
                found => break found,
            }
        };
        let Place::Frame(found) = found else {
            panic!("no frame has a row that is not after {}", time(target));
        };
        let own = case.table.frames[found].clone();
        assert!(time(own.start) <= time(target));
        assert!(own.end == rows.len() || time(own.end) > time(target));
        assert!(
            opened <= frames.ilog2() + 1,
            "opened {opened} of {frames} frames"
        );
    }
}

#[test]
fn ranges_of_time_have_each_row_of_a_table_once() {
    let rng = &mut rng();
    for rows in [0, 1, 300, 6_000] {
        for _ in 0..8 {
            let size = Size { left: 1, right: rows, keys: 1 };
            let case = Case::new(&[], SAME_UNIT, size, 700, false, rng);
            let right = &case.asof.right;
            let tas = TestAllocatorState::new();
            let allocator = &tas.allocator();
            let table = case.table.open(right, allocator).unwrap();
            let mut slices = Slices::new(right.time, allocator);
            let (mut batch, mut memory) = (RowBatch::new(allocator), None);
            let time = |row: usize| time_of(&right.relation.rows[row][right.time as usize]);
            let borders = (0..rows.min(7)).map(|_| time(rng.random_range(0..rows)));
            let mut borders: Vec<i64> = borders.chain([i64::MIN, i64::MAX]).collect();
            borders.sort();
            for ends in borders.windows(2) {
                slices.begin_range(ends[0], ends[1]).unwrap();
                let mut numbers = vec![];
                loop {
                    if rng.random_range(0..4) == 0 {
                        slices.close_frame();
                        memory = None;
                    }
                    // SAFETY: the memory of a frame lasts until the slices want or close another one.
                    match unsafe { slices.next(&table, &mut batch) }.unwrap() {
                        Progress::NeedsInput => {
                            let (columns, rows) =
                                case.table.frame(right, slices.wanted(), &mut memory, rng);
                            let frame = FrameRows { columns, rows, ..Default::default() };
                            unsafe { slices.open_frame(&table, frame) }.unwrap();
                        }
                        Progress::HasOutput => {
                            let number = right.time as usize + 1;
                            let rows = read(batch.columns(), batch.rows());
                            numbers.extend(rows.iter().map(|row| time_of(&row[number])));
                        }
                        progress => {
                            assert_eq!(progress, Progress::DoneEarly);
                            break;
                        }
                    }
                }
                let expected = (0..rows).filter(|&row| ends[0] < time(row) && time(row) <= ends[1]);
                let expected: Vec<i64> = expected.map(|row| row as i64).collect();
                assert_eq!(numbers, expected, "{ends:?} of {rows} rows");
            }
        }
    }
}

#[test]
fn exact_frame_bounds_skip_unneeded_frames_and_handle_filtered_empty() {
    let rng = &mut rng();
    const FRAME_ROWS: usize = 50;
    const FRAMES: usize = 16;
    const TOTAL: usize = FRAME_ROWS * FRAMES;
    let size = Size { left: 1, right: TOTAL, keys: 1 };
    let mut case = Case::new(&[], SAME_UNIT, size, FRAME_ROWS, false, rng);
    let right = &mut case.asof.right;
    let time_col = right.time as usize;
    // Construct 16 frames with known min/max timestamps, including shared boundary timestamps
    // between frames 7 and 8 and an explicitly empty frame descriptor inserted in between.
    case.table.frames.clear();
    for f in 0..FRAMES {
        let start = f * FRAME_ROWS;
        let end = start + FRAME_ROWS;
        for (offset, row) in right.relation.rows[start..end].iter_mut().enumerate() {
            let ts = if f == 8 && offset == 0 {
                // Share boundary timestamp with end of frame 7
                (7 * 1_000 + (FRAME_ROWS - 1) * 10) as i64
            } else {
                (f * 1_000 + offset * 10) as i64
            };
            row[time_col] = long(ts);
            row[time_col + 1] = long((start + offset) as i64);
        }
        case.table.frames.push(start..end);
    }
    let time = |row: usize| time_of(&right.relation.rows[row][time_col]);
    let mut descs = Vec::with_capacity(FRAMES + 1);
    for (f, range) in case.table.frames.iter().enumerate() {
        if f == 6 {
            // Insert an empty exact frame between frame 5 and frame 6
            descs.push(FrameDesc {
                first_time: 5_900,
                last_time: 5_900,
                rows: 0,
                is_exact: 1,
            });
        }
        descs.push(FrameDesc {
            first_time: time(range.start),
            last_time: time(range.end - 1),
            rows: range.len() as u64,
            is_exact: 1,
        });
    }
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    // SAFETY: table has no dictionaries.
    let table = unsafe { Table::new(&descs, &[], allocator) }.unwrap();
    // Exact descriptors answer Table::find with zero frame opens.
    assert_eq!(table.find(0), Place::Frame(0));
    assert_eq!(table.find(-1), Place::Nowhere);
    // Boundary timestamp shared between original frames 7 and 8 (indices 8 and 9 after empty frame)
    let shared_ts = time(7 * FRAME_ROWS + FRAME_ROWS - 1);
    assert_eq!(table.find(shared_ts), Place::Frame(9));

    // Read a middle range (frames 7..=10 in original numbering, indices 8..=11 in descs).
    let from = time(6 * FRAME_ROWS + FRAME_ROWS - 1);
    let to = time(10 * FRAME_ROWS + FRAME_ROWS - 1);
    let mut slices = Slices::new(right.time, allocator);
    slices.begin_range(from, to).unwrap();
    let (mut batch, mut memory) = (RowBatch::new(allocator), None);
    let mut opened = vec![];
    let mut numbers = vec![];
    loop {
        match unsafe { slices.next(&table, &mut batch) }.unwrap() {
            Progress::NeedsInput => {
                let wanted = slices.wanted();
                opened.push(wanted);
                assert!(
                    (8..=11).contains(&wanted),
                    "opened unrelated frame {wanted}"
                );
                let orig = wanted - 1;
                let (columns, rows) = case.table.frame(right, orig, &mut memory, rng);
                let frame = FrameRows { columns, rows, ..Default::default() };
                unsafe { slices.open_frame(&table, frame) }.unwrap();
            }
            Progress::HasOutput => {
                let rows = read(batch.columns(), batch.rows());
                numbers.extend(rows.iter().map(|row| time_of(&row[time_col + 1])));
            }
            progress => {
                assert_eq!(progress, Progress::DoneEarly);
                break;
            }
        }
    }
    assert_eq!(opened, vec![8, 9, 10, 11]);
    let expected: Vec<i64> = (0..TOTAL)
        .filter(|&row| from < time(row) && time(row) <= to)
        .map(|row| row as i64)
        .collect();
    assert_eq!(numbers, expected);

    // Simulate a filtered-empty exact frame (rows == 0 upon open): Table::find transitions cleanly.
    let mut frame = Frame::new(allocator);
    let empty_rows = FrameRows { columns: &[], rows: 0, ..Default::default() };
    unsafe { frame.open(&table, 9, right.time, empty_rows) }.unwrap();
    assert_eq!(table.find(shared_ts), Place::Frame(8));

    // L1: opening a KNOWN exact frame whose actual first row precedes its declared first_time
    // must be rejected cleanly with an invalid-frame error.
    let bad_descs = [FrameDesc {
        first_time: 1_000,
        last_time: 2_000,
        rows: FRAME_ROWS as u64,
        is_exact: 1,
    }];
    let bad_table = unsafe { Table::new(&bad_descs, &[], allocator) }.unwrap();
    let (cols0, rows0) = case.table.frame(right, 0, &mut memory, rng);
    let bad_rows = FrameRows { columns: cols0, rows: rows0, ..Default::default() };
    let err = unsafe { frame.open(&bad_table, 0, right.time, bad_rows) }
        .expect_err("KNOWN frame with first row before declared first_time must fail");
    assert!(
        err.message().contains("before its time"),
        "unexpected error: {err:?}"
    );
    drop((frame, slices, batch, memory, bad_table, table));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn unkeyed_unfiltered_asof_and_lt_cover_nulls_tolerance_empty_and_large_batches() {
    // Covers Test #10: TableAsofDriver unkeyed unfiltered fast path across NULL left timestamps,
    // exact matches, tolerance, LT vs ASOF, empty right table, out-of-range left timestamps,
    // and single/multi-batch left scans > 512 rows (READ_ROWS).
    let rng = &mut rng();
    for nearest in [Nearest::NotAfter, Nearest::Before] {
        for tolerance in [None, Some(50)] {
            // 1) Empty right table with > 512 left rows (including NULL timestamps).
            let mut empty_case = Case::new(
                &[],
                SAME_UNIT,
                Size { left: 700, right: 0, keys: 1 },
                200,
                false,
                rng,
            );
            (empty_case.asof.nearest, empty_case.asof.tolerance) = (nearest, tolerance);
            empty_case.asof.has_check = false;
            for (at, row) in empty_case.asof.left.rows.iter_mut().enumerate() {
                row[0] = if at % 13 == 0 {
                    null_of(SqlType::TIMESTAMP_MICRO)
                } else {
                    long((at * 10) as i64)
                };
            }
            let tas = TestAllocatorState::new();
            let full_empty = 0..700;
            let (rows, has_failed, _) = empty_case
                .run(1, std::slice::from_ref(&full_empty), rng, &tas)
                .unwrap();
            assert!(!has_failed);
            assert_eq!(rows, empty_case.expected());
            assert_eq!(tas.rss_mem_used(), 0);

            // 2) Populated right table with 1,500 left rows (> READ_ROWS = 512) covering
            //    out-of-range before first right row, exact boundary matches, tolerance misses,
            //    NULL timestamps, and out-of-range past last right row in both 1 big batch and
            //    multi-batch splits.
            let mut case = Case::new(
                &[],
                SAME_UNIT,
                Size { left: 1_500, right: 600, keys: 1 },
                150,
                false,
                rng,
            );
            (case.asof.nearest, case.asof.tolerance) = (nearest, tolerance);
            case.asof.has_check = false;
            for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
                row[0] = long(1_000 + (at * 10) as i64);
            }
            for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
                row[0] = if at % 29 == 0 {
                    null_of(SqlType::TIMESTAMP_MICRO)
                } else if at < 100 {
                    // Strictly before first right row (1_000)
                    long(at as i64)
                } else if at < 1_300 {
                    // Mix exact timestamps (1_000 + k*10) and between-row timestamps
                    long(1_000 + ((at - 100) * 5) as i64)
                } else {
                    // Strictly after last right row (6_990), both within and beyond tolerance
                    long(7_000 + ((at - 1_300) * 10) as i64)
                };
            }
            let full = 0..1_500;
            let split = [0..600, 600..1_200, 1_200..1_500];
            for batches in [std::slice::from_ref(&full), &split[..]] {
                let tas = TestAllocatorState::new();
                let (rows, has_failed, _) = case.run(1, batches, rng, &tas).unwrap();
                assert!(!has_failed);
                assert_eq!(rows, case.expected());
                assert_eq!(tas.rss_mem_used(), 0);
            }
        }
    }
}

#[test]
fn frame_open_rejects_malformed_column_descriptors_and_table_overflow() {
    use crate::kernel::expr::errors::CellError;
    use crate::kernel::expr::input::layout;

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    // Table::new rejects overflowing total row count.
    let overflow_frames = [
        FrameDesc {
            first_time: 0,
            last_time: 10,
            rows: u64::MAX,
            is_exact: 1,
        },
        FrameDesc {
            first_time: 11,
            last_time: 20,
            rows: 1,
            is_exact: 1,
        },
    ];
    // SAFETY: no symbol maps are passed.
    let err = unsafe { Table::new(&overflow_frames, &[], allocator) }
        .err()
        .unwrap();
    assert!(
        err.message().contains("too many rows"),
        "unexpected: {err:?}"
    );

    // Valid single-frame table.
    let times = [10i64, 20, 30, 40];
    let frame_desc = [FrameDesc {
        first_time: 10,
        last_time: 40,
        rows: times.len() as u64,
        is_exact: 1,
    }];
    // SAFETY: no symbol maps are passed.
    let table = unsafe { Table::new(&frame_desc, &[], allocator) }.unwrap();
    let valid_col = dense(MICRO, &times);
    let mut frame = Frame::new(allocator);

    let mut try_open = |number: usize, desc: ColumnDesc, rows: usize| {
        let cols = [desc];
        let frows = FrameRows { columns: &cols, rows, ..Default::default() };
        // SAFETY: tests invalid descriptors rejected before raw pointer deref.
        unsafe { frame.open(&table, number, 0, frows) }
    };

    // Out-of-range frame number.
    assert!(try_open(1, valid_col, 4).is_err());
    // Non-FIXED layout.
    assert!(try_open(0, ColumnDesc { layout: layout::STRING, ..valid_col }, 4).is_err());
    assert!(try_open(0, ColumnDesc { layout: layout::ABSENT, ..valid_col }, 4).is_err());
    // Non-zero error_count.
    let cell_err = CellError::default();
    assert!(try_open(
        0,
        ColumnDesc {
            errors: &raw const cell_err as u64,
            error_count: 1,
            ..valid_col
        },
        4,
    )
    .is_err());
    // Null data pointer when rows > 0.
    assert!(try_open(0, ColumnDesc { data: 0, ..valid_col }, 4).is_err());
    // Misaligned data pointer (4-byte aligned instead of 8-byte aligned).
    assert!(try_open(0, ColumnDesc { data: valid_col.data + 4, ..valid_col }, 4).is_err());
    // Non-8-byte column type.
    assert!(try_open(0, ColumnDesc { ty: SqlType::INT.code(), ..valid_col }, 4).is_err());
    assert!(try_open(
        0,
        ColumnDesc { ty: SqlType::VARCHAR.code(), ..valid_col },
        4
    )
    .is_err());
    // Indexed or non-contiguous descriptor.
    assert!(try_open(0, ColumnDesc { index: 8, ..valid_col }, 4).is_err());
    assert!(try_open(0, ColumnDesc { identity_step: 2, ..valid_col }, 4).is_err());
    assert!(try_open(0, ColumnDesc { identity_start: -1, ..valid_col }, 4).is_err());
    // identity_start + rows exceeds data_size / 8 (both small overshoot and i32::MAX).
    assert!(try_open(0, ColumnDesc { identity_start: 1, ..valid_col }, 4).is_err());
    assert!(try_open(0, ColumnDesc { identity_start: i32::MAX, ..valid_col }, 4).is_err());
    assert!(try_open(0, ColumnDesc { data_size: 24, ..valid_col }, 4).is_err());

    // After every rejected open, frame remains usable for a valid open.
    assert!(try_open(0, valid_col, 4).is_ok());
    drop((frame, table));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn descending_ranges_cover_every_row_once_including_nulls_and_close_frame() {
    let rng = &mut rng();
    for rows in [0, 1, 17, 300, 6_000] {
        for leading_nulls in [0, rows.min(5), rows] {
            let size = Size { left: 1, right: rows, keys: 1 };
            let mut case = Case::new(&[], SAME_UNIT, size, 700, false, rng);
            let time_col = case.asof.right.time as usize;
            for row in case.asof.right.relation.rows[..leading_nulls].iter_mut() {
                row[time_col] = long(i64::MIN);
            }
            let right = &case.asof.right;
            let tas = TestAllocatorState::new();
            let allocator = &tas.allocator();
            let table = case.table.open(right, allocator).unwrap();
            let mut slices = Slices::new(right.time, allocator);
            let (mut batch, mut memory) = (RowBatch::new(allocator), None);
            let time = |row: usize| time_of(&right.relation.rows[row][time_col]);

            // Build sorted unique non-NULL borders; ranges cover:
            //   r = 0..B:  (b_prev, b_curr] (highest first), last range r = R - 1 has include_nulls = true.
            let mut borders: Vec<i64> = (0..rows.min(9))
                .map(|_| time(rng.random_range(0..rows)))
                .filter(|&t| t > i64::MIN)
                .collect();
            borders.sort_unstable();
            borders.dedup();

            // 1) Descending partition covering every row (including leading NULLs last) with zero gaps/dups.
            let mut all_desc = vec![];
            let range_count = borders.len() + 1;
            for r in 0..range_count {
                let include_nulls = r == range_count - 1;
                let from = if r == range_count - 1 {
                    i64::MIN
                } else {
                    borders[range_count - 2 - r]
                };
                let to = if r == 0 {
                    i64::MAX
                } else {
                    borders[range_count - 1 - r]
                };
                slices.begin_range_desc(from, to, include_nulls).unwrap();
                let mut numbers = vec![];
                loop {
                    if rng.random_range(0..4) == 0 {
                        slices.close_frame();
                        memory = None;
                    }
                    // SAFETY: frame memory lives until slices ask for another or close it.
                    match unsafe { slices.next(&table, &mut batch) }.unwrap() {
                        Progress::NeedsInput => {
                            let (columns, count) =
                                case.table.frame(right, slices.wanted(), &mut memory, rng);
                            let frame = FrameRows { columns, rows: count, ..Default::default() };
                            unsafe { slices.open_frame(&table, frame) }.unwrap();
                        }
                        Progress::HasOutput => {
                            // Verify zero-copy reverse descriptor on the dense timestamp column (index == 0, step == -1).
                            let ts_col = &batch.columns()[time_col];
                            if ts_col.index == 0 {
                                assert_eq!(
                                    ts_col.identity_step, -1,
                                    "expected zero-copy reverse step on timestamp column"
                                );
                            }
                            let rows_out = read(batch.columns(), batch.rows());
                            numbers.extend(rows_out.iter().map(|row| time_of(&row[time_col + 1])));
                        }
                        progress => {
                            assert_eq!(progress, Progress::DoneEarly);
                            break;
                        }
                    }
                }
                let expected: Vec<i64> = (0..rows)
                    .rev()
                    .filter(|&row| {
                        let t = time(row);
                        (from < t && t <= to) || (include_nulls && t == i64::MIN)
                    })
                    .map(|row| row as i64)
                    .collect();
                assert_eq!(
                    numbers, expected,
                    "desc range r={r}/{range_count} ({from}, {to}] include_nulls={include_nulls} rows={rows} nulls={leading_nulls}"
                );
                all_desc.extend(numbers);
            }
            let expected_full_desc: Vec<i64> = (0..rows).rev().map(|r| r as i64).collect();
            assert_eq!(all_desc, expected_full_desc);

            // 2) Ascending partition covering every row (including leading NULLs first).
            let mut all_asc = vec![];
            for r in 0..range_count {
                let include_nulls = r == 0;
                let from = if r == 0 { i64::MIN } else { borders[r - 1] };
                let to = if r == range_count - 1 {
                    i64::MAX
                } else {
                    borders[r]
                };
                slices.begin_range_asc(from, to, include_nulls).unwrap();
                let mut numbers = vec![];
                loop {
                    if rng.random_range(0..4) == 0 {
                        slices.close_frame();
                        memory = None;
                    }
                    // SAFETY: frame memory lives until slices ask for another or close it.
                    match unsafe { slices.next(&table, &mut batch) }.unwrap() {
                        Progress::NeedsInput => {
                            let (columns, count) =
                                case.table.frame(right, slices.wanted(), &mut memory, rng);
                            let frame = FrameRows { columns, rows: count, ..Default::default() };
                            unsafe { slices.open_frame(&table, frame) }.unwrap();
                        }
                        Progress::HasOutput => {
                            let rows_out = read(batch.columns(), batch.rows());
                            numbers.extend(rows_out.iter().map(|row| time_of(&row[time_col + 1])));
                        }
                        progress => {
                            assert_eq!(progress, Progress::DoneEarly);
                            break;
                        }
                    }
                }
                let expected: Vec<i64> = (0..rows)
                    .filter(|&row| {
                        let t = time(row);
                        (from < t && t <= to) || (include_nulls && t == i64::MIN)
                    })
                    .map(|row| row as i64)
                    .collect();
                assert_eq!(
                    numbers, expected,
                    "asc range r={r}/{range_count} ({from}, {to}] include_nulls={include_nulls} rows={rows} nulls={leading_nulls}"
                );
                all_asc.extend(numbers);
            }
            let expected_full_asc: Vec<i64> = (0..rows).map(|r| r as i64).collect();
            assert_eq!(all_asc, expected_full_asc);

            drop((batch, memory, slices, table));
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }
}

#[test]
fn descending_and_ascending_ranges_skip_unrelated_exact_empty_and_null_frames() {
    let rng = &mut rng();
    // 10 frames: frame 0 has 3 NULL rows, frame 1 has 1-row tie, frame 2 is empty,
    // frames 3..=6 have exact bounds with shared boundary tie between 4 and 5,
    // frame 7 is filtered-empty (rows == 0 upon open), frames 8..=9 have higher timestamps.
    let mut times_per_frame: Vec<Vec<i64>> = vec![
        vec![i64::MIN, i64::MIN, i64::MIN],
        vec![100],
        vec![],
        vec![100, 100, 200, 250],
        vec![300, 350, 400],
        vec![400, 450, 500],
        vec![600],
        vec![],
        vec![700, 800],
        vec![900],
    ];
    let mut all_times = vec![];
    let mut all_ids = vec![];
    let mut frame_ranges = vec![];
    for frame in &times_per_frame {
        let start = all_times.len();
        for &t in frame {
            all_ids.push(all_times.len() as i64);
            all_times.push(t);
        }
        frame_ranges.push(start..all_times.len());
    }

    let descs: Vec<FrameDesc> = times_per_frame
        .iter()
        .enumerate()
        .map(|(f, frame)| {
            if f == 2 {
                FrameDesc {
                    first_time: 100,
                    last_time: 100,
                    rows: 0,
                    is_exact: 1,
                }
            } else if f == 7 {
                // Claims rows exist, will return rows == 0 when opened (filtered-empty).
                FrameDesc {
                    first_time: 650,
                    last_time: 690,
                    rows: 5,
                    is_exact: 1,
                }
            } else {
                FrameDesc {
                    first_time: *frame.first().unwrap(),
                    last_time: *frame.last().unwrap(),
                    rows: frame.len() as u64,
                    is_exact: 1,
                }
            }
        })
        .collect();

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    // SAFETY: no dictionaries.
    let table = unsafe { Table::new(&descs, &[], allocator) }.unwrap();
    let mut slices = Slices::new(0, allocator);
    let mut batch = RowBatch::new(allocator);

    let mut run_range =
        |slices: &mut Slices, desc: bool, from: i64, to: i64, include_nulls: bool| {
            if desc {
                slices.begin_range_desc(from, to, include_nulls).unwrap();
            } else {
                slices.begin_range_asc(from, to, include_nulls).unwrap();
            }
            let mut opened = vec![];
            let mut ids = vec![];
            loop {
                match unsafe { slices.next(&table, &mut batch) }.unwrap() {
                    Progress::NeedsInput => {
                        let f = slices.wanted();
                        opened.push(f);
                        let r = &frame_ranges[f];
                        if r.is_empty() {
                            let frame = FrameRows { columns: &[], rows: 0, ..Default::default() };
                            unsafe { slices.open_frame(&table, frame) }.unwrap();
                        } else {
                            let cols = [
                                dense(MICRO, &all_times[r.clone()]),
                                dense(SqlType::LONG, &all_ids[r.clone()]),
                            ];
                            let frame = FrameRows {
                                columns: &cols,
                                rows: r.len(),
                                ..Default::default()
                            };
                            unsafe { slices.open_frame(&table, frame) }.unwrap();
                        }
                    }
                    Progress::HasOutput => {
                        if desc {
                            for col in batch.columns() {
                                assert_eq!(col.index, 0);
                                assert_eq!(col.identity_step, -1);
                            }
                        }
                        let rows_out = read(batch.columns(), batch.rows());
                        ids.extend(rows_out.iter().map(|row| time_of(&row[1])));
                    }
                    progress => {
                        assert_eq!(progress, Progress::DoneEarly);
                        break;
                    }
                }
            }
            (ids, opened)
        };

    // Descending middle range (250, 500] skips frames 0..=3 and 6..=9 cleanly.
    let (ids, opened) = run_range(&mut slices, true, 250, 500, false);
    assert_eq!(opened, vec![5, 4]);
    let expected: Vec<i64> = (0..all_times.len())
        .rev()
        .filter(|&i| all_times[i] > 250 && all_times[i] <= 500)
        .map(|i| i as i64)
        .collect();
    assert_eq!(ids, expected);

    // Descending range across filtered-empty frame 7: (550, 750] opens 8, 7 (learns EMPTY), 6.
    let (ids, opened) = run_range(&mut slices, true, 550, 750, false);
    assert_eq!(opened, vec![8, 7, 6]);
    assert_eq!(ids, vec![15, 14]);

    // Second pass over (550, 750] skips now-EMPTY frame 7 completely!
    slices.close_frame();
    let (ids, opened) = run_range(&mut slices, true, 550, 750, false);
    assert_eq!(opened, vec![8, 6]);
    assert_eq!(ids, vec![15, 14]);

    // Descending range with non-MIN `from` AND `include_nulls = true`: emits (600, 900] then NULLs!
    slices.close_frame();
    let (ids, _) = run_range(&mut slices, true, 600, 900, true);
    let mut expected_split: Vec<i64> = (0..all_times.len())
        .rev()
        .filter(|&i| all_times[i] > 600 && all_times[i] <= 900)
        .map(|i| i as i64)
        .collect();
    expected_split.extend((0..3).rev().map(|i| i as i64));
    assert_eq!(ids, expected_split);

    // Descending NULL-only range: `from == i64::MIN, to == i64::MIN, include_nulls = true`.
    slices.close_frame();
    let (ids, _) = run_range(&mut slices, true, i64::MIN, i64::MIN, true);
    assert_eq!(ids, vec![2, 1, 0]);

    // Ascending NULL-only range: `from == i64::MIN, to == i64::MIN, include_nulls = true`.
    slices.close_frame();
    let (ids, _) = run_range(&mut slices, false, i64::MIN, i64::MIN, true);
    assert_eq!(ids, vec![0, 1, 2]);

    // Ascending non-MIN `from` AND `include_nulls = true`: emits NULLs first then (600, 900]!
    slices.close_frame();
    let (ids, _) = run_range(&mut slices, false, 600, 900, true);
    let mut expected_asc_split: Vec<i64> = vec![0, 1, 2];
    expected_asc_split.extend(
        (0..all_times.len())
            .filter(|&i| all_times[i] > 600 && all_times[i] <= 900)
            .map(|i| i as i64),
    );
    assert_eq!(ids, expected_asc_split);

    // Empty descending ranges (`from >= to` with `!include_nulls`, or upper below all rows).
    slices.close_frame();
    let (ids, opened) = run_range(&mut slices, true, 500, 500, false);
    assert!(ids.is_empty());
    assert!(opened.is_empty());
    let (ids, opened) = run_range(&mut slices, true, 500, 400, false);
    assert!(ids.is_empty());
    assert!(opened.is_empty());

    // Keep rng used to match other table tests cleanly.
    let _ = rng.random_range(0..2);
    times_per_frame.clear();
    drop((batch, slices, table));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn descending_range_respects_row_limit_batch_limit_memory_full_and_renew() {
    use crate::kernel::lists::{Excess, Renew};

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let times: Vec<i64> = (0..200).map(|i| (i * 10) as i64).collect();
    let ids: Vec<i64> = (0..200).collect();
    let descs = [
        FrameDesc {
            first_time: 0,
            last_time: 990,
            rows: 100,
            is_exact: 1,
        },
        FrameDesc {
            first_time: 1_000,
            last_time: 1_990,
            rows: 100,
            is_exact: 1,
        },
    ];
    let table = unsafe { Table::new(&descs, &[], allocator) }.unwrap();
    let mut slices = Slices::new(0, allocator);
    let mut batch = RowBatch::new(allocator);

    let open = |slices: &mut Slices| {
        let f = slices.wanted();
        let range = if f == 0 { 0..100 } else { 100..200 };
        let cols = [
            dense(MICRO, &times[range.clone()]),
            dense(SqlType::LONG, &ids[range.clone()]),
        ];
        let frame = FrameRows {
            columns: &cols,
            rows: range.len(),
            ..Default::default()
        };
        unsafe { slices.open_frame(&table, frame) }.unwrap();
    };

    // 1) batch_limit = 17, row_limit = 45 -> chunks of at most 17 rows, total exactly 45 rows.
    slices.begin_range_desc(i64::MIN, i64::MAX, true).unwrap();
    slices.set_batch_limit(Some(17));
    slices.set_row_limit(Some(45));
    let mut got = vec![];
    loop {
        match unsafe { slices.next(&table, &mut batch) }.unwrap() {
            Progress::NeedsInput => open(&mut slices),
            Progress::HasOutput => {
                assert!(batch.rows() <= 17);
                let out = read(batch.columns(), batch.rows());
                got.extend(out.iter().map(|row| time_of(&row[1])));
            }
            Progress::DoneEarly => break,
            other => panic!("unexpected progress: {other:?}"),
        }
    }
    let expected: Vec<i64> = (155..200).rev().collect();
    assert_eq!(got, expected);

    // 2) mark_full() stops descending range on next call.
    slices.begin_range_desc(i64::MIN, i64::MAX, true).unwrap();
    slices.set_batch_limit(Some(10));
    let mut got_before_full = vec![];
    loop {
        match unsafe { slices.next(&table, &mut batch) }.unwrap() {
            Progress::NeedsInput => open(&mut slices),
            Progress::HasOutput => {
                let out = read(batch.columns(), batch.rows());
                got_before_full.extend(out.iter().map(|row| time_of(&row[1])));
                slices.mark_full();
            }
            Progress::DoneEarly => break,
            other => panic!("unexpected progress: {other:?}"),
        }
    }
    assert_eq!(got_before_full, (190..200).rev().collect::<Vec<i64>>());

    // 3) Renew resets descending state cleanly and allows subsequent range reads.
    slices.renew(&mut Excess::new(usize::MAX));
    slices.begin_range_desc(500, 1_050, false).unwrap();
    let mut after_renew = vec![];
    loop {
        match unsafe { slices.next(&table, &mut batch) }.unwrap() {
            Progress::NeedsInput => open(&mut slices),
            Progress::HasOutput => {
                let out = read(batch.columns(), batch.rows());
                after_renew.extend(out.iter().map(|row| time_of(&row[1])));
            }
            Progress::DoneEarly => break,
            other => panic!("unexpected progress: {other:?}"),
        }
    }
    let expected_renew: Vec<i64> = (51..=105).rev().collect();
    assert_eq!(after_renew, expected_renew);

    drop((batch, slices, table));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn standalone_slices_ffi_lifecycle_and_hostile_inputs() {
    use crate::kernel::held::Held;
    use crate::kernel::time::ffi::slices::{
        qdb_time_close_slice_frame, qdb_time_create_slices, qdb_time_destroy_slices,
        qdb_time_next_slice, qdb_time_open_slice_frame, qdb_time_renew_slices,
        qdb_time_slice_frame, qdb_time_slices_begin_range, qdb_time_slices_begin_range_desc,
    };
    use crate::kernel::time::ffi::OpenFrameDesc;
    use std::ptr::{null, null_mut};

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let alloc_ptr = &raw const allocator;

    // Hostile inputs return negative error codes without panicking or leaking.
    assert!(qdb_time_create_slices(-1, alloc_ptr) < 0);
    assert!(qdb_time_create_slices(0, null()) < 0);
    assert!(qdb_time_slices_begin_range(null_mut(), i64::MIN, i64::MAX, 1) < 0);
    assert!(qdb_time_slices_begin_range_desc(null_mut(), i64::MIN, i64::MAX, 1) < 0);
    assert!(qdb_time_renew_slices(null_mut(), 0) < 0);
    qdb_time_destroy_slices(null_mut());

    // Valid standalone Held<Slices> lifecycle: create -> desc -> renew -> asc -> destroy.
    let handle = qdb_time_create_slices(0, alloc_ptr);
    assert!(handle > 0);
    let slices_ptr = handle as *mut Slices;
    let held_ptr = handle as *mut Held<Slices>;

    assert!(qdb_time_renew_slices(held_ptr, -1) < 0);

    let times = [i64::MIN, 10i64, 20, 30];
    let ids = [0i64, 1, 2, 3];
    let frame_desc = [FrameDesc {
        first_time: i64::MIN,
        last_time: 30,
        rows: times.len() as u64,
        is_exact: 1,
    }];
    let table_handle = unsafe {
        crate::kernel::held::make(alloc_ptr, alloc_ptr, |_, alloc| {
            Table::new(&frame_desc, &[], alloc)
        })
    }
    .unwrap();
    let batch_handle = unsafe {
        crate::kernel::held::make(alloc_ptr, alloc_ptr, |_, alloc| Ok(RowBatch::new(alloc)))
    }
    .unwrap();

    assert_eq!(
        qdb_time_slices_begin_range_desc(slices_ptr, i64::MIN, 30, 1),
        0
    );
    assert_eq!(
        qdb_time_next_slice(slices_ptr, table_handle, batch_handle),
        Progress::NeedsInput.code()
    );
    assert_eq!(qdb_time_slice_frame(slices_ptr), 0);

    let cols = [dense(MICRO, &times), dense(SqlType::LONG, &ids)];
    let lasting = [1u8, 1u8];
    let open_desc = OpenFrameDesc {
        columns: cols.as_ptr(),
        lasting: lasting.as_ptr(),
        passing: null(),
        rows: times.len() as i32,
        column_count: cols.len() as i32,
        is_decided: 1,
    };
    assert_eq!(
        qdb_time_open_slice_frame(slices_ptr, table_handle, &raw const open_desc),
        0
    );
    assert_eq!(
        qdb_time_next_slice(slices_ptr, table_handle, batch_handle),
        Progress::HasOutput.code()
    );
    // SAFETY: batch_handle is live and owned by this test.
    let desc_rows = unsafe {
        let b = &(*batch_handle).value;
        read(b.columns(), b.rows())
    };
    let desc_ids: Vec<i64> = desc_rows.iter().map(|row| time_of(&row[1])).collect();
    assert_eq!(desc_ids, vec![3, 2, 1, 0]);
    assert_eq!(
        qdb_time_next_slice(slices_ptr, table_handle, batch_handle),
        Progress::DoneEarly.code()
    );

    assert_eq!(qdb_time_close_slice_frame(slices_ptr), 0);
    assert_eq!(qdb_time_renew_slices(held_ptr, 0), 0);

    // Ascending range with include_nulls = 1 via FFI.
    assert_eq!(qdb_time_slices_begin_range(slices_ptr, i64::MIN, 20, 1), 0);
    assert_eq!(
        qdb_time_next_slice(slices_ptr, table_handle, batch_handle),
        Progress::NeedsInput.code()
    );
    assert_eq!(
        qdb_time_open_slice_frame(slices_ptr, table_handle, &raw const open_desc),
        0
    );
    assert_eq!(
        qdb_time_next_slice(slices_ptr, table_handle, batch_handle),
        Progress::HasOutput.code()
    );
    let asc_rows = unsafe {
        let b = &(*batch_handle).value;
        read(b.columns(), b.rows())
    };
    let asc_ids: Vec<i64> = asc_rows.iter().map(|row| time_of(&row[1])).collect();
    assert_eq!(asc_ids, vec![0, 1, 2]);
    assert_eq!(
        qdb_time_next_slice(slices_ptr, table_handle, batch_handle),
        Progress::DoneEarly.code()
    );

    qdb_time_destroy_slices(held_ptr);
    unsafe {
        crate::kernel::boundary::free_handle(batch_handle);
        crate::kernel::boundary::free_handle(table_handle);
    }
    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn open_frame_preserves_state_on_failed_reopen_and_rejects_short_frames() {
    use crate::kernel::expr::input::layout;

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let times: Vec<i64> = (0..20).map(|i| (i * 10) as i64).collect();
    let ids: Vec<i64> = (0..20).collect();
    let descs = [FrameDesc {
        first_time: 0,
        last_time: 190,
        rows: 20,
        is_exact: 1,
    }];
    let table = unsafe { Table::new(&descs, &[], allocator) }.unwrap();
    let mut slices = Slices::new(0, allocator);
    let mut batch = RowBatch::new(allocator);

    let cols = [dense(MICRO, &times), dense(SqlType::LONG, &ids)];
    let valid_frame = FrameRows { columns: &cols, rows: 20, ..Default::default() };

    // 1) Descending: emit first 5 rows (19..=15), close_frame(), then fail reopen with malformed
    //    descriptor AND with too-few rows before succeeding on valid reopen.
    slices.begin_range_desc(i64::MIN, i64::MAX, true).unwrap();
    slices.set_batch_limit(Some(5));
    assert_eq!(
        unsafe { slices.next(&table, &mut batch) }.unwrap(),
        Progress::NeedsInput
    );
    unsafe { slices.open_frame(&table, valid_frame) }.unwrap();
    assert_eq!(
        unsafe { slices.next(&table, &mut batch) }.unwrap(),
        Progress::HasOutput
    );
    let first_chunk: Vec<i64> = read(batch.columns(), batch.rows())
        .iter()
        .map(|row| time_of(&row[1]))
        .collect();
    assert_eq!(first_chunk, vec![19, 18, 17, 16, 15]);

    slices.close_frame();

    // Malformed descriptor fails open_frame(), leaves wanted_frame intact so next() asks again.
    let bad_cols = [ColumnDesc { layout: layout::STRING, ..cols[0] }, cols[1]];
    let bad_frame = FrameRows { columns: &bad_cols, rows: 20, ..Default::default() };
    assert!(unsafe { slices.open_frame(&table, bad_frame) }.is_err());
    assert_eq!(
        unsafe { slices.next(&table, &mut batch) }.unwrap(),
        Progress::NeedsInput
    );
    assert_eq!(slices.wanted(), 0);

    // Too-few rows (< desc_hi = 15) is rejected cleanly before mutating state.
    let short_cols = [dense(MICRO, &times[..10]), dense(SqlType::LONG, &ids[..10])];
    let short_frame = FrameRows {
        columns: &short_cols,
        rows: 10,
        ..Default::default()
    };
    let err = unsafe { slices.open_frame(&table, short_frame) }.unwrap_err();
    assert!(err.message().contains("fewer rows"), "unexpected: {err:?}");
    assert_eq!(
        unsafe { slices.next(&table, &mut batch) }.unwrap(),
        Progress::NeedsInput
    );
    assert_eq!(slices.wanted(), 0);

    // Valid reopen finishes the remaining 15 rows (14..=0) with zero duplicates or gaps.
    unsafe { slices.open_frame(&table, valid_frame) }.unwrap();
    let mut rest = vec![];
    loop {
        match unsafe { slices.next(&table, &mut batch) }.unwrap() {
            Progress::HasOutput => {
                rest.extend(
                    read(batch.columns(), batch.rows())
                        .iter()
                        .map(|row| time_of(&row[1])),
                );
            }
            Progress::DoneEarly => break,
            other => panic!("unexpected progress: {other:?}"),
        }
    }
    assert_eq!(rest, (0..15).rev().collect::<Vec<i64>>());

    // 2) Ascending: emit first 5 rows (0..5), close_frame(), reject short reopen (< row = 5),
    //    then succeed on valid reopen and emit remaining 15 rows (5..20).
    slices.close_frame();
    slices.begin_range_asc(i64::MIN, i64::MAX, true).unwrap();
    slices.set_batch_limit(Some(5));
    assert_eq!(
        unsafe { slices.next(&table, &mut batch) }.unwrap(),
        Progress::NeedsInput
    );
    unsafe { slices.open_frame(&table, valid_frame) }.unwrap();
    assert_eq!(
        unsafe { slices.next(&table, &mut batch) }.unwrap(),
        Progress::HasOutput
    );
    slices.close_frame();
    let tiny_cols = [dense(MICRO, &times[..3]), dense(SqlType::LONG, &ids[..3])];
    let tiny_frame = FrameRows { columns: &tiny_cols, rows: 3, ..Default::default() };
    let err = unsafe { slices.open_frame(&table, tiny_frame) }.unwrap_err();
    assert!(err.message().contains("fewer rows"), "unexpected: {err:?}");
    assert_eq!(
        unsafe { slices.next(&table, &mut batch) }.unwrap(),
        Progress::NeedsInput
    );
    unsafe { slices.open_frame(&table, valid_frame) }.unwrap();
    let mut asc_rest = vec![];
    loop {
        match unsafe { slices.next(&table, &mut batch) }.unwrap() {
            Progress::HasOutput => {
                asc_rest.extend(
                    read(batch.columns(), batch.rows())
                        .iter()
                        .map(|row| time_of(&row[1])),
                );
            }
            Progress::DoneEarly => break,
            other => panic!("unexpected progress: {other:?}"),
        }
    }
    assert_eq!(asc_rest, (5..20).collect::<Vec<i64>>());

    drop((batch, slices, table));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn range_ffi_extreme_timestamp_boundaries_and_empty_inverted_ranges() {
    use crate::kernel::held::Held;
    use crate::kernel::time::ffi::slices::{
        qdb_time_create_slices, qdb_time_destroy_slices, qdb_time_next_slice,
        qdb_time_open_slice_frame, qdb_time_slice_frame, qdb_time_slices_begin_range,
        qdb_time_slices_begin_range_desc,
    };
    use crate::kernel::time::ffi::OpenFrameDesc;
    use std::ptr::null;

    let tas = TestAllocatorState::new();
    let allocator = tas.allocator();
    let alloc_ptr = &raw const allocator;

    let times = [i64::MIN, i64::MIN, i64::MIN + 1, 0, i64::MAX];
    let ids = [0i64, 1, 2, 3, 4];
    let frame_desc = [FrameDesc {
        first_time: i64::MIN,
        last_time: i64::MAX,
        rows: times.len() as u64,
        is_exact: 1,
    }];
    let table_handle = unsafe {
        crate::kernel::held::make(alloc_ptr, alloc_ptr, |_, alloc| {
            Table::new(&frame_desc, &[], alloc)
        })
    }
    .unwrap();
    let batch_handle = unsafe {
        crate::kernel::held::make(alloc_ptr, alloc_ptr, |_, alloc| Ok(RowBatch::new(alloc)))
    }
    .unwrap();
    let handle = qdb_time_create_slices(0, alloc_ptr);
    assert!(handle > 0);
    let slices_ptr = handle as *mut Slices;
    let held_ptr = handle as *mut Held<Slices>;

    let cols = [dense(MICRO, &times), dense(SqlType::LONG, &ids)];
    let lasting = [1u8, 1u8];
    let open_desc = OpenFrameDesc {
        columns: cols.as_ptr(),
        lasting: lasting.as_ptr(),
        passing: null(),
        rows: times.len() as i32,
        column_count: cols.len() as i32,
        is_decided: 1,
    };

    let run = |desc: bool, from: i64, to: i64, include_nulls: i32| -> Vec<i64> {
        let rc = if desc {
            qdb_time_slices_begin_range_desc(slices_ptr, from, to, include_nulls)
        } else {
            qdb_time_slices_begin_range(slices_ptr, from, to, include_nulls)
        };
        assert_eq!(rc, 0);
        let mut out = vec![];
        loop {
            let code = qdb_time_next_slice(slices_ptr, table_handle, batch_handle);
            if code == Progress::NeedsInput.code() {
                assert_eq!(qdb_time_slice_frame(slices_ptr), 0);
                assert_eq!(
                    qdb_time_open_slice_frame(slices_ptr, table_handle, &raw const open_desc),
                    0
                );
            } else if code == Progress::HasOutput.code() {
                let rows = unsafe {
                    let b = &(*batch_handle).value;
                    read(b.columns(), b.rows())
                };
                out.extend(rows.iter().map(|row| time_of(&row[1])));
            } else {
                assert_eq!(code, Progress::DoneEarly.code());
                break;
            }
        }
        out
    };

    // from == i64::MIN, to == i64::MAX: include_nulls = 0 excludes NULLs, = 1 includes them.
    assert_eq!(run(false, i64::MIN, i64::MAX, 0), vec![2, 3, 4]);
    assert_eq!(run(false, i64::MIN, i64::MAX, 1), vec![0, 1, 2, 3, 4]);
    assert_eq!(run(true, i64::MIN, i64::MAX, 0), vec![4, 3, 2]);
    assert_eq!(run(true, i64::MIN, i64::MAX, 1), vec![4, 3, 2, 1, 0]);

    // i64::MIN + 1 exact boundary split: range 0 gets MIN + 1, range 1 gets 0 and MAX.
    assert_eq!(run(false, i64::MIN, i64::MIN + 1, 0), vec![2]);
    assert_eq!(run(false, i64::MIN, i64::MIN + 1, 1), vec![0, 1, 2]);
    assert_eq!(run(false, i64::MIN + 1, i64::MAX, 0), vec![3, 4]);
    assert_eq!(run(true, i64::MIN + 1, i64::MAX, 0), vec![4, 3]);
    assert_eq!(run(true, i64::MIN, i64::MIN + 1, 1), vec![2, 1, 0]);

    // from == to and from > to: empty when include_nulls == 0, NULLs only when include_nulls == 1.
    assert_eq!(run(false, 0, 0, 0), Vec::<i64>::new());
    assert_eq!(run(false, 0, 0, 1), vec![0, 1]);
    assert_eq!(run(true, 0, 0, 0), Vec::<i64>::new());
    assert_eq!(run(true, 0, 0, 1), vec![1, 0]);
    assert_eq!(run(false, 100, -100, 0), Vec::<i64>::new());
    assert_eq!(run(false, 100, -100, 1), vec![0, 1]);
    assert_eq!(run(true, 100, -100, 0), Vec::<i64>::new());
    assert_eq!(run(true, 100, -100, 1), vec![1, 0]);

    qdb_time_destroy_slices(held_ptr);
    unsafe {
        crate::kernel::boundary::free_handle(batch_handle);
        crate::kernel::boundary::free_handle(table_handle);
    }
    drop(allocator);
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn column_reverse_from_covers_all_layouts_and_error_paths() {
    use crate::kernel::expr::input::layout;
    use crate::kernel::expr::pieces::column_reverse_from;

    // Every ColumnDesc layout (including SYMBOL via FIXED + SqlType::SYMBOL) reverses cleanly.
    let layouts = [
        (layout::ABSENT, SqlType::LONG.code()),
        (layout::ARRAY, SqlType::DOUBLE.code()),
        (layout::BINARY, SqlType::BINARY.code()),
        (layout::FIXED, SqlType::LONG.code()),
        (layout::FIXED, SqlType::SYMBOL.code()),
        (layout::STRING, SqlType::STRING.code()),
        (layout::VARCHAR, SqlType::VARCHAR.code()),
        (layout::VARCHAR_SLICE, SqlType::VARCHAR.code()),
        (layout::ROW_ID, SqlType::LONG.code()),
        (layout::COMPACT, SqlType::LONG.code()),
    ];
    for (lay, ty) in layouts {
        for (start, step, first, expected_start, expected_step) in [
            (0i32, 1i32, 7usize, 7i32, -1i32),
            (10, 1, 5, 15, -1),
            (20, -1, 4, 16, 1),
        ] {
            let col = ColumnDesc {
                layout: lay,
                ty,
                identity_start: start,
                identity_step: step,
                ..ColumnDesc::default()
            };
            let rev = column_reverse_from(&col, first).unwrap();
            assert_eq!(rev.layout, lay);
            assert_eq!(rev.ty, ty);
            assert_eq!(rev.index, 0);
            assert_eq!(rev.identity_start, expected_start);
            assert_eq!(rev.identity_step, expected_step);
        }
    }

    // Error paths: indexed column, i32::MIN step negation overflow, first index overflow.
    let indexed = ColumnDesc {
        layout: layout::FIXED,
        index: 0x1000,
        identity_start: 0,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    let err = column_reverse_from(&indexed, 0).unwrap_err();
    assert!(
        err.message().contains("indexed"),
        "unexpected error for indexed column: {err:?}"
    );

    let min_step = ColumnDesc {
        layout: layout::FIXED,
        identity_start: 0,
        identity_step: i32::MIN,
        ..ColumnDesc::default()
    };
    let err = column_reverse_from(&min_step, 0).unwrap_err();
    assert!(
        err.message().contains("step"),
        "unexpected error for i32::MIN step: {err:?}"
    );

    let overflow_first = ColumnDesc {
        layout: layout::FIXED,
        identity_start: i32::MAX - 2,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    assert!(column_reverse_from(&overflow_first, 5).is_err());
    assert!(column_reverse_from(&overflow_first, usize::MAX).is_err());

    // End-to-end ABSENT column (column top from ALTER TABLE ADD COLUMN) reversed through Slices.
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let times = [10i64, 20, 30, 40];
    let descs = [FrameDesc {
        first_time: 10,
        last_time: 40,
        rows: 4,
        is_exact: 1,
    }];
    let table = unsafe { Table::new(&descs, &[], allocator) }.unwrap();
    let mut slices = Slices::new(0, allocator);
    let mut batch = RowBatch::new(allocator);
    let absent = ColumnDesc {
        layout: layout::ABSENT,
        ty: SqlType::LONG.code(),
        identity_start: 0,
        identity_step: 1,
        ..ColumnDesc::default()
    };
    let cols = [dense(MICRO, &times), absent];
    let frows = FrameRows { columns: &cols, rows: 4, ..Default::default() };
    slices.begin_range_desc(i64::MIN, i64::MAX, false).unwrap();
    assert_eq!(
        unsafe { slices.next(&table, &mut batch) }.unwrap(),
        Progress::NeedsInput
    );
    unsafe { slices.open_frame(&table, frows) }.unwrap();
    assert_eq!(
        unsafe { slices.next(&table, &mut batch) }.unwrap(),
        Progress::HasOutput
    );
    assert_eq!(batch.rows(), 4);
    assert_eq!(batch.columns()[1].layout, layout::ABSENT);
    assert_eq!(batch.columns()[1].identity_start, 3);
    assert_eq!(batch.columns()[1].identity_step, -1);
    drop((batch, slices, table));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn direct_fixed_scatter_and_frame_gather_match_oracle_with_notes_and_nulls() {
    let rng = &mut StdRng::seed_from_u64(42);
    // Cover both keyed and unkeyed single-frame and multi-frame tables where frames are wiped
    // immediately after each `next` (proving `Use::Notes` are copied into KeptRows before return
    // while `Use::Search`-only matches gather directly from the open frame).
    for keys in [&[][..], &[SqlType::INT], &[SqlType::SYMBOL]] {
        for most in [2_000, 120] {
            let size = Size { left: 400, right: 600, keys: 5 };
            let mut case = Case::new(keys, SAME_UNIT, size, most, false, rng);
            let var_col = case
                .asof
                .right
                .relation
                .types
                .iter()
                .position(|ty| ty.is_variable())
                .map(|idx| idx as u32);
            let mut mixed_output = case.table.output.clone();
            if let Some(vc) = var_col {
                if !mixed_output.contains(&vc) {
                    mixed_output.push(vc);
                }
            }
            let fixed_output = vec![case.asof.time() as u32, case.asof.time() as u32 + 1];
            // Run mixed (with variable-width column) first, then fixed-only, so both fallback
            // and direct-gather paths are exercised on the same table.
            for fixed_only in [false, true] {
                case.table.output = if fixed_only {
                    fixed_output.clone()
                } else {
                    mixed_output.clone()
                };
                case.asof.right.output = case.table.output.clone();
                if !fixed_only {
                    assert!(
                        case.table
                            .output
                            .iter()
                            .any(|&c| case.asof.right.relation.types[c as usize].is_variable()),
                        "mixed pass must contain a variable-width column"
                    );
                }
                let tas = TestAllocatorState::new();
                let allocator = &tas.allocator();
                let mut drivers = case.drivers(1, allocator).unwrap();
                let table = case.table.open(&case.asof.right, allocator).unwrap();
                let mut outputs = Outputs::new(allocator);
                let mut actual = vec![];
                for range in [0..150, 150..300, 300..400] {
                    let batch = case
                        .asof
                        .left
                        .batch(&case.asof.left.rows[range.clone()], rng);
                    let (driver, memory) = &mut drivers[0];
                    case.join(
                        driver,
                        &table,
                        (&batch.descs, range.len()),
                        outputs.batch(),
                        memory,
                        rng,
                    )
                    .unwrap();
                    // Immediately close, wipe, and drop open frame memory after HasOutput to
                    // verify that output batches and noted rows hold zero dangling pointers!
                    driver.search().close_frame();
                    if let Some(mut old) = memory.take() {
                        old.times.fill(-9);
                        old.batch.end();
                    }
                    actual.extend(outputs.take());
                    outputs.end();
                    batch.end();
                }
                drop((drivers, outputs, table));
                assert_eq!(tas.rss_mem_used(), 0);
                assert_eq!(actual, case.expected());
            }
        }
    }

    // OOM fault injection across direct frame gather + Use::Notes copy leaves zero leaks.
    let size = Size { left: 120, right: 200, keys: 4 };
    let mut case = Case::new(&[SqlType::INT], SAME_UNIT, size, 500, false, rng);
    case.table.output = vec![case.asof.time() as u32, case.asof.time() as u32 + 1];
    case.asof.right.output = case.table.output.clone();
    breach_everywhere(|tas| {
        let batches = [0..60, 60..120];
        case.run(1, &batches, &mut StdRng::seed_from_u64(43), tas)
            .map(|_| ())
    });
}

#[test]
fn table_clear_reset_and_renew_reuse_memory_without_leaks() {
    use crate::kernel::lists::{Excess, Renew};

    let rng = &mut StdRng::seed_from_u64(99);
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();

    let case1 = Case::new(
        &[SqlType::SYMBOL],
        SAME_UNIT,
        Size { left: 80, right: 120, keys: 5 },
        60,
        false,
        rng,
    );
    let case2 = Case::new(
        &[SqlType::SYMBOL],
        SAME_UNIT,
        Size { left: 90, right: 150, keys: 7 },
        50,
        false,
        rng,
    );

    let mut table = case1.table.open(&case1.asof.right, allocator).unwrap();
    let mut drivers = case1.drivers(1, allocator).unwrap();
    let mut outputs = Outputs::new(allocator);

    // Execution 1.
    let b1 = case1.asof.left.batch(&case1.asof.left.rows, rng);
    let (driver, memory) = &mut drivers[0];
    case1
        .join(
            driver,
            &table,
            (&b1.descs, case1.asof.left.rows.len()),
            outputs.batch(),
            memory,
            rng,
        )
        .unwrap();
    assert_eq!(outputs.take(), case1.expected());
    outputs.end();
    b1.end();

    // Clear borrows immediately (as FrameTable.release() does before symbol maps close), then renew
    // with 0 excess so buffers are kept for reuse.
    table.clear();
    drivers[0].0.renew(&mut Excess::new(0));
    drivers[0].1 = None;
    table.renew(&mut Excess::new(0));

    // Reset with case2's frames & symbol maps and run Execution 2 on the reused Table.
    let right2 = &case2.asof.right;
    let frames2: Vec<FrameDesc> = case2
        .table
        .frames
        .iter()
        .map(|range| {
            let rows = &right2.relation.rows[range.clone()];
            FrameDesc {
                first_time: rows
                    .first()
                    .map_or(i64::MIN, |r| time_of(&r[right2.time as usize])),
                last_time: rows
                    .last()
                    .map_or(i64::MAX, |r| time_of(&r[right2.time as usize])),
                rows: rows.len() as u64,
                is_exact: u64::from(!rows.is_empty()),
            }
        })
        .collect();
    let syms2: Vec<_> = right2
        .keys
        .iter()
        .map(|k| right2.relation.symbol_map(k.build))
        .collect();
    // SAFETY: symbol maps live through execution 2 and are cleared before drop.
    unsafe { table.reset(&frames2, &syms2) }.unwrap();

    let mut drivers2 = case2.drivers(1, allocator).unwrap();
    let b2 = case2.asof.left.batch(&case2.asof.left.rows, rng);
    let (driver2, memory2) = &mut drivers2[0];
    case2
        .join(
            driver2,
            &table,
            (&b2.descs, case2.asof.left.rows.len()),
            outputs.batch(),
            memory2,
            rng,
        )
        .unwrap();
    assert_eq!(outputs.take(), case2.expected());
    outputs.end();
    b2.end();

    // Full renew with large excess frees buffers cleanly.
    table.renew(&mut Excess::new(usize::MAX));
    drop((drivers, drivers2, outputs, table));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn filtered_tolerance_miss_does_not_poison_track_for_mixed_precision() {
    // Regression test for TableSearch::end noting `NO_ROW` into `Track` when a row misses
    // solely due to TOLERANCE: in mixed NANO x MICRO precision, two left rows with different
    // nanosecond timestamps can map to the same right microsecond `through` (so `Track` is not
    // forgotten across batches) while having different lower tolerance bounds (`after`).
    let rng = &mut StdRng::seed_from_u64(1798278456670795000);
    let mut case = Case::new(
        &[],
        (NANO, MICRO),
        Size { left: 4, right: 2, keys: 1 },
        1,
        true,
        rng,
    );
    case.asof.nearest = Nearest::Before;
    case.asof.tolerance = Some(7);
    case.asof.has_check = false;
    case.table.filter = Some(vec![Some(true), Some(true)]);
    // Right microsecond timestamps: 790 us (row 0) and 791 us (row 1).
    case.asof.right.relation.rows[0][0] = long(790);
    case.asof.right.relation.rows[1][0] = long(791);
    // Batch 1 has left row at 791_000_008 ns (through=791us, after=791_000_001ns -> after_us=791us):
    // right row 1 (791us) is outside tolerance (791 <= 791), so batch 1 misses (`NO_ROW`).
    // Batch 2 has left row at 791_000_005 ns (through=791us >= next_first, after=790_999_998ns ->
    // after_us=790us): right row 1 (791us > 790us) MUST match!
    case.asof.left.rows[0][0] = long(791_000_008);
    case.asof.left.rows[1][0] = long(791_000_008);
    case.asof.left.rows[2][0] = long(791_000_005);
    case.asof.left.rows[3][0] = long(791_000_005);
    // Both multi-batch `[0..2, 2..4]` and single-batch `[0..4]` (intra-batch equal-`through`
    // tie with inverted `after`: `(791, 791)` before `(791, 790)`) must match the oracle!
    let single = 0..4;
    for batches in [&[0..2, 2..4][..], std::slice::from_ref(&single)] {
        let tas = TestAllocatorState::new();
        let (actual, has_failed, _) = case.run(1, batches, rng, &tas).unwrap();
        assert!(!has_failed);
        assert_eq!(actual, case.expected());
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn mixed_precision_tolerance_intra_batch_and_boundaries_match_oracle() {
    // Exercises intra-batch equal-`through` ties with inverted `after`, unsorted/descending left
    // timestamps, ASOF (`NotAfter`) & LT (`Before`), NANO x MICRO & MICRO x NANO, negative
    // pre-1970 timestamps, `i64::MIN + 1` / `i64::MAX`, `tolerance = 0`, and huge tolerance clamp.
    let rng = &mut StdRng::seed_from_u64(0x5eed_cafe_1234_5678);
    type TolSpec<'a> = (
        &'a [SqlType],
        (SqlType, SqlType),
        Nearest,
        Option<i64>,
        &'a [i64],
        &'a [i64],
    );
    let specs: &[TolSpec<'_>] = &[
        // Single-batch NANO x MICRO LT with inverted `after` on equal `through`, unkeyed + filtered
        (
            &[],
            (NANO, MICRO),
            Nearest::Before,
            Some(7),
            &[790, 791],
            &[791_000_008, 791_000_005, 791_000_009, 791_000_001],
        ),
        // Same with INT key (tests Waiting + read_block `after.min(...)` + Targets::sort tie break)
        (
            &[SqlType::INT],
            (NANO, MICRO),
            Nearest::Before,
            Some(7),
            &[790, 791],
            &[791_000_008, 791_000_005, 791_000_009, 791_000_001],
        ),
        // ASOF (`NotAfter`) NANO x MICRO with inverted `after` ties and descending left times
        (
            &[SqlType::INT],
            (NANO, MICRO),
            Nearest::NotAfter,
            Some(5),
            &[100, 101, 102],
            &[
                102_000_006,
                102_000_003,
                101_000_007,
                101_000_002,
                100_000_005,
                100_000_000,
            ],
        ),
        // MICRO x NANO (coarse left, fine right) with unsorted left times, ASOF & LT
        (
            &[SqlType::INT],
            (MICRO, NANO),
            Nearest::NotAfter,
            Some(2),
            &[99_999, 100_000, 100_001, 101_999, 102_000],
            &[102, 100, 102, 101, 100],
        ),
        (
            &[SqlType::INT],
            (MICRO, NANO),
            Nearest::Before,
            Some(2),
            &[99_999, 100_000, 100_001, 101_999, 102_000],
            &[102, 100, 102, 101, 100],
        ),
        // Negative pre-1970 timestamps across NANO x MICRO with inverted `after` ties
        (
            &[SqlType::INT],
            (NANO, MICRO),
            Nearest::NotAfter,
            Some(7),
            &[-792, -791, -790, -1, 0],
            &[-790_999_992, -790_999_995, -791_000_001, -995, -999, 5, 1],
        ),
        // Tolerance = 0 (exact match / strict `<` for LT)
        (
            &[SqlType::INT],
            (NANO, MICRO),
            Nearest::NotAfter,
            Some(0),
            &[50, 51],
            &[51_000_001, 51_000_000, 50_000_000, 50_000_500],
        ),
        // Extreme timestamps (`i64::MIN + 1`, `i64::MAX`) and large tolerance underflow clamp
        (
            &[SqlType::INT],
            (MICRO, MICRO),
            Nearest::NotAfter,
            Some(i64::MAX / 2),
            &[i64::MIN + 1, -1_000, 0, 1_000, i64::MAX],
            &[i64::MAX, i64::MIN + 1, 500, -500, i64::MIN + 10],
        ),
        (
            &[SqlType::INT],
            (NANO, MICRO),
            Nearest::NotAfter,
            Some(i64::MAX / 2),
            &[-1_000_000, 0, 1_000_000],
            &[i64::MIN + 1, i64::MIN + 500, 0, i64::MAX],
        ),
    ];

    for (idx, &(keys, units, nearest, tolerance, right_ts, left_ts)) in specs.iter().enumerate() {
        let mut case = Case::new(
            keys,
            units,
            Size {
                left: left_ts.len(),
                right: right_ts.len(),
                keys: 1,
            },
            right_ts.len().max(1),
            keys.is_empty(),
            rng,
        );
        case.asof.nearest = nearest;
        case.asof.tolerance = tolerance;
        case.asof.has_check = false;
        if keys.is_empty() {
            case.table.filter = Some(vec![Some(true); right_ts.len()]);
        }
        let time_col = case.asof.time();
        for (row, &t) in right_ts.iter().enumerate() {
            case.asof.right.relation.rows[row][time_col] = long(t);
            if !keys.is_empty() {
                case.asof.right.relation.rows[row][0] = value(SqlType::INT, 7, false);
            }
        }
        for (row, &t) in left_ts.iter().enumerate() {
            case.asof.left.rows[row][time_col] = long(t);
            if !keys.is_empty() {
                case.asof.left.rows[row][0] = value(SqlType::INT, 7, false);
            }
        }
        let expected = case.expected();
        let mid = left_ts.len() / 2;
        let whole = 0..left_ts.len();
        let split = [0..mid, mid..left_ts.len()];
        let runs: [&[Range<usize>]; 2] = if mid > 0 && mid < left_ts.len() {
            [std::slice::from_ref(&whole), &split]
        } else {
            [std::slice::from_ref(&whole), std::slice::from_ref(&whole)]
        };
        for batches in runs {
            let tas = TestAllocatorState::new();
            let (actual, has_failed, _) = case.run(1, batches, rng, &tas).unwrap();
            assert!(!has_failed, "spec {idx} failed unexpectedly");
            assert_eq!(actual, expected, "spec {idx} batches {batches:?}");
            assert_eq!(tas.rss_mem_used(), 0, "spec {idx} leaked memory");
        }
    }
}

#[test]
fn direct_gather_all_widths_broadcast_compact_empty_all_null_and_oom() {
    use crate::kernel::expr::input::layout;

    let rng = &mut StdRng::seed_from_u64(0x9876_5432);

    // 1) All fixed widths (1/2/4/8/16/32): BOOLEAN, CHAR, SYMBOL, DECIMAL8..256, UUID, LONG256,
    //    GEOHASH(1..40), tested on both direct-frame (unkeyed) and direct-taken (keyed) paths
    //    with NULLs (`NO_ROW`) and immediate frame invalidation after HasOutput.
    let all_fixed_types = [
        SqlType::INT,            // 0: key
        MICRO,                   // 1: timestamp
        SqlType::BOOLEAN,        // 2: width 1
        SqlType::CHAR,           // 3: width 2
        SqlType::SYMBOL,         // 4: width 4
        SqlType::decimal(2, 1),  // 5: DECIMAL8  (width 1)
        SqlType::decimal(4, 1),  // 6: DECIMAL16 (width 2)
        SqlType::decimal(9, 2),  // 7: DECIMAL32 (width 4)
        SqlType::decimal(18, 2), // 8: DECIMAL64 (width 8)
        SqlType::decimal(38, 2), // 9: DECIMAL128 (width 16)
        SqlType::decimal(76, 4), // 10: DECIMAL256 (width 32)
        SqlType::UUID,           // 11: width 16
        SqlType::LONG256,        // 12: width 32
        SqlType::geohash(1),     // 13: width 1
        SqlType::geohash(10),    // 14: width 2
        SqlType::geohash(20),    // 15: width 4
        SqlType::geohash(40),    // 16: width 8
    ];
    let right_rows: Vec<Row> = (0..64)
        .map(|i| {
            all_fixed_types
                .iter()
                .enumerate()
                .map(|(col, &ty)| match col {
                    0 => value(SqlType::INT, (i % 4) as u64, false),
                    1 => long(100 + i as i64 * 10),
                    _ => value(ty, (i * 7 + col) as u64, i % 9 == 0),
                })
                .collect()
        })
        .collect();
    // Left includes timestamps before first right row (all-NULL NO_ROW) and after right rows.
    let left_rows: Vec<Row> = (0..40)
        .map(|i| {
            let t = if i < 8 {
                50 + i as i64
            } else {
                95 + i as i64 * 15
            };
            vec![value(SqlType::INT, (i % 5) as u64, false), long(t)]
        })
        .collect();
    let right_rel = Relation::new(all_fixed_types.to_vec(), right_rows, 1, rng);
    let left_rel = Relation::new(vec![SqlType::INT, MICRO], left_rows, 2, rng);

    for is_keyed in [false, true] {
        for empty_output in [false, true] {
            let output_cols: Vec<u32> = if empty_output {
                vec![]
            } else {
                (1..all_fixed_types.len() as u32).collect()
            };
            let tas = TestAllocatorState::new();
            let allocator = &tas.allocator();
            let keys = if is_keyed {
                vec![KeyPart { ty: SqlType::INT, is_null_equal: false }]
            } else {
                vec![]
            };
            let left_keys = if is_keyed { vec![0] } else { vec![] };
            let right_keys = if is_keyed { vec![0] } else { vec![] };
            let table_spec = Arc::try_new_in(
                TableSpec::new(
                    TableParts {
                        output: &typed_columns(&all_fixed_types, &output_cols),
                        time: (1, MICRO),
                        keys: &keys,
                        left_keys: &left_keys,
                        right_keys: &right_keys,
                        check: None,
                        is_filtered: false,
                    },
                    allocator,
                )
                .unwrap(),
                allocator.clone(),
            )
            .unwrap();
            let parts = AsofParts {
                nearest: Nearest::NotAfter,
                time: (1, MICRO),
                before: Reach::Constant(0),
                tolerance: None,
                check: None,
            };
            let mut driver = TableAsofDriver::new(&table_spec, &parts, None, allocator).unwrap();
            let frames = [FrameDesc {
                first_time: 100,
                last_time: 100 + 63 * 10,
                rows: right_rel.rows.len() as u64,
                is_exact: 1,
            }];
            let table = unsafe { Table::new(&frames, &[], allocator) }.unwrap();
            let mut outputs = Outputs::new(allocator);
            let lasting = vec![0u8; all_fixed_types.len()];

            // Build guaranteed-dense `layout::FIXED` buffers for every fixed-width type so all
            // widths (1/2/4/8/16/32) strictly exercise `dense_fixed_src` + `gather_fixed_from_frame`.
            let sym_ref = right_rel.batch(&right_rel.rows, rng);
            let sym_addr = sym_ref.descs[4].symbols;
            let mut sym_reader =
                crate::kernel::row_store::ColumnReader::new(SqlType::SYMBOL, allocator).unwrap();
            unsafe {
                sym_reader
                    .read(
                        &sym_ref.descs[4],
                        4,
                        right_rel.rows.len(),
                        crate::kernel::simd::Tier::detect(),
                    )
                    .unwrap();
            }
            let sym_keys: Vec<i32> = sym_reader.vector().values::<i32>().unwrap().to_vec();
            drop(sym_reader);
            let dense_bufs: Vec<Vec<u8>> = all_fixed_types
                .iter()
                .enumerate()
                .map(|(col, &ty)| {
                    if ty == SqlType::SYMBOL {
                        let mut buf = Vec::with_capacity(sym_keys.len() * 4);
                        for &key in &sym_keys {
                            buf.extend_from_slice(&key.to_le_bytes());
                        }
                        return buf;
                    }
                    let width = ty.vector_width().unwrap();
                    let mut buf = Vec::with_capacity(right_rel.rows.len() * width);
                    for row in &right_rel.rows {
                        let cell = row[col].as_ref().unwrap();
                        assert_eq!(cell.len(), width);
                        buf.extend_from_slice(cell);
                    }
                    buf
                })
                .collect();
            let dense_descs: Vec<ColumnDesc> = all_fixed_types
                .iter()
                .enumerate()
                .map(|(col, &ty)| ColumnDesc {
                    layout: layout::FIXED,
                    ty: ty.code(),
                    data: dense_bufs[col].as_ptr() as u64,
                    data_size: dense_bufs[col].len() as u64,
                    identity_step: 1,
                    symbols: if ty == SqlType::SYMBOL { sym_addr } else { 0 },
                    ..ColumnDesc::default()
                })
                .collect();

            // Run both all-NULL batch (`0..8`, all left times < 100) and mixed batches (`8..24`, `24..40`).
            for range in [0..8, 8..24, 24..40] {
                let lbatch = left_rel.batch(&left_rel.rows[range.clone()], rng);
                unsafe { driver.begin(&table, &lbatch.descs, range.len()) }.unwrap();
                loop {
                    let progress = unsafe { driver.next(&table, outputs.batch()) }.unwrap();
                    if progress == Progress::HasOutput {
                        break;
                    }
                    assert_eq!(progress, Progress::NeedsInput);
                    let fr = FrameRows {
                        columns: &dense_descs,
                        rows: right_rel.rows.len(),
                        lasting: &lasting,
                        passing: None,
                        is_decided: true,
                    };
                    unsafe { driver.search().open_frame(&table, fr) }.unwrap();
                }
                driver.search().close_frame();
                let got = outputs.take();
                assert_eq!(got.len(), range.len());
                for (i, row) in got.iter().enumerate() {
                    let lrow = &left_rel.rows[range.start + i];
                    let lt = time_of(&lrow[1]);
                    let lk = &lrow[0];
                    let expected_right = right_rel.rows.iter().rev().find(|rr| {
                        time_of(&rr[1]) <= lt
                            && (!is_keyed || (!is_null(SqlType::INT, lk) && &rr[0] == lk))
                    });
                    assert_eq!(row.len(), 2 + output_cols.len());
                    for (out_idx, &col) in output_cols.iter().enumerate() {
                        let expected_cell = expected_right
                            .map(|rr| rr[col as usize].clone())
                            .unwrap_or_else(|| null_of(all_fixed_types[col as usize]));
                        assert_eq!(
                            row[2 + out_idx],
                            expected_cell,
                            "is_keyed={is_keyed}, empty={empty_output}, row={i}, col={col}"
                        );
                    }
                }
                outputs.end();
                lbatch.end();
            }
            sym_ref.end();
            drop((driver, outputs, table, table_spec));
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }

    // 2) Broadcast right output column (`identity_step == 0`, 1-element buffer) on direct gather
    //    AND `layout::COMPACT` DECIMAL128 fallback (rejected by `dense_fixed_src`, served via
    //    `KeptRows`).
    for is_compact in [false, true] {
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let out_ty = if is_compact {
            SqlType::decimal(38, 2)
        } else {
            SqlType::LONG
        };
        let table_spec = Arc::try_new_in(
            TableSpec::new(
                TableParts {
                    output: &[(1, out_ty)],
                    time: (0, MICRO),
                    keys: &[],
                    left_keys: &[],
                    right_keys: &[],
                    check: None,
                    is_filtered: false,
                },
                allocator,
            )
            .unwrap(),
            allocator.clone(),
        )
        .unwrap();
        let parts = AsofParts {
            nearest: Nearest::NotAfter,
            time: (0, MICRO),
            before: Reach::Constant(0),
            tolerance: None,
            check: None,
        };
        let mut driver = TableAsofDriver::new(&table_spec, &parts, None, allocator).unwrap();
        let r_times = [100i64, 200, 300, 400];
        let broadcast_val = [42_4242i64];
        let compact_vals = [10i64, 20, 30, 40];
        let r_descs = if is_compact {
            [
                dense(MICRO, &r_times),
                ColumnDesc {
                    layout: layout::COMPACT,
                    ty: out_ty.code(),
                    data: compact_vals.as_ptr() as u64,
                    data_size: std::mem::size_of_val(&compact_vals) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                },
            ]
        } else {
            [
                dense(MICRO, &r_times),
                ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::LONG.code(),
                    data: broadcast_val.as_ptr() as u64,
                    data_size: std::mem::size_of_val(&broadcast_val) as u64,
                    identity_step: 0,
                    ..ColumnDesc::default()
                },
            ]
        };
        let frames = [FrameDesc {
            first_time: 100,
            last_time: 400,
            rows: 4,
            is_exact: 1,
        }];
        let table = unsafe { Table::new(&frames, &[], allocator) }.unwrap();
        let l_times = [50i64, 150, 350];
        let l_descs = [dense(MICRO, &l_times)];
        let mut outputs = Outputs::new(allocator);
        unsafe { driver.begin(&table, &l_descs, l_times.len()) }.unwrap();
        assert_eq!(
            unsafe { driver.next(&table, outputs.batch()) }.unwrap(),
            Progress::NeedsInput
        );
        unsafe {
            driver
                .search()
                .open_frame(
                    &table,
                    FrameRows {
                        columns: &r_descs,
                        rows: 4,
                        lasting: &[0, 0],
                        passing: None,
                        is_decided: true,
                    },
                )
                .unwrap();
            assert_eq!(
                driver.next(&table, outputs.batch()).unwrap(),
                Progress::HasOutput
            );
        }
        let rows = outputs.take();
        assert_eq!(rows.len(), 3);
        if is_compact {
            // QuestDB stores Decimal128 as (hi: i64, lo: u64) with each 64-bit word little-endian.
            let dec128 = |v: i64| {
                let hi: i64 = if v < 0 { -1 } else { 0 };
                let mut bytes = [0u8; 16];
                bytes[..8].copy_from_slice(&hi.to_le_bytes());
                bytes[8..].copy_from_slice(&(v as u64).to_le_bytes());
                Some(bytes.to_vec())
            };
            assert_eq!(rows[0][1], null_of(out_ty));
            assert_eq!(rows[1][1], dec128(10));
            assert_eq!(rows[2][1], dec128(30));
        } else {
            assert_eq!(rows[0][1], null_of(SqlType::LONG));
            assert_eq!(rows[1][1], long(42_4242));
            assert_eq!(rows[2][1], long(42_4242));
        }
        drop((driver, outputs, table, table_spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // 3) Targeted OOM across `share_direct`, `copy_noted_only`, and `batch.add` (Medium #3 & #4),
    //    followed by driver reuse on the same `TableAsofDriver` after aborting direct state!
    {
        let mut case = Case::new(
            &[SqlType::INT],
            SAME_UNIT,
            Size { left: 48, right: 80, keys: 6 },
            100,
            false,
            rng,
        );
        case.table.output = vec![case.asof.time() as u32, case.asof.time() as u32 + 1];
        case.asof.right.output = case.table.output.clone();
        let expected = case.expected();
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let table = case.table.open(&case.asof.right, allocator).unwrap();
        let mut drivers = case.drivers(1, allocator).unwrap();
        let mut batch = RowBatch::new(allocator);
        let mut saw_oom = false;
        // Trigger tight OOMs during `TableAsofDriver::next` (covers `batch.add`, `share_direct`,
        // and `copy_noted_only` abort paths), then raise the limit and verify the SAME driver
        // recovers cleanly and returns exact oracle rows with 0 leaks.
        for fail_after in 0..=40usize {
            let (driver, memory) = &mut drivers[0];
            let lbatch = case.asof.left.batch(&case.asof.left.rows[0..24], rng);
            let mut r = StdRng::seed_from_u64(77);
            case.join(
                driver,
                &table,
                (&lbatch.descs, 24),
                &mut batch,
                memory,
                &mut r,
            )
            .unwrap();
            batch.clear();
            lbatch.end();
            // Inject OOM at `fail_after * 32` bytes over current RSS on a fresh search, then
            // lift the limit and clean up frame/batch state before continuing on the same driver.
            let lbatch2 = case.asof.left.batch(&case.asof.left.rows[24..48], rng);
            let current = tas.rss_mem_used();
            tas.set_mem_rss_limit(current + fail_after * 32);
            let oom = case.join(
                driver,
                &table,
                (&lbatch2.descs, 24),
                &mut batch,
                memory,
                &mut r,
            );
            tas.set_mem_rss_limit(0);
            if let Err(err) = oom {
                assert!(err.is_out_of_memory(), "expected OOM, got {err:?}");
                saw_oom = true;
            }
            batch.clear();
            lbatch2.end();
            driver.search().close_frame();
            *memory = None;
        }
        assert!(saw_oom, "expected at least one OOM during direct gather");
        drop(batch);
        // Full recovery pass on the exact same reused driver!
        let mut outputs = Outputs::new(allocator);
        let (actual, has_failed, _) = case
            .join_all(
                &mut drivers,
                &[0..24, 24..48],
                &mut outputs,
                &mut StdRng::seed_from_u64(78),
                allocator,
            )
            .unwrap();
        assert!(!has_failed);
        assert_eq!(actual, expected);
        drop((drivers, outputs, table));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn multi_part_asof_reclaims_unreferenced_held_rows_when_forgetting_keys() {
    // A multi-part left batch (4 * READ_ROWS = 2048 rows) whose driver hits `SearchKeys::forget`
    // between parts must reclaim unreferenced learned places in `HeldRows` rather than retaining
    // all noted places from every part until the batch ends. Test both lasting (fixed-width +
    // lasting VARCHAR) and non-lasting VARCHAR so `keep_texts` and `move_texts` are exercised too.
    for is_lasting in [true, false] {
        let tas = TestAllocatorState::new();
        // Query limit of 1 MiB -> SearchKeys::limit() = 1024 keys (< 2048 right keys), so every
        // 512-row part reaches `keys.is_full()` and triggers `keys.forget()` + `held.forget_notes`
        // before the next part.
        tas.set_mem_rss_limit(1 << 20);
        let allocator = &tas.allocator();

        let right_rows = 2_048usize;
        let left_rows = 2_048usize;
        let r_times: Vec<i64> = (0..right_rows as i64).map(|i| 1_000 + i).collect();
        let r_keys: Vec<i32> = (0..right_rows as i32).collect();
        let r_ids: Vec<i64> = (0..right_rows as i64).map(|i| i + 1).collect();
        let r_texts: Vec<String> = (0..right_rows)
            .map(|i| format!("payload-row-{i:06}-{}", "x".repeat(40)))
            .collect();
        let mut r_aux = Vec::with_capacity(right_rows * 16);
        let mut r_data = Vec::new();
        for text in &r_texts {
            let bytes = text.as_bytes();
            let offset = r_data.len() as u64;
            r_data.extend_from_slice(bytes);
            // Non-inlined VARCHAR header (bit 0 = 0, bit 1 = ascii, bit 2 = not null, len << 4).
            let header = ((bytes.len() as u32) << 4) | 0b0010;
            r_aux.extend_from_slice(&header.to_le_bytes());
            r_aux.extend_from_slice(&bytes[..6]);
            r_aux.extend_from_slice(&offset.to_le_bytes()[..6]);
        }
        let r_varchar = ColumnDesc {
            layout: crate::kernel::expr::input::layout::VARCHAR,
            ty: SqlType::VARCHAR.code(),
            data: r_data.as_ptr() as u64,
            data_size: r_data.len() as u64,
            aux: r_aux.as_ptr() as u64,
            aux_size: r_aux.len() as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let r_descs = [
            dense(MICRO, &r_times),
            dense(SqlType::INT, &r_keys),
            dense(SqlType::LONG, &r_ids),
            r_varchar,
        ];
        let lasting = [u8::from(is_lasting); 4];

        let table_spec = Arc::try_new_in(
            TableSpec::new(
                TableParts {
                    output: &[(2, SqlType::LONG), (3, SqlType::VARCHAR)],
                    time: (0, MICRO),
                    keys: &[KeyPart { ty: SqlType::INT, is_null_equal: false }],
                    left_keys: &[1],
                    right_keys: &[1],
                    check: None,
                    is_filtered: false,
                },
                allocator,
            )
            .unwrap(),
            allocator.clone(),
        )
        .unwrap();
        let parts = AsofParts {
            nearest: Nearest::NotAfter,
            time: (0, MICRO),
            before: Reach::Constant(0),
            tolerance: None,
            check: None,
        };
        let mut driver = TableAsofDriver::new(&table_spec, &parts, None, allocator).unwrap();
        let frames = [FrameDesc {
            first_time: 1_000,
            last_time: 1_000 + right_rows as i64 - 1,
            rows: right_rows as u64,
            is_exact: 1,
        }];
        let table = unsafe { Table::new(&frames, &[], allocator) }.unwrap();

        // Left rows are all after the right table, matching keys 0..2048 in ascending order.
        let l_times: Vec<i64> = (0..left_rows as i64).map(|i| 100_000 + i).collect();
        let l_keys: Vec<i32> = (0..left_rows as i32).collect();
        let l_descs = [dense(MICRO, &l_times), dense(SqlType::INT, &l_keys)];
        let mut outputs = Outputs::new(allocator);
        unsafe { driver.begin(&table, &l_descs, left_rows) }.unwrap();
        loop {
            match unsafe { driver.next(&table, outputs.batch()) }.unwrap() {
                Progress::NeedsInput => unsafe {
                    driver
                        .search()
                        .open_frame(
                            &table,
                            FrameRows {
                                columns: &r_descs,
                                rows: right_rows,
                                lasting: &lasting,
                                passing: None,
                                is_decided: true,
                            },
                        )
                        .unwrap();
                },
                Progress::HasOutput => break,
                other => panic!("unexpected progress: {other:?}"),
            }
        }
        // Without reclaiming unreferenced learned places between the 4 parts of 512 rows,
        // `KeptRows::len()` would grow to ~4 * 1024 = 4096 rows; with reclamation it stays
        // bounded by `found` + one part's learned keys (< 3072).
        let kept_len = driver.search().kept().len();
        assert!(
            kept_len <= 3_072,
            "is_lasting={is_lasting}: expected reclaimed HeldRows len <= 3072, got {kept_len}"
        );
        let rows = outputs.take();
        assert_eq!(rows.len(), left_rows);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(row[2], long(i as i64 + 1));
            assert_eq!(row[3], Some(r_texts[i].as_bytes().to_vec()));
        }
        drop((driver, outputs, table, table_spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn multi_part_asof_forget_notes_clears_when_keep_has_only_no_row() {
    // Part 0 (512 rows) misses every key in the 2048-row right table while scanning and learning
    // > SearchKeys::limit() (1024) keys under a 1 MiB limit, so `forget_notes(&self.found)` runs
    // with all-NO_ROW `keep` and takes the `valid_keep == 0 -> self.clear()` path. Parts 1..3
    // then match real keys and must still return exact LONG + VARCHAR outputs without leaking.
    for is_lasting in [true, false] {
        let tas = TestAllocatorState::new();
        tas.set_mem_rss_limit(1 << 20);
        let allocator = &tas.allocator();

        let right_rows = 2_048usize;
        let left_rows = 2_048usize;
        let r_times: Vec<i64> = (0..right_rows as i64).map(|i| 1_000 + i).collect();
        let r_keys: Vec<i32> = (0..right_rows as i32).collect();
        let r_ids: Vec<i64> = (0..right_rows as i64).map(|i| i + 1).collect();
        let r_texts: Vec<String> = (0..right_rows)
            .map(|i| format!("no-row-payload-{i:06}-{}", "y".repeat(32)))
            .collect();
        let mut r_aux = Vec::with_capacity(right_rows * 16);
        let mut r_data = Vec::new();
        for text in &r_texts {
            let bytes = text.as_bytes();
            let offset = r_data.len() as u64;
            r_data.extend_from_slice(bytes);
            let header = ((bytes.len() as u32) << 4) | 0b0010;
            r_aux.extend_from_slice(&header.to_le_bytes());
            r_aux.extend_from_slice(&bytes[..6]);
            r_aux.extend_from_slice(&offset.to_le_bytes()[..6]);
        }
        let r_varchar = ColumnDesc {
            layout: crate::kernel::expr::input::layout::VARCHAR,
            ty: SqlType::VARCHAR.code(),
            data: r_data.as_ptr() as u64,
            data_size: r_data.len() as u64,
            aux: r_aux.as_ptr() as u64,
            aux_size: r_aux.len() as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let r_descs = [
            dense(MICRO, &r_times),
            dense(SqlType::INT, &r_keys),
            dense(SqlType::LONG, &r_ids),
            r_varchar,
        ];
        let lasting = [u8::from(is_lasting); 4];

        let table_spec = Arc::try_new_in(
            TableSpec::new(
                TableParts {
                    output: &[(2, SqlType::LONG), (3, SqlType::VARCHAR)],
                    time: (0, MICRO),
                    keys: &[KeyPart { ty: SqlType::INT, is_null_equal: false }],
                    left_keys: &[1],
                    right_keys: &[1],
                    check: None,
                    is_filtered: false,
                },
                allocator,
            )
            .unwrap(),
            allocator.clone(),
        )
        .unwrap();
        let parts = AsofParts {
            nearest: Nearest::NotAfter,
            time: (0, MICRO),
            before: Reach::Constant(0),
            tolerance: None,
            check: None,
        };
        let mut driver = TableAsofDriver::new(&table_spec, &parts, None, allocator).unwrap();
        let frames = [FrameDesc {
            first_time: 1_000,
            last_time: 1_000 + right_rows as i64 - 1,
            rows: right_rows as u64,
            is_exact: 1,
        }];
        let table = unsafe { Table::new(&frames, &[], allocator) }.unwrap();

        let l_times: Vec<i64> = (0..left_rows as i64).map(|i| 100_000 + i).collect();
        let l_keys: Vec<i32> = (0..left_rows)
            .map(|i| {
                if i < 512 {
                    10_000 + i as i32
                } else {
                    (i - 512) as i32
                }
            })
            .collect();
        let l_descs = [dense(MICRO, &l_times), dense(SqlType::INT, &l_keys)];
        let mut outputs = Outputs::new(allocator);
        unsafe { driver.begin(&table, &l_descs, left_rows) }.unwrap();
        loop {
            match unsafe { driver.next(&table, outputs.batch()) }.unwrap() {
                Progress::NeedsInput => unsafe {
                    driver
                        .search()
                        .open_frame(
                            &table,
                            FrameRows {
                                columns: &r_descs,
                                rows: right_rows,
                                lasting: &lasting,
                                passing: None,
                                is_decided: true,
                            },
                        )
                        .unwrap();
                },
                Progress::HasOutput => break,
                other => panic!("unexpected progress: {other:?}"),
            }
        }
        let kept_len = driver.search().kept().len();
        assert!(
            kept_len <= 3_072,
            "is_lasting={is_lasting}: expected reclaimed HeldRows len <= 3072, got {kept_len}"
        );
        let rows = outputs.take();
        assert_eq!(rows.len(), left_rows);
        for (i, row) in rows.iter().enumerate() {
            if i < 512 {
                assert_eq!(row[2], long(i64::MIN));
                assert_eq!(row[3], None);
            } else {
                let k = i - 512;
                assert_eq!(row[2], long(k as i64 + 1));
                assert_eq!(row[3], Some(r_texts[k].as_bytes().to_vec()));
            }
        }
        drop((driver, outputs, table, table_spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn multi_part_asof_forget_notes_deduplicates_duplicate_kept_places() {
    // Part 0 repeats every key twice (256 distinct keys across 512 rows), so `self.found` holds
    // duplicate valid places when `forget_notes(&self.found)` runs, exercising the `*own != Use::None`
    // branch without double-pushing into `loose` or corrupting ownership.
    for is_lasting in [true, false] {
        let tas = TestAllocatorState::new();
        tas.set_mem_rss_limit(1 << 20);
        let allocator = &tas.allocator();

        let right_rows = 2_048usize;
        let left_rows = 2_048usize;
        let r_times: Vec<i64> = (0..right_rows as i64).map(|i| 1_000 + i).collect();
        let r_keys: Vec<i32> = (0..right_rows as i32).collect();
        let r_ids: Vec<i64> = (0..right_rows as i64).map(|i| i + 1).collect();
        let r_texts: Vec<String> = (0..right_rows)
            .map(|i| format!("dup-keep-payload-{i:06}-{}", "z".repeat(32)))
            .collect();
        let mut r_aux = Vec::with_capacity(right_rows * 16);
        let mut r_data = Vec::new();
        for text in &r_texts {
            let bytes = text.as_bytes();
            let offset = r_data.len() as u64;
            r_data.extend_from_slice(bytes);
            let header = ((bytes.len() as u32) << 4) | 0b0010;
            r_aux.extend_from_slice(&header.to_le_bytes());
            r_aux.extend_from_slice(&bytes[..6]);
            r_aux.extend_from_slice(&offset.to_le_bytes()[..6]);
        }
        let r_varchar = ColumnDesc {
            layout: crate::kernel::expr::input::layout::VARCHAR,
            ty: SqlType::VARCHAR.code(),
            data: r_data.as_ptr() as u64,
            data_size: r_data.len() as u64,
            aux: r_aux.as_ptr() as u64,
            aux_size: r_aux.len() as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let r_descs = [
            dense(MICRO, &r_times),
            dense(SqlType::INT, &r_keys),
            dense(SqlType::LONG, &r_ids),
            r_varchar,
        ];
        let lasting = [u8::from(is_lasting); 4];

        let table_spec = Arc::try_new_in(
            TableSpec::new(
                TableParts {
                    output: &[(2, SqlType::LONG), (3, SqlType::VARCHAR)],
                    time: (0, MICRO),
                    keys: &[KeyPart { ty: SqlType::INT, is_null_equal: false }],
                    left_keys: &[1],
                    right_keys: &[1],
                    check: None,
                    is_filtered: false,
                },
                allocator,
            )
            .unwrap(),
            allocator.clone(),
        )
        .unwrap();
        let parts = AsofParts {
            nearest: Nearest::NotAfter,
            time: (0, MICRO),
            before: Reach::Constant(0),
            tolerance: None,
            check: None,
        };
        let mut driver = TableAsofDriver::new(&table_spec, &parts, None, allocator).unwrap();
        let frames = [FrameDesc {
            first_time: 1_000,
            last_time: 1_000 + right_rows as i64 - 1,
            rows: right_rows as u64,
            is_exact: 1,
        }];
        let table = unsafe { Table::new(&frames, &[], allocator) }.unwrap();

        let l_times: Vec<i64> = (0..left_rows as i64).map(|i| 100_000 + i).collect();
        let l_keys: Vec<i32> = (0..left_rows)
            .map(|i| if i < 512 { (i / 2) as i32 } else { i as i32 })
            .collect();
        let l_descs = [dense(MICRO, &l_times), dense(SqlType::INT, &l_keys)];
        let mut outputs = Outputs::new(allocator);
        unsafe { driver.begin(&table, &l_descs, left_rows) }.unwrap();
        loop {
            match unsafe { driver.next(&table, outputs.batch()) }.unwrap() {
                Progress::NeedsInput => unsafe {
                    driver
                        .search()
                        .open_frame(
                            &table,
                            FrameRows {
                                columns: &r_descs,
                                rows: right_rows,
                                lasting: &lasting,
                                passing: None,
                                is_decided: true,
                            },
                        )
                        .unwrap();
                },
                Progress::HasOutput => break,
                other => panic!("unexpected progress: {other:?}"),
            }
        }
        let kept_len = driver.search().kept().len();
        assert!(
            kept_len <= 3_072,
            "is_lasting={is_lasting}: expected reclaimed HeldRows len <= 3072, got {kept_len}"
        );
        let rows = outputs.take();
        assert_eq!(rows.len(), left_rows);
        for (i, row) in rows.iter().enumerate() {
            let k = l_keys[i] as usize;
            assert_eq!(row[2], long(k as i64 + 1));
            assert_eq!(row[3], Some(r_texts[k].as_bytes().to_vec()));
        }
        drop((driver, outputs, table, table_spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
